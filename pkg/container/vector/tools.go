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

package vector

import (
	"fmt"
	"unsafe"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

func ToFixedColNoTypeCheck[T any](v *Vector, ret *[]T) {
	if v.class != FLAT {
		if v.class == CONSTANT {
			*ret = toSliceOfLengthNoTypeCheck[T](v, 1)
			return
		}
		v.mustFlatten()
	}
	*ret = toSliceOfLengthNoTypeCheck[T](v, v.length)
}

func ToFixedCol[T any](v *Vector, ret *[]T) {
	// XXX hack.   Sometimes we generate an t_any, for untyped const null.
	// This should be handled more carefully and gracefully.
	if v.GetType().Oid == types.T_any || len(v.data) == 0 {
		return
	}
	if v.class >= DICT {
		v.mustFlatten()
	}
	if v.class == CONSTANT {
		*ret = toSliceOfLengthNoTypeCheck[T](v, 1)
	} else {
		checkType[T](v)
		// Preserve a backed empty physical view. The logical unchecked
		// helper intentionally returns nil for every zero-row vector.
		*ret = util.UnsafeSliceCastToLength[T](v.data, v.length)
	}
}

func MustFixedColNoTypeCheck[T any](v *Vector) (ret []T) {
	ToFixedColNoTypeCheck(v, &ret)
	return
}

// MustFixedColAsSlice returns the vector's backing data reinterpreted as a []T
// with length n, ignoring the vector's logical length. The caller must ensure
// n does not exceed the allocated capacity. Used by aggregation executors for
// bounds-check-eliminated array access via (*[N]T)(slice) conversion.
func MustFixedColAsSlice[T any](v *Vector, n int) []T {
	return unsafe.Slice((*T)(unsafe.Pointer(unsafe.SliceData(v.data))), n)
}

func MustFixedColWithTypeCheck[T any](v *Vector) (ret []T) {
	ToFixedCol(v, &ret)
	return
}

// InefficientMustBytesCol
// It should only be used for debugging purposes or in cases where performance is not a critical factor.
// The function performs a potentially slow and memory-intensive operation to extract the byte representation of the column.
// Avoid using this function in scenarios where speed is important.
//
//	vs, area := vector.MustVarlenaRawData(vec)
//	for i := range vs {
//		vs[i].GetByteSlice(area)
//	}
func InefficientMustBytesCol(v *Vector) [][]byte {
	if v.GetType().Oid == types.T_any || len(v.data) == 0 {
		return nil
	}
	varcol := MustFixedColWithTypeCheck[types.Varlena](v)
	if v.class == CONSTANT {
		return [][]byte{(&varcol[0]).GetByteSlice(v.area)}
	} else {
		ret := make([][]byte, v.length)
		for i := range varcol {
			ret[i] = (&varcol[i]).GetByteSlice(v.area)
		}
		return ret
	}
}

// InefficientMustStrCol
// It should only be used for debugging purposes or in cases where performance is not a critical factor.
// The function performs a potentially slow and memory-intensive operation to extract the byte representation of the column.
// Avoid using this function in scenarios where speed is important.
//
//	vs, area := vector.MustVarlenaRawData(vec)
//	for i := range vs {
//		vs[i].UnsafeGetString(area)
//	}
//
// todo:
// There is a bug here.
// If the vector is reused, that is, the initial value of Varlena is not 0,
// it will cause the UnsafeGetString method to panic. This is because what is stored here is the offset of the last value.
// and InefficientMustBytesCol has a same bug.
func InefficientMustStrCol(v *Vector) []string {
	if v.GetType().Oid == types.T_any || len(v.data) == 0 {
		return nil
	}
	varcol := MustFixedColNoTypeCheck[types.Varlena](v)
	if v.class == CONSTANT {
		return []string{(&varcol[0]).UnsafeGetString(v.area)}
	} else {
		ret := make([]string, v.length)
		for i := range varcol {
			ret[i] = (&varcol[i]).UnsafeGetString(v.area)
		}
		return ret
	}
}

// MustArrayCol  Converts Vector<[]T> to [][]T
func MustArrayCol[T types.ArrayElement](v *Vector) [][]T {
	if v.GetType().Oid == types.T_any || len(v.data) == 0 {
		return nil
	}
	varcol := MustFixedColWithTypeCheck[types.Varlena](v)
	if v.class == CONSTANT {
		return [][]T{types.GetArray[T](&varcol[0], v.area)}
	} else {
		ret := make([][]T, v.length)
		for i := range varcol {
			ret[i] = types.GetArray[T](&varcol[i], v.area)
		}
		return ret
	}
}

// ExpandFixedCol decode data and return decoded []T.
// For const/scalar vector we expand and return newly allocated slice.
func ExpandFixedCol[T any](v *Vector) []T {
	if v.IsConst() {
		vs := make([]T, v.Length())
		if len(v.data) > 0 {
			var cols []T
			ToSlice(v, &cols)
			for i := range vs {
				vs[i] = cols[0]
			}
		}
		return vs
	}
	return MustFixedColWithTypeCheck[T](v)
}

func ExpandStrCol(v *Vector) []string {
	if v.IsConst() {
		vs := make([]string, v.Length())
		if len(v.data) > 0 {
			var cols []types.Varlena
			ToSliceNoTypeCheck(v, &cols)
			ss := cols[0].UnsafeGetString(v.area)
			for i := range vs {
				vs[i] = ss
			}
		}
		return vs
	}
	return InefficientMustStrCol(v)
}

func ExpandBytesCol(v *Vector) [][]byte {
	if v.IsConst() {
		vs := make([][]byte, v.Length())
		if len(v.data) > 0 {
			var cols []types.Varlena
			ToSliceNoTypeCheck(v, &cols)
			ss := cols[0].GetByteSlice(v.area)
			for i := range vs {
				vs[i] = ss
			}
		}
		return vs
	}
	return InefficientMustBytesCol(v)
}

func MustVarlenaToInt64Slice(v *Vector) [][3]int64 {
	data := MustFixedColNoTypeCheck[types.Varlena](v)
	pointer := (*[3]int64)(data[0].UnsafePtr())
	return unsafe.Slice(pointer, len(data))
}

func MustVarlenaRawData(v *Vector) (data []types.Varlena, area []byte) {
	data = ToSliceNoTypeCheck2[types.Varlena](v)
	area = v.area
	return
}

// XXX extend will extend the vector's Data to accommodate rows more entry.
func extend(v *Vector, rows int, m *mpool.MPool) error {
	return extendWithBitmaps(v, rows, m, false)
}

func extendWithBitmaps(
	v *Vector,
	rows int,
	m *mpool.MPool,
	needNulls bool,
) error {
	if err := v.checkMP(m); err != nil {
		return err
	}
	if rows <= 0 {
		// we will at least extent by 1.
		// This is a pure hack to
		rows = 1
	}

	tgtLen := v.length + rows
	if needNulls {
		if err := v.ensureNullCapacity(tgtLen); err != nil {
			return err
		}
	}
	tgtDataCap := tgtLen * v.typ.TypeSize()
	if tgtDataCap > cap(v.data) {
		ndata, err := v.growData(m, tgtDataCap)
		if err != nil {
			return err
		}
		v.data = ndata
	}
	v.data = v.data[:cap(v.data)]
	return nil
}

func TypeToProtoType(typ types.Type) plan.Type {
	return typ.PlanType()
}

func ProtoTypeToType(typ plan.Type) types.Type {
	return types.MustTypeFromPlan(typ)
}

func appendBytesToFixSized[T types.FixedSizeT](vec *Vector) func([]byte, bool, *mpool.MPool) error {
	return func(buf []byte, isNull bool, mp *mpool.MPool) (err error) {
		v := types.DecodeFixed[T](buf)
		return AppendFixed(vec, v, isNull, mp)
	}
}

func MakeAppendBytesFunc(vec *Vector) func([]byte, bool, *mpool.MPool) error {
	t := vec.GetType()
	if t.IsVarlen() {
		return func(v []byte, isNull bool, mp *mpool.MPool) (err error) {
			return AppendBytes(vec, v, isNull, mp)
		}
	}
	ops := &vectorTypeOps[t.Oid]
	if !ops.supported {
		panic(fmt.Sprintf("unexpected type: %s", vec.GetType().String()))
	}
	return ops.appendBytes(vec)
}

// fixedAtUnchecked returns row r of w's data as a T, without a bounds check:
// it is the inner read of the many-source gather. The caller has checked r
// against w's length and that T is w's payload width.
func fixedAtUnchecked[T any](w *Vector, r int64) T {
	var zero T
	return *(*T)(unsafe.Add(unsafe.Pointer(unsafe.SliceData(w.data)), uintptr(r)*unsafe.Sizeof(zero)))
}

// fixedElem returns element i of data as a T. It panics when data does not hold
// it.
func fixedElem[T any](data []byte, i int64) T {
	var zero T
	size := unsafe.Sizeof(zero)
	offset := uintptr(i) * size
	_ = data[offset+size-1]
	return *(*T)(unsafe.Add(unsafe.Pointer(unsafe.SliceData(data)), offset))
}

// varlenaElem returns the header of element i of data. It panics when data does
// not hold it.
func varlenaElem(data []byte, i int64) *types.Varlena {
	offset := uintptr(i) * types.VarlenaSize
	_ = data[offset+types.VarlenaSize-1]
	return (*types.Varlena)(unsafe.Add(unsafe.Pointer(unsafe.SliceData(data)), offset))
}

// varlenaAtUnchecked returns the header of row r of w, a varlena vector,
// without a bounds check. The caller has checked r against w's length.
func varlenaAtUnchecked(w *Vector, r int64) *types.Varlena {
	return (*types.Varlena)(unsafe.Add(unsafe.Pointer(unsafe.SliceData(w.data)), uintptr(r)*types.VarlenaSize))
}

// elemPtr is the address of a flat vector's first value. RowSources keeps
// one per source, so a gather finds a value without reading the vector.
type elemPtr unsafe.Pointer

func firstElem(w *Vector) elemPtr {
	return elemPtr(unsafe.Pointer(unsafe.SliceData(w.data)))
}

// varlenaAtElem returns the varlena header of row r of the source at p.
func varlenaAtElem(p elemPtr, r int64) *types.Varlena {
	return (*types.Varlena)(unsafe.Add(unsafe.Pointer(p), uintptr(r)*types.VarlenaSize))
}

// gatherFromElems sets value i of target, a T each, to value rows[i] of the
// source at data[sources[i]]. The caller checked every row against its
// source's length.
func gatherFromElems[T any](target []byte, data []elemPtr, sources, rows []int64) {
	var zero T
	size := unsafe.Sizeof(zero)
	dst := util.UnsafeSliceCastToLength[T](target, len(rows))
	for i, src := range sources {
		dst[i] = *(*T)(unsafe.Add(unsafe.Pointer(data[src]), uintptr(rows[i])*size))
	}
}

// copyFromElems is gatherFromElems for a width no Go type stands for.
func copyFromElems(target []byte, width int, data []elemPtr, sources, rows []int64) {
	w := uintptr(width)
	for i, src := range sources {
		from := unsafe.Slice((*byte)(unsafe.Add(unsafe.Pointer(data[src]), uintptr(rows[i])*w)), width)
		copy(target[i*width:(i+1)*width], from)
	}
}

// The byte views below are the only place DICT code reinterprets memory; the
// files that use them need not import unsafe.

// sizeOf returns the size of a T in bytes.
func sizeOf[T any]() int {
	var zero T
	return int(unsafe.Sizeof(zero))
}

// valueAt returns the T stored at byte offset off of data. Indexing data
// checks off; the caller ensures the whole T fits.
func valueAt[T any](data []byte, off int) T {
	return *(*T)(unsafe.Pointer(&data[off]))
}

// varlenaAt returns the varlena header at byte offset off of data. Indexing
// data checks off; the caller ensures the whole header fits.
func varlenaAt(data []byte, off int) *types.Varlena {
	return (*types.Varlena)(unsafe.Pointer(&data[off]))
}

// viewAs returns the start of data as n values of T, sharing its memory. The
// caller ensures data holds them.
func viewAs[T any](data []byte, n int) []T {
	return unsafe.Slice((*T)(unsafe.Pointer(unsafe.SliceData(data))), n)
}

// asVarlena returns p, a T that is a types.Varlena, as a *types.Varlena.
func asVarlena[T any](p *T) *types.Varlena {
	return (*types.Varlena)(unsafe.Pointer(p))
}

// GetIntegerAsUint64 reads an integer cell using Go's uint64 conversion,
// including the modulo representation of a negative signed value.
func GetIntegerAsUint64(vec *Vector, row int) (uint64, bool) {
	if vec == nil || row < 0 || row >= vec.Length() || vec.IsNull(uint64(row)) {
		return 0, false
	}
	switch vec.GetType().Oid {
	case types.T_int8:
		v := GetFixedAtNoTypeCheck[int8](vec, row)
		return uint64(v), true
	case types.T_int16:
		v := GetFixedAtNoTypeCheck[int16](vec, row)
		return uint64(v), true
	case types.T_int32:
		v := GetFixedAtNoTypeCheck[int32](vec, row)
		return uint64(v), true
	case types.T_int64:
		v := GetFixedAtNoTypeCheck[int64](vec, row)
		return uint64(v), true
	case types.T_uint8:
		return uint64(GetFixedAtNoTypeCheck[uint8](vec, row)), true
	case types.T_uint16:
		return uint64(GetFixedAtNoTypeCheck[uint16](vec, row)), true
	case types.T_uint32:
		return uint64(GetFixedAtNoTypeCheck[uint32](vec, row)), true
	case types.T_uint64:
		return GetFixedAtNoTypeCheck[uint64](vec, row), true
	default:
		return 0, false
	}
}
