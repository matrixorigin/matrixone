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

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	functionUtil "github.com/matrixorigin/matrixone/pkg/sql/plan/function/functionUtil"
)

// FunctionParameterWrapper is generated from a vector.
// It hides the relevant details of vector (like scalar and contain null or not.)
// and provides a series of methods to get values.
type FunctionParameterWrapper[T types.FixedSizeT] interface {
	// GetType will return the type info of wrapped parameter.
	GetType() types.Type

	// GetSourceVector return the source vector.
	GetSourceVector() *Vector

	// GetValue return the Idx th value and if it's null or not.
	// watch that, if str type, GetValue will return the []types.Varlena directly.
	GetValue(idx uint64) (T, bool)

	// GetStrValue return the Idx th string value and if it's null or not.
	//TODO: Later rename it to GetBytes as it makes more sense.
	GetStrValue(idx uint64) ([]byte, bool)

	// UnSafeGetAllValue return all the values.
	// please use it carefully because we didn't check the null situation.
	UnSafeGetAllValue() []T

	WithAnyNullValue() bool
}

var _ FunctionParameterWrapper[int64] = &FunctionParameterNormal[int64]{}
var _ FunctionParameterWrapper[int64] = &FunctionParameterWithoutNull[int64]{}
var _ FunctionParameterWrapper[int64] = &FunctionParameterScalar[int64]{}
var _ FunctionParameterWrapper[int64] = &FunctionParameterScalarNull[int64]{}
var _ FunctionParameterWrapper[types.Varlena] = &FunctionParameterNormalSpecial1[types.Varlena]{}
var _ FunctionParameterWrapper[types.Varlena] = &FunctionParameterWithoutNullSpecial1[types.Varlena]{}

func GenerateFunctionFixedTypeParameter[T types.FixedSizeTExceptStrType](v *Vector) FunctionParameterWrapper[T] {
	t := v.GetType()
	if v.IsConstNull() {
		return &FunctionParameterScalarNull[T]{
			typ:          *t,
			sourceVector: v,
		}
	}

	if v.class >= DICT && dictParameterUsable[T](t) {
		checkType[T](v)
		return newFunctionParameterDict[T](v)
	}

	// Special handling for type conversions to decimal128
	var cols []T
	var convertedType types.Type
	var anyT T
	switch (any)(anyT).(type) {
	case types.Decimal128:
		convertedType = types.T_decimal128.ToType()
		convertedType.Width = 38
		if t.Oid == types.T_decimal64 {
			convertedType.Scale = t.Scale
			d64Cols := MustFixedColWithTypeCheck[types.Decimal64](v)
			// Optimize: for const vector, only convert one element
			if v.IsConst() {
				d128 := functionUtil.ConvertD64ToD128(d64Cols[0])
				return &FunctionParameterScalar[T]{
					typ:          convertedType,
					sourceVector: v,
					scalarValue:  any(d128).(T),
				}
			}
			cols = make([]T, len(d64Cols))
			for i, d64 := range d64Cols {
				cols[i] = any(functionUtil.ConvertD64ToD128(d64)).(T)
			}
		} else if t.Oid == types.T_float64 {
			convertedType.Scale = 16
			f64Cols := MustFixedColWithTypeCheck[float64](v)
			// Optimize: for const vector, only convert one element
			if v.IsConst() {
				d128, err := types.Decimal128FromFloat64(f64Cols[0], 38, 16)
				if err != nil {
					// Conversion failed, use zero value (similar to MySQL behavior for invalid conversions)
					d128 = types.Decimal128{B0_63: 0, B64_127: 0}
				}
				return &FunctionParameterScalar[T]{
					typ:          convertedType,
					sourceVector: v,
					scalarValue:  any(d128).(T),
				}
			}
			cols = make([]T, len(f64Cols))
			for i, f64 := range f64Cols {
				d128, err := types.Decimal128FromFloat64(f64, 38, 16)
				if err != nil {
					// Conversion failed, use zero value
					d128 = types.Decimal128{B0_63: 0, B64_127: 0}
				}
				cols[i] = any(d128).(T)
			}
		} else if t.Oid == types.T_float32 {
			convertedType.Scale = 7
			f32Cols := MustFixedColWithTypeCheck[float32](v)
			// Optimize: for const vector, only convert one element
			if v.IsConst() {
				d128, err := types.Decimal128FromFloat64(float64(f32Cols[0]), 38, 7)
				if err != nil {
					// Conversion failed, use zero value
					d128 = types.Decimal128{B0_63: 0, B64_127: 0}
				}
				return &FunctionParameterScalar[T]{
					typ:          convertedType,
					sourceVector: v,
					scalarValue:  any(d128).(T),
				}
			}
			cols = make([]T, len(f32Cols))
			for i, f32 := range f32Cols {
				d128, err := types.Decimal128FromFloat64(float64(f32), 38, 7)
				if err != nil {
					// Conversion failed, use zero value
					d128 = types.Decimal128{B0_63: 0, B64_127: 0}
				}
				cols[i] = any(d128).(T)
			}
		} else {
			convertedType = *t
			cols = MustFixedColWithTypeCheck[T](v)
		}
	default:
		convertedType = *t
		cols = MustFixedColWithTypeCheck[T](v)
	}

	if v.IsConst() {
		return &FunctionParameterScalar[T]{
			typ:          convertedType,
			sourceVector: v,
			scalarValue:  cols[0],
		}
	}
	if !v.nsp.IsEmpty() {
		return &FunctionParameterNormal[T]{
			typ:          convertedType,
			sourceVector: v,
			values:       cols,
			nullMap:      v.GetNulls().GetBitmap(),
		}
	}
	return &FunctionParameterWithoutNull[T]{
		typ:          convertedType,
		sourceVector: v,
		values:       cols,
	}
}

func ReuseFunctionFixedTypeParameter[T types.FixedSizeTExceptStrType](v *Vector, f FunctionParameterWrapper[T]) bool {
	// A different effective type must be rebuilt by the parameter conversion owner.
	if f.GetType() != *v.GetType() {
		return false
	}

	// Admit the cached shape before decoding: a NULL wrapper may retain a
	// source type that requires conversion when values become available.
	if v.IsConstNull() {
		r, ok := f.(*FunctionParameterScalarNull[T])
		if !ok {
			return false
		}
		r.sourceVector = v
		return true
	}
	if v.class >= DICT {
		r, ok := f.(*FunctionParameterDict[T])
		if !ok || !dictParameterUsable[T](v.GetType()) {
			return false
		}
		checkType[T](v)
		r.reset(v)
		return true
	}
	if v.IsConst() {
		r, ok := f.(*FunctionParameterScalar[T])
		if !ok {
			return false
		}
		cols := MustFixedColWithTypeCheck[T](v)
		r.sourceVector = v
		r.scalarValue = cols[0]
		return true
	}
	if !v.nsp.IsEmpty() {
		r, ok := f.(*FunctionParameterNormal[T])
		if !ok {
			return false
		}
		cols := MustFixedColWithTypeCheck[T](v)
		r.sourceVector = v
		r.values = cols
		r.nullMap = v.GetNulls().GetBitmap()
		return true
	}
	r, ok := f.(*FunctionParameterWithoutNull[T])
	if !ok {
		return false
	}
	cols := MustFixedColWithTypeCheck[T](v)
	r.sourceVector = v
	r.values = cols
	return true
}

func GenerateFunctionStrParameter(v *Vector) FunctionParameterWrapper[types.Varlena] {
	t := v.GetType()
	if v.IsConstNull() {
		return &FunctionParameterScalarNull[types.Varlena]{
			typ:          *t,
			sourceVector: v,
		}
	}
	if v.class >= DICT {
		return newFunctionParameterDict[types.Varlena](v)
	}
	var cols []types.Varlena
	ToSliceNoTypeCheck(v, &cols)
	if v.IsConst() {
		return &FunctionParameterScalar[types.Varlena]{
			typ:          *t,
			sourceVector: v,
			scalarValue:  cols[0],
			scalarStr:    cols[0].GetByteSlice(v.area),
		}
	}

	if !v.nsp.IsEmpty() {
		if len(v.area) == 0 {
			return &FunctionParameterNormalSpecial1[types.Varlena]{
				typ:          *t,
				sourceVector: v,
				strValues:    cols,
				nullMap:      v.GetNulls().GetBitmap(),
			}
		}
		return &FunctionParameterNormal[types.Varlena]{
			typ:          *t,
			sourceVector: v,
			strValues:    cols,
			area:         v.area,
			nullMap:      v.GetNulls().GetBitmap(),
		}
	}
	if len(v.area) == 0 {
		return &FunctionParameterWithoutNullSpecial1[types.Varlena]{
			typ:          *t,
			sourceVector: v,
			strValues:    cols,
		}
	}
	return &FunctionParameterWithoutNull[types.Varlena]{
		typ:          *t,
		sourceVector: v,
		strValues:    cols,
		area:         v.area,
	}
}

func ReuseFunctionStrParameter(v *Vector, f FunctionParameterWrapper[types.Varlena]) bool {
	// A different effective type must be rebuilt by the parameter conversion owner.
	if f.GetType() != *v.GetType() {
		return false
	}

	if v.IsConstNull() {
		r, ok := f.(*FunctionParameterScalarNull[types.Varlena])
		if !ok {
			return false
		}
		r.sourceVector = v
		return true
	}
	if v.class >= DICT {
		r, ok := f.(*FunctionParameterDict[types.Varlena])
		if !ok {
			return false
		}
		r.reset(v)
		return true
	}
	var cols []types.Varlena
	ToSliceNoTypeCheck(v, &cols)
	if v.IsConst() {
		r, ok := f.(*FunctionParameterScalar[types.Varlena])
		if !ok {
			return false
		}
		r.sourceVector = v
		r.scalarValue = cols[0]
		r.scalarStr = cols[0].GetByteSlice(v.area)
		return true
	}

	if !v.nsp.IsEmpty() {
		if len(v.area) == 0 {
			r, ok := f.(*FunctionParameterNormalSpecial1[types.Varlena])
			if !ok {
				return false
			}
			r.sourceVector = v
			r.strValues = cols
			r.nullMap = v.GetNulls().GetBitmap()
			return true
		}
		r, ok := f.(*FunctionParameterNormal[types.Varlena])
		if !ok {
			return false
		}
		r.sourceVector = v
		r.strValues = cols
		r.area = v.area
		r.nullMap = v.GetNulls().GetBitmap()
		return true
	}
	if len(v.area) == 0 {
		r, ok := f.(*FunctionParameterWithoutNullSpecial1[types.Varlena])
		if !ok {
			return false
		}
		r.sourceVector = v
		r.strValues = cols
		return true
	}
	r, ok := f.(*FunctionParameterWithoutNull[types.Varlena])
	if !ok {
		return false
	}
	r.sourceVector = v
	r.strValues = cols
	r.area = v.area
	return true
}

// FunctionParameterNormal is a wrapper of normal vector which
// may contains null value.
type FunctionParameterNormal[T types.FixedSizeT] struct {
	typ          types.Type
	sourceVector *Vector
	values       []T
	strValues    []types.Varlena
	area         []byte
	nullMap      *bitmap.Bitmap
}

func (p *FunctionParameterNormal[T]) GetType() types.Type {
	return p.typ
}

func (p *FunctionParameterNormal[T]) GetSourceVector() *Vector {
	return p.sourceVector
}

func (p *FunctionParameterNormal[T]) GetValue(idx uint64) (value T, isNull bool) {
	if p.nullMap.Contains(idx) {
		return value, true
	}
	return p.values[idx], false
}

func (p *FunctionParameterNormal[T]) GetStrValue(idx uint64) (value []byte, isNull bool) {
	if p.nullMap.Contains(idx) {
		return nil, true
	}
	return p.strValues[idx].GetByteSlice(p.area), false
}

func (p *FunctionParameterNormal[T]) UnSafeGetAllValue() []T {
	return p.values
}

func (p *FunctionParameterNormal[T]) WithAnyNullValue() bool {
	return true
}

// FunctionParameterNormalSpecial1 is an optimized wrapper of string vector whose
// string width <= types.VarlenaInlineSize
type FunctionParameterNormalSpecial1[T types.FixedSizeT] struct {
	typ          types.Type
	sourceVector *Vector
	strValues    []types.Varlena
	nullMap      *bitmap.Bitmap
}

func (p *FunctionParameterNormalSpecial1[T]) GetType() types.Type {
	return p.typ
}

func (p *FunctionParameterNormalSpecial1[T]) GetSourceVector() *Vector {
	return p.sourceVector
}

func (p *FunctionParameterNormalSpecial1[T]) GetValue(_ uint64) (T, bool) {
	panic("please use GetStrValue method.")
}

func (p *FunctionParameterNormalSpecial1[T]) GetStrValue(idx uint64) ([]byte, bool) {
	if p.nullMap.Contains(idx) {
		return nil, true
	}
	return p.strValues[idx].ByteSlice(), false
}

func (p *FunctionParameterNormalSpecial1[T]) UnSafeGetAllValue() []T {
	panic("not implement")
}

func (p *FunctionParameterNormalSpecial1[T]) WithAnyNullValue() bool {
	return true
}

// FunctionParameterWithoutNull is a wrapper of normal vector but
// without null value.
type FunctionParameterWithoutNull[T types.FixedSizeT] struct {
	typ          types.Type
	sourceVector *Vector
	values       []T
	strValues    []types.Varlena
	area         []byte
}

func (p *FunctionParameterWithoutNull[T]) GetType() types.Type {
	return p.typ
}

func (p *FunctionParameterWithoutNull[T]) GetSourceVector() *Vector {
	return p.sourceVector
}

func (p *FunctionParameterWithoutNull[T]) GetValue(idx uint64) (T, bool) {
	return p.values[idx], false
}

func (p *FunctionParameterWithoutNull[T]) GetStrValue(idx uint64) ([]byte, bool) {
	return p.strValues[idx].GetByteSlice(p.area), false
}

func (p *FunctionParameterWithoutNull[T]) UnSafeGetAllValue() []T {
	return p.values
}

func (p *FunctionParameterWithoutNull[T]) WithAnyNullValue() bool {
	return false
}

// FunctionParameterWithoutNullSpecial1 is an optimized wrapper of string vector without null value and
// whose string width <= types.VarlenaInlineSize
type FunctionParameterWithoutNullSpecial1[T types.FixedSizeT] struct {
	typ          types.Type
	sourceVector *Vector
	strValues    []types.Varlena
}

func (p *FunctionParameterWithoutNullSpecial1[T]) GetType() types.Type {
	return p.typ
}

func (p *FunctionParameterWithoutNullSpecial1[T]) GetSourceVector() *Vector {
	return p.sourceVector
}

func (p *FunctionParameterWithoutNullSpecial1[T]) GetValue(_ uint64) (T, bool) {
	panic("please use GetStrValue method.")
}

func (p *FunctionParameterWithoutNullSpecial1[T]) GetStrValue(idx uint64) ([]byte, bool) {
	return p.strValues[idx].ByteSlice(), false
}

func (p *FunctionParameterWithoutNullSpecial1[T]) UnSafeGetAllValue() []T {
	panic("not implement")
}

func (p *FunctionParameterWithoutNullSpecial1[T]) WithAnyNullValue() bool {
	return false
}

// FunctionParameterScalar is a wrapper of scalar vector.
type FunctionParameterScalar[T types.FixedSizeT] struct {
	typ          types.Type
	sourceVector *Vector
	scalarValue  T
	scalarStr    []byte
}

func (p *FunctionParameterScalar[T]) GetType() types.Type {
	return p.typ
}

func (p *FunctionParameterScalar[T]) GetSourceVector() *Vector {
	return p.sourceVector
}

func (p *FunctionParameterScalar[T]) GetValue(_ uint64) (T, bool) {
	return p.scalarValue, false
}

func (p *FunctionParameterScalar[T]) GetStrValue(_ uint64) ([]byte, bool) {
	return p.scalarStr, false
}

func (p *FunctionParameterScalar[T]) UnSafeGetAllValue() []T {
	return []T{p.scalarValue}
}

func (p *FunctionParameterScalar[T]) WithAnyNullValue() bool {
	return false
}

// FunctionParameterScalarNull is a wrapper of scalar null vector.
type FunctionParameterScalarNull[T types.FixedSizeT] struct {
	typ          types.Type
	sourceVector *Vector
}

func (p *FunctionParameterScalarNull[T]) GetType() types.Type {
	return p.typ
}

func (p *FunctionParameterScalarNull[T]) GetSourceVector() *Vector {
	return p.sourceVector
}

func (p *FunctionParameterScalarNull[T]) GetValue(_ uint64) (value T, isNull bool) {
	return value, true
}

func (p *FunctionParameterScalarNull[T]) GetStrValue(_ uint64) ([]byte, bool) {
	return nil, true
}

func (p *FunctionParameterScalarNull[T]) UnSafeGetAllValue() []T {
	return nil
}

func (p *FunctionParameterScalarNull[T]) WithAnyNullValue() bool {
	return true
}

type FunctionResultWrapper interface {
	OptFunctionResultWrapper

	SetResultVector(vec *Vector)
	GetResultVector() *Vector
	// ResultLength is the number of logical values produced through the
	// FunctionResult append contract.  For fixed-width results the vector is
	// pre-sized before execution, so Vector.Length alone describes capacity,
	// not whether the producer actually populated every row.
	ResultLength() int
	Free()
	PreExtendAndReset(size int) error
	// AppendVector appends the first n rows of src, a FLAT vector of the
	// result's type (a native function's output, say).
	AppendVector(src *Vector, n int) error

	// SetArgumentIsBin publishes, for each argument of the call, whether its
	// value was spelled as a hex/bit literal or comes from a binary-flagged
	// prepared parameter or user variable. The caller that produced the
	// arguments owns this fact; vectors do not carry it. The slice is borrowed
	// until the next call; nil means no argument is a binary literal.
	SetArgumentIsBin(flags []bool)
	// ArgumentIsBin reports the published flag of argument i, false when it
	// was not published or i is out of range.
	ArgumentIsBin(i int) bool
}

type reusableParameterWrapper interface{}

type OptFunctionResultWrapper interface {
	UseOptFunctionParamFrame(paramCount int)
	getConvenientParamList() []reusableParameterWrapper
}

func OptGetParamFromWrapper[ParamType types.FixedSizeTExceptStrType](
	wrapper FunctionResultWrapper, idx int, src *Vector) FunctionParameterWrapper[ParamType] {
	ws := wrapper.getConvenientParamList()

	if fr, ok := ws[idx].(FunctionParameterWrapper[ParamType]); ok && ReuseFunctionFixedTypeParameter(src, fr) {
		return fr
	}

	fr := GenerateFunctionFixedTypeParameter[ParamType](src)
	ws[idx] = fr
	return fr
}

func OptGetBytesParamFromWrapper(wrapper FunctionResultWrapper, idx int, src *Vector) FunctionParameterWrapper[types.Varlena] {
	ws := wrapper.getConvenientParamList()

	if fr, ok := ws[idx].(FunctionParameterWrapper[types.Varlena]); ok && ReuseFunctionStrParameter(src, fr) {
		return fr
	}

	fr := GenerateFunctionStrParameter(src)
	ws[idx] = fr
	return fr
}

var _ FunctionResultWrapper = &FunctionResult[int64]{}

type FunctionResult[T types.FixedSizeT] struct {
	typ types.Type
	vec *Vector
	// mp allocates the result vectors; an accounted view charges them.
	mp *mpool.MPool

	isVarlena bool
	cols      []T
	length    uint64

	//  convenientParam save parameter wrappers for easy getting row values.
	//
	//  this field is for optimisation to reduce the allocation of FunctionParameterWrapper pointer.
	// 	there are still many built-in functions don't use it now, and will be fixed in the future.
	convenientParam []reusableParameterWrapper

	// argumentIsBin is the caller-published binary-literal flag per argument.
	argumentIsBin []bool
}

func (fr *FunctionResult[T]) SetArgumentIsBin(flags []bool) { fr.argumentIsBin = flags }

func (fr *FunctionResult[T]) ArgumentIsBin(i int) bool {
	return i >= 0 && i < len(fr.argumentIsBin) && fr.argumentIsBin[i]
}

// MPool returns the pool the result allocates through (an accounted view
// when the result is charged to an account).
func (fr *FunctionResult[T]) MPool() *mpool.MPool { return fr.mp }

func MustFunctionResult[T types.FixedSizeT](wrapper FunctionResultWrapper) *FunctionResult[T] {
	if fr, ok := wrapper.(*FunctionResult[T]); ok {
		return fr
	}
	panic("wrong type for FunctionResultWrapper")
}

func newResultFunc[T types.FixedSizeT](
	resultType types.Type, mp *mpool.MPool) *FunctionResult[T] {

	f := &FunctionResult[T]{
		typ: resultType,
		mp:  mp,
	}

	var tempT T
	var s interface{} = &tempT
	if _, ok := s.(*types.Varlena); ok {
		f.isVarlena = true
	}
	return f
}

func (fr *FunctionResult[T]) UseOptFunctionParamFrame(paramCount int) {
	if len(fr.convenientParam) < paramCount {
		fr.convenientParam = append(fr.convenientParam, make([]reusableParameterWrapper, paramCount-len(fr.convenientParam))...)
	}
}

func (fr *FunctionResult[T]) getConvenientParamList() []reusableParameterWrapper {
	return fr.convenientParam
}

func (fr *FunctionResult[T]) PreExtendAndReset(targetSize int) error {
	return fr.preExtendAndReset(targetSize, true)
}

// PreExtendAndResetNonNull prepares an evaluation proven to emit no NULLs.
// The caller must audit the kernel and its current runtime arguments; unknown
// or nullable evaluations must use PreExtendAndReset instead. Value storage
// stays accounted. An empty implicit validity bitmap needs no reservation.
// Existing bitmap capacity remains owned for a later nullable evaluation.
func (fr *FunctionResult[T]) PreExtendAndResetNonNull(targetSize int) error {
	if targetSize < 0 {
		return moerr.NewInvalidInputNoCtx("negative function result length")
	}
	return fr.preExtendAndReset(targetSize, false)
}

func (fr *FunctionResult[T]) preExtendAndReset(targetSize int, nullable bool) error {
	if fr.vec == nil {
		fr.vec = NewVec(fr.typ, fr.mp)
	}

	oldLength := fr.vec.Length()
	wasConst := fr.vec.IsConst()
	if wasConst {
		// PreExtend is intentionally a no-op for CONSTANT vectors. Reset the
		// class first so a later non-folded evaluation can materialize every
		// requested row instead of retaining one broadcast physical value.
		fr.vec.ResetWithSameType()
		if targetSize > 0 {
			if err := fr.vec.PreExtend(targetSize, fr.mp); err != nil {
				return err
			}
		}
	} else if more := targetSize - oldLength; more > 0 {
		if err := fr.vec.PreExtend(more, fr.mp); err != nil {
			return err
		}
	}
	if !wasConst {
		fr.vec.ResetWithSameType()
	}
	// A nullable result reserves its null bitmap here, where an admission
	// failure is an error: kernels then set NULL rows in place (Add, AddRange,
	// Or), which cannot fail within the reserved rows. A result proven to emit
	// no NULLs reserves nothing.
	if nullable && targetSize > 0 {
		if err := fr.vec.ensureNullCapacity(targetSize); err != nil {
			return err
		}
	}

	if !fr.isVarlena {
		fr.length = 0
		fr.vec.length = targetSize
		if wasConst || targetSize > oldLength {
			fr.cols = MustFixedColWithTypeCheck[T](fr.vec)
		}
	}
	return nil
}

func (fr *FunctionResult[T]) SetNullResult(length uint64) {
	fr.vec.nsp.AddRange(0, length)
	fr.vec.SetLength(int(length))
	fr.length = length
}

func (fr *FunctionResult[T]) Append(val T, isnull bool) error {
	if isnull {
		// XXX LOW PERF
		// if we can expand the nulls while appending null first times.
		// or we can append from last to first. can reduce a lot of expansion.
		fr.vec.nsp.Add(fr.length)
	} else {
		fr.cols[fr.length] = val
	}
	fr.length++
	return nil
}

func (fr *FunctionResult[T]) AppendVector(src *Vector, n int) error {
	if src.class != FLAT || src.typ.Oid != fr.vec.typ.Oid || n > src.length {
		return moerr.NewInternalErrorNoCtxf("cannot append %d rows of a %s vector to a %s result",
			n, src.typ.String(), fr.vec.typ.String())
	}
	if fr.isVarlena {
		// a NULL row's header is not read: a producer may leave it unset
		for i := 0; i < n; i++ {
			var err error
			if src.nsp.Contains(uint64(i)) {
				err = fr.AppendBytes(nil, true)
			} else {
				err = fr.AppendBytes(src.GetBytesAt(i), false)
			}
			if err != nil {
				return err
			}
		}
		return nil
	}
	if int(fr.length)+n > len(fr.cols) {
		return moerr.NewInternalErrorNoCtxf("function result holds %d rows, %d appended", len(fr.cols), int(fr.length)+n)
	}
	copy(fr.cols[fr.length:int(fr.length)+n], MustFixedColNoTypeCheck[T](src)[:n])
	if src.nsp.Any() {
		base := fr.length
		src.nsp.Foreach(func(i uint64) bool {
			if i >= uint64(n) {
				return false
			}
			fr.vec.nsp.Add(base + i)
			return true
		})
	}
	fr.length += uint64(n)
	return nil
}

// validateText rejects bytes that are not valid text for a native Unicode
// result type. Functions and casts are where text values are produced, so a
// result is checked once here instead of on every later copy of the vector.
func (fr *FunctionResult[T]) validateText(val []byte) error {
	return types.ValidateCollationValue(fr.vec.typ, val)
}

func (fr *FunctionResult[T]) AppendBytesWithWriter(size int, writer func([]byte) error) error {
	if fr.vec.IsConst() {
		return moerr.NewInternalErrorNoCtx("direct varlena writer does not support const result")
	}
	if types.IsUnicodeCollation(fr.vec.typ.Charset) {
		return AppendBytesWithWriter(fr.vec, size, fr.mp, func(dst []byte) error {
			if err := writer(dst); err != nil {
				return err
			}
			return fr.validateText(dst)
		})
	}
	return AppendBytesWithWriter(fr.vec, size, fr.mp, writer)
}

func (fr *FunctionResult[T]) AppendBytes(val []byte, isnull bool) error {
	if !isnull {
		if len(val) <= types.VarlenaInlineSize && !types.IsUnicodeCollation(fr.vec.typ.Charset) &&
			fr.vec.appendInline(val, fr.mp) {
			return nil
		}
		if err := fr.validateText(val); err != nil {
			return err
		}
	}
	if !fr.vec.IsConst() {
		return AppendBytes(fr.vec, val, isnull, fr.mp)
	} else if !isnull {
		return SetConstBytes(fr.vec, val, fr.vec.Length(), fr.mp)
	}
	return nil
}

// TryAppendInlineBytes materializes ordinary text expression values, not the
// source column's provenance. It never publishes an external area offset.
// If any row needs scalar handling, leave the destination untouched.
func (fr *FunctionResult[T]) TryAppendInlineBytes(src *Vector, n, maxBytes int) (bool, error) {
	dst := fr.vec
	varchar := dst.typ.Oid == types.T_varchar && (src.typ.Oid == types.T_char || src.typ.Oid == types.T_varchar) &&
		src.typ.Charset == dst.typ.Charset && src.typ.CollationVersion == dst.typ.CollationVersion &&
		types.IsTextCollation(dst.typ.Charset)
	if !fr.isVarlena || n < 2 || maxBytes < 0 || (!src.typ.Eq(dst.typ) && !varchar) || src.IsDict() ||
		(dst.typ.Oid != types.T_char && dst.typ.Oid != types.T_varchar && dst.typ.Oid != types.T_text) ||
		types.IsUnicodeCollation(dst.typ.Charset) ||
		src.IsConst() || src.length != n || len(src.area) != 0 ||
		dst.length != 0 || dst.IsConst() || dst.IsReadOnly() || dst == src || dst.dataAliases(src) {
		return false, nil
	}
	values := MustFixedColNoTypeCheck[types.Varlena](src)
	limit := min(maxBytes, types.VarlenaInlineSize)
	for i := range values {
		size := int(values[i][0])
		// VARCHAR equality casts can drop trailing spaces. Leave the entire
		// batch to the scalar path if copying might retain any of them.
		if size > limit || dst.typ.Oid == types.T_varchar && size > 0 && values[i][size] == ' ' {
			return false, nil
		}
	}
	if err := extendWithBitmaps(dst, n, fr.mp, src.nsp.Any()); err != nil {
		return true, err
	}
	out := toSliceOfLengthNoTypeCheck[types.Varlena](dst, n)
	copy(out, values)
	src.nsp.Foreach(func(row uint64) bool {
		if row >= uint64(n) {
			return false
		}
		out[row] = types.Varlena{}
		dst.nsp.Add(row)
		return true
	})
	dst.setLengthAfterExtend(n)
	return true, nil
}

// AppendMultiBytes appends cnt logical rows backed by one materialized varlena
// payload. Non-inline descriptors intentionally share the same area range.
func (fr *FunctionResult[T]) AppendMultiBytes(val []byte, isnull bool, cnt int) error {
	if !isnull {
		if err := fr.validateText(val); err != nil {
			return err
		}
	}
	if !fr.vec.IsConst() {
		return AppendMultiBytes(fr.vec, val, isnull, cnt, fr.mp)
	}
	if isnull {
		return SetConstNull(fr.vec, cnt, fr.mp)
	}
	return SetConstBytes(fr.vec, val, cnt, fr.mp)
}

func (fr *FunctionResult[T]) AppendByteJson(bj bytejson.ByteJson, isnull bool) error {
	if !fr.vec.IsConst() {
		return AppendByteJson(fr.vec, bj, isnull, fr.mp)
	} else if !isnull {
		return SetConstByteJson(fr.vec, bj, fr.vec.Length(), fr.mp)
	}
	return nil
}

func (fr *FunctionResult[T]) AppendByteJsonEncoded(enc bytejson.ByteJsonDataEncoder) error {
	if !fr.vec.IsConst() {
		return AppendByteJsonEncoded(fr.vec, enc, fr.mp)
	}
	return SetConstByteJsonEncoded(fr.vec, enc, fr.vec.Length(), fr.mp)
}

// MustNextValues returns the values of the next n rows of a fixed-width result.
// The caller sets them and appends rows with MustAppendNextValues.
func (fr *FunctionResult[T]) MustNextValues(n int) []T {
	return fr.cols[fr.length : fr.length+uint64(n)]
}

// MustAppendNextValues appends n rows whose values are already set.
func (fr *FunctionResult[T]) MustAppendNextValues(n int) {
	fr.length += uint64(n)
}

func (fr *FunctionResult[T]) AppendMustValue(val T) {
	fr.cols[fr.length] = val
	fr.length++
}

func (fr *FunctionResult[T]) AppendMustNull() {
	fr.vec.nsp.Add(fr.length)
	fr.length++
}

func (fr *FunctionResult[T]) AppendMustBytesValue(val []byte) error {
	if err := fr.validateText(val); err != nil {
		return err
	}
	return AppendBytes(fr.vec, val, false, fr.mp)
}

func (fr *FunctionResult[T]) AppendMustNullForBytesResult() error {
	var v T
	return appendOneFixed(fr.vec, v, true, fr.mp)
}

func (fr *FunctionResult[T]) AddNullRange(start, end uint64) {
	fr.vec.nsp.AddRange(start, end)
}

func (fr *FunctionResult[T]) AddNullAt(idx uint64) {
	fr.vec.nsp.Add(idx)
}

func (fr *FunctionResult[T]) AddNulls(ns *nulls.Nulls) {
	fr.vec.nsp.Or(ns)
}

func (fr *FunctionResult[T]) GetNullAt(idx uint64) bool {
	return fr.vec.nsp.Contains(idx)
}

func (fr *FunctionResult[T]) GetType() types.Type {
	return *fr.vec.GetType()
}

func (fr *FunctionResult[T]) TempSetType(t types.Type) {
	fr.vec.SetType(t)
}

func (fr *FunctionResult[T]) DupFromParameter(fp FunctionParameterWrapper[T], length int) (err error) {
	for i := uint64(0); i < uint64(length); i++ {
		v, null := fp.GetValue(i)
		if err = fr.Append(v, null); err != nil {
			return err
		}
	}
	return err
}

func (fr *FunctionResult[T]) SetResultVector(v *Vector) {
	fr.vec = v
}

func (fr *FunctionResult[T]) GetResultVector() *Vector {
	return fr.vec
}

func (fr *FunctionResult[T]) ResultLength() int {
	if fr == nil || fr.vec == nil {
		return 0
	}
	if fr.isVarlena {
		return fr.vec.Length()
	}
	return int(fr.length)
}

func (fr *FunctionResult[T]) ConvertToStrParameter() FunctionParameterWrapper[types.Varlena] {
	return GenerateFunctionStrParameter(fr.vec)
}

func (fr *FunctionResult[T]) Free() {
	if fr.vec != nil {
		fr.vec.Free(fr.mp)
		fr.vec = nil
	}
	fr.convenientParam = nil
}

func NewFunctionResultWrapper(typ types.Type, mp *mpool.MPool) FunctionResultWrapper {
	if typ.IsVarlen() {
		return newResultFunc[types.Varlena](typ, mp)
	}

	ops := &vectorTypeOps[typ.Oid]
	if !ops.supported {
		panic(fmt.Sprintf("unexpected type %s for function result", typ))
	}
	return ops.newResult(typ, mp)
}

var _ FunctionParameterWrapper[int64] = &FunctionParameterDict[int64]{}
var _ FunctionParameterWrapper[types.Varlena] = &FunctionParameterDict[types.Varlena]{}

// FunctionParameterDict wraps a DICT vector: values are read through its
// dictionary, and only UnSafeGetAllValue flattens the vector.
type FunctionParameterDict[T types.FixedSizeT] struct {
	typ          types.Type
	sourceVector *Vector
	codes        []uint8
	entries      []T
	area         []byte
	hasNull      bool
	// flat holds the values once UnSafeGetAllValue has flattened the
	// vector: an owned vector's codes are gone then.
	flat    []T
	flatNsp *nulls.Nulls
}

// dictParameterUsable reports whether a T parameter of type t reads a DICT
// vector as is; the Decimal128 conversions read the column as a slice.
func dictParameterUsable[T types.FixedSizeT](t *types.Type) bool {
	var anyT T
	if _, ok := any(anyT).(types.Decimal128); ok {
		// typeswitch:partial mirrors the Decimal128 conversions in GenerateFunctionFixedTypeParameter, which read only decimal64, float64 and float32
		return t.Oid != types.T_decimal64 && t.Oid != types.T_float64 && t.Oid != types.T_float32
	}
	return true
}

func (p *FunctionParameterDict[T]) reset(v *Vector) {
	p.typ = *v.GetType()
	p.sourceVector = v
	p.codes = v.data[:v.length]
	p.area = v.area
	p.hasNull = !v.nsp.IsEmpty()
	p.flat, p.flatNsp = nil, nil
	if ndv := dictNdv(v.area); ndv > 0 {
		p.entries = viewAs[T](v.area[dictHeaderSize:], ndv)
	} else {
		p.entries = nil
	}
}

func newFunctionParameterDict[T types.FixedSizeT](v *Vector) *FunctionParameterDict[T] {
	p := &FunctionParameterDict[T]{}
	p.reset(v)
	return p
}

func (p *FunctionParameterDict[T]) GetType() types.Type {
	return p.typ
}

func (p *FunctionParameterDict[T]) GetSourceVector() *Vector {
	return p.sourceVector
}

func (p *FunctionParameterDict[T]) GetValue(idx uint64) (value T, isNull bool) {
	if p.flat != nil {
		if p.flatNsp.Contains(idx) {
			return value, true
		}
		return p.flat[idx], false
	}
	c := p.codes[idx]
	if c == DictNullCode {
		return value, true
	}
	return p.entries[c], false
}

func (p *FunctionParameterDict[T]) GetStrValue(idx uint64) ([]byte, bool) {
	if p.flat != nil {
		if p.flatNsp.Contains(idx) {
			return nil, true
		}
		return asVarlena(&p.flat[idx]).GetByteSlice(p.area), false
	}
	c := p.codes[idx]
	if c == DictNullCode {
		return nil, true
	}
	return asVarlena(&p.entries[c]).GetByteSlice(p.area), false
}

// UnSafeGetAllValue flattens the source vector: the values must be a slice.
func (p *FunctionParameterDict[T]) UnSafeGetAllValue() []T {
	if p.flat == nil {
		v := p.sourceVector
		p.flat = MustFixedColNoTypeCheck[T](v)
		p.flatNsp = &v.nsp
		p.area = v.area
		p.codes, p.entries = nil, nil
	}
	return p.flat
}

func (p *FunctionParameterDict[T]) WithAnyNullValue() bool {
	return p.hasNull
}
