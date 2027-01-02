// Copyright 2021 - 2022 Matrix Origin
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

package function

import (
	"bytes"
	"cmp"
	"math"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"golang.org/x/exp/constraints"
	"golang.org/x/sys/cpu"
)

func otherCompareOperatorSupports(typ1, typ2 types.Type) bool {
	if isDatetimeTimestampComparison(typ1, typ2) {
		return true
	}
	if typ1.Oid != typ2.Oid {
		return false
	}
	switch typ1.Oid {
	case types.T_bool:
	case types.T_bit:
	case types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64:
	case types.T_int8, types.T_int16, types.T_int32, types.T_int64:
	case types.T_float32, types.T_float64:
	case types.T_decimal64, types.T_decimal128, types.T_decimal256:
	case types.T_char, types.T_varchar:
	case types.T_date, types.T_datetime:
	case types.T_timestamp, types.T_time:
	case types.T_blob, types.T_text, types.T_datalink:
	case types.T_binary, types.T_varbinary:
	case types.T_json:
	case types.T_uuid:
	case types.T_Rowid:
	case types.T_array_float32, types.T_array_float64:
	case types.T_array_bf16, types.T_array_float16, types.T_array_int8, types.T_array_uint8:
	case types.T_year:
	default:
		return false
	}
	return true
}

// jsonOrderingWithStringNotSupported returns true when one operand is JSON and the other
// is a MySQL string type, indicating that ordering comparisons (>, <, >=, <=) are not
// supported for this combination. Only equality/inequality (= and !=) are allowed.
func jsonOrderingWithStringNotSupported(inputs []types.Type) bool {
	if len(inputs) != 2 {
		return false
	}
	return (inputs[0].Oid == types.T_json) != (inputs[1].Oid == types.T_json) &&
		(inputs[0].Oid.IsMySQLString() || inputs[1].Oid.IsMySQLString())
}

func equalAndNotEqualOperatorSupports(typ1, typ2 types.Type) bool {
	return otherCompareOperatorSupports(typ1, typ2) || (typ1.Oid == types.T_enum && typ2.Oid == types.T_enum)
}

func compareDatetimeAndTimestamp(
	parameters []*vector.Vector,
	result vector.FunctionResultWrapper,
	proc *process.Process,
	length int,
	cmp func(types.Timestamp, types.Timestamp) bool,
	selectList *FunctionSelectList,
) error {
	scale := parameters[0].GetType().Scale
	if parameters[0].GetType().Oid == types.T_datetime {
		scale = parameters[1].GetType().Scale
	}
	return compareDatetimeTimestampAtScale(parameters, result, proc, length, cmp, selectList, scale)
}

func compareDatetimeTimestampAtScale(
	parameters []*vector.Vector,
	result vector.FunctionResultWrapper,
	proc *process.Process,
	length int,
	cmp func(types.Timestamp, types.Timestamp) bool,
	selectList *FunctionSelectList,
	scale int32,
) error {
	zone := proc.GetSessionInfo().TimeZone
	if parameters[0].GetType().Oid == types.T_datetime {
		return opBinaryFixedFixedToFixed[types.Datetime, types.Timestamp, bool](
			parameters, result, proc, length,
			func(left types.Datetime, right types.Timestamp) bool {
				return cmp(left.ToTimestamp(zone).TruncateToScale(scale), right)
			}, selectList)
	}
	return opBinaryFixedFixedToFixed[types.Timestamp, types.Datetime, bool](
		parameters, result, proc, length,
		func(left types.Timestamp, right types.Datetime) bool {
			return cmp(left, right.ToTimestamp(zone).TruncateToScale(scale))
		}, selectList)
}

func fullPrecisionTemporalComparison(
	sameType executeLogicOfOverload, cmp func(types.Timestamp, types.Timestamp) bool,
) executeLogicOfOverload {
	return func(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process,
		length int, selectList *FunctionSelectList) error {
		if isDatetimeTimestampComparison(*parameters[0].GetType(), *parameters[1].GetType()) {
			return compareDatetimeTimestampAtScale(parameters, result, proc, length, cmp, selectList, 6)
		}
		return sameType(parameters, result, proc, length, selectList)
	}
}

func opBinaryFixedFixedToFixedNullSafe[L, R types.FixedSizeTExceptStrType](
	parameters []*vector.Vector,
	result vector.FunctionResultWrapper,
	_ *process.Process,
	length int,
	cmpFn func(v1 L, v2 R) bool,
	selectList *FunctionSelectList,
) error {
	result.UseOptFunctionParamFrame(2)
	rs := vector.MustFunctionResult[bool](result)
	p1 := vector.OptGetParamFromWrapper[L](rs, 0, parameters[0])
	p2 := vector.OptGetParamFromWrapper[R](rs, 1, parameters[1])
	rsVec := rs.GetResultVector()
	rss := vector.MustFixedColNoTypeCheck[bool](rsVec)

	// Result of <=> is never NULL
	rsVec.GetNulls().Reset()

	for i := uint64(0); i < uint64(length); i++ {
		v1, null1 := p1.GetValue(i)
		v2, null2 := p2.GetValue(i)

		if null1 && null2 {
			rss[i] = true
		} else if null1 || null2 {
			rss[i] = false
		} else {
			rss[i] = cmpFn(v1, v2)
		}
	}
	return nil
}

func opBinaryBytesBytesToFixedNullSafe(
	parameters []*vector.Vector,
	result vector.FunctionResultWrapper,
	_ *process.Process,
	length int,
	cmpFn func(v1, v2 []byte) bool,
	selectList *FunctionSelectList,
) error {
	p1 := vector.GenerateFunctionStrParameter(parameters[0])
	p2 := vector.GenerateFunctionStrParameter(parameters[1])
	rs := vector.MustFunctionResult[bool](result)
	rsVec := rs.GetResultVector()
	rss := vector.MustFixedColNoTypeCheck[bool](rsVec)

	// Result of <=> is never NULL
	rsVec.GetNulls().Reset()

	for i := uint64(0); i < uint64(length); i++ {
		v1, null1 := p1.GetStrValue(i)
		v2, null2 := p2.GetStrValue(i)

		if null1 && null2 {
			rss[i] = true
		} else if null1 || null2 {
			rss[i] = false
		} else {
			rss[i] = cmpFn(v1, v2)
		}
	}
	return nil
}

// Unlike JSON numbers, strings only compare equal within their own type.
func equalJSONString(doc bytejson.ByteJson, value []byte) bool {
	return doc.Type == bytejson.TpCodeString && bytes.Equal(doc.GetString(), value)
}

func equalJSONBytes(a, b []byte) bool {
	left, right := types.DecodeJson(a), types.DecodeJson(b)
	if right.Type == bytejson.TpCodeString {
		return equalJSONString(left, right.GetString())
	}
	return left.Type != bytejson.TpCodeString && bytejson.CompareByteJson(left, right) == 0
}

func compareJsonBytes(left, right []byte) int {
	return bytejson.CompareByteJson(types.DecodeJson(left), types.DecodeJson(right))
}

func float32ComparisonNormalizers(leftScale, rightScale int32) (
	left types.Float32ScaleNormalizer,
	right types.Float32ScaleNormalizer,
	normalize bool,
) {
	left = types.NewFloat32ScaleNormalizer(leftScale)
	if rightScale == leftScale {
		right = left
	} else {
		right = types.NewFloat32ScaleNormalizer(rightScale)
	}
	return left, right, leftScale > 0 || rightScale > 0
}

func fullPrecisionTemporalNullSafeEqual(parameters []*vector.Vector, result vector.FunctionResultWrapper,
	proc *process.Process, length int, selectList *FunctionSelectList) error {
	left, right := parameters[0].GetType(), parameters[1].GetType()
	if !isDatetimeTimestampComparison(*left, *right) {
		return nullSafeEqualFn(parameters, result, proc, length, selectList)
	}
	zone := proc.GetSessionInfo().TimeZone
	if left.Oid == types.T_datetime {
		return opBinaryFixedFixedToFixedNullSafe(parameters, result, proc, length, func(a types.Datetime, b types.Timestamp) bool {
			return a.ToTimestamp(zone) == b
		}, selectList)
	}
	return opBinaryFixedFixedToFixedNullSafe(parameters, result, proc, length, func(a types.Timestamp, b types.Datetime) bool {
		return a == b.ToTimestamp(zone)
	}, selectList)
}

type comparisonOp uint8

const (
	cmpEQ comparisonOp = iota
	cmpNE
	cmpLT
	cmpLE
	cmpGT
	cmpGE
	cmpNullSafeEQ
)

func equalFn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return cmpEQ.eval(parameters, result, proc, length, selectList)
}

func notEqualFn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return cmpNE.eval(parameters, result, proc, length, selectList)
}

func lessThanFn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return cmpLT.eval(parameters, result, proc, length, selectList)
}

func lessEqualFn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return cmpLE.eval(parameters, result, proc, length, selectList)
}

func greatThanFn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return cmpGT.eval(parameters, result, proc, length, selectList)
}

func greatEqualFn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return cmpGE.eval(parameters, result, proc, length, selectList)
}

func nullSafeEqualFn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return cmpNullSafeEQ.eval(parameters, result, proc, length, selectList)
}

func denseComparison(p []*vector.Vector, sel *FunctionSelectList) bool {
	return sel == nil && p[0].GetType().Oid == p[1].GetType().Oid &&
		!p[0].IsConst() && !p[1].IsConst() && !p[0].HasNull() && !p[1].HasNull()
}

// Use the native operators for ordered scalars. In particular an unordered
// float must not compare equal merely because neither operand is less.
func compareOrderedVectors[T constraints.Ordered](op comparisonOp, p []*vector.Vector, r vector.FunctionResultWrapper, proc *process.Process, n int, sel *FunctionSelectList) error {
	// For dense columns the operation is invariant across the whole batch.
	if denseComparison(p, sel) {
		a := vector.MustFixedColWithTypeCheck[T](p[0])[:n]
		b := vector.MustFixedColWithTypeCheck[T](p[1])[:n]
		out := vector.MustFixedColNoTypeCheck[bool](r.GetResultVector())[:n]
		switch op {
		case cmpEQ, cmpNullSafeEQ:
			for i := range out {
				out[i] = a[i] == b[i]
			}
		case cmpNE:
			for i := range out {
				out[i] = a[i] != b[i]
			}
		case cmpLT:
			for i := range out {
				out[i] = a[i] < b[i]
			}
		case cmpLE:
			for i := range out {
				out[i] = a[i] <= b[i]
			}
		case cmpGT:
			for i := range out {
				out[i] = a[i] > b[i]
			}
		case cmpGE:
			for i := range out {
				out[i] = a[i] >= b[i]
			}
		}
		return nil
	}
	var fn func(T, T) bool
	switch op {
	case cmpEQ, cmpNullSafeEQ:
		fn = func(a, b T) bool { return a == b }
	case cmpNE:
		fn = func(a, b T) bool { return a != b }
	case cmpLT:
		fn = func(a, b T) bool { return a < b }
	case cmpLE:
		fn = func(a, b T) bool { return a <= b }
	case cmpGT:
		fn = func(a, b T) bool { return a > b }
	case cmpGE:
		fn = func(a, b T) bool { return a >= b }
	default:
		panic("unreachable comparison")
	}
	return compareFixed(op, p, r, proc, n, sel, fn)
}

func (op comparisonOp) compareBool(p []*vector.Vector, r *vector.FunctionResult[bool], proc *process.Process, n int, sel *FunctionSelectList) error {
	if denseComparison(p, sel) {
		left := vector.MustFixedColWithTypeCheck[bool](p[0])[:n]
		right := vector.MustFixedColWithTypeCheck[bool](p[1])[:n]
		out := vector.MustFixedColNoTypeCheck[bool](r.GetResultVector())[:n]
		switch op {
		case cmpEQ, cmpNullSafeEQ:
			for i := range out {
				out[i] = left[i] == right[i]
			}
		case cmpNE:
			for i := range out {
				out[i] = left[i] != right[i]
			}
		case cmpGT:
			for i := range out {
				out[i] = left[i] && !right[i]
			}
		case cmpGE:
			for i := range out {
				out[i] = left[i] || !right[i]
			}
		case cmpLT:
			for i := range out {
				out[i] = !left[i] && right[i]
			}
		case cmpLE:
			for i := range out {
				out[i] = !left[i] || right[i]
			}
		}
		return nil
	}
	var fn func(bool, bool) bool
	switch op {
	case cmpEQ, cmpNullSafeEQ:
		fn = func(a, b bool) bool { return a == b }
	case cmpNE:
		fn = func(a, b bool) bool { return a != b }
	case cmpLT:
		fn = func(a, b bool) bool { return !a && b }
	case cmpLE:
		fn = func(a, b bool) bool { return !a || b }
	case cmpGT:
		fn = func(a, b bool) bool { return a && !b }
	case cmpGE:
		fn = func(a, b bool) bool { return a || !b }
	}
	return compareFixed(op, p, r, proc, n, sel, fn)
}

func (op comparisonOp) matches(c int) bool {
	switch op {
	case cmpEQ, cmpNullSafeEQ:
		return c == 0
	case cmpNE:
		return c != 0
	case cmpLT:
		return c < 0
	case cmpLE:
		return c <= 0
	case cmpGT:
		return c > 0
	case cmpGE:
		return c >= 0
	}
	panic("unreachable comparison")
}

func compareFixed[T types.FixedSizeTExceptStrType](op comparisonOp, p []*vector.Vector, r vector.FunctionResultWrapper, proc *process.Process, n int, sel *FunctionSelectList, fn func(T, T) bool) error {
	if op == cmpNullSafeEQ {
		return opBinaryFixedFixedToFixedNullSafe(p, r, proc, n, fn, sel)
	}
	return opBinaryFixedFixedToFixed(p, r, proc, n, fn, sel)
}

func (op comparisonOp) compareBytes(p []*vector.Vector, r vector.FunctionResultWrapper, proc *process.Process, n int, sel *FunctionSelectList, fn func([]byte, []byte) bool) error {
	if op == cmpNullSafeEQ {
		return opBinaryBytesBytesToFixedNullSafe(p, r, proc, n, fn, sel)
	}
	return opBinaryBytesBytesToFixed(p, r, proc, n, fn, sel)
}

// Inline Varlena starts with one length byte. The sign bits of a little-endian
// float payload therefore land in bytes 8 and 16 for float64, and also
// 4, 12 and 20 for float32. After folding the three words, only those bits
// can differ for two encodings of the same finite vector.
func equalInlineFloats(p []*vector.Vector, r *vector.FunctionResult[bool], n int) {
	if n == 0 || p[0].IsConstNull() || p[1].IsConstNull() {
		r.SetNullResult(uint64(n))
		return
	}
	signs := int64(1 << 7)
	if p[0].GetType().Oid == types.T_array_float32 {
		signs |= 1 << 39
	}
	if p[0].IsConst() && p[1].IsConst() {
		diff := inlineFloatDiff(&vector.MustVarlenaToInt64Slice(p[0])[0], &vector.MustVarlenaToInt64Slice(p[1])[0])
		eq := diff == 0 || (diff&^signs == 0 && equalFloatValues(p[0], p[1], 0, 0))
		for range n {
			r.AppendMustValue(eq)
		}
		return
	}
	x, y := p[0], p[1]
	if x.IsConst() {
		x, y = y, x
	}
	left := vector.MustVarlenaToInt64Slice(x)[:n]
	right := vector.MustVarlenaToInt64Slice(y)
	out := vector.MustFixedColNoTypeCheck[bool](r.GetResultVector())[:n]
	resultNulls := r.GetResultVector().GetNulls()
	if y.IsConst() {
		nulls.Or(x.GetNulls(), resultNulls, resultNulls)
		b := right[0]
		for i := range out {
			diff := inlineFloatDiff(&left[i], &b)
			out[i] = diff == 0
			if diff != 0 && diff&^signs == 0 && !resultNulls.Contains(uint64(i)) {
				out[i] = equalFloatValues(x, y, i, 0)
			}
		}
		return
	}
	nulls.Or(x.GetNulls(), y.GetNulls(), resultNulls)
	right = right[:n]
	for i := range out {
		// A difference in the first word outside the sign bits is decisive.
		first := left[i][0] ^ right[i][0]
		if first&^signs != 0 {
			out[i] = false
			continue
		}
		diff := first | (left[i][1] ^ right[i][1]) | (left[i][2] ^ right[i][2])
		out[i] = diff == 0
		if diff != 0 && diff&^signs == 0 && !resultNulls.Contains(uint64(i)) {
			out[i] = equalFloatValues(x, y, i, i)
		}
	}
}

func inlineFloatDiff(a, b *[3]int64) int64 {
	return (a[0] ^ b[0]) | (a[1] ^ b[1]) | (a[2] ^ b[2])
}

// A changed sign can also mean x versus -x. Check the actual values before
// accepting the row.
func equalFloatValues(x, y *vector.Vector, i, j int) bool {
	if x.GetType().Oid == types.T_array_float32 {
		return slices.Equal(vector.GetArrayAt[float32](x, i), vector.GetArrayAt[float32](y, j))
	}
	return slices.Equal(vector.GetArrayAt[float64](x, i), vector.GetArrayAt[float64](y, j))
}

func compareFloatArray[T float32 | float64](op comparisonOp, p []*vector.Vector, r *vector.FunctionResult[bool], proc *process.Process, n int, sel *FunctionSelectList) error {
	if op == cmpEQ && sel == nil && !cpu.IsBigEndian &&
		p[0].GetArea() == nil && p[1].GetArea() == nil {
		equalInlineFloats(p, r, n)
		return nil
	}
	if op == cmpEQ || op == cmpNullSafeEQ {
		return op.compareBytes(p, r, proc, n, sel, func(a, b []byte) bool {
			return types.ArrayCompare(types.BytesToArray[T](a), types.BytesToArray[T](b)) == 0
		})
	}
	return op.compareBytes(p, r, proc, n, sel, func(a, b []byte) bool {
		return op.matches(types.ArrayCompare(types.BytesToArray[T](a), types.BytesToArray[T](b)))
	})
}

func compareArray[T types.ArrayElement](op comparisonOp, p []*vector.Vector, r vector.FunctionResultWrapper, proc *process.Process, n int, sel *FunctionSelectList) error {
	return op.compareBytes(p, r, proc, n, sel, func(a, b []byte) bool {
		return op.matches(types.ArrayElementCompare(types.BytesToArray[T](a), types.BytesToArray[T](b)))
	})
}

func compareStringOrder(op comparisonOp, p []*vector.Vector, r vector.FunctionResultWrapper, proc *process.Process, n int, sel *FunctionSelectList) error {
	var fn func(a, b []byte) bool
	switch op {
	case cmpLT:
		fn = func(a, b []byte) bool { return bytes.Compare(a, b) < 0 }
	case cmpLE:
		fn = func(a, b []byte) bool { return bytes.Compare(a, b) <= 0 }
	case cmpGT:
		fn = func(a, b []byte) bool { return bytes.Compare(a, b) > 0 }
	case cmpGE:
		fn = func(a, b []byte) bool { return bytes.Compare(a, b) >= 0 }
	}
	return opBinaryBytesBytesToFixed(p, r, proc, n, fn, sel)
}

func (op comparisonOp) eval(p []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, n int, sel *FunctionSelectList) error {
	left, right := p[0].GetType(), p[1].GetType()
	r := vector.MustFunctionResult[bool](result)
	if op != cmpNullSafeEQ && isDatetimeTimestampComparison(*left, *right) {
		return compareDatetimeAndTimestamp(p, r, proc, n, func(a, b types.Timestamp) bool { return op.matches(cmp.Compare(a, b)) }, sel)
	}
	switch left.Oid {
	case types.T_bool:
		return op.compareBool(p, r, proc, n, sel)
	case types.T_bit, types.T_uint64:
		return compareOrderedVectors[uint64](op, p, r, proc, n, sel)
	case types.T_int8:
		return compareOrderedVectors[int8](op, p, r, proc, n, sel)
	case types.T_int16:
		return compareOrderedVectors[int16](op, p, r, proc, n, sel)
	case types.T_int32:
		return compareOrderedVectors[int32](op, p, r, proc, n, sel)
	case types.T_int64:
		return compareOrderedVectors[int64](op, p, r, proc, n, sel)
	case types.T_uint8:
		return compareOrderedVectors[uint8](op, p, r, proc, n, sel)
	case types.T_uint16:
		return compareOrderedVectors[uint16](op, p, r, proc, n, sel)
	case types.T_uint32:
		return compareOrderedVectors[uint32](op, p, r, proc, n, sel)
	case types.T_float64:
		return compareOrderedVectors[float64](op, p, r, proc, n, sel)
	case types.T_date:
		return compareOrderedVectors[types.Date](op, p, r, proc, n, sel)
	case types.T_datetime:
		return compareOrderedVectors[types.Datetime](op, p, r, proc, n, sel)
	case types.T_time:
		return compareOrderedVectors[types.Time](op, p, r, proc, n, sel)
	case types.T_timestamp:
		return compareOrderedVectors[types.Timestamp](op, p, r, proc, n, sel)
	case types.T_enum:
		return compareOrderedVectors[types.Enum](op, p, r, proc, n, sel)
	case types.T_year:
		return compareOrderedVectors[types.MoYear](op, p, r, proc, n, sel)
	case types.T_float32:
		leftNorm, rightNorm, normalize := float32ComparisonNormalizers(left.Scale, right.Scale)
		if !normalize {
			return compareOrderedVectors[float32](op, p, r, proc, n, sel)
		}
		var fn func(a, b float32) bool
		switch op {
		case cmpEQ, cmpNullSafeEQ:
			fn = func(a, b float32) bool { return leftNorm.Normalize(a) == rightNorm.Normalize(b) }
		case cmpNE:
			fn = func(a, b float32) bool { return leftNorm.Normalize(a) != rightNorm.Normalize(b) }
		case cmpLT:
			fn = func(a, b float32) bool { return leftNorm.Normalize(a) < rightNorm.Normalize(b) }
		case cmpLE:
			fn = func(a, b float32) bool { return leftNorm.Normalize(a) <= rightNorm.Normalize(b) }
		case cmpGT:
			fn = func(a, b float32) bool { return leftNorm.Normalize(a) > rightNorm.Normalize(b) }
		case cmpGE:
			fn = func(a, b float32) bool { return leftNorm.Normalize(a) >= rightNorm.Normalize(b) }
		}
		return compareFixed(op, p, r, proc, n, sel, fn)
	case types.T_uuid:
		return compareFixed(op, p, r, proc, n, sel, func(a, b types.Uuid) bool {
			return op.matches(types.CompareUuid(a, b))
		})
	case types.T_Rowid:
		return compareFixed(op, p, r, proc, n, sel, func(a, b types.Rowid) bool {
			return op.matches(a.Compare(&b))
		})
	case types.T_json:
		switch op {
		case cmpEQ, cmpNullSafeEQ:
			return op.compareBytes(p, r, proc, n, sel, equalJSONBytes)
		case cmpNE:
			return op.compareBytes(p, r, proc, n, sel, func(a, b []byte) bool { return !equalJSONBytes(a, b) })
		default:
			return op.compareBytes(p, r, proc, n, sel, func(a, b []byte) bool { return op.matches(compareJsonBytes(a, b)) })
		}
	case types.T_geometry, types.T_geometry32:
		if op == cmpNullSafeEQ {
			return opBinaryBytesBytesToFixedNullSafe(p, r, proc, n, bytes.Equal, sel)
		}
	case types.T_char, types.T_varchar, types.T_blob, types.T_text, types.T_datalink, types.T_binary, types.T_varbinary:
		switch op {
		case cmpNullSafeEQ:
			return opBinaryBytesBytesToFixedNullSafe(p, r, proc, n, bytes.Equal, sel)
		case cmpEQ:
			if n > 0 && p[0].GetArea() == nil && p[1].GetArea() == nil && sel == nil {
				return compareVarlenaEqual(p, r, proc, n, sel)
			}
			return opBinaryStrStrToFixed(p, r, proc, n, func(a, b string) bool { return a == b }, sel)
		case cmpNE:
			return opBinaryStrStrToFixed(p, r, proc, n, func(a, b string) bool { return a != b }, sel)
		default:
			return compareStringOrder(op, p, r, proc, n, sel)
		}
	case types.T_array_float32:
		return compareFloatArray[float32](op, p, r, proc, n, sel)
	case types.T_array_float64:
		return compareFloatArray[float64](op, p, r, proc, n, sel)
	case types.T_array_bf16:
		return compareArray[types.BF16](op, p, r, proc, n, sel)
	case types.T_array_float16:
		return compareArray[types.Float16](op, p, r, proc, n, sel)
	case types.T_array_int8:
		return compareArray[int8](op, p, r, proc, n, sel)
	case types.T_array_uint8:
		return compareArray[uint8](op, p, r, proc, n, sel)
	case types.T_decimal64:
		if op == cmpEQ && left.Scale == right.Scale && denseComparison(p, sel) {
			return equalDecimalColumns[types.Decimal64](p, r, n)
		}
		if op == cmpNullSafeEQ {
			return opBinaryFixedFixedToFixedNullSafe(p, r, proc, n, func(a, b types.Decimal64) bool { return a == b }, sel)
		}
		var fn func(a, b types.Decimal64) bool
		switch op {
		case cmpEQ:
			fn = func(a, b types.Decimal64) bool { return a == b }
		case cmpNE:
			fn = func(a, b types.Decimal64) bool { return a != b }
		case cmpLT:
			fn = func(a, b types.Decimal64) bool { return a.Less(b) }
		case cmpLE:
			fn = func(a, b types.Decimal64) bool { return !b.Less(a) }
		case cmpGT:
			fn = func(a, b types.Decimal64) bool { return b.Less(a) }
		case cmpGE:
			fn = func(a, b types.Decimal64) bool { return !a.Less(b) }
		}
		return valueDec64Compare(p, r, uint64(n), fn, sel)
	case types.T_decimal128:
		if op == cmpEQ && left.Scale == right.Scale && denseComparison(p, sel) {
			return equalDecimalColumns[types.Decimal128](p, r, n)
		}
		if op == cmpNullSafeEQ {
			return opBinaryFixedFixedToFixedNullSafe(p, r, proc, n, func(a, b types.Decimal128) bool { return a == b }, sel)
		}
		var fn func(a, b types.Decimal128) bool
		switch op {
		case cmpEQ:
			fn = func(a, b types.Decimal128) bool { return a == b }
		case cmpNE:
			fn = func(a, b types.Decimal128) bool { return a != b }
		case cmpLT:
			fn = func(a, b types.Decimal128) bool { return a.Less(b) }
		case cmpLE:
			fn = func(a, b types.Decimal128) bool { return !b.Less(a) }
		case cmpGT:
			fn = func(a, b types.Decimal128) bool { return b.Less(a) }
		case cmpGE:
			fn = func(a, b types.Decimal128) bool { return !a.Less(b) }
		}
		return valueDec128Compare(p, r, uint64(n), fn, sel)
	case types.T_decimal256:
		if op == cmpEQ && left.Scale == right.Scale && denseComparison(p, sel) {
			return equalDecimalColumns[types.Decimal256](p, r, n)
		}
		if op == cmpNullSafeEQ {
			return opBinaryFixedFixedToFixedNullSafe(p, r, proc, n, func(a, b types.Decimal256) bool { return a == b }, sel)
		}
		var fn func(a, b types.Decimal256) bool
		switch op {
		case cmpEQ:
			fn = func(a, b types.Decimal256) bool { return a == b }
		case cmpNE:
			fn = func(a, b types.Decimal256) bool { return a != b }
		case cmpLT:
			fn = func(a, b types.Decimal256) bool { return a.Less(b) }
		case cmpLE:
			fn = func(a, b types.Decimal256) bool { return !b.Less(a) }
		case cmpGT:
			fn = func(a, b types.Decimal256) bool { return b.Less(a) }
		case cmpGE:
			fn = func(a, b types.Decimal256) bool { return !a.Less(b) }
		}
		return valueDec256Compare(p, r, uint64(n), fn, sel)
	}
	panic("unreachable comparison type")
}

// With matching physical types and scales, equality needs only the coefficients.
func equalDecimalColumns[T valueDecimalCompareType](p []*vector.Vector, r *vector.FunctionResult[bool], n int) error {
	a := vector.MustFixedColWithTypeCheck[T](p[0])[:n]
	b := vector.MustFixedColWithTypeCheck[T](p[1])[:n]
	out := vector.MustFixedColNoTypeCheck[bool](r.GetResultVector())[:n]
	for i := range out {
		out[i] = a[i] == b[i]
	}
	return nil
}

type valueDecimalCompareType interface {
	types.Decimal64 | types.Decimal128 | types.Decimal256
}

// valueDecimalCompare compares in the operands' scale without assuming that
// multiplying a coefficient by a power of ten still fits its physical type.
func valueDecimalCompare[T valueDecimalCompareType](
	parameters []*vector.Vector, result *vector.FunctionResult[bool], length uint64,
	cmpFn func(a, b T) bool, scaleValue func(v T) (T, bool),
	negative func(T) bool, zero, one T, delta int32, selectList *FunctionSelectList,
) error {
	if delta == 0 {
		return opBinaryFixedFixedToFixed[T, T, bool](parameters, result, nil, int(length), cmpFn, selectList)
	}

	// On overflow the scaled value has greater magnitude than every value of
	// the same physical type. Preserve that ordering using its original sign.
	less, greater := cmpFn(zero, one), cmpFn(one, zero)
	constantSide := -1
	if delta > 0 && parameters[0].IsConst() {
		constantSide = 0
	} else if delta < 0 && parameters[1].IsConst() {
		constantSide = 1
	}
	if constantSide >= 0 && (selectList == nil || !selectList.IgnoreAllRow() && selectList.ShouldEvalAllRow()) {
		result.UseOptFunctionParamFrame(2)
		constantParam := vector.OptGetParamFromWrapper[T](result, constantSide, parameters[constantSide])
		variableSide := 1 - constantSide
		variableParam := vector.OptGetParamFromWrapper[T](result, variableSide, parameters[variableSide])
		constant, isNull := constantParam.GetValue(0)
		variableMayNull := variableParam.WithAnyNullValue()
		if !isNull && (!variableMayNull || !parameters[variableSide].IsConst()) {
			scaled, ok := scaleValue(constant)
			resultVector := result.GetResultVector()
			values := vector.MustFixedColNoTypeCheck[bool](resultVector)
			if variableMayNull {
				nulls.Or(resultVector.GetNulls(), parameters[variableSide].GetNulls(), resultVector.GetNulls())
			}
			if !ok {
				answer := greater
				if constantSide == 0 && negative(constant) || constantSide == 1 && !negative(constant) {
					answer = less
				}
				for i := uint64(0); i < length; i++ {
					values[i] = answer
				}
			} else if parameters[variableSide].IsConst() {
				value, _ := variableParam.GetValue(0)
				answer := cmpFn(value, scaled)
				if constantSide == 0 {
					answer = cmpFn(scaled, value)
				}
				for i := uint64(0); i < length; i++ {
					values[i] = answer
				}
			} else {
				input := variableParam.UnSafeGetAllValue()
				if variableMayNull {
					for i := uint64(0); i < length; i++ {
						if resultVector.GetNulls().Contains(i) {
							continue
						}
						if constantSide == 0 {
							values[i] = cmpFn(scaled, input[i])
						} else {
							values[i] = cmpFn(input[i], scaled)
						}
					}
				} else if constantSide == 0 {
					for i := uint64(0); i < length; i++ {
						values[i] = cmpFn(scaled, input[i])
					}
				} else {
					for i := uint64(0); i < length; i++ {
						values[i] = cmpFn(input[i], scaled)
					}
				}
			}
			return nil
		}
	}
	// When only the unscaled operand is constant, walk the non-null vector
	// directly and keep its per-value overflow checks.
	unscaledConstant := -1
	if delta > 0 && parameters[1].IsConst() && !parameters[0].IsConst() {
		unscaledConstant = 1
	} else if delta < 0 && parameters[0].IsConst() && !parameters[1].IsConst() {
		unscaledConstant = 0
	}
	if unscaledConstant >= 0 && (selectList == nil || !selectList.IgnoreAllRow() && selectList.ShouldEvalAllRow()) {
		result.UseOptFunctionParamFrame(2)
		constantParam := vector.OptGetParamFromWrapper[T](result, unscaledConstant, parameters[unscaledConstant])
		variableSide := 1 - unscaledConstant
		variableParam := vector.OptGetParamFromWrapper[T](result, variableSide, parameters[variableSide])
		constant, isNull := constantParam.GetValue(0)
		if !isNull && !variableParam.WithAnyNullValue() {
			input := variableParam.UnSafeGetAllValue()
			values := vector.MustFixedColNoTypeCheck[bool](result.GetResultVector())
			if variableSide == 0 {
				for i := uint64(0); i < length; i++ {
					scaled, ok := scaleValue(input[i])
					if ok {
						values[i] = cmpFn(scaled, constant)
					} else if negative(input[i]) {
						values[i] = less
					} else {
						values[i] = greater
					}
				}
			} else {
				for i := uint64(0); i < length; i++ {
					scaled, ok := scaleValue(input[i])
					if ok {
						values[i] = cmpFn(constant, scaled)
					} else if negative(input[i]) {
						values[i] = greater
					} else {
						values[i] = less
					}
				}
			}
			return nil
		}
	}
	compare := func(a, b T) bool {
		if delta > 0 {
			scaled, ok := scaleValue(a)
			if !ok {
				if negative(a) {
					return less
				}
				return greater
			}
			return cmpFn(scaled, b)
		}
		scaled, ok := scaleValue(b)
		if !ok {
			if negative(b) {
				return greater
			}
			return less
		}
		return cmpFn(a, scaled)
	}
	// Preserve the existing one-time scaling fast path when the operand that
	// needs rescaling is constant.
	if delta > 0 && parameters[0].IsConst() {
		value, isNull := vector.GenerateFunctionFixedTypeParameter[T](parameters[0]).GetValue(0)
		if !isNull {
			scaled, ok := scaleValue(value)
			if !ok {
				answer := greater
				if negative(value) {
					answer = less
				}
				compare = func(_, _ T) bool { return answer }
			} else {
				compare = func(_ T, b T) bool { return cmpFn(scaled, b) }
			}
		}
	} else if delta < 0 && parameters[1].IsConst() {
		value, isNull := vector.GenerateFunctionFixedTypeParameter[T](parameters[1]).GetValue(0)
		if !isNull {
			scaled, ok := scaleValue(value)
			if !ok {
				answer := less
				if negative(value) {
					answer = greater
				}
				compare = func(_, _ T) bool { return answer }
			} else {
				compare = func(a T, _ T) bool { return cmpFn(a, scaled) }
			}
		}
	}
	return opBinaryFixedFixedToFixed[T, T, bool](parameters, result, nil, int(length), compare, selectList)
}

// decimal64ScaleUp proves signed multiplication is representable before
// multiplying. Avoid formatting an error for each out-of-range vector element.
func decimal64ScaleUp(delta int32) func(types.Decimal64) (types.Decimal64, bool) {
	if delta > 18 {
		return func(v types.Decimal64) (types.Decimal64, bool) { return v, v == 0 }
	}
	factor := int64(types.Pow10[delta])
	upper, lower := int64(math.MaxInt64)/factor, int64(math.MinInt64)/factor
	return func(v types.Decimal64) (types.Decimal64, bool) {
		n := int64(v)
		if n > upper || n < lower {
			return v, false
		}
		return types.Decimal64(uint64(n * factor)), true
	}
}

func decimalComparisonScaleDelta(parameters []*vector.Vector) int32 {
	return parameters[1].GetType().Scale - parameters[0].GetType().Scale
}

func decimalScaleMagnitude(delta int32) int32 {
	if delta < 0 {
		return -delta
	}
	return delta
}

func valueDec64Compare(
	parameters []*vector.Vector, result *vector.FunctionResult[bool], length uint64,
	cmpFn func(a, b types.Decimal64) bool, selectList *FunctionSelectList,
) error {
	delta := decimalComparisonScaleDelta(parameters)
	if delta == 0 {
		return opBinaryFixedFixedToFixed[types.Decimal64, types.Decimal64, bool](parameters, result, nil, int(length), cmpFn, selectList)
	}
	return valueDecimalCompare(parameters, result, length, cmpFn, decimal64ScaleUp(decimalScaleMagnitude(delta)),
		types.Decimal64.Sign, types.Decimal64(0), types.Decimal64(1), delta, selectList)
}

func valueDec128Compare(
	parameters []*vector.Vector, result *vector.FunctionResult[bool], length uint64,
	cmpFn func(a, b types.Decimal128) bool, selectList *FunctionSelectList,
) error {
	delta := decimalComparisonScaleDelta(parameters)
	if parameters[0].GetType().Oid != types.T_decimal128 || parameters[1].GetType().Oid != types.T_decimal128 {
		// The vector wrapper also converts float and DECIMAL64 inputs; use its
		// resulting scale rather than the source vector's metadata.
		left := vector.GenerateFunctionFixedTypeParameter[types.Decimal128](parameters[0])
		right := vector.GenerateFunctionFixedTypeParameter[types.Decimal128](parameters[1])
		delta = right.GetType().Scale - left.GetType().Scale
	}
	if delta == 0 {
		return opBinaryFixedFixedToFixed[types.Decimal128, types.Decimal128, bool](parameters, result, nil, int(length), cmpFn, selectList)
	}
	magnitude := decimalScaleMagnitude(delta)
	scale := func(value types.Decimal128) (types.Decimal128, bool) {
		scaled, err := value.Scale(magnitude)
		return scaled, err == nil && scaled.Sign() == value.Sign()
	}
	return valueDecimalCompare(parameters, result, length, cmpFn, scale,
		types.Decimal128.Sign, types.Decimal128{}, types.Decimal128{B0_63: 1}, delta, selectList)
}

func valueDec256Compare(
	parameters []*vector.Vector, result *vector.FunctionResult[bool], length uint64,
	cmpFn func(a, b types.Decimal256) bool, selectList *FunctionSelectList,
) error {
	delta := decimalComparisonScaleDelta(parameters)
	if delta == 0 {
		return opBinaryFixedFixedToFixed[types.Decimal256, types.Decimal256, bool](parameters, result, nil, int(length), cmpFn, selectList)
	}
	magnitude := decimalScaleMagnitude(delta)
	scale := func(value types.Decimal256) (types.Decimal256, bool) {
		scaled, err := value.Scale(magnitude)
		return scaled, err == nil && scaled.Sign() == value.Sign()
	}
	return valueDecimalCompare(parameters, result, length, cmpFn, scale,
		types.Decimal256.Sign, types.Decimal256{}, types.Decimal256{B0_63: 1}, delta, selectList)
}

func operatorOpBitUint64[T1, T2 constraints.Integer](
	parameters []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, length int,
	fn func(uint64, uint64) uint64) error {
	p1 := vector.GenerateFunctionFixedTypeParameter[T1](parameters[0])
	p2 := vector.GenerateFunctionFixedTypeParameter[T2](parameters[1])
	rs := vector.MustFunctionResult[uint64](result)
	for i := uint64(0); i < uint64(length); i++ {
		v1, null1 := p1.GetValue(i)
		v2, null2 := p2.GetValue(i)
		if err := rs.Append(fn(uint64(v1), uint64(v2)), null1 || null2); err != nil {
			return err
		}
	}
	return nil
}

func operatorOpUint64Fn(
	parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int,
	fn func(uint64, uint64) uint64) error {
	return operatorOpBitUint64[uint64, uint64](parameters, result, proc, length, fn)
}

func operatorOpInt64ToUint64Fn(
	parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int,
	fn func(uint64, uint64) uint64) error {
	return operatorOpBitUint64[int64, int64](parameters, result, proc, length, fn)
}

func operatorOpUint64Int64Fn(
	parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int,
	fn func(uint64, uint64) uint64) error {
	return operatorOpBitUint64[uint64, int64](parameters, result, proc, length, fn)
}

func operatorOpInt64Uint64Fn(
	parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int,
	fn func(uint64, uint64) uint64) error {
	return operatorOpBitUint64[int64, uint64](parameters, result, proc, length, fn)
}

func operatorOpStrFn(
	parameters []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, length int,
	fn func([]byte, []byte) ([]byte, error)) error {
	p1 := vector.GenerateFunctionStrParameter(parameters[0])
	p2 := vector.GenerateFunctionStrParameter(parameters[1])
	rs := vector.MustFunctionResult[types.Varlena](result)
	for i := uint64(0); i < uint64(length); i++ {
		v1, null1 := p1.GetStrValue(i)
		v2, null2 := p2.GetStrValue(i)
		if null1 || null2 {
			if err := rs.AppendBytes(nil, true); err != nil {
				return err
			}
		} else {
			rv, err := fn(v1, v2)
			if err != nil {
				return err
			}
			if err = rs.AppendBytes(rv, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func operatorOpBitAndUint64Fn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return operatorOpUint64Fn(parameters, result, proc, length, func(i uint64, i2 uint64) uint64 { return i & i2 })
}

func operatorOpBitAndInt64Fn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return operatorOpInt64ToUint64Fn(parameters, result, proc, length, func(i uint64, i2 uint64) uint64 { return i & i2 })
}

func operatorOpBitAndUint64Int64Fn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return operatorOpUint64Int64Fn(parameters, result, proc, length, func(i uint64, i2 uint64) uint64 { return i & i2 })
}

func operatorOpBitAndInt64Uint64Fn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return operatorOpInt64Uint64Fn(parameters, result, proc, length, func(i uint64, i2 uint64) uint64 { return i & i2 })
}

func operatorOpBitAndStrFn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return operatorOpStrFn(parameters, result, proc, length, func(i []byte, i2 []byte) ([]byte, error) {
		if len(i) != len(i2) {
			return nil, moerr.NewInternalErrorNoCtx("Binary operands of bitwise operators must be of equal length")
		}
		rv := make([]byte, len(i))
		for j := range rv {
			rv[j] = i[j] & i2[j]
		}
		return rv, nil
	})
}

func operatorOpBitXorUint64Fn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return operatorOpUint64Fn(parameters, result, proc, length, func(i uint64, i2 uint64) uint64 { return i ^ i2 })
}

func operatorOpBitXorInt64Fn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return operatorOpInt64ToUint64Fn(parameters, result, proc, length, func(i uint64, i2 uint64) uint64 { return i ^ i2 })
}

func operatorOpBitXorUint64Int64Fn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return operatorOpUint64Int64Fn(parameters, result, proc, length, func(i uint64, i2 uint64) uint64 { return i ^ i2 })
}

func operatorOpBitXorInt64Uint64Fn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return operatorOpInt64Uint64Fn(parameters, result, proc, length, func(i uint64, i2 uint64) uint64 { return i ^ i2 })
}

func operatorOpBitXorStrFn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return operatorOpStrFn(parameters, result, proc, length, func(i []byte, i2 []byte) ([]byte, error) {
		if len(i) != len(i2) {
			return nil, moerr.NewInternalErrorNoCtx("Binary operands of bitwise operators must be of equal length")
		}
		rv := make([]byte, len(i))
		for j := range rv {
			rv[j] = i[j] ^ i2[j]
		}
		return rv, nil
	})
}

func operatorOpBitOrUint64Fn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return operatorOpUint64Fn(parameters, result, proc, length, func(i uint64, i2 uint64) uint64 { return i | i2 })
}

func operatorOpBitOrInt64Fn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return operatorOpInt64ToUint64Fn(parameters, result, proc, length, func(i uint64, i2 uint64) uint64 { return i | i2 })
}

func operatorOpBitOrUint64Int64Fn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return operatorOpUint64Int64Fn(parameters, result, proc, length, func(i uint64, i2 uint64) uint64 { return i | i2 })
}

func operatorOpBitOrInt64Uint64Fn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return operatorOpInt64Uint64Fn(parameters, result, proc, length, func(i uint64, i2 uint64) uint64 { return i | i2 })
}

func operatorOpBitOrStrFn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return operatorOpStrFn(parameters, result, proc, length, func(i []byte, i2 []byte) ([]byte, error) {
		if len(i) != len(i2) {
			return nil, moerr.NewInternalErrorNoCtx("Binary operands of bitwise operators must be of equal length")
		}
		rv := make([]byte, len(i))
		for j := range rv {
			rv[j] = i[j] | i2[j]
		}
		return rv, nil
	})
}

func bitShiftLeft(value, shift uint64) uint64 {
	if shift >= 64 {
		return 0
	}
	return value << shift
}

func bitShiftRight(value, shift uint64) uint64 {
	if shift >= 64 {
		return 0
	}
	return value >> shift
}

func operatorOpBitShiftLeftUint64Fn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return operatorOpUint64Fn(parameters, result, proc, length, bitShiftLeft)
}

func operatorOpBitShiftLeftInt64Fn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return operatorOpInt64ToUint64Fn(parameters, result, proc, length, bitShiftLeft)
}

func operatorOpBitShiftLeftUint64Int64Fn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return operatorOpUint64Int64Fn(parameters, result, proc, length, bitShiftLeft)
}

func operatorOpBitShiftLeftInt64Uint64Fn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return operatorOpInt64Uint64Fn(parameters, result, proc, length, bitShiftLeft)
}

func operatorOpBitShiftRightUint64Fn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return operatorOpUint64Fn(parameters, result, proc, length, bitShiftRight)
}

func operatorOpBitShiftRightInt64Fn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return operatorOpInt64ToUint64Fn(parameters, result, proc, length, bitShiftRight)
}

func operatorOpBitShiftRightUint64Int64Fn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return operatorOpUint64Int64Fn(parameters, result, proc, length, bitShiftRight)
}

func operatorOpBitShiftRightInt64Uint64Fn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return operatorOpInt64Uint64Fn(parameters, result, proc, length, bitShiftRight)
}
