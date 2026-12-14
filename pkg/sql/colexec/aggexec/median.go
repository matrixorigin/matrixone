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

package aggexec

import (
	"math"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// typeswitch:partial MEDIAN and APPROX_PERCENTILE do not admit low-precision floats
var MedianSupportedType = []types.T{
	types.T_bit, types.T_int8, types.T_int16, types.T_int32, types.T_int64,
	types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
	types.T_float32, types.T_float64, types.T_decimal64, types.T_decimal128, types.T_decimal256,
}

// medianDef is MEDIAN of args: a SavedArgs aggregate whose Final selects
// each group's middle values.
func medianDef(args []types.Type) (*AggregateDef, error) {
	if len(args) != 1 {
		return nil, moerr.NewInternalErrorNoCtx("median takes one argument")
	}
	arg, result := args[0], MedianReturnType(args)
	// typeswitch:partial the binder admits only MedianSupportedType arguments, which have no low-precision float
	switch arg.Oid {
	case types.T_bit, types.T_uint64:
		return medianNumericDef[uint64](arg, result), nil
	case types.T_int8:
		return medianNumericDef[int8](arg, result), nil
	case types.T_int16:
		return medianNumericDef[int16](arg, result), nil
	case types.T_int32:
		return medianNumericDef[int32](arg, result), nil
	case types.T_int64:
		return medianNumericDef[int64](arg, result), nil
	case types.T_uint8:
		return medianNumericDef[uint8](arg, result), nil
	case types.T_uint16:
		return medianNumericDef[uint16](arg, result), nil
	case types.T_uint32:
		return medianNumericDef[uint32](arg, result), nil
	case types.T_float32:
		return medianNumericDef[float32](arg, result), nil
	case types.T_float64:
		return medianNumericDef[float64](arg, result), nil
	case types.T_decimal64:
		return medianDecimalDef(arg, result, types.Decimal64.Compare,
			func(v types.Decimal64) (types.Decimal128, error) { return FromD64ToD128(v).Scale(1) },
			func(a, b types.Decimal64) (types.Decimal128, error) {
				return averageMedianDecimal(FromD64ToD128(a), FromD64ToD128(b))
			}), nil
	case types.T_decimal128:
		if result.Oid == types.T_decimal256 {
			return medianDecimalDef(arg, result, types.Decimal128.Compare,
				func(v types.Decimal128) (types.Decimal256, error) {
					return types.Decimal256FromDecimal128(v).Scale(1)
				},
				func(a, b types.Decimal128) (types.Decimal256, error) {
					return averageMedianDecimalWide(
						types.Decimal256FromDecimal128(a), types.Decimal256FromDecimal128(b))
				}), nil
		}
		return medianDecimalDef(arg, result, types.Decimal128.Compare,
			func(v types.Decimal128) (types.Decimal128, error) { return v.Scale(1) },
			averageMedianDecimal), nil
	case types.T_decimal256:
		if arg.Width >= 76 || arg.Scale >= 76 {
			return nil, moerr.NewNotSupportedNoCtx("median cannot widen DECIMAL(76) exactly")
		}
		return medianDecimalDef(arg, result, types.Decimal256.Compare,
			func(v types.Decimal256) (types.Decimal256, error) { return v.Scale(1) },
			averageMedianDecimalWide), nil
	default:
		return nil, moerr.NewInternalErrorNoCtx("unsupported type for median()")
	}
}

func medianNumericDef[T numeric](arg, result types.Type) *AggregateDef {
	var arithmetic percentileArithmeticScratch
	compare := medianNumericComparator[T]()
	return savedFixedDef(&AggregateDef{Name: "median", Args: []types.Type{arg}, Result: result},
		func(segs [][]T, n int, bounds []int) (float64, error) {
			v1, v2 := medianPair(segs, n, compare, bounds)
			if n&1 == 1 {
				return float64(v2), nil
			}
			return medianNumericMidpoint(v1, v2, &arithmetic), nil
		})
}

// medianDecimalDef is MEDIAN of a decimal T: middle returns the middle value
// in the result's type R and scale, and average the mean of two middle values.
func medianDecimalDef[T types.Decimal64 | types.Decimal128 | types.Decimal256, R types.Decimal128 | types.Decimal256](
	arg, result types.Type, compare func(a, b T) int,
	middle func(T) (R, error), average func(a, b T) (R, error),
) *AggregateDef {
	return savedFixedDef(&AggregateDef{Name: "median", Args: []types.Type{arg}, Result: result},
		func(segs [][]T, n int, bounds []int) (R, error) {
			v1, v2 := medianPair(segs, n, compare, bounds)
			if n&1 == 1 {
				return middle(v2)
			}
			return average(v1, v2)
		})
}

// medianPair returns the values of rank (n-1)/2 and n/2 of the n values in
// segs, which it reorders; bounds has room for selectBoundsWidth per
// segment.
func medianPair[T any](segs [][]T, n int, compare func(a, b T) int, bounds []int) (T, T) {
	v2 := selectKthSegments(segs, n>>1, compare, bounds)
	if n&1 == 1 {
		return v2, v2
	}
	return selectKthSegments(segs, n>>1-1, compare, bounds), v2
}

// savedFixedDef completes def, of one fixed-width argument of type T, as a
// SavedArgs aggregate whose result is value of each non-empty group's n
// arguments, NULL for an empty one. value may reorder the values in segs.
func savedFixedDef[T types.FixedSizeTExceptStrType, R any](
	def *AggregateDef, value func(segs [][]T, n int, bounds []int) (R, error),
) *AggregateDef {
	def.State = []StateColumn{{Kind: StateSavedArgs, Init: InitNull}}
	def.Step = SaveArgs
	def.Final = func(s *States, chunk int, out *vector.Vector) error {
		var vals savedValues[T]
		defer vals.free(s)
		return appendFinal(out, s.Rows(chunk), func(row int) (R, bool, error) {
			var zero R
			n := s.SavedRows(chunk, row)
			if n == 0 {
				return zero, false, nil
			}
			if err := vals.read(s, chunk, row); err != nil {
				return zero, false, err
			}
			v, err := value(vals.segs, n, vals.bounds)
			return v, err == nil, err
		})
	}
	return def
}

// savedValues reads the saved arguments of a group, of one fixed-width
// argument of type T, as segments: a dense state's own, to be read and
// reordered in place, or else one copy in buf. Its buffers come from the
// executor's pool.
type savedValues[T types.FixedSizeTExceptStrType] struct {
	segs   [][]T
	buf    []T
	bounds []int
}

func (v *savedValues[T]) read(s *States, chunk, row int) error {
	state := &s.ae.state[chunk]
	v.segs = v.segs[:0]
	if state.dense {
		for _, seg := range state.denseVals.segs {
			if seg.Length() != 0 {
				v.segs = append(v.segs, vector.MustFixedColNoTypeCheck[T](seg))
			}
		}
		return grow(s, &v.bounds, len(v.segs)*selectBoundsWidth)
	}
	n := s.SavedRows(chunk, row)
	if err := grow(s, &v.buf, n); err != nil {
		return err
	}
	buf := v.buf[:0]
	size := s.ae.argTypes[0].TypeSize()
	err := s.EachSaved(chunk, row, func(arg []byte) error {
		if len(arg) != size || len(buf) == n {
			return moerr.NewInternalErrorNoCtx("aggregate has an invalid saved argument")
		}
		buf = append(buf, types.DecodeFixed[T](arg))
		return nil
	})
	if err == nil && len(buf) != n {
		err = moerr.NewInternalErrorNoCtx("aggregate saved argument count mismatch")
	}
	v.segs = append(v.segs, buf)
	return err
}

// flat returns the values as one slice: the one segment, or a copy in buf.
func (v *savedValues[T]) flat(s *States, n int) ([]T, error) {
	if len(v.segs) == 1 {
		return v.segs[0], nil
	}
	if err := grow(s, &v.buf, n); err != nil {
		return nil, err
	}
	buf := v.buf[:0]
	for _, seg := range v.segs {
		buf = append(buf, seg...)
	}
	return buf, nil
}

func (v *savedValues[T]) free(s *States) {
	if v.buf != nil {
		mpool.FreeSlice(s.ae.mp, v.buf)
	}
	if v.bounds != nil {
		mpool.FreeSlice(s.ae.mp, v.bounds)
	}
	*v = savedValues[T]{}
}

// grow makes buf a slice of at least n elements from the executor's pool.
func grow[E any](s *States, buf *[]E, n int) error {
	if cap(*buf) >= n {
		*buf = (*buf)[:n]
		return nil
	}
	grown, err := makeAccountedScratch[E](s.ae.allocation, s.ae.mp, n)
	if err != nil {
		return err
	}
	if *buf != nil {
		mpool.FreeSlice(s.ae.mp, *buf)
	}
	*buf = grown
	return nil
}

// selectBoundsWidth is the number of bounds selectKthSegments keeps per
// segment.
const selectBoundsWidth = 4

// selectKthSegments returns the value of rank k of the values in segs,
// reordering them: the values of a dense state are not copied into one
// slice. bounds has room for selectBoundsWidth per segment.
func selectKthSegments[T any](segs [][]T, k int, compare func(a, b T) int, bounds []int) T {
	if len(segs) == 1 {
		return selectKthFunc(segs[0], k, compare)
	}
	candidates := 0
	for i, seg := range segs {
		bounds[i*selectBoundsWidth] = 0
		bounds[i*selectBoundsWidth+1] = len(seg)
		candidates += len(seg)
	}
	for {
		// The pivot is the middle candidate.
		pivotOffset := candidates >> 1
		var pivot T
		for i, seg := range segs {
			lo, hi := bounds[i*selectBoundsWidth], bounds[i*selectBoundsWidth+1]
			if pivotOffset < hi-lo {
				pivot = seg[lo+pivotOffset]
				break
			}
			pivotOffset -= hi - lo
		}
		less, equal := 0, 0
		for i, seg := range segs {
			b := bounds[i*selectBoundsWidth:]
			lt, gt := partitionSegment(seg, b[0], b[1], pivot, compare)
			b[2], b[3] = lt, gt
			less += lt - b[0]
			equal += gt - lt
		}
		switch {
		case k < less:
			candidates = less
			for i := range segs {
				bounds[i*selectBoundsWidth+1] = bounds[i*selectBoundsWidth+2]
			}
		case k < less+equal:
			return pivot
		default:
			k -= less + equal
			candidates -= less + equal
			for i := range segs {
				bounds[i*selectBoundsWidth] = bounds[i*selectBoundsWidth+3]
			}
		}
	}
}

// partitionSegment orders values[left:right] as those less than pivot, equal
// to it, and greater, and returns where the equal ones start and end.
func partitionSegment[T any](values []T, left, right int, pivot T, compare func(a, b T) int) (int, int) {
	lt, i, gt := left, left, right
	for i < gt {
		switch c := compare(values[i], pivot); {
		case c < 0:
			values[lt], values[i] = values[i], values[lt]
			lt++
			i++
		case c > 0:
			gt--
			values[i], values[gt] = values[gt], values[i]
		default:
			i++
		}
	}
	return lt, gt
}

func MedianReturnType(args []types.Type) types.Type {
	if args[0].IsDecimal() {
		if args[0].Oid == types.T_decimal256 || args[0].Width >= 38 {
			return types.New(types.T_decimal256, max(39, min(args[0].Width+1, 76)), min(args[0].Scale+1, 76))
		}
		return types.New(types.T_decimal128, 38, args[0].Scale+1)
	}
	return types.T_float64.ToType()
}

func medianNumericMidpoint[T numeric](
	v1, v2 T, arithmetic *percentileArithmeticScratch,
) float64 {
	if arithmetic == nil {
		arithmetic = new(percentileArithmeticScratch)
	}
	switch first := any(v1).(type) {
	case int8:
		return interpolateNumericWithScratch(arithmetic, first, any(v2).(int8), arithmetic.medianHalfFraction())
	case int16:
		return interpolateNumericWithScratch(arithmetic, first, any(v2).(int16), arithmetic.medianHalfFraction())
	case int32:
		return interpolateNumericWithScratch(arithmetic, first, any(v2).(int32), arithmetic.medianHalfFraction())
	case int64:
		return interpolateNumericWithScratch(arithmetic, first, any(v2).(int64), arithmetic.medianHalfFraction())
	case uint8:
		return interpolateNumericWithScratch(arithmetic, first, any(v2).(uint8), arithmetic.medianHalfFraction())
	case uint16:
		return interpolateNumericWithScratch(arithmetic, first, any(v2).(uint16), arithmetic.medianHalfFraction())
	case uint32:
		return interpolateNumericWithScratch(arithmetic, first, any(v2).(uint32), arithmetic.medianHalfFraction())
	case uint64:
		return interpolateNumericWithScratch(arithmetic, first, any(v2).(uint64), arithmetic.medianHalfFraction())
	case float32:
		return medianFloatMidpoint(float64(first), float64(any(v2).(float32)))
	case float64:
		return medianFloatMidpoint(first, any(v2).(float64))
	default:
		panic("unsupported median numeric type")
	}
}

func medianFloatMidpoint(v1, v2 float64) float64 {
	sum := v1 + v2
	if math.IsInf(sum, 0) && !math.IsInf(v1, 0) && !math.IsInf(v2, 0) {
		return v1/2 + v2/2
	}
	return sum / 2
}

func medianNumericComparator[T numeric]() func(a, b T) int {
	var zero T
	switch any(zero).(type) {
	case float32:
		return func(a, b T) int {
			return types.Float32OrderAscCompare(
				any(a).(float32), any(b).(float32))
		}
	case float64:
		return func(a, b T) int {
			return types.Float64OrderAscCompare(
				any(a).(float64), any(b).(float64))
		}
	default:
		return func(a, b T) int {
			if a < b {
				return -1
			}
			if a > b {
				return 1
			}
			return 0
		}
	}
}

func averageMedianDecimal(
	v1, v2 types.Decimal128,
) (types.Decimal128, error) {
	ret, err := v1.Add128(v2)
	if err != nil {
		return types.Decimal128{}, err
	}
	// The result has one extra decimal place, so its coefficient is 5*(v1+v2).
	// Scaling the sum by ten before halving can overflow for valid inputs.
	ret, _, err = ret.Mul(types.Decimal128{B0_63: 5}, 0, 0)
	return ret, err
}

func averageMedianDecimalWide(v1, v2 types.Decimal256) (types.Decimal256, error) {
	ret, err := v1.Add256(v2)
	if err != nil {
		return types.Decimal256{}, err
	}
	if ret.Sign() {
		ret, err = ret.Minus().Scale(1)
		if err != nil {
			return types.Decimal256{}, err
		}
		return ret.Right(1).Minus(), nil
	}
	ret, err = ret.Scale(1)
	if err != nil {
		return types.Decimal256{}, err
	}
	return ret.Right(1), nil
}

func selectKthFunc[T any](vals []T, k int, compare func(a, b T) int) T {
	left, right := 0, len(vals)-1
	for {
		if left == right {
			return vals[left]
		}

		lt, gt := partitionAroundPivot(vals, left, right, (left+right)>>1, compare)
		switch {
		case k < lt:
			right = lt - 1
		case k > gt:
			left = gt + 1
		default:
			return vals[k]
		}
	}
}

func partitionAroundPivot[T any](vals []T, left, right, pivot int, compare func(a, b T) int) (int, int) {
	pivotValue := vals[pivot]
	vals[pivot], vals[right] = vals[right], vals[pivot]
	lt, i, gt := left, left, right
	for i <= gt {
		switch cmp := compare(vals[i], pivotValue); {
		case cmp < 0:
			vals[lt], vals[i] = vals[i], vals[lt]
			lt++
			i++
		case cmp > 0:
			vals[i], vals[gt] = vals[gt], vals[i]
			gt--
		default:
			i++
		}
	}
	return lt, gt
}

func (scratch *percentileArithmeticScratch) medianHalfFraction() percentileFraction {
	scratch.one.SetUint64(1)
	scratch.two.SetUint64(2)
	return percentileFraction{numerator: &scratch.one, denominator: &scratch.two}
}
