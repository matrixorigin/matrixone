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

package aggexec

import (
	"math/bits"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// XXX:
//
// This returned type thing definitely belongs to plan, function.
// However, exec cannot import plan, function due to circular dependency.
// See list_agg.go, we need to remove dependency of plan on exec.
//

func AvgReturnType(typs []types.Type) types.Type {
	typ := typs[0]
	switch typ.Oid {
	case types.T_int8, types.T_uint8, types.T_int16, types.T_uint16,
		types.T_int32, types.T_uint32, types.T_int64, types.T_uint64, types.T_year:
		return avgIntegerReturnType(typ)
	case types.T_decimal64:
		return types.New(types.T_decimal128, typ.Width+4, avgDecimalScale(typ.Scale))
	case types.T_decimal128:
		precision := typ.Width + 4
		if precision <= maxDecimal128Precision {
			return types.New(types.T_decimal128, precision, avgDecimalScale(typ.Scale))
		}
		precision = min(precision, maxAvgDecimalPrecision)
		scale := avgDecimalScale(typ.Scale)
		if precision < scale {
			precision = scale
		}
		return types.New(types.T_decimal256, precision, scale)
	case types.T_decimal256:
		return avgDecimal256ReturnType(typ)
	default:
		return types.T_float64.ToType()
	}
}

// avgDecimal256ReturnType adds the usual four fractional digits without
// reducing the input's integer capacity when the public precision cap is
// reached. Decimal256 types wider than the public cap are internal domains;
// retain their historical result rule until a separate contract defines their
// AVG result domain.
func avgDecimal256ReturnType(typ types.Type) types.Type {
	precision := min(typ.Width+avgResultScaleIncrement, maxAvgDecimalPrecision)
	scale := avgDecimalScale(typ.Scale)
	if typ.Width <= maxAvgDecimalPrecision {
		integerDigits := typ.Width - typ.Scale
		maxScale := precision - integerDigits
		if scale > maxScale {
			scale = maxScale
		}
	}
	if precision < scale {
		precision = scale
	}
	return types.New(types.T_decimal256, precision, scale)
}

// avgDecimal128UsesWideSumState reports whether AVG over a Decimal128
// argument must accumulate in a Decimal256 sum state even though the
// promoted result still fits Decimal128. The exact mean of any row count
// cannot exceed the input range, so the final value stays representable,
// but the intermediate sum passes 2^127-1 once a group reaches about
// 1.7*10^(38-width) rows. Width <= 28 keeps the fast Decimal128 state:
// overflow there needs roughly 17 billion rows in one group, the same
// accepted bound that keeps unchecked adds in newSumDecimal128FastExec.
func avgDecimal128UsesWideSumState(param types.Type) bool {
	if AvgReturnType([]types.Type{param}).Oid == types.T_decimal256 {
		return true
	}
	return param.Width > 28
}

const (
	maxDecimal128Precision  int32 = 38
	maxAvgDecimalPrecision  int32 = 65
	avgResultScaleIncrement int32 = 4
	maxAvgIntegerPrecision        = maxAvgDecimalPrecision - avgResultScaleIncrement
)

// avgIntegerReturnType keeps the planner-visible AVG type valid even when the
// binder records precision for a constant integer expression. Decimal128 can
// expose at most 38 digits; wider expressions promote to Decimal256, whose
// public AVG precision is capped at 65 digits.
func avgIntegerReturnType(typ types.Type) types.Type {
	precision := avgIntegerPrecision(typ)
	if precision <= maxDecimal128Precision-avgResultScaleIncrement {
		return types.New(types.T_decimal128, precision+avgResultScaleIncrement, avgResultScaleIncrement)
	}
	if precision >= maxAvgIntegerPrecision {
		return types.New(types.T_decimal256, maxAvgDecimalPrecision, avgResultScaleIncrement)
	}
	return types.New(types.T_decimal256, precision+avgResultScaleIncrement, avgResultScaleIncrement)
}

// Integer Type.Width is normally zero (the storage width is carried by Size),
// but the planner fills it with an expression's decimal precision for an AVG
// constant expression. Explicit integer casts carry a bit width and Scale ==
// -1; those must fall back to the complete integer domain. Keeping expression
// precision on the argument type makes all executor construction paths agree.
func avgIntegerPrecision(typ types.Type) int32 {
	if typ.Width > 0 && typ.Scale >= 0 {
		return typ.Width
	}
	switch typ.Oid {
	case types.T_int8, types.T_uint8:
		return 3
	case types.T_int16, types.T_uint16:
		return 5
	case types.T_int32, types.T_uint32:
		return 10
	case types.T_int64:
		return 19
	case types.T_uint64:
		return 20
	case types.T_year:
		return 4
	default:
		return 0
	}
}

const maxAvgDecimalScale int32 = 38

func avgDecimalScale(inputScale int32) int32 {
	resultScale := inputScale + 4
	if resultScale > maxAvgDecimalScale {
		resultScale = maxAvgDecimalScale
	}
	// Never silently discard fractional digits from a valid input type. The
	// Decimal256 result can retain scale 38 even when the usual +4 increment
	// would exceed the supported public scale.
	if resultScale < inputScale {
		resultScale = inputScale
	}
	return resultScale
}

func SumReturnType(typs []types.Type) types.Type {
	typ := typs[0]
	switch typ.Oid {
	case types.T_float32, types.T_float64:
		return types.T_float64.ToType()
	case types.T_int8, types.T_int16, types.T_year:
		return types.T_int64.ToType()
	case types.T_int32:
		return types.New(types.T_decimal128, 32, 0)
	case types.T_int64:
		return types.New(types.T_decimal128, 38, 0)
	case types.T_uint8, types.T_uint16, types.T_uint32, types.T_bit:
		return types.T_uint64.ToType()
	case types.T_uint64:
		return types.New(types.T_decimal128, 38, 0)
	case types.T_decimal64, types.T_decimal128, types.T_decimal256:
		// Reserve the same 22 aggregate digits exposed by MySQL's DECIMAL
		// SUM metadata. Keeping the accumulator in Decimal128 when that
		// precision crosses 38 makes the result depend on input order: an
		// intermediate sum can overflow even when the final value fits.
		precision := min(typ.Width+22, int32(65))
		if precision <= 38 {
			return types.New(types.T_decimal128, precision, typ.Scale)
		}
		return types.New(types.T_decimal256, precision, typ.Scale)
	}
	panic(moerr.NewInternalErrorNoCtxf("unsupported type '%v' for sum", typ))
}

func int64OfCheck(v1, v2, sum int64) error {
	if (v1 > 0 && v2 > 0 && sum <= 0) || (v1 < 0 && v2 < 0 && sum >= 0) {
		return moerr.NewOutOfRangeNoCtxf("int64", "(%d + %d)", v1, v2)
	}
	return nil
}

func uint64OfCheck(v1, v2, sum uint64) error {
	if sum < v1 || sum < v2 {
		return moerr.NewOutOfRangeNoCtxf("uint64", "(%d + %d)", v1, v2)
	}
	return nil
}

func float64OfCheck(v1, v2, sum float64) error {
	// MySQL behavior: SUM() aggregation allows overflow to +Infinity without error
	// This matches MySQL 8.0 where SUM() silently returns +Infinity on overflow
	return nil
}

func windowRowIsNull(vec *vector.Vector, row int) bool {
	if vec.IsConst() {
		row = 0
	}
	return vec.IsNull(uint64(row))
}

type sumAvgExec[T float64 | int64 | uint64, A types.Ints | types.UInts | types.Floats | types.MoYear] struct {
	*aggExec
	isSum    bool
	exactAvg bool
	ofCheck  func(T, T, T) error
	// live counts the non-NULL rows of a sliding window frame.
	live *int64
}

func (exec *sumAvgExec[T, A]) Fill(groupIndex int, row int, vectors []*vector.Vector) error {
	vec := vectors[0]
	if groupIndex == -1 || vec.IsNull(uint64(row)) {
		return nil
	}
	if vec.IsConst() {
		row = 0
	}
	// A scalar fill already knows its group; do not build BatchFill's local
	// aggregation table for a single row (notably in cumulative windows).
	x, y := groupIndex>>aggBatchSizeShift, uint64(groupIndex)&aggBatchSizeMask
	value := T(vector.GetFixedAtNoTypeCheck[A](vec, row))
	sums := chunkArr[T](exec.state[x].vecs[0])
	// Keep NaN payload selection on the original arithmetic path. Compilers
	// may commute a floating addition, selecting a different operand's NaN.
	if value != value || sums[y] != sums[y] {
		return exec.BatchFill(row, []uint64{uint64(groupIndex + 1)}, vectors)
	}
	result := sums[y] + value
	if err := exec.ofCheck(sums[y], value, result); err != nil {
		return err
	}
	sums[y] = result
	if exec.isSum {
		exec.state[x].vecs[0].UnsetNull(y)
	} else {
		vector.MustFixedColNoTypeCheck[int64](exec.state[x].vecs[1])[y]++
	}
	return nil
}

func (exec *sumAvgExec[T, A]) addWindowRow(row int, vectors []*vector.Vector) error {
	vec := vectors[0]
	if windowRowIsNull(vec, row) {
		return nil
	}
	if vec.IsConst() {
		row = 0
	}
	value := T(vector.MustFixedColNoTypeCheck[A](vec)[row])
	sums := chunkArr[T](exec.state[0].vecs[0])
	result := sums[0] + value
	if err := exec.ofCheck(sums[0], value, result); err != nil {
		return err
	}
	sums[0] = result
	if exec.isSum {
		exec.state[0].vecs[0].UnsetNull(0)
	} else {
		vector.MustFixedColNoTypeCheck[int64](exec.state[0].vecs[1])[0]++
	}
	*exec.live++
	return nil
}

func (exec *sumAvgExec[T, A]) removeWindowRow(row int, vectors []*vector.Vector) error {
	vec := vectors[0]
	if windowRowIsNull(vec, row) {
		return nil
	}
	if *exec.live <= 0 {
		return moerr.NewInternalErrorNoCtx("sliding SUM/AVG state is empty")
	}
	if vec.IsConst() {
		row = 0
	}
	value := T(vector.MustFixedColNoTypeCheck[A](vec)[row])
	sums := chunkArr[T](exec.state[0].vecs[0])
	sums[0] -= value
	*exec.live--
	if !exec.isSum {
		counts := vector.MustFixedColNoTypeCheck[int64](exec.state[0].vecs[1])
		if counts[0] <= 0 {
			return moerr.NewInternalErrorNoCtx("sliding AVG count state is empty")
		}
		counts[0]--
	}
	if *exec.live == 0 {
		sums[0] = 0
		if exec.isSum {
			exec.state[0].vecs[0].SetNull(0)
		}
	}
	return nil
}

func (exec *sumAvgExec[T, A]) bulkFillSumRange(groupIndex, offset, n int, vectors []*vector.Vector) error {
	vec := vectors[0]
	if n == 0 {
		return nil
	}

	vals, selection, isConst := fixedAggregateInput[A](vec)
	hasNull := vec.HasNull()

	g := uint64(groupIndex)
	x := int(g >> aggBatchSizeShift)
	y := g & aggBatchSizeMask
	sums := chunkArr[T](exec.state[x].vecs[0])
	sumVec := exec.state[x].vecs[0]

	var localSum T
	filled := false
	for i := 0; i < n; i++ {
		row := offset + i
		if hasNull && vec.IsNull(uint64(row)) {
			continue
		}

		var raw A
		if isConst {
			index := 0
			if selection != nil {
				index = int(selection[row])
			}
			raw = vals[index]
		} else {
			raw = vals[row]
		}
		val := T(raw)
		if !filled {
			localSum = val
			filled = true
			continue
		}
		result := localSum + val
		if err := exec.ofCheck(localSum, val, result); err != nil {
			return err
		}
		localSum = result
	}
	if !filled {
		return nil
	}

	old := sums[y]
	result := old + localSum
	if err := exec.ofCheck(old, localSum, result); err != nil {
		return err
	}
	sums[y] = result
	if sumVec.IsNull(y) {
		sumVec.UnsetNull(y)
	}
	return nil
}

func (exec *sumAvgExec[T, A]) bulkFillAvgRange(groupIndex, offset, n int, vectors []*vector.Vector) error {
	vec := vectors[0]
	if n == 0 {
		return nil
	}

	vals, selection, isConst := fixedAggregateInput[A](vec)
	hasNull := vec.HasNull()

	g := uint64(groupIndex)
	x := int(g >> aggBatchSizeShift)
	y := g & aggBatchSizeMask
	sums := chunkArr[T](exec.state[x].vecs[0])
	cnts := vector.MustFixedColNoTypeCheck[int64](exec.state[x].vecs[1])

	var localSum T
	var localCnt int64
	for i := 0; i < n; i++ {
		row := offset + i
		if hasNull && vec.IsNull(uint64(row)) {
			continue
		}

		var raw A
		if isConst {
			index := 0
			if selection != nil {
				index = int(selection[row])
			}
			raw = vals[index]
		} else {
			raw = vals[row]
		}
		val := T(raw)
		if localCnt == 0 {
			localSum = val
			localCnt = 1
			continue
		}
		result := localSum + val
		if err := exec.ofCheck(localSum, val, result); err != nil {
			return err
		}
		localSum = result
		localCnt++
	}
	if localCnt == 0 {
		return nil
	}

	old := sums[y]
	result := old + localSum
	if err := exec.ofCheck(old, localSum, result); err != nil {
		return err
	}
	sums[y] = result
	cnts[y] += localCnt
	return nil
}

func (exec *sumAvgExec[T, A]) BatchFill(offset int, groups []uint64, vectors []*vector.Vector) error {
	if exec.isSum {
		return exec.batchFillSum(offset, groups, vectors)
	}
	return exec.batchFillAvg(offset, groups, vectors)
}

func (exec *sumAvgExec[T, A]) batchFillSum(offset int, groups []uint64, vectors []*vector.Vector) error {
	vec := vectors[0]
	n := len(groups)
	if n == 0 {
		return nil
	}
	vals, selection, isConst := fixedAggregateInput[A](vec)

	const slotEmpty = 0xFF
	const maxSlots = 255
	var slotOf [256]uint8
	var localSums [maxSlots]T
	var localGrps [maxSlots]uint64
	nSlots := 0

	for i := range slotOf {
		slotOf[i] = slotEmpty
	}

	hasNull := vec.HasNull()
	for i := 0; i < n; i++ {
		grp := groups[i]
		if grp == GroupNotMatched {
			continue
		}
		if hasNull && vec.IsNull(uint64(i)+uint64(offset)) {
			continue
		}

		g := grp - 1
		var val T
		if isConst {
			index := 0
			if selection != nil {
				index = int(selection[i+offset])
			}
			val = T(vals[index])
		} else {
			val = T(vals[i+offset])
		}

		h := uint8(g) ^ uint8(g>>8)
		for {
			s := slotOf[h]
			if s == slotEmpty {
				if nSlots >= maxSlots {
					// Local table full — direct scatter for this row.
					x := int(g >> aggBatchSizeShift)
					y := g & aggBatchSizeMask
					sums := chunkArr[T](exec.state[x].vecs[0])
					old := sums[y]
					result := old + val
					if err := exec.ofCheck(old, val, result); err != nil {
						return err
					}
					sums[y] = result
					if exec.state[x].vecs[0].IsNull(y) {
						exec.state[x].vecs[0].UnsetNull(y)
					}
					break
				}
				s = uint8(nSlots)
				slotOf[h] = s
				localGrps[nSlots] = g
				localSums[nSlots] = val
				nSlots++
				break
			}
			if localGrps[s] == g {
				old := localSums[s]
				result := old + val
				if err := exec.ofCheck(old, val, result); err != nil {
					return err
				}
				localSums[s] = result
				break
			}
			h++
		}
	}

	lastX := -1
	var sums []T
	var sumVec *vector.Vector
	for s := 0; s < nSlots; s++ {
		g := localGrps[s]
		x := int(g >> aggBatchSizeShift)
		if x != lastX {
			lastX = x
			sums = chunkArr[T](exec.state[x].vecs[0])
			sumVec = exec.state[x].vecs[0]
		}
		y := g & aggBatchSizeMask
		old := sums[y]
		add := localSums[s]
		result := old + add
		if err := exec.ofCheck(old, add, result); err != nil {
			return err
		}
		sums[y] = result

		if sumVec.IsNull(y) {
			sumVec.UnsetNull(y)
		}
	}
	return nil
}

func (exec *sumAvgExec[T, A]) batchFillAvg(offset int, groups []uint64, vectors []*vector.Vector) error {
	vec := vectors[0]
	n := len(groups)
	if n == 0 {
		return nil
	}
	vals, selection, isConst := fixedAggregateInput[A](vec)

	const slotEmpty = 0xFF
	const maxSlots = 255
	var slotOf [256]uint8
	var localSums [maxSlots]T
	var localCnts [maxSlots]int64
	var localGrps [maxSlots]uint64
	nSlots := 0

	for i := range slotOf {
		slotOf[i] = slotEmpty
	}

	hasNull := vec.HasNull()
	for i := 0; i < n; i++ {
		grp := groups[i]
		if grp == GroupNotMatched {
			continue
		}
		if hasNull && vec.IsNull(uint64(i)+uint64(offset)) {
			continue
		}

		g := grp - 1
		var val T
		if isConst {
			index := 0
			if selection != nil {
				index = int(selection[i+offset])
			}
			val = T(vals[index])
		} else {
			val = T(vals[i+offset])
		}

		h := uint8(g) ^ uint8(g>>8)
		for {
			s := slotOf[h]
			if s == slotEmpty {
				if nSlots >= maxSlots {
					x := int(g >> aggBatchSizeShift)
					y := g & aggBatchSizeMask
					sums := chunkArr[T](exec.state[x].vecs[0])
					old := sums[y]
					result := old + val
					if err := exec.ofCheck(old, val, result); err != nil {
						return err
					}
					sums[y] = result
					cnts := vector.MustFixedColNoTypeCheck[int64](exec.state[x].vecs[1])
					cnts[y]++
					break
				}
				s = uint8(nSlots)
				slotOf[h] = s
				localGrps[nSlots] = g
				localSums[nSlots] = val
				localCnts[nSlots] = 1
				nSlots++
				break
			}
			if localGrps[s] == g {
				old := localSums[s]
				result := old + val
				if err := exec.ofCheck(old, val, result); err != nil {
					return err
				}
				localSums[s] = result
				localCnts[s]++
				break
			}
			h++
		}
	}

	lastX := -1
	var sums []T
	var cnts []int64
	for s := 0; s < nSlots; s++ {
		g := localGrps[s]
		x := int(g >> aggBatchSizeShift)
		if x != lastX {
			lastX = x
			sums = chunkArr[T](exec.state[x].vecs[0])
			cnts = vector.MustFixedColNoTypeCheck[int64](exec.state[x].vecs[1])
		}
		y := g & aggBatchSizeMask
		old := sums[y]
		add := localSums[s]
		result := old + add
		if err := exec.ofCheck(old, add, result); err != nil {
			return err
		}
		sums[y] = result
		cnts[y] += localCnts[s]
	}
	return nil
}

func (exec *sumAvgExec[T, A]) BatchMerge(other *aggExec, offset int, groups []uint64) error {

	for i, grp := range groups {
		if grp == GroupNotMatched {
			continue
		}

		g1 := grp - 1
		g2 := uint64(offset + i)
		x1 := int(g1 >> aggBatchSizeShift)
		y1 := g1 & aggBatchSizeMask
		x2 := int(g2 >> aggBatchSizeShift)
		y2 := g2 & aggBatchSizeMask

		sums1 := chunkArr[T](exec.state[x1].vecs[0])
		sums2 := chunkRows[T](other.state[x2].vecs[0])

		if exec.isSum {
			if other.state[x2].vecs[0].IsNull(y2) {
				continue
			} else if exec.state[x1].vecs[0].IsNull(y1) {
				exec.state[x1].vecs[0].UnsetNull(y1)
				sums1[y1] = sums2[y2]
			} else {
				result := sums1[y1] + sums2[y2]
				if err := exec.ofCheck(sums1[y1], sums2[y2], result); err != nil {
					return err
				}
				sums1[y1] = result
			}
		} else {
			result := sums1[y1] + sums2[y2]
			if err := exec.ofCheck(sums1[y1], sums2[y2], result); err != nil {
				return err
			}
			sums1[y1] = result
			cnts1 := vector.MustFixedColNoTypeCheck[int64](exec.state[x1].vecs[1])
			cnts2 := vector.MustFixedColNoTypeCheck[int64](other.state[x2].vecs[1])
			cnts1[y1] += cnts2[y2]
		}
	}
	return nil
}

func decimal128FromNativeSum[T float64 | int64 | uint64](sum T) types.Decimal128 {
	switch value := any(sum).(type) {
	case int64:
		return types.Decimal128FromInt64(value)
	case uint64:
		return types.Decimal128{B0_63: value}
	default:
		panic(moerr.NewInternalErrorNoCtxf("unsupported native AVG sum type %T", sum))
	}
}

func decimal256FromNativeSum[T float64 | int64 | uint64](sum T) types.Decimal256 {
	switch value := any(sum).(type) {
	case int64:
		return types.Decimal256FromInt64(value)
	case uint64:
		return types.Decimal256{B0_63: value}
	default:
		panic(moerr.NewInternalErrorNoCtxf("unsupported native AVG sum type %T", sum))
	}
}

// decimal128NativeIntegerAvg handles the usual native-integer AVG result
// scale without going through Decimal128.Scale/Mul128. The result scale for
// native integer AVG is four, so a single machine-word multiply followed by
// Div128 is both exact and materially cheaper than the general decimal path.
// An overflow asks the caller to retry through the Decimal256-capable path.
func decimal128NativeIntegerAvg[T float64 | int64 | uint64](sum T, count int64, resultScale int32) (types.Decimal128, error) {
	if count <= 0 {
		return types.Decimal128{}, moerr.NewInvalidInputNoCtxf("Decimal128 Div by Zero")
	}
	if resultScale < 0 || resultScale >= int32(len(types.Pow10)) {
		return types.Decimal128{}, moerr.NewInternalErrorNoCtxf("invalid native AVG result scale %d", resultScale)
	}

	var magnitude uint64
	negative := false
	switch value := any(sum).(type) {
	case int64:
		negative = value < 0
		if negative {
			magnitude = uint64(-(value + 1)) + 1
		} else {
			magnitude = uint64(value)
		}
	case uint64:
		magnitude = value
	default:
		return types.Decimal128{}, moerr.NewInternalErrorNoCtxf("unsupported native AVG sum type %T", sum)
	}

	hi, lo := bits.Mul64(magnitude, types.Pow10[resultScale])
	if hi>>63 != 0 {
		return types.Decimal128{}, moerr.NewInvalidInputNoCtxf("Decimal128 scale overflow")
	}
	var avg types.Decimal128
	if hi == 0 {
		// Most INT32 groups fit in one word after scaling. Use the same
		// half-up rule as Div128 without constructing a multi-word divisor.
		divisor := uint64(count)
		quotient, remainder := bits.Div64(0, lo, divisor)
		if remainder >= (divisor+1)/2 {
			quotient++
		}
		avg = types.Decimal128{B0_63: quotient}
	} else {
		var err error
		avg, err = (types.Decimal128{B0_63: lo, B64_127: hi}).Div128(types.Decimal128FromInt64(count))
		if err != nil {
			return types.Decimal128{}, err
		}
	}
	if negative {
		avg = avg.Minus()
	}
	return avg, nil
}

func nativeIntegerAvg128[T float64 | int64 | uint64](sum T, count int64, resultType types.Type) (types.Decimal128, error) {
	avg, err := decimal128NativeIntegerAvg(sum, count, resultType.Scale)
	if err != nil {
		return decAvg(decimal128FromNativeSum(sum), count, 0, resultType)
	}
	return avg, nil
}

type sumAvgDecimalArg interface {
	int32 | int64 | uint64 | types.Decimal64 | types.Decimal128 | types.Decimal256
}

type sumAvgDecimalState interface {
	types.Decimal128 | types.Decimal256
}

func sumAvgDecimalStateType[S sumAvgDecimalState](scale int32) types.Type {
	var state S
	switch any(state).(type) {
	case types.Decimal128:
		return types.New(types.T_decimal128, 38, scale)
	case types.Decimal256:
		return types.New(types.T_decimal256, 65, scale)
	}
	panic("unreachable")
}

func decimalStateFromArg[A sumAvgDecimalArg, S sumAvgDecimalState](v A, argScale int32) S {
	var state S
	switch any(state).(type) {
	case types.Decimal128:
		switch value := any(v).(type) {
		case int32:
			return any(types.Decimal128FromInt64(int64(value))).(S)
		case int64:
			return any(types.Decimal128FromInt64(value)).(S)
		case uint64:
			return any(types.Decimal128{B0_63: value, B64_127: 0}).(S)
		case types.Decimal64:
			return any(types.Decimal128FromDecimal64(value, argScale)).(S)
		case types.Decimal128:
			return any(value).(S)
		}
	case types.Decimal256:
		switch value := any(v).(type) {
		case int32:
			return any(types.Decimal256FromInt64(int64(value))).(S)
		case int64:
			return any(types.Decimal256FromInt64(value)).(S)
		case uint64:
			return any(types.Decimal256{B0_63: value}).(S)
		case types.Decimal64:
			return any(types.Decimal256FromDecimal128(types.Decimal128FromDecimal64(value, argScale))).(S)
		case types.Decimal128:
			return any(types.Decimal256FromDecimal128(value)).(S)
		case types.Decimal256:
			return any(value).(S)
		}
	}
	panic(moerr.NewInternalErrorNoCtxf("unsupported decimal conversion from %T", v))
}

func decimalStateAdd[S sumAvgDecimalState](left, right S) (S, error) {
	switch value := any(left).(type) {
	case types.Decimal128:
		result, err := value.Add128(any(right).(types.Decimal128))
		return any(result).(S), err
	case types.Decimal256:
		result, err := value.Add256(any(right).(types.Decimal256))
		return any(result).(S), err
	}
	panic(moerr.NewInternalErrorNoCtxf("unsupported decimal state type %T", left))
}

func decimalStateAddUnchecked[S sumAvgDecimalState](left, right S) S {
	switch value := any(left).(type) {
	case types.Decimal128:
		return any(value.Add128Unchecked(any(right).(types.Decimal128))).(S)
	case types.Decimal256:
		result, _ := value.Add256(any(right).(types.Decimal256))
		return any(result).(S)
	}
	panic("unreachable")
}

func decimalStateMinus[S sumAvgDecimalState](value S) S {
	switch v := any(value).(type) {
	case types.Decimal128:
		return any(v.Minus()).(S)
	case types.Decimal256:
		return any(v.Minus()).(S)
	}
	panic("unreachable")
}

type sumAvgDecExec[A sumAvgDecimalArg, S sumAvgDecimalState] struct {
	*aggExec
	isSum           bool
	localAddSafe    bool // true when state type is wider than arg type (overflow impossible in local buffer)
	narrowAvgResult bool // AVG: Decimal256 state with a declared Decimal128 result
	// live counts the non-NULL rows of a sliding window frame.
	live *int64
}

func (exec *sumAvgDecExec[A, S]) Fill(groupIndex int, row int, vectors []*vector.Vector) error {
	if err := exec.widenIfNarrow(); err != nil {
		return err
	}
	vec := vectors[0]
	if groupIndex == -1 || vec.IsNull(uint64(row)) {
		return nil
	}
	if vec.IsConst() {
		row = 0
	}
	x, y := groupIndex>>aggBatchSizeShift, uint64(groupIndex)&aggBatchSizeMask
	value := decimalStateFromArg[A, S](
		vector.GetFixedAtNoTypeCheck[A](vec, row), exec.aggInfo.argTypes[0].Scale)
	sumVec := exec.state[x].vecs[0]
	sums := chunkArr[S](sumVec)
	if exec.isSum && sumVec.IsNull(y) {
		sumVec.UnsetNull(y)
		sums[y] = value
	} else {
		var err error
		if sums[y], err = decimalStateAdd(sums[y], value); err != nil {
			return err
		}
	}
	if !exec.isSum {
		vector.MustFixedColNoTypeCheck[int64](exec.state[x].vecs[1])[y]++
	}
	return nil
}

func (exec *sumAvgDecExec[A, S]) addWindowRow(row int, vectors []*vector.Vector) error {
	if err := exec.widenIfNarrow(); err != nil {
		return err
	}
	vec := vectors[0]
	if windowRowIsNull(vec, row) {
		return nil
	}
	if vec.IsConst() {
		row = 0
	}
	value := decimalStateFromArg[A, S](
		vector.MustFixedColNoTypeCheck[A](vec)[row], exec.aggInfo.argTypes[0].Scale)
	sums := chunkArr[S](exec.state[0].vecs[0])
	var err error
	if sums[0], err = decimalStateAdd(sums[0], value); err != nil {
		return err
	}
	if exec.isSum {
		exec.state[0].vecs[0].UnsetNull(0)
	} else {
		vector.MustFixedColNoTypeCheck[int64](exec.state[0].vecs[1])[0]++
	}
	*exec.live++
	return nil
}

func (exec *sumAvgDecExec[A, S]) removeWindowRow(row int, vectors []*vector.Vector) error {
	if err := exec.widenIfNarrow(); err != nil {
		return err
	}
	vec := vectors[0]
	if windowRowIsNull(vec, row) {
		return nil
	}
	if *exec.live <= 0 {
		return moerr.NewInternalErrorNoCtx("sliding SUM/AVG state is empty")
	}
	if vec.IsConst() {
		row = 0
	}
	value := decimalStateFromArg[A, S](
		vector.MustFixedColNoTypeCheck[A](vec)[row], exec.aggInfo.argTypes[0].Scale)
	sums := chunkArr[S](exec.state[0].vecs[0])
	sums[0] = decimalStateAddUnchecked(sums[0], decimalStateMinus(value))
	*exec.live--
	if !exec.isSum {
		counts := vector.MustFixedColNoTypeCheck[int64](exec.state[0].vecs[1])
		if counts[0] <= 0 {
			return moerr.NewInternalErrorNoCtx("sliding AVG count state is empty")
		}
		counts[0]--
	}
	if *exec.live == 0 {
		var zero S
		sums[0] = zero
		if exec.isSum {
			exec.state[0].vecs[0].SetNull(0)
		}
	}
	return nil
}

func (exec *sumAvgDecExec[A, S]) bulkFillSumRange(groupIndex, offset, n int, vectors []*vector.Vector) error {
	vec := vectors[0]
	if n == 0 {
		return nil
	}

	argScale := exec.aggInfo.argTypes[0].Scale
	args, selection, isConst := fixedAggregateInput[A](vec)
	hasNull := vec.HasNull()

	g := uint64(groupIndex)
	x := int(g >> aggBatchSizeShift)
	y := g & aggBatchSizeMask
	sums := chunkArr[S](exec.state[x].vecs[0])
	sumVec := exec.state[x].vecs[0]

	var localSum S
	filled := false
	for i := 0; i < n; i++ {
		row := offset + i
		if hasNull && vec.IsNull(uint64(row)) {
			continue
		}

		var raw A
		if isConst {
			index := 0
			if selection != nil {
				index = int(selection[row])
			}
			raw = args[index]
		} else {
			raw = args[row]
		}
		val := decimalStateFromArg[A, S](raw, argScale)
		if !filled {
			localSum = val
			filled = true
			continue
		}
		if exec.localAddSafe {
			localSum = decimalStateAddUnchecked(localSum, val)
		} else {
			var err error
			if localSum, err = decimalStateAdd(localSum, val); err != nil {
				return err
			}
		}
	}
	if !filled {
		return nil
	}

	if sumVec.IsNull(y) {
		sumVec.UnsetNull(y)
		sums[y] = localSum
		return nil
	}
	var err error
	if sums[y], err = decimalStateAdd(sums[y], localSum); err != nil {
		return err
	}
	return nil
}

func (exec *sumAvgDecExec[A, S]) bulkFillAvgRange(groupIndex, offset, n int, vectors []*vector.Vector) error {
	vec := vectors[0]
	if n == 0 {
		return nil
	}

	argScale := exec.aggInfo.argTypes[0].Scale
	args, selection, isConst := fixedAggregateInput[A](vec)
	hasNull := vec.HasNull()

	g := uint64(groupIndex)
	x := int(g >> aggBatchSizeShift)
	y := g & aggBatchSizeMask
	sums := chunkArr[S](exec.state[x].vecs[0])
	cnts := vector.MustFixedColNoTypeCheck[int64](exec.state[x].vecs[1])

	var localSum S
	var localCnt int64
	for i := 0; i < n; i++ {
		row := offset + i
		if hasNull && vec.IsNull(uint64(row)) {
			continue
		}

		var raw A
		if isConst {
			index := 0
			if selection != nil {
				index = int(selection[row])
			}
			raw = args[index]
		} else {
			raw = args[row]
		}
		val := decimalStateFromArg[A, S](raw, argScale)
		if localCnt == 0 {
			localSum = val
			localCnt = 1
			continue
		}
		if exec.localAddSafe {
			localSum = decimalStateAddUnchecked(localSum, val)
		} else {
			var err error
			if localSum, err = decimalStateAdd(localSum, val); err != nil {
				return err
			}
		}
		localCnt++
	}
	if localCnt == 0 {
		return nil
	}

	var err error
	if sums[y], err = decimalStateAdd(sums[y], localSum); err != nil {
		return err
	}
	cnts[y] += localCnt
	return nil
}

// denseFillApplies reports whether a call takes batchFillDense. The legacy
// combiner buffers only 255 groups and updates later groups directly. A
// checked large call must keep that order: a local subtotal may overflow
// even when adding each row to the existing state succeeds. With at most
// 256 rows, the 256th group can have only one input row.
func (exec *sumAvgDecExec[A, S]) denseFillApplies(groups []uint64) bool {
	return len(exec.state) == 1 && exec.state[0].length <= 256 &&
		(exec.localAddSafe || len(groups) <= 256)
}

// BatchFillCounted is BatchFill taking the rows of each group from counts
// on its narrow path.
func (exec *sumAvgDecExec[A, S]) BatchFillCounted(offset int, groups []uint64, vectors []*vector.Vector, counts *[RowCountSlots]int64) error {
	if exec.denseFillApplies(groups) && !vectors[0].IsConstNull() && len(groups) > 0 {
		if done, err := exec.batchFillNarrowCounted(offset, groups, vectors[0], counts); done {
			return err
		}
	}
	return exec.BatchFill(offset, groups, vectors)
}

func (exec *sumAvgDecExec[A, S]) BatchFill(offset int, groups []uint64, vectors []*vector.Vector) error {
	if exec.denseFillApplies(groups) {
		return exec.batchFillDense(offset, groups, vectors[0])
	}
	if exec.isSum {
		return exec.batchFillSum(offset, groups, vectors)
	}
	return exec.batchFillAvg(offset, groups, vectors)
}

func (exec *sumAvgDecExec[A, S]) batchFillSum(offset int, groups []uint64, vectors []*vector.Vector) error {
	vec := vectors[0]
	n := len(groups)
	if n == 0 {
		return nil
	}
	if exec.mayHoldNarrow {
		done := exec.batchFillSumNarrow(offset, groups, vec)
		if done == n {
			return nil
		}
		if err := exec.widenNarrowChunks(); err != nil {
			return err
		}
		offset, groups, n = offset+done, groups[done:], n-done
	}
	argScale := exec.aggInfo.argTypes[0].Scale
	args, selection, isConst := fixedAggregateInput[A](vec)

	const slotEmpty = 0xFF
	const maxSlots = 255
	var slotOf [256]uint8
	var localSums [maxSlots]S
	var localGrps [maxSlots]uint64
	nSlots := 0

	for i := range slotOf {
		slotOf[i] = slotEmpty
	}

	hasNull := vec.HasNull()
	for i := 0; i < n; i++ {
		grp := groups[i]
		if grp == GroupNotMatched {
			continue
		}
		if hasNull && vec.IsNull(uint64(i)+uint64(offset)) {
			continue
		}

		g := grp - 1
		var raw A
		if isConst {
			index := 0
			if selection != nil {
				index = int(selection[i+offset])
			}
			raw = args[index]
		} else {
			raw = args[i+offset]
		}
		val := decimalStateFromArg[A, S](raw, argScale)
		h := uint8(g) ^ uint8(g>>8)
		for {
			s := slotOf[h]
			if s == slotEmpty {
				if nSlots >= maxSlots {
					if err := exec.addSum(int(g>>aggBatchSizeShift), g&aggBatchSizeMask, val); err != nil {
						return err
					}
					break
				}
				s = uint8(nSlots)
				slotOf[h] = s
				localGrps[nSlots] = g
				localSums[nSlots] = val
				nSlots++
				break
			}
			if localGrps[s] == g {
				if exec.localAddSafe {
					localSums[s] = decimalStateAddUnchecked(localSums[s], val)
				} else {
					var err error
					if localSums[s], err = decimalStateAdd(localSums[s], val); err != nil {
						return err
					}
				}
				break
			}
			h++
		}
	}

	lastX := -1
	var sums []S
	var narrowSums []int64
	var sumVec *vector.Vector
	for s := 0; s < nSlots; s++ {
		g := localGrps[s]
		x := int(g >> aggBatchSizeShift)
		if x != lastX {
			lastX = x
			sumVec = exec.state[x].vecs[0]
			sums, narrowSums = nil, nil
			if isNarrow(sumVec) {
				narrowSums = vector.MustFixedColNoTypeCheck[int64](sumVec)
			} else {
				sums = chunkArr[S](sumVec)
			}
		}
		y := g & aggBatchSizeMask
		if narrowSums != nil {
			if v, ok := narrowValue(localSums[s]); ok {
				if sumVec.IsNull(y) {
					sumVec.UnsetNull(y)
					narrowSums[y] = v
					continue
				}
				if t, ok := addNarrow(narrowSums[y], v); ok {
					narrowSums[y] = t
					continue
				}
			}
			// addSum widens the state: read the chunk again.
			if err := exec.addSum(x, y, localSums[s]); err != nil {
				return err
			}
			lastX = -1
			continue
		}
		if sumVec.IsNull(y) {
			sumVec.UnsetNull(y)
			sums[y] = localSums[s]
		} else {
			var err error
			if sums[y], err = decimalStateAdd(sums[y], localSums[s]); err != nil {
				return err
			}
		}
	}
	return nil
}

func (exec *sumAvgDecExec[A, S]) batchFillAvg(offset int, groups []uint64, vectors []*vector.Vector) error {
	vec := vectors[0]
	n := len(groups)
	if n == 0 {
		return nil
	}
	argScale := exec.aggInfo.argTypes[0].Scale
	args, selection, isConst := fixedAggregateInput[A](vec)

	const slotEmpty = 0xFF
	const maxSlots = 255
	var slotOf [256]uint8
	var localSums [maxSlots]S
	var localCnts [maxSlots]int64
	var localGrps [maxSlots]uint64
	nSlots := 0

	for i := range slotOf {
		slotOf[i] = slotEmpty
	}

	hasNull := vec.HasNull()
	for i := 0; i < n; i++ {
		grp := groups[i]
		if grp == GroupNotMatched {
			continue
		}
		if hasNull && vec.IsNull(uint64(i)+uint64(offset)) {
			continue
		}

		g := grp - 1
		var raw A
		if isConst {
			index := 0
			if selection != nil {
				index = int(selection[i+offset])
			}
			raw = args[index]
		} else {
			raw = args[i+offset]
		}
		val := decimalStateFromArg[A, S](raw, argScale)
		h := uint8(g) ^ uint8(g>>8)
		for {
			s := slotOf[h]
			if s == slotEmpty {
				if nSlots >= maxSlots {
					if err := exec.addAvg(int(g>>aggBatchSizeShift), g&aggBatchSizeMask, val, 1); err != nil {
						return err
					}
					break
				}
				s = uint8(nSlots)
				slotOf[h] = s
				localGrps[nSlots] = g
				localSums[nSlots] = val
				localCnts[nSlots] = 1
				nSlots++
				break
			}
			if localGrps[s] == g {
				if exec.localAddSafe {
					localSums[s] = decimalStateAddUnchecked(localSums[s], val)
				} else {
					var err error
					if localSums[s], err = decimalStateAdd(localSums[s], val); err != nil {
						return err
					}
				}
				localCnts[s]++
				break
			}
			h++
		}
	}

	for s := 0; s < nSlots; s++ {
		g := localGrps[s]
		if err := exec.addAvg(int(g>>aggBatchSizeShift), g&aggBatchSizeMask, localSums[s], localCnts[s]); err != nil {
			return err
		}
	}
	return nil
}

func (exec *sumAvgDecExec[A, S]) BatchMerge(other *aggExec, offset int, groups []uint64) error {
	var err error
	if err = exec.widenIfNarrow(); err != nil {
		return err
	}
	if err = other.widenIfNarrow(); err != nil {
		return err
	}

	for i, grp := range groups {
		if grp == GroupNotMatched {
			continue
		}

		g1 := grp - 1
		g2 := uint64(offset + i)
		x1 := int(g1 >> aggBatchSizeShift)
		y1 := g1 & aggBatchSizeMask
		x2 := int(g2 >> aggBatchSizeShift)
		y2 := g2 & aggBatchSizeMask

		sums1 := chunkArr[S](exec.state[x1].vecs[0])
		sums2 := chunkRows[S](other.state[x2].vecs[0])

		if exec.isSum {
			if other.state[x2].vecs[0].IsNull(y2) {
				continue
			} else if exec.state[x1].vecs[0].IsNull(y1) {
				exec.state[x1].vecs[0].UnsetNull(y1)
				sums1[y1] = sums2[y2]
			} else {
				if sums1[y1], err = decimalStateAdd(sums1[y1], sums2[y2]); err != nil {
					return err
				}
			}
		} else {
			if sums1[y1], err = decimalStateAdd(sums1[y1], sums2[y2]); err != nil {
				return err
			}
			cnts1 := vector.MustFixedColNoTypeCheck[int64](exec.state[x1].vecs[1])
			cnts2 := vector.MustFixedColNoTypeCheck[int64](other.state[x2].vecs[1])
			cnts1[y1] += cnts2[y2]
		}
	}
	return nil
}

var (
	decimal128PrecisionLimits = buildDecimal128PrecisionLimits()
	decimal256PrecisionLimits = buildDecimal256PrecisionLimits()
)

func buildDecimal128PrecisionLimits() (limits [39]types.Decimal128) {
	limits[0] = types.Decimal128FromInt64(1)
	ten := types.Decimal128FromInt64(10)
	for i := 1; i < len(limits); i++ {
		var err error
		limits[i], err = limits[i-1].Mul128(ten)
		if err != nil {
			panic(err)
		}
	}
	return limits
}

func buildDecimal256PrecisionLimits() (limits [77]types.Decimal256) {
	limits[0] = types.Decimal256FromInt64(1)
	ten := types.Decimal256FromInt64(10)
	for i := 1; i < len(limits); i++ {
		var err error
		limits[i], err = limits[i-1].Mul256(ten)
		if err != nil {
			panic(err)
		}
	}
	return limits
}

func decimal128FitsPrecision(value types.Decimal128, width int32) bool {
	limit := decimal128PrecisionLimits[width]
	if value.Sign() {
		return limit.Minus().Less(value)
	}
	return value.Less(limit)
}

func decimal256FitsPrecision(value types.Decimal256, width int32) bool {
	limit := decimal256PrecisionLimits[width]
	if value.Sign() {
		return limit.Minus().Less(value)
	}
	return value.Less(limit)
}

// validateDecimal256SumResult checks the SQL precision at the final SUM
// publication boundary. Intermediate aggregate states use the full physical
// Decimal256 range so partial sums can cancel during a later merge.
func validateDecimal256SumResult(value any, resultType types.Type) error {
	if resultType.Oid != types.T_decimal256 {
		return nil
	}
	if resultType.Width <= 0 || resultType.Width >= int32(len(decimal256PrecisionLimits)) ||
		resultType.Scale < 0 || resultType.Scale > resultType.Width {
		return moerr.NewInternalErrorNoCtxf("invalid decimal sum result type %s", resultType.String())
	}
	decimal, ok := value.(types.Decimal256)
	if !ok {
		return moerr.NewInternalErrorNoCtxf("invalid decimal sum state type %T", value)
	}
	if !decimal256FitsPrecision(decimal, resultType.Width) {
		return moerr.NewInvalidInputNoCtxf(
			"%s beyond the range, can't be converted to Decimal256(%d,%d).",
			decimal.Format(resultType.Scale), resultType.Width, resultType.Scale)
	}
	return nil
}

func decimal256AvgAtScale(value types.Decimal256, count int64, argScale, resultScale int32) (types.Decimal256, error) {
	if count <= 0 {
		return value, moerr.NewInvalidInputNoCtxf("Decimal256 Div by Zero")
	}
	if resultScale < argScale {
		return value, moerr.NewInternalErrorNoCtxf(
			"decimal avg result scale %d is below input scale %d", resultScale, argScale)
	}
	if value.Sign() {
		value = value.Minus()
	}
	var err error
	if value, err = value.Scale(resultScale - argScale); err != nil {
		return value, err
	}
	value, err = value.Div256(types.Decimal256FromInt64(count))
	if err != nil {
		return value, err
	}
	// Div256 operates on magnitudes. Restore the sign after the one and only
	// division/rounding step so negative AVG values use the same half-up rule.
	// The sign was stripped above, so this branch is intentionally based on the
	// original value captured before scaling.
	return value, nil
}

func decimal256AvgAtScaleSigned(value types.Decimal256, count int64, argScale, resultScale int32) (types.Decimal256, error) {
	negative := value.Sign()
	avg, err := decimal256AvgAtScale(value, count, argScale, resultScale)
	if err != nil {
		return avg, err
	}
	if negative {
		avg = avg.Minus()
	}
	return avg, nil
}

func decimal128FromDecimal256(value types.Decimal256) (types.Decimal128, bool) {
	if value.Sign() {
		if value.B128_191 != ^uint64(0) || value.B192_255 != ^uint64(0) || value.B64_127>>63 != 1 {
			return types.Decimal128{}, false
		}
	} else if value.B128_191 != 0 || value.B192_255 != 0 || value.B64_127>>63 != 0 {
		return types.Decimal128{}, false
	}
	return types.Decimal128{B0_63: value.B0_63, B64_127: value.B64_127}, true
}

// narrowDecimal256Avg finalizes AVG from a Decimal256 sum state into a
// declared Decimal128 result. The accumulated sum already left the
// Decimal128 domain, but the exact mean stays bounded by the input range
// and keeps the public result type; it is computed in the wide domain and
// narrowed with the result type's representability checks.
func narrowDecimal256Avg(
	sum types.Decimal256, count int64, argScale int32, resultType types.Type,
) (types.Decimal128, error) {
	if resultType.Oid != types.T_decimal128 || resultType.Width <= 0 ||
		resultType.Width >= int32(len(decimal128PrecisionLimits)) ||
		resultType.Scale < 0 || resultType.Scale > resultType.Width {
		return types.Decimal128{},
			moerr.NewInternalErrorNoCtxf("invalid decimal avg result type %s", resultType.String())
	}
	avgWide, err := decimal256AvgAtScaleSigned(sum, count, argScale, resultType.Scale)
	if err != nil {
		return types.Decimal128{}, moerr.NewInvalidInputNoCtxf(
			"Decimal256 Div overflow: %s/%d", sum.Format(argScale), count)
	}
	avg, ok := decimal128FromDecimal256(avgWide)
	if !ok {
		return types.Decimal128{}, moerr.NewInvalidInputNoCtxf(
			"Decimal128 Div overflow: %s/%d", sum.Format(argScale), count)
	}
	if !decimal128FitsPrecision(avg, resultType.Width) {
		return types.Decimal128{}, moerr.NewInvalidInputNoCtxf(
			"%s beyond the range, can't be converted to Decimal128(%d,%d).",
			avg.Format(resultType.Scale), resultType.Width, resultType.Scale)
	}
	return avg, nil
}

// decimal128AvgAtScaleSigned keeps the common exact AVG path in Decimal128.
// Scaling the numerator before division makes Div128 perform the only
// rounding step at the declared result scale. The caller can fall back to
// Decimal256 when the scaled numerator does not fit in 128 bits.
func decimal128AvgAtScaleSigned(value types.Decimal128, count int64, argScale, resultScale int32) (types.Decimal128, error) {
	if count <= 0 {
		return value, moerr.NewInvalidInputNoCtxf("Decimal128 Div by Zero")
	}
	if resultScale < argScale {
		return value, moerr.NewInternalErrorNoCtxf(
			"decimal avg result scale %d is below input scale %d", resultScale, argScale)
	}
	negative := value.Sign()
	if negative {
		value = value.Minus()
	}
	scaled, err := value.Scale(resultScale - argScale)
	if err != nil {
		return value, err
	}
	avg, err := scaled.Div128(types.Decimal128FromInt64(count))
	if err != nil {
		return value, err
	}
	if negative {
		avg = avg.Minus()
	}
	return avg, nil
}

func decAvg[S sumAvgDecimalState](sum S, count int64, argScale int32, resultType types.Type) (S, error) {
	var zero S
	switch value := any(sum).(type) {
	case types.Decimal128:
		if resultType.Oid != types.T_decimal128 || resultType.Width <= 0 ||
			resultType.Width >= int32(len(decimal128PrecisionLimits)) ||
			resultType.Scale < 0 || resultType.Scale > resultType.Width {
			return zero, moerr.NewInternalErrorNoCtxf("invalid decimal avg result type %s", resultType.String())
		}
		if avg, err := decimal128AvgAtScaleSigned(value, count, argScale, resultType.Scale); err == nil {
			if !decimal128FitsPrecision(avg, resultType.Width) {
				return zero, moerr.NewInvalidInputNoCtxf(
					"%s beyond the range, can't be converted to Decimal128(%d,%d).",
					avg.Format(resultType.Scale), resultType.Width, resultType.Scale)
			}
			return any(avg).(S), nil
		}
		avgWide, err := decimal256AvgAtScaleSigned(
			types.Decimal256FromDecimal128(value), count, argScale, resultType.Scale)
		if err != nil {
			return zero, moerr.NewInvalidInputNoCtxf(
				"Decimal128 Div overflow: %s/%d", value.Format(argScale), count)
		}
		avg, ok := decimal128FromDecimal256(avgWide)
		if !ok {
			return zero, moerr.NewInvalidInputNoCtxf(
				"Decimal128 Div overflow: %s/%d", value.Format(argScale), count)
		}
		if !decimal128FitsPrecision(avg, resultType.Width) {
			return zero, moerr.NewInvalidInputNoCtxf(
				"%s beyond the range, can't be converted to Decimal128(%d,%d).",
				avg.Format(resultType.Scale), resultType.Width, resultType.Scale)
		}
		return any(avg).(S), nil
	case types.Decimal256:
		if resultType.Oid != types.T_decimal256 || resultType.Width <= 0 ||
			resultType.Width >= int32(len(decimal256PrecisionLimits)) ||
			resultType.Scale < 0 || resultType.Scale > resultType.Width {
			return zero, moerr.NewInternalErrorNoCtxf("invalid decimal avg result type %s", resultType.String())
		}
		avg, err := decimal256AvgAtScaleSigned(value, count, argScale, resultType.Scale)
		if err != nil {
			return zero, moerr.NewInvalidInputNoCtxf(
				"Decimal256 Div overflow: %s/%d", value.Format(argScale), count)
		}
		if !decimal256FitsPrecision(avg, resultType.Width) {
			return zero, moerr.NewInvalidInputNoCtxf(
				"%s beyond the range, can't be converted to Decimal256(%d,%d).",
				avg.Format(resultType.Scale), resultType.Width, resultType.Scale)
		}
		return any(avg).(S), nil
	}
	panic(moerr.NewInternalErrorNoCtxf("unsupported decimal avg state type %T", sum))
}

func sumAvgDecimalArgScale(typ types.Type) int32 {
	switch typ.Oid {
	case types.T_int32, types.T_int64, types.T_uint64:
		return 0
	default:
		return typ.Scale
	}
}
func init() {
	RegisterAggregate(AggIdOfSum, func(args []types.Type) (*AggregateDef, error) {
		return sumAvgDef(true, args)
	})
	RegisterAggregate(AggIdOfAvg, func(args []types.Type) (*AggregateDef, error) {
		return sumAvgDef(false, args)
	})
}

// sumAvgDef picks the SUM or AVG kernels for the argument type.
func sumAvgDef(isSum bool, args []types.Type) (*AggregateDef, error) {
	if len(args) != 1 {
		return nil, moerr.NewInternalErrorNoCtx("sum and avg take one argument")
	}
	param := args[0]
	// typeswitch:partial sumAvgTypeCheck widens bf16/float16/float8/float4 to float32 and
	// casts date/time/datetime/timestamp to decimal128 before binding; only year stays native
	switch param.Oid {
	case types.T_int8:
		return sumAvgNativeDef[int64, int8](int64OfCheck, isSum, param), nil
	case types.T_int16:
		return sumAvgNativeDef[int64, int16](int64OfCheck, isSum, param), nil
	case types.T_year:
		return sumAvgNativeDef[int64, types.MoYear](int64OfCheck, isSum, param), nil
	case types.T_int32:
		if isSum {
			return sumAvgDecDef[int32, types.Decimal128](isSum, param), nil
		}
		return sumAvgNativeDef[int64, int32](int64OfCheck, isSum, param), nil
	case types.T_int64:
		if !isSum && AvgReturnType([]types.Type{param}).Oid == types.T_decimal256 {
			return sumAvgDecDef[int64, types.Decimal256](isSum, param), nil
		}
		return sumAvgDecDef[int64, types.Decimal128](isSum, param), nil
	case types.T_uint8:
		return sumAvgNativeDef[uint64, uint8](uint64OfCheck, isSum, param), nil
	case types.T_uint16:
		return sumAvgNativeDef[uint64, uint16](uint64OfCheck, isSum, param), nil
	case types.T_uint32:
		return sumAvgNativeDef[uint64, uint32](uint64OfCheck, isSum, param), nil
	case types.T_uint64:
		if !isSum && AvgReturnType([]types.Type{param}).Oid == types.T_decimal256 {
			return sumAvgDecDef[uint64, types.Decimal256](isSum, param), nil
		}
		return sumAvgDecDef[uint64, types.Decimal128](isSum, param), nil
	case types.T_bit:
		return sumAvgNativeDef[uint64, uint64](uint64OfCheck, isSum, param), nil
	case types.T_float32:
		return sumAvgNativeDef[float64, float32](float64OfCheck, isSum, param), nil
	case types.T_float64:
		return sumAvgNativeDef[float64, float64](float64OfCheck, isSum, param), nil
	case types.T_decimal64:
		if isSum && SumReturnType([]types.Type{param}).Oid == types.T_decimal256 {
			return sumAvgDecDef[types.Decimal64, types.Decimal256](isSum, param), nil
		}
		return sumDecimal64FastDef(isSum, param), nil
	case types.T_decimal128:
		if isSum && SumReturnType([]types.Type{param}).Oid == types.T_decimal256 {
			return sumAvgDecDef[types.Decimal128, types.Decimal256](isSum, param), nil
		}
		if !isSum && avgDecimal128UsesWideSumState(param) {
			return sumAvgDecDef[types.Decimal128, types.Decimal256](isSum, param), nil
		}
		return sumDecimal128FastDef(isSum, param), nil
	case types.T_decimal256:
		return sumAvgDecDef[types.Decimal256, types.Decimal256](isSum, param), nil
	}
	return nil, moerr.NewInternalErrorNoCtxf("unsupported type '%v' for sum/avg", param.Oid)
}

// sumAvgNativeDef is SUM or AVG of an integer, YEAR, BIT or float argument,
// summed in T. A SUM keeps the sum, NULL until a row reaches the group,
// which is the result. An AVG keeps the sum and the count, from 0; an
// integer AVG is a decimal, made from them once per group.
func sumAvgNativeDef[T float64 | int64 | uint64, A types.Ints | types.UInts | types.Floats | types.MoYear](
	ofCheck func(T, T, T) error, isSum bool, param types.Type,
) *AggregateDef {
	sumTyp := SumReturnType([]types.Type{param})
	def := &AggregateDef{Name: "sum_avg_native", Args: []types.Type{param}}
	exactAvg := false
	if isSum {
		def.Result = sumTyp
		def.State = []StateColumn{{Type: sumTyp, Init: InitNull}}
	} else {
		def.Result = AvgReturnType([]types.Type{param})
		exactAvg = def.Result.Oid.IsDecimal()
		// AVG keeps its native integer accumulator even when SUM of the same
		// argument exposes a DECIMAL result.
		stateType := sumTyp
		if param.Oid == types.T_int32 {
			stateType = types.T_int64.ToType()
		}
		def.State = []StateColumn{
			{Type: stateType, Init: InitZero},
			{Type: types.T_int64.ToType(), Init: InitZero},
		}
	}
	kernel := func(s *States) sumAvgExec[T, A] {
		return sumAvgExec[T, A]{aggExec: s.ae, isSum: isSum, exactAvg: exactAvg, ofCheck: ofCheck}
	}
	def.Step = func(s *States, offset int, groups []uint64, args []*vector.Vector) error {
		exec := kernel(s)
		if len(groups) == 1 {
			return exec.Fill(int(groups[0])-1, offset, args)
		}
		return exec.BatchFill(offset, groups, args)
	}
	def.Combine = func(dst *States, groups []uint64, src *States, srcOffset int) error {
		exec := kernel(dst)
		return exec.BatchMerge(src.ae, srcOffset, groups)
	}
	def.Kernels.StepGroup = func(s *States, group uint64, offset, n int, args []*vector.Vector) error {
		exec := kernel(s)
		if isSum {
			return exec.bulkFillSumRange(int(group), offset, n, args)
		}
		return exec.bulkFillAvgRange(int(group), offset, n, args)
	}
	// Floating subtraction can change results for infinities and accumulate
	// rounding drift. Keep those inputs on the ordinary frame evaluator.
	if !param.Oid.IsFloat() {
		def.Kernels.SlidingAdd = func(s *States, row int, args []*vector.Vector, live *int64) error {
			exec := kernel(s)
			exec.live = live
			return exec.addWindowRow(row, args)
		}
		def.Kernels.SlidingRemove = func(s *States, row int, args []*vector.Vector, live *int64) error {
			exec := kernel(s)
			exec.live = live
			return exec.removeWindowRow(row, args)
		}
	}
	if isSum {
		return def
	}
	resultType := def.Result
	def.Final = func(s *States, chunk int, out *vector.Vector) error {
		st := &s.ae.state[chunk]
		sums := vector.MustFixedColNoTypeCheck[T](st.vecs[0])
		cnts := vector.MustFixedColNoTypeCheck[int64](st.vecs[1])
		n := int(st.length)
		// typeswitch:partial an integer AVG is DECIMAL128 or DECIMAL256 (AvgReturnType)
		switch {
		case !exactAvg:
			return appendFinal(out, n, func(j int) (float64, bool, error) {
				if cnts[j] == 0 {
					return 0, false, nil
				}
				return float64(sums[j]) / float64(cnts[j]), true, nil
			})
		case resultType.Oid == types.T_decimal128:
			return appendFinal(out, n, func(j int) (types.Decimal128, bool, error) {
				if cnts[j] == 0 {
					return types.Decimal128{}, false, nil
				}
				avg, err := nativeIntegerAvg128(sums[j], cnts[j], resultType)
				return avg, true, err
			})
		default:
			return appendFinal(out, n, func(j int) (types.Decimal256, bool, error) {
				if cnts[j] == 0 {
					return types.Decimal256{}, false, nil
				}
				avg, err := decAvg[types.Decimal256](decimal256FromNativeSum(sums[j]), cnts[j], 0, resultType)
				return avg, true, err
			})
		}
	}
	return def
}

// sumAvgDecDef is SUM or AVG summed in the decimal S: of an integer whose
// SUM is a decimal, and of a decimal whose SUM or AVG needs a wider state
// than the fast executors keep. A SUM keeps the sum, NULL until a row
// reaches the group; an AVG keeps the sum and the count, from 0. Sums of
// arguments that fit an int64 are kept in int64 until one does not
// (narrow_state.go).
func sumAvgDecDef[A sumAvgDecimalArg, S sumAvgDecimalState](isSum bool, param types.Type) *AggregateDef {
	// Local buffer overflow is impossible when sizeof(S) > sizeof(A):
	//   Int64/Uint64→Decimal128: 255 × 10^20 < 10^38 ✓
	//   Decimal64→Decimal128: 255 × 10^18 < 10^38 ✓
	//   Decimal128→Decimal256: 255 × 10^38 < 10^76 ✓
	//   Decimal256→Decimal256: 255 × 10^76 > 10^76 ✗
	// Valid instantiations: [Int64,Decimal128], [Uint64,Decimal128],
	// [Decimal64,Decimal128], [Decimal128,Decimal256], [Decimal256,Decimal256].
	// If a [Decimal128,Decimal128] instantiation is ever added, this must be updated.
	var a A
	localAddSafe := false
	switch any(a).(type) {
	case int32, int64, uint64, types.Decimal64, types.Decimal128:
		localAddSafe = true
	}
	sumTyp := SumReturnType([]types.Type{param})
	def := &AggregateDef{Name: "sum_avg_decimal", Args: []types.Type{param}}
	narrowAvgResult := false
	if isSum {
		def.Result = sumTyp
		def.State = []StateColumn{{Type: sumTyp, Init: InitNull}}
	} else {
		def.Result = AvgReturnType([]types.Type{param})
		var state S
		if _, wideState := any(state).(types.Decimal256); wideState && def.Result.Oid == types.T_decimal128 {
			narrowAvgResult = true
		}
		def.State = []StateColumn{
			{Type: sumAvgDecimalStateType[S](sumAvgDecimalArgScale(param)), Init: InitZero},
			{Type: types.T_int64.ToType(), Init: InitZero},
		}
	}
	def.Props.NarrowState = narrowDecimalArgument[A]()
	kernel := func(s *States) sumAvgDecExec[A, S] {
		return sumAvgDecExec[A, S]{aggExec: s.ae, isSum: isSum,
			localAddSafe: localAddSafe, narrowAvgResult: narrowAvgResult}
	}
	def.Step = func(s *States, offset int, groups []uint64, args []*vector.Vector) error {
		exec := kernel(s)
		if len(groups) == 1 {
			return exec.Fill(int(groups[0])-1, offset, args)
		}
		return exec.BatchFill(offset, groups, args)
	}
	def.Combine = func(dst *States, groups []uint64, src *States, srcOffset int) error {
		exec := kernel(dst)
		return exec.BatchMerge(src.ae, srcOffset, groups)
	}
	def.Kernels = AggregateKernels{
		StepGroup: func(s *States, group uint64, offset, n int, args []*vector.Vector) error {
			exec := kernel(s)
			if err := exec.widenIfNarrow(); err != nil {
				return err
			}
			if isSum {
				return exec.bulkFillSumRange(int(group), offset, n, args)
			}
			return exec.bulkFillAvgRange(int(group), offset, n, args)
		},
		StepCounted: func(s *States, offset int, groups []uint64, args []*vector.Vector, counts *[RowCountSlots]int64) error {
			exec := kernel(s)
			return exec.BatchFillCounted(offset, groups, args, counts)
		},
		PrefersInt64: func(s *States) bool {
			exec := kernel(s)
			return exec.PrefersInt64Input()
		},
		StepInt64: func(s *States, offset int, groups []uint64, vals []int64, counts *[RowCountSlots]int64) error {
			exec := kernel(s)
			return exec.BatchFillInt64(offset, groups, vals, counts)
		},
	}
	if localAddSafe {
		def.Kernels.SlidingAdd = func(s *States, row int, args []*vector.Vector, live *int64) error {
			exec := kernel(s)
			exec.live = live
			return exec.addWindowRow(row, args)
		}
		def.Kernels.SlidingRemove = func(s *States, row int, args []*vector.Vector, live *int64) error {
			exec := kernel(s)
			exec.live = live
			return exec.removeWindowRow(row, args)
		}
	}
	argScale := sumAvgDecimalArgScale(param)
	resultType := def.Result
	// typeswitch:partial only a DECIMAL256 SUM result needs its range checked at Final
	switch {
	case isSum && resultType.Oid == types.T_decimal256:
		def.Final = func(s *States, chunk int, out *vector.Vector) error {
			st := &s.ae.state[chunk]
			sumVec := st.vecs[0]
			sums := vector.MustFixedColNoTypeCheck[S](sumVec)
			return appendFinal(out, int(st.length), func(j int) (S, bool, error) {
				if sumVec.IsNull(uint64(j)) {
					return sums[j], false, nil
				}
				return sums[j], true, validateDecimal256SumResult(sums[j], resultType)
			})
		}
	case isSum:
		// The sum column is the result.
	case narrowAvgResult:
		// A Decimal256 state with a declared Decimal128 result.
		def.Final = func(s *States, chunk int, out *vector.Vector) error {
			st := &s.ae.state[chunk]
			sums := vector.MustFixedColNoTypeCheck[S](st.vecs[0])
			cnts := vector.MustFixedColNoTypeCheck[int64](st.vecs[1])
			return appendFinal(out, int(st.length), func(j int) (types.Decimal128, bool, error) {
				if cnts[j] == 0 {
					return types.Decimal128{}, false, nil
				}
				avg, err := narrowDecimal256Avg(any(sums[j]).(types.Decimal256), cnts[j], argScale, resultType)
				return avg, true, err
			})
		}
	default:
		def.Final = func(s *States, chunk int, out *vector.Vector) error {
			st := &s.ae.state[chunk]
			sums := vector.MustFixedColNoTypeCheck[S](st.vecs[0])
			cnts := vector.MustFixedColNoTypeCheck[int64](st.vecs[1])
			return appendFinal(out, int(st.length), func(j int) (S, bool, error) {
				if cnts[j] == 0 {
					var zero S
					return zero, false, nil
				}
				avg, err := decAvg(sums[j], cnts[j], argScale, resultType)
				return avg, true, err
			})
		}
	}
	return def
}
