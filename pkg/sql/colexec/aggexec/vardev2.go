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
	"math"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// varianceKernel folds A arguments into the variance state: the count, the
// mean, the scaled variance and its exponent, and for exact-origin types the
// group's first value, from which deviations are taken.
type varianceKernel[A types.Ints | types.UInts | types.Floats | types.MoYear | types.Decimal64 | types.Decimal128 | types.Decimal256] struct {
	*aggExec
	a2f func(A, int32) float64
}

func numericToFloat64[A types.Ints | types.UInts | types.Floats | types.MoYear](a A, scale int32) float64 {
	return float64(a)
}

func dec64ToF(d types.Decimal64, scale int32) float64 {
	return types.Decimal64ToFloat64(d, scale)
}

func dec128ToF(d types.Decimal128, scale int32) float64 {
	return types.Decimal128ToFloat64(d, scale)
}

func dec256ToF(d types.Decimal256, scale int32) float64 {
	return types.Decimal256ToFloat64(d, scale)
}

// Variance is measured in squared input units; its fractional precision is
// independent of the argument scale. MySQL statistical aggregates return DOUBLE.
func VarStdDevReturnType(_ []types.Type) types.Type {
	return types.T_float64.ToType()
}

func (exec varianceKernel[A]) step(offset int, groups []uint64, vectors []*vector.Vector) error {
	vec := vectors[0]
	scale := exec.aggInfo.argTypes[0].Scale
	lastX := -1
	var cnts []int64
	var means []float64
	var variances []float64
	var varianceExponents []int64
	var origins []A
	hasExactOrigin := hasExactVarianceOrigin(exec.aggInfo.argTypes[0].Oid)

	for i, grp := range groups {
		if grp == GroupNotMatched {
			continue
		}
		idx := uint64(i) + uint64(offset)
		if vec.IsNull(idx) {
			continue
		}

		x, y := exec.getXY(grp - 1)
		if x != lastX {
			lastX = x
			cnts = vector.MustFixedColNoTypeCheck[int64](exec.state[x].vecs[0])
			means = vector.MustFixedColNoTypeCheck[float64](exec.state[x].vecs[1])
			variances = vector.MustFixedColNoTypeCheck[float64](exec.state[x].vecs[2])
			varianceExponents = vector.MustFixedColNoTypeCheck[int64](exec.state[x].vecs[3])
			if hasExactOrigin {
				origins = vector.MustFixedColNoTypeCheck[A](exec.state[x].vecs[4])
			}
		}

		val := vector.GetFixedAtNoTypeCheck[A](vec, int(idx))
		var fv float64
		if hasExactOrigin {
			if cnts[y] == 0 {
				origins[y] = val
				fv = 0
			} else {
				var err error
				fv, err = exactVarianceDeviationToFloat64(
					val, origins[y], exec.aggInfo.argTypes[0].Oid, scale)
				if err != nil {
					return err
				}
			}
		} else {
			fv = exec.a2f(val, scale)
		}
		mean, variance, varianceExponent, count, err := updateVarianceState(
			means[y], variances[y], varianceExponents[y], cnts[y], fv)
		if err != nil {
			return err
		}

		means[y] = mean
		variances[y] = variance
		varianceExponents[y] = varianceExponent
		cnts[y] = count
	}
	return nil
}

func (exec varianceKernel[A]) combine(other *aggExec, offset int, groups []uint64) error {
	hasExactOrigin := hasExactVarianceOrigin(exec.aggInfo.argTypes[0].Oid)
	for i, grp := range groups {
		if grp == GroupNotMatched {
			continue
		}

		x1, y1 := exec.getXY(grp - 1)
		x2, y2 := other.getXY(uint64(offset + i))
		cnts1 := vector.MustFixedColNoTypeCheck[int64](exec.state[x1].vecs[0])
		cnts2 := vector.MustFixedColNoTypeCheck[int64](other.state[x2].vecs[0])
		means1 := vector.MustFixedColNoTypeCheck[float64](exec.state[x1].vecs[1])
		means2 := vector.MustFixedColNoTypeCheck[float64](other.state[x2].vecs[1])
		variances1 := vector.MustFixedColNoTypeCheck[float64](exec.state[x1].vecs[2])
		variances2 := vector.MustFixedColNoTypeCheck[float64](other.state[x2].vecs[2])
		varianceExponents1 := vector.MustFixedColNoTypeCheck[int64](exec.state[x1].vecs[3])
		varianceExponents2 := vector.MustFixedColNoTypeCheck[int64](other.state[x2].vecs[3])
		// Read the source before writing: dst and src may be the same group.
		cnt2, mean2 := cnts2[y2], means2[y2]
		variance2, varianceExponent2 := variances2[y2], varianceExponents2[y2]
		if hasExactOrigin {
			origins1 := vector.MustFixedColNoTypeCheck[A](exec.state[x1].vecs[4])
			origins2 := vector.MustFixedColNoTypeCheck[A](other.state[x2].vecs[4])
			if cnts1[y1] == 0 {
				origins1[y1] = origins2[y2]
			} else if cnt2 != 0 {
				delta, err := exactVarianceDeviationToFloat64(
					origins2[y2], origins1[y1], exec.aggInfo.argTypes[0].Oid,
					exec.aggInfo.argTypes[0].Scale)
				if err != nil {
					return err
				}
				mean2 += delta
			}
		}
		mean, variance, varianceExponent, count, err := mergeVarianceState(
			means1[y1], variances1[y1], varianceExponents1[y1], cnts1[y1],
			mean2, variance2, varianceExponent2, cnt2,
		)
		if err != nil {
			return err
		}

		means1[y1] = mean
		variances1[y1] = variance
		varianceExponents1[y1] = varianceExponent
		cnts1[y1] = count
	}
	return nil
}

// decimalDeviationToFloat64 converts a difference, rather than either full
// decimal operand, to float64. That preserves small variation around a large
// decimal offset (for example DECIMAL(30,6) values near 1e12).
//
// The exact decimal subtraction can overflow even when both operands and the
// final variance are representable: DECIMAL(38,20) values +9e17 and -9e17
// have an unscaled difference wider than Decimal128. In that exceptional
// case, use the finite float64 operands instead. This fallback is only used
// when the exact subtraction cannot be represented, so it does not affect
// the small-deviation path above.
func decimalDeviationToFloat64[A types.Ints | types.UInts | types.Floats | types.MoYear | types.Decimal64 | types.Decimal128 | types.Decimal256](value, origin A, oid types.T, scale int32) (float64, error) {
	switch oid {
	case types.T_decimal64:
		value64 := any(value).(types.Decimal64)
		origin64 := any(origin).(types.Decimal64)
		delta, deltaScale, err := value64.Sub(origin64, scale, scale)
		if err != nil {
			return types.Decimal64ToFloat64(value64, scale) - types.Decimal64ToFloat64(origin64, scale), nil
		}
		return types.Decimal64ToFloat64(delta, deltaScale), nil
	case types.T_decimal128:
		value128 := any(value).(types.Decimal128)
		origin128 := any(origin).(types.Decimal128)
		delta, deltaScale, err := value128.Sub(origin128, scale, scale)
		if err != nil {
			return types.Decimal128ToFloat64(value128, scale) - types.Decimal128ToFloat64(origin128, scale), nil
		}
		return types.Decimal128ToFloat64(delta, deltaScale), nil
	case types.T_decimal256:
		value256 := any(value).(types.Decimal256)
		origin256 := any(origin).(types.Decimal256)
		delta, deltaScale, err := value256.Add(origin256.Minus(), scale, scale)
		if err != nil {
			return types.Decimal256ToFloat64(value256, scale) - types.Decimal256ToFloat64(origin256, scale), nil
		}
		return types.Decimal256ToFloat64(delta, deltaScale), nil
	default:
		return 0, moerr.NewInternalErrorNoCtxf("unsupported decimal type %v", oid)
	}
}

func hasExactVarianceOrigin(oid types.T) bool {
	switch oid {
	case types.T_int64, types.T_uint64, types.T_bit,
		types.T_decimal64, types.T_decimal128, types.T_decimal256:
		return true
	default:
		return false
	}
}

// exactVarianceDeviationToFloat64 converts an exact numeric difference only
// after subtracting the operands in their native domain. This preserves small
// integer variation above 2^53 while still allowing the stable floating-point
// recurrence to represent very large signed and unsigned ranges.
func exactVarianceDeviationToFloat64[A types.Ints | types.UInts | types.Floats | types.MoYear | types.Decimal64 | types.Decimal128 | types.Decimal256](
	value, origin A, oid types.T, scale int32,
) (float64, error) {
	switch oid {
	case types.T_int64:
		return signedInt64Deviation(
			any(value).(int64), any(origin).(int64)), nil
	case types.T_uint64, types.T_bit:
		return unsignedUint64Deviation(
			any(value).(uint64), any(origin).(uint64)), nil
	case types.T_decimal64, types.T_decimal128, types.T_decimal256:
		return decimalDeviationToFloat64(value, origin, oid, scale)
	default:
		return 0, moerr.NewInternalErrorNoCtxf(
			"unsupported exact variance type %v", oid)
	}
}

func signedInt64Deviation(value, origin int64) float64 {
	if value >= origin {
		return float64(nonNegativeSignedInt64Difference(value, origin))
	}
	return -float64(nonNegativeSignedInt64Difference(origin, value))
}

func nonNegativeSignedInt64Difference(upper, lower int64) uint64 {
	if lower >= 0 || upper < 0 {
		return uint64(upper - lower)
	}
	// Avoid overflowing int64 when the operands straddle zero. The adjusted
	// negation also handles MinInt64 without taking abs(MinInt64).
	return uint64(upper) + uint64(-(lower + 1)) + 1
}

func unsignedUint64Deviation(value, origin uint64) float64 {
	if value >= origin {
		return float64(value - origin)
	}
	return -float64(origin - value)
}

// scaledVariance stores value * 2^exponent. The common path keeps exponent
// zero, so ordinary inputs use direct floating-point arithmetic. Exponent
// scaling is activated only when a square or weighted sum would overflow or
// underflow. This lets STDDEV retain a finite result even when its square is
// outside float64's range.
type scaledVariance struct {
	value    float64
	exponent int64
}

func normalizeScaledVariance(value float64, exponent int64) scaledVariance {
	if value == 0 || math.IsInf(value, 0) || math.IsNaN(value) {
		return scaledVariance{value: value}
	}
	fraction, adjustment := math.Frexp(value)
	return scaledVariance{value: fraction, exponent: exponent + int64(adjustment)}
}

func scaleVariance(state scaledVariance, factor float64) scaledVariance {
	if state.value == 0 || factor == 0 {
		return scaledVariance{}
	}
	if state.exponent == 0 {
		product := state.value * factor
		if !math.IsInf(product, 0) && (product != 0 || math.IsNaN(product)) {
			return scaledVariance{value: product}
		}
	}
	if math.IsInf(state.value, 0) || math.IsNaN(state.value) {
		return scaledVariance{value: state.value * factor}
	}
	valueFraction, valueExponent := math.Frexp(state.value)
	factorFraction, factorExponent := math.Frexp(factor)
	return normalizeScaledVariance(
		valueFraction*factorFraction,
		state.exponent+int64(valueExponent)+int64(factorExponent),
	)
}

func squareAndScaleVariance(value float64, valueExponent int64, factor float64) scaledVariance {
	if value == 0 || factor == 0 {
		return scaledVariance{}
	}
	if valueExponent == 0 {
		square := value * value
		product := square * factor
		if !math.IsInf(square, 0) && !math.IsInf(product, 0) &&
			(product != 0 || math.IsNaN(product)) {
			return scaledVariance{value: product}
		}
	}
	if math.IsInf(value, 0) || math.IsNaN(value) {
		return scaledVariance{value: value * value * factor}
	}
	valueFraction, adjustment := math.Frexp(value)
	factorFraction, factorExponent := math.Frexp(factor)
	return normalizeScaledVariance(
		valueFraction*valueFraction*factorFraction,
		2*(valueExponent+int64(adjustment))+int64(factorExponent),
	)
}

func addScaledVariances(left, right scaledVariance) scaledVariance {
	if left.value == 0 {
		return right
	}
	if right.value == 0 {
		return left
	}
	if left.exponent == 0 && right.exponent == 0 {
		sum := left.value + right.value
		if !math.IsInf(sum, 0) {
			return scaledVariance{value: sum}
		}
	}
	if math.IsInf(left.value, 0) || math.IsInf(right.value, 0) ||
		math.IsNaN(left.value) || math.IsNaN(right.value) {
		return scaledVariance{value: left.value + right.value}
	}

	left = normalizeScaledVariance(left.value, left.exponent)
	right = normalizeScaledVariance(right.value, right.exponent)
	if left.exponent < right.exponent {
		left, right = right, left
	}
	shift := right.exponent - left.exponent
	sum := left.value + math.Ldexp(right.value, int(shift))
	return normalizeScaledVariance(sum, left.exponent)
}

func varianceDifference(left, right float64) (float64, int64) {
	difference := left - right
	if !math.IsInf(difference, 0) || math.IsInf(left, 0) || math.IsInf(right, 0) {
		return difference, 0
	}
	// Both operands are finite but their difference is not. Halving before the
	// subtraction retains the difference as a scaled value.
	return left*0.5 - right*0.5, 1
}

func scaledVarianceFloat64(state scaledVariance) float64 {
	return math.Ldexp(state.value, int(state.exponent))
}

func scaledVarianceSqrt(state scaledVariance) float64 {
	if state.value == 0 || math.IsInf(state.value, 0) || math.IsNaN(state.value) {
		return math.Sqrt(state.value)
	}
	state = normalizeScaledVariance(state.value, state.exponent)
	if state.exponent&1 != 0 {
		state.value *= 2
		state.exponent--
	}
	return math.Ldexp(math.Sqrt(state.value), int(state.exponent/2))
}

// updateVarianceState uses Welford's recurrence with a normalized population
// variance. The exponent is zero for normal values; only exceptional squares
// use the scaled representation.
func updateVarianceState(
	mean, variance float64,
	varianceExponent, count int64,
	value float64,
) (float64, float64, int64, int64, error) {
	nextCount := count + 1
	delta := value - mean
	nextMean := mean + delta/float64(nextCount)
	if varianceExponent == 0 && !math.IsInf(delta, 0) {
		weight := float64(count) / float64(nextCount)
		residual := value - nextMean
		product := delta * residual
		if !math.IsInf(product, 0) {
			correction := product / float64(nextCount)
			nextVariance := variance*weight + correction
			if !math.IsInf(nextVariance, 0) &&
				(nextVariance != 0 || (variance == 0 && (count == 0 || delta == 0))) {
				return nextMean, nextVariance, 0, nextCount, nil
			}
		}
	}
	delta, deltaExponent := varianceDifference(value, mean)
	return updateVarianceStateScaled(
		mean, variance, varianceExponent, count, value,
		nextCount, delta, deltaExponent, nextMean,
	)
}

func updateVarianceStateScaled(
	mean, variance float64,
	varianceExponent, count int64,
	value float64,
	nextCount int64,
	delta float64,
	deltaExponent int64,
	nextMean float64,
) (float64, float64, int64, int64, error) {
	if deltaExponent != 0 {
		oldWeight := float64(count) / float64(nextCount)
		nextMean = mean*oldWeight + value/float64(nextCount)
	}

	oldVariance := scaleVariance(
		scaledVariance{value: variance, exponent: varianceExponent},
		float64(count)/float64(nextCount),
	)
	correctionFactor := float64(count) / float64(nextCount)
	correctionFactor /= float64(nextCount)
	correction := squareAndScaleVariance(delta, deltaExponent, correctionFactor)
	nextVariance := addScaledVariances(oldVariance, correction)
	return nextMean, nextVariance.value, nextVariance.exponent, nextCount, nil
}

// mergeVarianceState uses Chan's parallel-variance merge formula with the
// same scaled normalized-variance representation as updateVarianceState.
func mergeVarianceState(
	mean1, variance1 float64,
	varianceExponent1, count1 int64,
	mean2, variance2 float64,
	varianceExponent2, count2 int64,
) (float64, float64, int64, int64, error) {
	if count2 == 0 {
		return mean1, variance1, varianceExponent1, count1, nil
	}
	if count1 == 0 {
		return mean2, variance2, varianceExponent2, count2, nil
	}

	count := count1 + count2
	weight1 := float64(count1) / float64(count)
	weight2 := float64(count2) / float64(count)
	delta := mean2 - mean1
	mean := mean1 + delta*weight2
	if varianceExponent1 == 0 && varianceExponent2 == 0 && !math.IsInf(delta, 0) {
		left := variance1 * weight1
		right := variance2 * weight2
		square := delta * delta
		if !math.IsInf(square, 0) {
			correction := square * weight1 * weight2
			variance := left + right + correction
			if !math.IsInf(variance, 0) &&
				(variance != 0 || (variance1 == 0 && variance2 == 0 && delta == 0)) {
				return mean, variance, 0, count, nil
			}
		}
	}
	delta, deltaExponent := varianceDifference(mean2, mean1)
	return mergeVarianceStateScaled(
		mean1, variance1, varianceExponent1,
		mean2, variance2, varianceExponent2,
		count, weight1, weight2, delta, deltaExponent, mean,
	)
}

func mergeVarianceStateScaled(
	mean1, variance1 float64,
	varianceExponent1 int64,
	mean2, variance2 float64,
	varianceExponent2 int64,
	count int64,
	weight1, weight2 float64,
	delta float64,
	deltaExponent int64,
	mean float64,
) (float64, float64, int64, int64, error) {
	if deltaExponent != 0 {
		mean = mean1*weight1 + mean2*weight2
	}

	left := scaleVariance(
		scaledVariance{value: variance1, exponent: varianceExponent1}, weight1)
	right := scaleVariance(
		scaledVariance{value: variance2, exponent: varianceExponent2}, weight2)
	correction := squareAndScaleVariance(delta, deltaExponent, weight1*weight2)
	variance := addScaledVariances(addScaledVariances(left, right), correction)
	return mean, variance.value, variance.exponent, count, nil
}

// varianceOf is VAR_POP, VAR_SAMP, STDDEV_POP or STDDEV_SAMP of a
// group of cnt > 1 rows.
func varianceOf(isVar, isPop bool, variance float64, varianceExponent, cnt int64) (float64, error) {
	state := scaledVariance{value: variance, exponent: varianceExponent}
	if !isPop {
		state = scaleVariance(state, float64(cnt)/float64(cnt-1))
	}

	var result float64
	if isVar {
		result = scaledVarianceFloat64(state)
	} else {
		result = scaledVarianceSqrt(state)
	}

	// A non-finite final result means the exact aggregate overflowed the
	// finite DOUBLE range (for example VARIANCE over +/-1e200 requires
	// 2e400). The scaled state representation is what keeps finite STDDEV
	// results available at these magnitudes; where the true value cannot be
	// represented, return MySQL's ER_DATA_OUT_OF_RANGE rather than the raw
	// "+Infinity" token that downstream consumers such as JSON
	// serialization cannot express (issue 31355).
	if math.IsInf(result, 0) {
		return 0, moerr.NewOutOfRangeNoCtxf("float64",
			"DOUBLE value is out of range in '%s(...)'", varianceName(isVar, isPop))
	}
	return result, nil
}

// varianceName returns the canonical SQL spelling for its error messages.
func varianceName(isVar, isPop bool) string {
	switch {
	case isVar && isPop:
		return "variance"
	case isVar:
		return "var_samp"
	case isPop:
		return "stddev"
	default:
		return "stddev_samp"
	}
}

func init() {
	for _, f := range []struct {
		id           int64
		isVar, isPop bool
	}{
		{AggIdOfVarPop, true, true},
		{AggIdOfVarSample, true, false},
		{AggIdOfStdDevPop, false, true},
		{AggIdOfStdDevSample, false, false},
	} {
		RegisterAggregate(f.id, func(args []types.Type) (*AggregateDef, error) {
			if len(args) != 1 {
				return nil, moerr.NewInternalErrorNoCtx("var and stddev take one argument")
			}
			return varianceDef(f.isVar, f.isPop, args[0])
		})
	}
}

// varianceDef is VAR_POP, VAR_SAMP, STDDEV_POP or STDDEV_SAMP of param.
func varianceDef(isVar, isPop bool, param types.Type) (*AggregateDef, error) {
	// typeswitch:partial var/stddev accept the numeric, BIT and YEAR arguments
	// the binder casts to; it rejects every other type
	switch param.Oid {
	case types.T_int8:
		return varianceDefOf[int8](isVar, isPop, param, numericToFloat64), nil
	case types.T_int16:
		return varianceDefOf[int16](isVar, isPop, param, numericToFloat64), nil
	case types.T_int32:
		return varianceDefOf[int32](isVar, isPop, param, numericToFloat64), nil
	case types.T_int64:
		return varianceDefOf[int64](isVar, isPop, param, numericToFloat64), nil
	case types.T_uint8:
		return varianceDefOf[uint8](isVar, isPop, param, numericToFloat64), nil
	case types.T_uint16:
		return varianceDefOf[uint16](isVar, isPop, param, numericToFloat64), nil
	case types.T_uint32:
		return varianceDefOf[uint32](isVar, isPop, param, numericToFloat64), nil
	case types.T_uint64, types.T_bit:
		return varianceDefOf[uint64](isVar, isPop, param, numericToFloat64), nil
	case types.T_year:
		return varianceDefOf[types.MoYear](isVar, isPop, param, numericToFloat64), nil
	case types.T_float32:
		return varianceDefOf[float32](isVar, isPop, param, numericToFloat64), nil
	case types.T_float64:
		return varianceDefOf[float64](isVar, isPop, param, numericToFloat64), nil
	case types.T_decimal64:
		return varianceDefOf(isVar, isPop, param, dec64ToF), nil
	case types.T_decimal128:
		return varianceDefOf(isVar, isPop, param, dec128ToF), nil
	case types.T_decimal256:
		return varianceDefOf(isVar, isPop, param, dec256ToF), nil
	}
	return nil, moerr.NewInternalErrorNoCtxf("unsupported type '%v' for var/stddev", param.Oid)
}

func varianceDefOf[A types.Ints | types.UInts | types.Floats | types.MoYear | types.Decimal64 | types.Decimal128 | types.Decimal256](
	isVar, isPop bool, param types.Type, a2f func(A, int32) float64,
) *AggregateDef {
	state := []StateColumn{
		{Type: types.T_int64.ToType(), Init: InitZero},
		{Type: types.T_float64.ToType(), Init: InitZero},
		{Type: types.T_float64.ToType(), Init: InitZero},
		{Type: types.T_int64.ToType(), Init: InitZero},
	}
	if hasExactVarianceOrigin(param.Oid) {
		state = append(state, StateColumn{Type: param, Init: InitZero})
	}
	kernel := func(s *States) varianceKernel[A] { return varianceKernel[A]{aggExec: s.ae, a2f: a2f} }
	return &AggregateDef{
		Name:   varianceName(isVar, isPop),
		Args:   []types.Type{param},
		Result: VarStdDevReturnType([]types.Type{param}),
		State:  state,
		Step: func(s *States, offset int, groups []uint64, args []*vector.Vector) error {
			return kernel(s).step(offset, groups, args)
		},
		Combine: func(dst *States, groups []uint64, src *States, srcOffset int) error {
			return kernel(dst).combine(src.ae, srcOffset, groups)
		},
		Final: func(s *States, chunk int, out *vector.Vector) error {
			st := &s.ae.state[chunk]
			cnts := vector.MustFixedColNoTypeCheck[int64](st.vecs[0])
			variances := vector.MustFixedColNoTypeCheck[float64](st.vecs[2])
			exponents := vector.MustFixedColNoTypeCheck[int64](st.vecs[3])
			return appendFinal(out, int(st.length), func(j int) (float64, bool, error) {
				switch {
				case cnts[j] == 0, cnts[j] == 1 && !isPop:
					return 0, false, nil
				case cnts[j] == 1:
					return 0, true, nil
				}
				v, err := varianceOf(isVar, isPop, variances[j], exponents[j], cnts[j])
				return v, true, err
			})
		},
	}
}
