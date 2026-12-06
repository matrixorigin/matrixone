// Copyright 2026 Matrix Origin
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

package aggexec

import (
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// AVG is SUM divided by COUNT: the group operator accumulates SUM(x) and the
// number of non-NULL x once each, however many of SUM(x), COUNT(x) and AVG(x)
// a query asks for, and AvgFromSum finishes AVG from the two. A SQL division
// would not do: AVG has its own result type and rounds once, at its result
// scale. AvgFromSum rebuilds the accumulator that the AVG executor keeps from
// SUM's result and applies that executor's finalization, so it returns the
// value that executor returns.

// avgFinal names the finalization of the executor makeSumAvgExec builds for
// AVG over an argument type.
type avgFinal uint8

const (
	avgFinalNone       avgFinal = iota
	avgFinalFloat               // float64 accumulator: sum / count
	avgFinalNativeInt           // int64 accumulator, exact decimal result
	avgFinalNativeUint          // uint64 accumulator, exact decimal result
	avgFinalDecimal128          // Decimal128 accumulator: decAvg
	avgFinalNarrow256           // Decimal256 accumulator, Decimal128 result
	avgFinalDecimal256          // Decimal256 accumulator: decAvg
)

// avgFromSumMaxDecimal256Width bounds the Decimal256 arguments: SUM checks
// its result against min(width+22, 65) digits, and 2^63 rows of width-digit
// values need at most width+19 of them, so SUM can fail only where AVG
// would fail too.
const avgFromSumMaxDecimal256Width = 65 - 19

// avgFinalFor returns the finalization of the executor makeSumAvgExec
// builds for AVG over arg, or avgFinalNone when AvgFromSum cannot reproduce
// it from SUM's result:
//   - an integer carrying a constant expression's precision, which only AVG's
//     binding records (avgIntegerPrecision);
//   - a Decimal256 argument too wide for SUM's result.
//
// Without that precision, AVG over an integer has a Decimal128 result.
func avgFinalFor(arg types.Type) avgFinal {
	// Only integers carry it; YEAR's width is its own.
	exprPrecision := arg.Oid.IsInteger() && arg.Width > 0 && arg.Scale >= 0
	// typeswitch:partial SUM/AVG binding casts the other numeric types to these
	switch arg.Oid {
	case types.T_float32, types.T_float64:
		return avgFinalFloat
	case types.T_int8, types.T_int16, types.T_int32, types.T_year:
		if exprPrecision {
			return avgFinalNone
		}
		return avgFinalNativeInt
	case types.T_uint8, types.T_uint16, types.T_uint32:
		if exprPrecision {
			return avgFinalNone
		}
		return avgFinalNativeUint
	case types.T_int64, types.T_uint64:
		if exprPrecision {
			return avgFinalNone
		}
		return avgFinalDecimal128
	case types.T_decimal64:
		return avgFinalDecimal128
	case types.T_decimal128:
		if !avgDecimal128UsesWideSumState(arg) {
			return avgFinalDecimal128
		}
		if AvgReturnType([]types.Type{arg}).Oid == types.T_decimal128 {
			return avgFinalNarrow256
		}
		return avgFinalDecimal256
	case types.T_decimal256:
		if arg.Width > avgFromSumMaxDecimal256Width {
			return avgFinalNone
		}
		return avgFinalDecimal256
	}
	return avgFinalNone
}

// AvgFromSumSupported reports whether AVG over arg may be computed by
// AvgFromSum from SUM over the same argument.
func AvgFromSumSupported(arg types.Type) bool {
	return avgFinalFor(arg) != avgFinalNone
}

// SumSharesAvgAccumulator reports whether SUM over arg accumulates in the
// type AVG's executor keeps its sum in, so that SUM does no more work per row
// than the AVG it replaces. It is false where SUM widens: INT32 sums in
// Decimal128 against AVG's int64, and Decimal64/Decimal128 of more than 16
// digits sum in Decimal256 against AVG's Decimal128.
func SumSharesAvgAccumulator(arg types.Type) bool {
	var accumulator types.T
	switch avgFinalFor(arg) {
	case avgFinalFloat:
		accumulator = types.T_float64
	case avgFinalNativeInt:
		accumulator = types.T_int64
	case avgFinalNativeUint:
		accumulator = types.T_uint64
	case avgFinalDecimal128:
		accumulator = types.T_decimal128
	case avgFinalNarrow256, avgFinalDecimal256:
		accumulator = types.T_decimal256
	default:
		return false
	}
	return SumReturnType([]types.Type{arg}).Oid == accumulator
}

// AvgFromSum returns, for each row of sums, AVG over arg given SUM over arg in
// sums and the number of non-NULL arguments in counts: NULL when the count is
// zero, otherwise the value AVG's executor computes from the same sum. The
// caller owns the result, allocated from mp.
//
// With reuse the caller gives sums up: where AVG's values are as wide as
// SUM's they are written over the sums and sums itself is returned, as the
// AVG executor returns its own sum vector, and otherwise sums is freed. On an
// error the caller still owns sums.
func AvgFromSum(mp *mpool.MPool, arg types.Type, sums *vector.Vector, counts []int64, reuse bool) (*vector.Vector, error) {
	if !AvgFromSumSupported(arg) {
		return nil, moerr.NewInternalErrorNoCtxf("AVG from SUM does not support %s", arg.String())
	}
	rt := AvgReturnType([]types.Type{arg})
	scale := sumAvgDecimalArgScale(arg)
	sumOid := sums.GetType().Oid
	// typeswitch:partial SumReturnType yields only these result types
	switch final := avgFinalFor(arg); {
	case final == avgFinalFloat && sumOid == types.T_float64:
		return avgFromSumRows(mp, rt, sums, counts, reuse, func(sum float64, count int64) (float64, error) {
			return sum / float64(count), nil
		})
	case final == avgFinalNativeInt && sumOid == types.T_int64:
		return avgFromNativeSum[int64](mp, rt, sums, counts, reuse)
	case final == avgFinalNativeInt && sumOid == types.T_decimal128:
		// INT32: SUM accumulates in Decimal128 where AVG keeps an int64. A
		// sum outside int64 is one AVG fails on; it gets the exact mean.
		return avgFromSumRows(mp, rt, sums, counts, reuse, func(sum types.Decimal128, count int64) (types.Decimal128, error) {
			if native, ok := decimal128ToInt64(sum); ok {
				return nativeIntegerAvg128(native, count, rt)
			}
			return decAvg(sum, count, 0, rt)
		})
	case final == avgFinalNativeUint && sumOid == types.T_uint64:
		return avgFromNativeSum[uint64](mp, rt, sums, counts, reuse)
	case final == avgFinalDecimal128 && sumOid == types.T_decimal128:
		return avgFromSumRows(mp, rt, sums, counts, reuse, func(sum types.Decimal128, count int64) (types.Decimal128, error) {
			return decAvg(sum, count, scale, rt)
		})
	case final == avgFinalDecimal128 && sumOid == types.T_decimal256:
		// SUM widens to Decimal256 where AVG keeps a Decimal128 sum.
		return avgFromSumRows(mp, rt, sums, counts, reuse, func(sum types.Decimal256, count int64) (types.Decimal128, error) {
			if narrow, ok := decimal128FromDecimal256(sum); ok {
				return decAvg(narrow, count, scale, rt)
			}
			return narrowDecimal256Avg(sum, count, scale, rt)
		})
	case final == avgFinalNarrow256 && sumOid == types.T_decimal256:
		return avgFromSumRows(mp, rt, sums, counts, reuse, func(sum types.Decimal256, count int64) (types.Decimal128, error) {
			return narrowDecimal256Avg(sum, count, scale, rt)
		})
	case final == avgFinalDecimal256 && sumOid == types.T_decimal256:
		return avgFromSumRows(mp, rt, sums, counts, reuse, func(sum types.Decimal256, count int64) (types.Decimal256, error) {
			return decAvg(sum, count, scale, rt)
		})
	}
	return nil, moerr.NewInternalErrorNoCtxf("AVG from SUM: unexpected SUM type %s for %s", sums.GetType().String(), arg.String())
}

// avgFromNativeSum finishes AVG over an integer argument whose executor
// keeps a native int64 or uint64 sum, as flushExactAvg does for its
// Decimal128 result.
func avgFromNativeSum[T int64 | uint64](mp *mpool.MPool, rt types.Type, sums *vector.Vector, counts []int64, reuse bool) (*vector.Vector, error) {
	return avgFromSumRows(mp, rt, sums, counts, reuse, func(sum T, count int64) (types.Decimal128, error) {
		return nativeIntegerAvg128(sum, count, rt)
	})
}

// avgFromSumRows builds the result of type rt, one row for each row of sums.
func avgFromSumRows[S, R any](
	mp *mpool.MPool, rt types.Type, sums *vector.Vector, counts []int64, reuse bool,
	avg func(S, int64) (R, error),
) (*vector.Vector, error) {
	rows := sums.Length()
	sumValues := vector.MustFixedColNoTypeCheck[S](sums)[:rows]
	if values, sameWidth := any(sumValues).([]R); reuse && sameWidth {
		// A failure leaves some rows finished; the caller frees the vector.
		for i, sum := range sumValues {
			if counts[i] == 0 {
				sums.GetNulls().Add(uint64(i))
				continue
			}
			var err error
			if values[i], err = avg(sum, counts[i]); err != nil {
				return nil, err
			}
		}
		*sums.GetType() = rt
		return sums, nil
	}
	result := vector.NewVec(rt, mp)
	if err := result.PreExtend(rows, mp); err != nil {
		result.Free(mp)
		return nil, err
	}
	result.SetLength(rows)
	values := vector.MustFixedColNoTypeCheck[R](result)
	for i, sum := range sumValues {
		if counts[i] == 0 {
			result.GetNulls().Add(uint64(i))
			continue
		}
		var err error
		if values[i], err = avg(sum, counts[i]); err != nil {
			result.Free(mp)
			return nil, err
		}
	}
	if reuse {
		sums.Free(mp)
	}
	return result, nil
}

func decimal128ToInt64(value types.Decimal128) (int64, bool) {
	if value.B64_127 != uint64(int64(value.B0_63)>>63) {
		return 0, false
	}
	return int64(value.B0_63), true
}
