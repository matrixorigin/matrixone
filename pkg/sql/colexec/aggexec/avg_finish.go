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

// AVG is SUM divided by COUNT. AVG keeps SUM's state, in SUM's type, and the
// number of non-NULL arguments, so the two overflow alike, and a group
// operator that runs SUM(x) and COUNT(x) anyway finishes AVG(x) from them
// (PlanGroupAggregates). A SQL division would not do: AVG has its own result
// type and rounds once, at its result scale. finishAvg is AVG's only
// finalization, used by the AVG executor and by AvgFromSum.

// avgTarget is where finishAvg writes: appended to out, or, when inPlace,
// over the sums where AVG's values are as wide as SUM's. Otherwise an
// in-place finish allocates out from mp.
type avgTarget struct {
	out     *vector.Vector
	inPlace bool
	mp      *mpool.MPool
}

// finishAvg finishes AVG over arg from sums, SUM's state over arg (or its
// result), and counts, the number of non-NULL arguments of each group: NULL
// where the count is zero.
func finishAvg(arg types.Type, sums *vector.Vector, counts []int64, t *avgTarget) error {
	rt := AvgReturnType([]types.Type{arg})
	scale := sumAvgDecimalArgScale(arg)
	// typeswitch:partial SUM's state is one of these (SumReturnType); AVG's
	// result is float64, Decimal128 or Decimal256 (AvgReturnType)
	switch sumOid := sums.GetType().Oid; {
	case rt.Oid == types.T_float64 && sumOid == types.T_float64:
		return runAvg(t, rt, sums, counts, func(sum float64, count int64) (float64, error) {
			return sum / float64(count), nil
		})
	case sumOid == types.T_int64:
		return finishNativeAvg[int64](t, rt, sums, counts)
	case sumOid == types.T_uint64:
		return finishNativeAvg[uint64](t, rt, sums, counts)
	case sumOid == types.T_decimal128 && rt.Oid == types.T_decimal128:
		return runAvg(t, rt, sums, counts, func(sum types.Decimal128, count int64) (types.Decimal128, error) {
			return decAvg(sum, count, scale, rt)
		})
	case sumOid == types.T_decimal128 && rt.Oid == types.T_decimal256:
		// An integer that carries a constant expression's precision.
		return runAvg(t, rt, sums, counts, func(sum types.Decimal128, count int64) (types.Decimal256, error) {
			return decAvg(types.Decimal256FromDecimal128(sum), count, scale, rt)
		})
	case sumOid == types.T_decimal256 && rt.Oid == types.T_decimal128:
		return runAvg(t, rt, sums, counts, func(sum types.Decimal256, count int64) (types.Decimal128, error) {
			return narrowDecimal256Avg(sum, count, scale, rt)
		})
	case sumOid == types.T_decimal256 && rt.Oid == types.T_decimal256:
		return runAvg(t, rt, sums, counts, func(sum types.Decimal256, count int64) (types.Decimal256, error) {
			return decAvg(sum, count, scale, rt)
		})
	}
	return moerr.NewInternalErrorNoCtxf("AVG of %s: unexpected SUM state %s", arg.String(), sums.GetType().String())
}

// finishNativeAvg finishes AVG from a native integer sum: a float64 AVG for
// BIT, an exact decimal otherwise.
func finishNativeAvg[T int64 | uint64](t *avgTarget, rt types.Type, sums *vector.Vector, counts []int64) error {
	// typeswitch:partial AvgReturnType of an integer is one of these
	switch rt.Oid {
	case types.T_float64:
		return runAvg(t, rt, sums, counts, func(sum T, count int64) (float64, error) {
			return float64(sum) / float64(count), nil
		})
	case types.T_decimal128:
		return runAvg(t, rt, sums, counts, func(sum T, count int64) (types.Decimal128, error) {
			return nativeIntegerAvg128(sum, count, rt)
		})
	case types.T_decimal256:
		return runAvg(t, rt, sums, counts, func(sum T, count int64) (types.Decimal256, error) {
			return decAvg(decimal256FromNativeSum(sum), count, 0, rt)
		})
	}
	return moerr.NewInternalErrorNoCtxf("AVG: unexpected result type %s", rt.String())
}

// runAvg writes avg of each row of sums to t, NULL where the count is zero.
func runAvg[S, R any](t *avgTarget, rt types.Type, sums *vector.Vector, counts []int64, avg func(S, int64) (R, error)) error {
	sumValues := vector.MustFixedColNoTypeCheck[S](sums)[:len(counts)]
	if t.inPlace {
		if values, sameWidth := any(sumValues).([]R); sameWidth {
			// A failure leaves some rows finished; the caller frees the vector.
			for i, sum := range sumValues {
				if counts[i] == 0 {
					// Growing the NULL bitmap can be refused by the pool.
					if err := sums.TrySetNull(uint64(i)); err != nil {
						return err
					}
					continue
				}
				var err error
				if values[i], err = avg(sum, counts[i]); err != nil {
					return err
				}
			}
			*sums.GetType() = rt
			t.out = sums
			return nil
		}
		t.out = vector.NewVec(rt, t.mp)
	}
	return appendFinal(t.out, len(counts), func(j int) (R, bool, error) {
		if counts[j] == 0 {
			var zero R
			return zero, false, nil
		}
		v, err := avg(sumValues[j], counts[j])
		return v, true, err
	})
}

// avgFinal is the Final of an AVG over arg whose state columns are SUM's
// state and the count.
func avgFinal(arg types.Type) FinalFunc {
	return func(s *States, chunk int, out *vector.Vector) error {
		n := s.Rows(chunk)
		counts := vector.MustFixedColNoTypeCheck[int64](s.Column(chunk, 1))[:n]
		return finishAvg(arg, s.Column(chunk, 0), counts, &avgTarget{out: out})
	}
}

// AvgFromSum returns, for each row of sums, AVG over arg given SUM over arg in
// sums and the number of non-NULL arguments in counts: NULL when the count is
// zero, otherwise the value the AVG executor returns. The caller owns the
// result, allocated from mp.
//
// With reuse the caller gives sums up: where AVG's values are as wide as
// SUM's they are written over the sums and sums itself is returned, and
// otherwise sums is freed. On an error the caller still owns sums.
func AvgFromSum(mp *mpool.MPool, arg types.Type, sums *vector.Vector, counts []int64, reuse bool) (*vector.Vector, error) {
	counts = counts[:sums.Length()]
	t := &avgTarget{inPlace: reuse, mp: mp}
	if !reuse {
		t.out = vector.NewVec(AvgReturnType([]types.Type{arg}), mp)
	}
	if err := finishAvg(arg, sums, counts, t); err != nil {
		if t.out != nil && t.out != sums {
			t.out.Free(mp)
		}
		return nil, err
	}
	if reuse && t.out != sums {
		sums.Free(mp)
	}
	return t.out, nil
}

func decimal128ToInt64(value types.Decimal128) (int64, bool) {
	if value.B64_127 != uint64(int64(value.B0_63)>>63) {
		return 0, false
	}
	return int64(value.B0_63), true
}
