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
	"fmt"
	"math"
	"math/big"
	"math/rand"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// avgFromSumArg is one argument type with a generator of its raw values.
type avgFromSumArg struct {
	typ   types.Type
	value func(rng *rand.Rand) any
}

func avgFromSumDecimalArg(oid types.T, width, scale int32) avgFromSumArg {
	typ := types.New(oid, width, scale)
	return avgFromSumArg{typ: typ, value: func(rng *rand.Rand) any {
		// Mostly random digits of the full width, sometimes an extreme.
		digits := int(width)
		if rng.Intn(4) == 0 {
			digits = 1 + rng.Intn(int(width))
		}
		v := types.Decimal256{}
		for i := 0; i < digits; i++ {
			v, _ = v.Mul256(types.Decimal256FromInt64(10))
			v, _ = v.Add256(types.Decimal256FromInt64(int64(rng.Intn(10))))
		}
		if rng.Intn(2) == 0 {
			v = v.Minus()
		}
		switch oid {
		case types.T_decimal64:
			return types.Decimal64(v.B0_63)
		case types.T_decimal128:
			return types.Decimal128{B0_63: v.B0_63, B64_127: v.B64_127}
		}
		return v
	}}
}

func avgFromSumArgs() []avgFromSumArg {
	ints := func(oid types.T, lo, hi int64) avgFromSumArg {
		return avgFromSumArg{typ: oid.ToType(), value: func(rng *rand.Rand) any {
			switch rng.Intn(8) {
			case 0:
				return lo
			case 1:
				return hi
			}
			return lo + rng.Int63n(hi-lo) + rng.Int63n(2)
		}}
	}
	decimals := []struct {
		oid    types.T
		widths [][2]int32
	}{
		{types.T_decimal64, [][2]int32{{1, 0}, {15, 2}, {16, 3}, {17, 4}, {18, 0}, {18, 18}}},
		{types.T_decimal128, [][2]int32{{16, 2}, {17, 5}, {28, 6}, {29, 10}, {34, 4}, {35, 0}, {38, 2}, {38, 38}}},
		{types.T_decimal256, [][2]int32{{39, 0}, {40, 30}, {46, 10}}},
	}
	args := make([]avgFromSumArg, 0, 28)
	args = append(args,
		ints(types.T_int8, math.MinInt8, math.MaxInt8),
		ints(types.T_int16, math.MinInt16, math.MaxInt16),
		ints(types.T_int32, math.MinInt32, math.MaxInt32),
		ints(types.T_int64, math.MinInt64/4, math.MaxInt64/4),
		ints(types.T_uint8, 0, math.MaxUint8),
		ints(types.T_uint16, 0, math.MaxUint16),
		ints(types.T_uint32, 0, math.MaxUint32),
		ints(types.T_uint64, 0, math.MaxInt64),
		ints(types.T_year, 1901, 2155),
		avgFromSumArg{typ: types.T_float32.ToType(), value: func(rng *rand.Rand) any { return (rng.Float64() - 0.5) * 1e6 }},
		avgFromSumArg{typ: types.T_float64.ToType(), value: func(rng *rand.Rand) any { return (rng.Float64() - 0.5) * 1e12 }},
	)
	for _, d := range decimals {
		for _, ws := range d.widths {
			args = append(args, avgFromSumDecimalArg(d.oid, ws[0], ws[1]))
		}
	}
	return args
}

func appendAvgFromSumValue(t *testing.T, vec *vector.Vector, typ types.Type, raw any, isNull bool, mp *mpool.MPool) {
	t.Helper()
	var err error
	// typeswitch:partial test generator covers the SUM/AVG argument types
	switch typ.Oid {
	case types.T_int8:
		err = vector.AppendFixed(vec, int8(raw.(int64)), isNull, mp)
	case types.T_int16:
		err = vector.AppendFixed(vec, int16(raw.(int64)), isNull, mp)
	case types.T_int32:
		err = vector.AppendFixed(vec, int32(raw.(int64)), isNull, mp)
	case types.T_int64:
		err = vector.AppendFixed(vec, raw.(int64), isNull, mp)
	case types.T_uint8:
		err = vector.AppendFixed(vec, uint8(raw.(int64)), isNull, mp)
	case types.T_uint16:
		err = vector.AppendFixed(vec, uint16(raw.(int64)), isNull, mp)
	case types.T_uint32:
		err = vector.AppendFixed(vec, uint32(raw.(int64)), isNull, mp)
	case types.T_uint64:
		err = vector.AppendFixed(vec, uint64(raw.(int64)), isNull, mp)
	case types.T_year:
		err = vector.AppendFixed(vec, types.MoYear(raw.(int64)), isNull, mp)
	case types.T_float32:
		err = vector.AppendFixed(vec, float32(raw.(float64)), isNull, mp)
	case types.T_float64:
		err = vector.AppendFixed(vec, raw.(float64), isNull, mp)
	case types.T_decimal64:
		err = vector.AppendFixed(vec, raw.(types.Decimal64), isNull, mp)
	case types.T_decimal128:
		err = vector.AppendFixed(vec, raw.(types.Decimal128), isNull, mp)
	case types.T_decimal256:
		err = vector.AppendFixed(vec, raw.(types.Decimal256), isNull, mp)
	default:
		t.Fatalf("unexpected type %s", typ.String())
	}
	require.NoError(t, err)
}

// flushAvgFromSumExec fills exec with input over groups and returns its one
// result vector, or the error of the fill or the flush.
func flushAvgFromSumExec(t *testing.T, exec AggFuncExec, groups int, ids []uint64, input *vector.Vector) (*vector.Vector, error) {
	t.Helper()
	require.NoError(t, exec.GroupGrow(groups))
	for offset := 0; offset < len(ids); offset += 256 {
		end := min(offset+256, len(ids))
		if err := exec.BatchFill(offset, ids[offset:end], []*vector.Vector{input}); err != nil {
			return nil, err
		}
	}
	results, err := exec.Flush()
	if err != nil {
		return nil, err
	}
	require.Len(t, results, 1)
	return results[0], nil
}

// avgFromSum runs AvgFromSum over the SUM and COUNT results.
func avgFromSum(t *testing.T, arg types.Type, sums, counts *vector.Vector, mp *mpool.MPool) (*vector.Vector, error) {
	t.Helper()
	result := vector.NewFunctionResultWrapper(AvgReturnType([]types.Type{arg}), mp)
	require.NoError(t, result.PreExtendAndReset(sums.Length()))
	if err := AvgFromSum(arg, sums, counts, result, sums.Length()); err != nil {
		result.Free()
		return nil, err
	}
	return result.GetResultVector(), nil
}

func requireSameAvgVector(t *testing.T, want, got *vector.Vector) {
	t.Helper()
	require.Equal(t, want.GetType().String(), got.GetType().String())
	require.Equal(t, want.Length(), got.Length())
	for i := 0; i < want.Length(); i++ {
		require.Equal(t, want.IsNull(uint64(i)), got.IsNull(uint64(i)), "row %d", i)
		if !want.IsNull(uint64(i)) {
			require.Equal(t, want.GetRawBytesAt(i), got.GetRawBytesAt(i), "row %d", i)
		}
	}
}

// TestAvgFromSumMatchesAvgExecutor checks that SUM and COUNT finished by
// AvgFromSum return what the AVG executor returns, value for value, across
// the argument types and the precisions where executors change.
func TestAvgFromSumMatchesAvgExecutor(t *testing.T) {
	for _, arg := range avgFromSumArgs() {
		for _, groups := range []int{1, 4, 300} {
			t.Run(fmt.Sprintf("%s/groups%d", arg.typ.String(), groups), func(t *testing.T) {
				require.True(t, AvgFromSumSupported(arg.typ))
				mp := mpool.MustNewZero()
				t.Cleanup(func() { defer mpool.DeleteMPool(mp); require.Zero(t, mp.CurrNB()) })
				rng := rand.New(rand.NewSource(int64(groups) + int64(arg.typ.Oid)*1000 + int64(arg.typ.Width)))

				const rows = 2000
				input := vector.NewVec(arg.typ, mp)
				defer input.Free(mp)
				ids := make([]uint64, rows)
				for i := 0; i < rows; i++ {
					appendAvgFromSumValue(t, input, arg.typ, arg.value(rng), rng.Intn(10) == 0, mp)
					// The last group gets no rows; every 9th row is unmatched.
					if groups == 1 || i%9 != 0 {
						ids[i] = uint64(rng.Intn(max(groups-1, 1)) + 1)
					}
				}

				avgExec := makeSumAvgExec(mp, false, AggIdOfAvg, false, arg.typ)
				defer avgExec.Free()
				sumExec := makeSumAvgExec(mp, true, AggIdOfSum, false, arg.typ)
				defer sumExec.Free()
				countExec := newCountColumnExec(mp, AggIdOfCountColumn, false, []types.Type{arg.typ})
				defer countExec.Free()

				want, wantErr := flushAvgFromSumExec(t, avgExec, groups, ids, input)
				sums, sumErr := flushAvgFromSumExec(t, sumExec, groups, ids, input)
				counts, countErr := flushAvgFromSumExec(t, countExec, groups, ids, input)
				require.NoError(t, countErr)
				defer counts.Free(mp)
				if wantErr != nil {
					// AVG failed: SUM or the finalization must fail too.
					if sumErr == nil {
						defer sums.Free(mp)
						_, err := avgFromSum(t, arg.typ, sums, counts, mp)
						require.Error(t, err, "AVG failed with %v", wantErr)
					}
					return
				}
				defer want.Free(mp)
				require.NoError(t, sumErr)
				defer sums.Free(mp)
				got, err := avgFromSum(t, arg.typ, sums, counts, mp)
				require.NoError(t, err)
				defer got.Free(mp)
				requireSameAvgVector(t, want, got)
			})
		}
	}
}

// TestAvgFromSumRoundsAtAvgScale puts a mean at, just below and just above
// half a unit of AVG's last digit, where rounding once at that scale differs
// from dividing at a finer scale and rounding again.
func TestAvgFromSumRoundsAtAvgScale(t *testing.T) {
	one := map[types.T]any{
		types.T_int32: int64(1), types.T_int64: int64(1), types.T_uint32: int64(1),
		types.T_decimal64:  types.Decimal64(1),
		types.T_decimal128: types.Decimal128{B0_63: 1},
		types.T_decimal256: types.Decimal256{B0_63: 1},
	}
	minusOne := map[types.T]any{
		types.T_int32: int64(-1), types.T_int64: int64(-1),
		types.T_decimal64:  types.Decimal64(1).Minus(),
		types.T_decimal128: types.Decimal128{B0_63: 1}.Minus(),
		types.T_decimal256: types.Decimal256{B0_63: 1}.Minus(),
	}
	args := []types.Type{
		types.T_int32.ToType(), types.T_int64.ToType(), types.T_uint32.ToType(),
		types.New(types.T_decimal64, 15, 2), types.New(types.T_decimal64, 18, 4),
		types.New(types.T_decimal128, 20, 2), types.New(types.T_decimal128, 30, 2),
		types.New(types.T_decimal128, 36, 2), types.New(types.T_decimal256, 40, 2),
	}
	for _, arg := range args {
		for _, rows := range []int{19999, 20000, 20001, 20004} {
			for _, sign := range []map[types.T]any{one, minusOne} {
				value, ok := sign[arg.Oid]
				if !ok {
					continue
				}
				t.Run(fmt.Sprintf("%s/rows%d/%v", arg.String(), rows, value), func(t *testing.T) {
					mp := mpool.MustNewZero()
					t.Cleanup(func() { defer mpool.DeleteMPool(mp); require.Zero(t, mp.CurrNB()) })
					input := vector.NewVec(arg, mp)
					defer input.Free(mp)
					zero := map[types.T]any{
						types.T_int32: int64(0), types.T_int64: int64(0), types.T_uint32: int64(0),
						types.T_decimal64: types.Decimal64(0), types.T_decimal128: types.Decimal128{},
						types.T_decimal256: types.Decimal256{},
					}[arg.Oid]
					ids := make([]uint64, rows)
					for i := range ids {
						v := zero
						if i == 0 {
							v = value
						}
						appendAvgFromSumValue(t, input, arg, v, false, mp)
						ids[i] = 1
					}
					avgExec := makeSumAvgExec(mp, false, AggIdOfAvg, false, arg)
					defer avgExec.Free()
					sumExec := makeSumAvgExec(mp, true, AggIdOfSum, false, arg)
					defer sumExec.Free()
					countExec := newCountColumnExec(mp, AggIdOfCountColumn, false, []types.Type{arg})
					defer countExec.Free()
					want, err := flushAvgFromSumExec(t, avgExec, 1, ids, input)
					require.NoError(t, err)
					defer want.Free(mp)
					sums, err := flushAvgFromSumExec(t, sumExec, 1, ids, input)
					require.NoError(t, err)
					defer sums.Free(mp)
					counts, err := flushAvgFromSumExec(t, countExec, 1, ids, input)
					require.NoError(t, err)
					defer counts.Free(mp)
					got, err := avgFromSum(t, arg, sums, counts, mp)
					require.NoError(t, err)
					defer got.Free(mp)
					requireSameAvgVector(t, want, got)
				})
			}
		}
	}
}

// TestSumSharesAvgAccumulator checks the predicate against the executors:
// SUM shares AVG's accumulator exactly when the first state vectors of their
// executors have the same type.
func TestSumSharesAvgAccumulator(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	// stateTypes is unexported, in the aggInfo every executor embeds.
	firstState := func(exec AggFuncExec) types.T {
		return types.T(reflect.ValueOf(exec).Elem().FieldByName("stateTypes").Index(0).FieldByName("Oid").Uint())
	}
	outcomes := map[bool]int{}
	for _, arg := range avgFromSumArgs() {
		sumExec := makeSumAvgExec(mp, true, AggIdOfSum, false, arg.typ)
		avgExec := makeSumAvgExec(mp, false, AggIdOfAvg, false, arg.typ)
		want := firstState(sumExec) == firstState(avgExec)
		require.Equal(t, want, SumSharesAvgAccumulator(arg.typ), arg.typ.String())
		outcomes[want]++
		sumExec.Free()
		avgExec.Free()
	}
	// SUM widens for INT32, Decimal64 of 17-18 digits and Decimal128 of
	// 17-28 digits: six of the arguments.
	require.Equal(t, 6, outcomes[false])
	require.Equal(t, 22, outcomes[true])
}

// TestAvgFromSumDividesRoundsTheExactQuotientOnce: where the predicate holds,
// AvgFromSum must be SUM's result divided by the count, computed exactly and
// rounded once, half away from zero, at AVG's scale. An engine that finishes
// AVG with one exact division into AVG's type (Sirius) then returns the same
// value. The predicate must hold for every decimal whose SUM is no wider than
// AVG's result and for the 64-bit integers, and for nothing else.
func TestAvgFromSumDividesRoundsTheExactQuotientOnce(t *testing.T) {
	bits := map[types.T]int{types.T_decimal64: 64, types.T_decimal128: 128, types.T_decimal256: 256}
	rng := rand.New(rand.NewSource(42))
	divides := 0
	for _, arg := range avgFromSumArgs() {
		sumType := SumReturnType([]types.Type{arg.typ})
		avgType := AvgReturnType([]types.Type{arg.typ})
		integer64 := arg.typ.Oid == types.T_int64 || arg.typ.Oid == types.T_uint64
		want := (arg.typ.Oid.IsDecimal() || integer64) && sumType.Oid.IsDecimal() && bits[avgType.Oid] >= bits[sumType.Oid]
		require.Equal(t, want, AvgFromSumDivides(arg.typ), arg.typ.String())
		if !want {
			continue
		}
		divides++
		t.Run(arg.typ.String(), func(t *testing.T) {
			mp := mpool.MustNewZero()
			t.Cleanup(func() { defer mpool.DeleteMPool(mp); require.Zero(t, mp.CurrNB()) })
			sums, counts := vector.NewVec(sumType, mp), vector.NewVec(types.T_int64.ToType(), mp)
			defer sums.Free(mp)
			defer counts.Free(mp)
			// A sum of count values of arg: its mean has at most arg's
			// digits, so it has at most that many plus count's. Count 2
			// makes half-unit quotients.
			argDigits := arg.typ.Width
			if !arg.typ.Oid.IsDecimal() {
				argDigits = 18
			}
			var texts []string
			for i := 0; i < 400; i++ {
				count := int64(2)
				if rng.Intn(2) == 0 {
					count = 1 + rng.Int63n(math.MaxInt64/2)
				}
				digits := min(sumType.Width, argDigits+int32(len(strconv.FormatInt(count, 10)))-1)
				n := 1 + rng.Int31n(digits)
				text := make([]byte, 0, n+2)
				if rng.Intn(2) == 0 {
					text = append(text, '-')
				}
				for j := int32(0); j < n; j++ {
					text = append(text, byte('0'+rng.Intn(10)))
				}
				coefficient := string(text)
				if sumType.Scale > 0 {
					digitsOnly := strings.TrimPrefix(coefficient, "-")
					for int32(len(digitsOnly)) <= sumType.Scale {
						digitsOnly = "0" + digitsOnly
					}
					point := int32(len(digitsOnly)) - sumType.Scale
					coefficient = strings.Repeat("-", len(coefficient)-len(strings.TrimPrefix(coefficient, "-"))) +
						digitsOnly[:point] + "." + digitsOnly[point:]
				}
				var err error
				if sumType.Oid == types.T_decimal128 {
					var d types.Decimal128
					d, err = types.ParseDecimal128(coefficient, sumType.Width, sumType.Scale)
					require.NoError(t, err, coefficient)
					require.NoError(t, vector.AppendFixed(sums, d, false, mp))
				} else {
					var d types.Decimal256
					d, err = types.ParseDecimal256(coefficient, sumType.Width, sumType.Scale)
					require.NoError(t, err, coefficient)
					require.NoError(t, vector.AppendFixed(sums, d, false, mp))
				}
				require.NoError(t, vector.AppendFixed(counts, count, false, mp))
				texts = append(texts, coefficient)
			}
			got, err := avgFromSum(t, arg.typ, sums, counts, mp)
			require.NoError(t, err)
			defer got.Free(mp)
			countValues := vector.MustFixedColWithTypeCheck[int64](counts)
			for i, text := range texts {
				quotient, ok := new(big.Rat).SetString(text)
				require.True(t, ok, text)
				quotient.Quo(quotient, new(big.Rat).SetInt64(countValues[i]))
				want := roundHalfAwayFromZero(quotient, avgType.Scale)
				var value string
				if avgType.Oid == types.T_decimal128 {
					value = vector.MustFixedColWithTypeCheck[types.Decimal128](got)[i].Format(avgType.Scale)
				} else {
					value = vector.MustFixedColWithTypeCheck[types.Decimal256](got)[i].Format(avgType.Scale)
				}
				require.Equal(t, want, value, "%s / %d", text, countValues[i])
			}
		})
	}
	// INT64, UINT64, Decimal64 of up to 16 digits, Decimal128 of up to 16
	// digits or with a Decimal256 result (35-38 here), and every Decimal256.
	require.Equal(t, 12, divides)
}

// roundHalfAwayFromZero formats q with scale digits after the point, rounding
// half away from zero, as Decimal.Format prints it.
func roundHalfAwayFromZero(q *big.Rat, scale int32) string {
	shift := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(scale)), nil)
	scaled := new(big.Rat).Mul(q, new(big.Rat).SetInt(shift))
	num, den := scaled.Num(), scaled.Denom()
	quo, rem := new(big.Int).QuoRem(new(big.Int).Abs(num), den, new(big.Int))
	if new(big.Int).Mul(rem, big.NewInt(2)).Cmp(den) >= 0 {
		quo.Add(quo, big.NewInt(1))
	}
	digits := quo.String()
	if scale > 0 {
		if pad := int(scale) + 1 - len(digits); pad > 0 {
			digits = strings.Repeat("0", pad) + digits
		}
		digits = digits[:len(digits)-int(scale)] + "." + digits[len(digits)-int(scale):]
	}
	if num.Sign() < 0 && quo.Sign() != 0 {
		digits = "-" + digits
	}
	return digits
}
