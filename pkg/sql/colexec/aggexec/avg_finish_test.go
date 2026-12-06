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
	"math/rand"
	"reflect"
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
	return AvgFromSum(mp, arg, sums, vector.MustFixedColNoTypeCheck[int64](counts), false)
}

func requireSameAvgVector(t *testing.T, want, got *vector.Vector) {
	t.Helper()
	wantType, gotType := want.GetType(), got.GetType()
	require.Equal(t, []any{wantType.Oid, wantType.Width, wantType.Scale}, []any{gotType.Oid, gotType.Width, gotType.Scale})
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
				got, err := avgFromSum(t, arg.typ, sums, counts, mp)
				require.NoError(t, err)
				defer got.Free(mp)
				requireSameAvgVector(t, want, got)
				// Given the sums up, it returns the same values and leaves
				// one vector: the sums overwritten, or a new one with the
				// sums freed (the cleanup checks that nothing is left).
				reused, err := AvgFromSum(mp, arg.typ, sums, vector.MustFixedColNoTypeCheck[int64](counts), true)
				require.NoError(t, err)
				defer reused.Free(mp)
				requireSameAvgVector(t, want, reused)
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

// TestAvgFromSumIsNullWithoutValues: the count decides, whatever the sum
// vector says, and both when the result is a new vector and when it is
// written over the sums.
func TestAvgFromSumIsNullWithoutValues(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	arg := types.New(types.T_decimal64, 15, 2)
	for _, reuse := range []bool{false, true} {
		sums := vector.NewVec(SumReturnType([]types.Type{arg}), mp)
		require.NoError(t, vector.AppendFixedList(sums, []types.Decimal128{{B0_63: 700}, {B0_63: 900}}, nil, mp))
		result, err := AvgFromSum(mp, arg, sums, []int64{0, 2}, reuse)
		require.NoError(t, err)
		require.True(t, result.IsNull(0))
		require.False(t, result.IsNull(1))
		// 9.00 / 2 at AVG's scale of 6.
		require.Equal(t, types.Decimal128{B0_63: 4500000}, vector.MustFixedColNoTypeCheck[types.Decimal128](result)[1])
		result.Free(mp)
		if !reuse {
			sums.Free(mp)
		}
		require.Zero(t, mp.CurrNB())
	}
}
