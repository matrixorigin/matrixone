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

package function

import (
	"fmt"
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestCalendarIntervalNormalization(t *testing.T) {
	for _, tc := range []struct {
		text    string
		unit    types.IntervalType
		decimal bool
		want    int64
		state   timeIntervalState
	}{
		{"1.4", types.Day, true, 1, 0}, {"1.5", types.Day, true, 2, 0}, {"1.9", types.Day, true, 2, 0}, {"-1.5", types.Day, true, -2, 0},
		{"0.5", types.Day, true, 1, 0}, {"-0.5", types.Day, true, -1, 0}, {"1.4999999999999999999999999999999999999999", types.Day, true, 1, 0},
		{"1.5", types.Day, false, 1, 0}, {"-1.5", types.Day, false, -1, 0}, {"-0.999", types.Day, false, 0, 0},
		{"1.1234567", types.Second, true, 1123456, 0}, {"-1.1234567", types.Second, true, -1123456, 0},
		{"0.0000009", types.Second, true, 0, 0}, {"-0.0000009", types.Second, false, 0, 0},
		{"1.123456", types.Second, false, 1123456, 0}, {"1", types.Second, false, 1000000, 0},
		{"9223372036854.7758079", types.Second, true, math.MaxInt64, 0}, {"-9223372036854.7758089", types.Second, true, math.MinInt64, 0},
		{"9223372036854.775808", types.Second, true, 0, timeIntervalOverflow}, {"9223372036854775807.5", types.Day, true, 0, timeIntervalOverflow},
		{"9223372036854775807.9", types.Day, false, math.MaxInt64, 0}, {"18446744073709551616", types.Day, false, 0, timeIntervalOverflow},
		{"", types.Day, false, 0, timeIntervalInvalid}, {"NaN", types.Second, false, 0, timeIntervalInvalid}, {"1-2", types.Day, false, 0, timeIntervalInvalid},
		{"1.2.3", types.Second, false, 0, timeIntervalInvalid}, {"1.5junk", types.Second, false, 0, timeIntervalInvalid},
		// The pre-existing text digit-field grammar remains permissive.
		{"foo1", types.Day, false, 1, 0}, {".5", types.Day, false, 5, 0},
	} {
		t.Run(tc.text+tc.unit.String(), func(t *testing.T) {
			got := normalizeCalendarInterval(tc.text, tc.unit, tc.decimal)
			require.Equal(t, tc.state, got.state)
			if tc.state == timeIntervalValid {
				require.Equal(t, tc.want, got.value)
			}
		})
	}
}

func TestToCalendarIntervalTypedVectors(t *testing.T) {
	proc := testutil.NewProcess(t)
	for _, oid := range []types.T{types.T_decimal64, types.T_decimal128, types.T_decimal256} {
		for _, unit := range []types.IntervalType{types.Day, types.Second} {
			t.Run(oid.String()+unit.String(), func(t *testing.T) {
				texts := []string{"1.4", "1.5", "1.9", "-1.5", "0.5", "-0.5"}
				if unit == types.Second {
					texts = []string{"1.1234567", "-1.1234567", "0.0000009", "-0.0000009", "1.0000010", "-0.0000000"}
				}
				var input FunctionTestInput
				switch oid {
				case types.T_decimal64:
					values := make([]types.Decimal64, len(texts))
					for i, s := range texts {
						v, e := types.ParseDecimal64(s, 18, 7)
						require.NoError(t, e)
						values[i] = v
					}
					input = NewFunctionTestInput(types.New(oid, 18, 7), values, nil)
				case types.T_decimal128:
					values := make([]types.Decimal128, len(texts))
					for i, s := range texts {
						v, e := types.ParseDecimal128(s, 38, 7)
						require.NoError(t, e)
						values[i] = v
					}
					input = NewFunctionTestInput(types.New(oid, 38, 7), values, nil)
				case types.T_decimal256:
					values := make([]types.Decimal256, len(texts))
					for i, s := range texts {
						v, e := types.ParseDecimal256(s, 76, 7)
						require.NoError(t, e)
						values[i] = v
					}
					input = NewFunctionTestInput(types.New(oid, 76, 7), values, nil)
				}
				want := []int64{1, 2, 2, -2, 1, -1}
				if unit == types.Second {
					want = []int64{1123456, -1123456, 0, 0, 1000001, 0}
				}
				tc := NewFunctionTestCase(proc, []FunctionTestInput{input, NewFunctionTestConstInput(types.T_int64.ToType(), []int64{int64(unit)}, nil)}, NewFunctionTestResult(types.T_int64.ToType(), false, want, nil), ToCalendarInterval)
				ok, info := tc.RunAndFree()
				require.True(t, ok, info)
			})
		}
	}
	for _, tc := range []struct {
		name  string
		input FunctionTestInput
		unit  types.IntervalType
		want  []int64
		nulls []bool
	}{
		{"double day", NewFunctionTestInput(types.T_float64.ToType(), []float64{1.5, -1.5, math.NaN(), math.Inf(1), math.MaxFloat64, 0}, []bool{false, false, false, false, false, true}), types.Day, []int64{1, -1, 0, 0, math.MinInt64, 0}, []bool{false, false, true, true, false, true}},
		{"double second", NewFunctionTestInput(types.T_float64.ToType(), []float64{1.000009, 1.1234567, -0.0000009, -1.1234567, 1.000001}, nil), types.Second, []int64{1000009, 1123456, 0, -1123456, 1000001}, nil},
		{"float second", NewFunctionTestInput(types.T_float32.ToType(), []float32{1.000001, 1.1234567, -1.1234567}, nil), types.Second, []int64{1000000, 1123456, -1123456}, nil},
		{"text day", NewFunctionTestInput(types.T_text.ToType(), []string{"1.5", "-1.5", "bad", "9223372036854775808", "0"}, []bool{false, false, false, false, true}), types.Day, []int64{1, -1, 0, math.MinInt64, 0}, []bool{false, false, true, false, true}},
		{"constant second", NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"1.1234567"}, nil), types.Second, []int64{1123456}, nil},
		{"integer specialization", NewFunctionTestInput(types.T_int64.ToType(), []int64{1, -1, math.MaxInt64}, nil), types.Second, []int64{1000000, -1000000, math.MinInt64}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			def := NewFunctionTestCase(proc, []FunctionTestInput{tc.input, NewFunctionTestConstInput(types.T_int64.ToType(), []int64{int64(tc.unit)}, nil)}, NewFunctionTestResult(types.T_int64.ToType(), false, tc.want, tc.nulls), ToCalendarInterval)
			ok, info := def.RunAndFree()
			require.True(t, ok, info)
		})
	}
}

func TestToCalendarIntervalDecimalSecondTextEquivalence(t *testing.T) {
	proc := testutil.NewProcess(t)
	for _, oid := range []types.T{types.T_decimal64, types.T_decimal128, types.T_decimal256} {
		scales := []int32{0, 1, 6, 7, 18}
		if oid == types.T_decimal128 {
			scales = append(scales, 25, 38)
		}
		if oid == types.T_decimal256 {
			scales = append(scales, 25, 38, 63, 76)
		}
		for _, scale := range scales {
			t.Run(fmt.Sprintf("%s/scale=%d", oid, scale), func(t *testing.T) {
				reference := func(text string) int64 {
					t.Helper()
					value := normalizeCalendarInterval(text, types.Second, true)
					require.NotEqual(t, timeIntervalInvalid, value.state)
					if value.state == timeIntervalOverflow {
						return calendarIntervalOverflow
					}
					require.Equal(t, timeIntervalValid, value.state)
					return value.value
				}
				width := int32(18)
				var values any
				var wanted []int64
				switch oid {
				case types.T_decimal64:
					vals := []types.Decimal64{0, 1, types.Decimal64(1).Minus(), 19999999, types.Decimal64(19999999).Minus(), types.Decimal64(math.MaxInt64), types.Decimal64(uint64(1) << 63)}
					wanted = make([]int64, len(vals))
					for i, value := range vals {
						wanted[i] = reference(value.Format(scale))
					}
					values = vals
				case types.T_decimal128:
					width = 38
					vals := []types.Decimal128{{}, types.Decimal128FromInt64(1), types.Decimal128FromInt64(-1), types.Decimal128FromInt64(19999999), types.Decimal128FromInt64(-19999999), types.Decimal128FromInt64(math.MaxInt64), types.Decimal128FromInt64(math.MinInt64), {B0_63: uint64(1) << 63}, types.Decimal128Min, types.Decimal128Max}
					wanted = make([]int64, len(vals))
					for i, value := range vals {
						wanted[i] = reference(value.Format(scale))
					}
					values = vals
				case types.T_decimal256:
					width = 76
					vals := []types.Decimal256{{}, types.Decimal256FromInt64(1), types.Decimal256FromInt64(-1), types.Decimal256FromInt64(19999999), types.Decimal256FromInt64(-19999999), types.Decimal256FromInt64(math.MaxInt64), types.Decimal256FromInt64(math.MinInt64), {B0_63: uint64(1) << 63}, {B192_255: uint64(1) << 63}, {B0_63: math.MaxUint64, B64_127: math.MaxUint64, B128_191: math.MaxUint64, B192_255: math.MaxInt64}}
					wanted = make([]int64, len(vals))
					for i, value := range vals {
						wanted[i] = reference(value.Format(scale))
					}
					values = vals
				}
				input := NewFunctionTestInput(types.New(oid, width, scale), values, nil)
				unit := NewFunctionTestConstInput(types.T_int64.ToType(), []int64{int64(types.Second)}, nil)
				tc := NewFunctionTestCase(proc, []FunctionTestInput{input, unit}, NewFunctionTestResult(types.T_int64.ToType(), false, wanted, nil), ToCalendarInterval)
				ok, info := tc.RunAndFree()
				require.True(t, ok, info)
			})
		}
	}
}

func TestToCalendarIntervalDecimalNullAndMixedUnits(t *testing.T) {
	proc := testutil.NewProcess(t)
	for _, oid := range []types.T{types.T_decimal64, types.T_decimal128, types.T_decimal256} {
		t.Run(oid.String(), func(t *testing.T) {
			width := int32(18)
			var values any
			switch oid {
			case types.T_decimal64:
				values = []types.Decimal64{15000000, 15000000, 0, 15000000}
			case types.T_decimal128:
				width = 38
				values = []types.Decimal128{types.Decimal128FromInt64(15000000), types.Decimal128FromInt64(15000000), {}, types.Decimal128FromInt64(15000000)}
			case types.T_decimal256:
				width = 76
				values = []types.Decimal256{types.Decimal256FromInt64(15000000), types.Decimal256FromInt64(15000000), {}, types.Decimal256FromInt64(15000000)}
			}
			input := NewFunctionTestInput(types.New(oid, width, 7), values, []bool{false, false, true, false})
			units := NewFunctionTestInput(types.T_int64.ToType(), []int64{int64(types.Second), int64(types.Day), int64(types.Second), int64(types.Second)}, []bool{false, false, false, true})
			tc := NewFunctionTestCase(proc, []FunctionTestInput{input, units}, NewFunctionTestResult(types.T_int64.ToType(), false, []int64{1500000, 2, 0, 0}, []bool{false, false, true, true}), ToCalendarInterval)
			ok, info := tc.RunAndFree()
			require.True(t, ok, info)
		})
	}
}

func TestToCalendarIntervalDecimalRejectsCompoundUnit(t *testing.T) {
	proc := testutil.NewProcess(t)
	input := NewFunctionTestInput(types.New(types.T_decimal128, 38, 6), []types.Decimal128{types.Decimal128FromInt64(1500000)}, nil)
	unit := NewFunctionTestConstInput(types.T_int64.ToType(), []int64{int64(types.Minute_Second)}, nil)
	tc := NewFunctionTestCase(proc, []FunctionTestInput{input, unit}, NewFunctionTestResult(types.T_int64.ToType(), true, nil, nil), ToCalendarInterval)
	ok, info := tc.RunAndFree()
	require.True(t, ok, info)
}

// Keep the coefficient nonconstant so the benchmark measures dynamic DECIMAL
// SECOND normalization rather than constant folding or a single repeated value.
func BenchmarkToCalendarIntervalDecimalSecond(b *testing.B) {
	proc := newMemoryFunctionTestProcess(b)
	const rows = 1024
	for _, oid := range []types.T{types.T_decimal64, types.T_decimal128, types.T_decimal256} {
		b.Run(oid.String(), func(b *testing.B) {
			width := int32(18)
			wanted := make([]int64, rows)
			var values any
			switch oid {
			case types.T_decimal64:
				vals := make([]types.Decimal64, rows)
				for i := range vals {
					coefficient := int64(i%1000)*1000000 + 500000
					vals[i] = types.Decimal64(coefficient)
					wanted[i] = coefficient
				}
				values = vals
			case types.T_decimal128:
				width = 38
				vals := make([]types.Decimal128, rows)
				for i := range vals {
					coefficient := int64(i%1000)*1000000 + 500000
					vals[i] = types.Decimal128FromInt64(coefficient)
					wanted[i] = coefficient
				}
				values = vals
			case types.T_decimal256:
				width = 76
				vals := make([]types.Decimal256, rows)
				for i := range vals {
					coefficient := int64(i%1000)*1000000 + 500000
					vals[i] = types.Decimal256FromInt64(coefficient)
					wanted[i] = coefficient
				}
				values = vals
			}
			input := NewFunctionTestInput(types.New(oid, width, 6), values, nil)
			unit := NewFunctionTestConstInput(types.T_int64.ToType(), []int64{int64(types.Second)}, nil)
			tc := NewFunctionTestCase(proc, []FunctionTestInput{input, unit}, NewFunctionTestResult(types.T_int64.ToType(), false, wanted, nil), ToCalendarInterval)
			defer tc.Free()
			tc.Benchmark(b)
		})
	}
}
