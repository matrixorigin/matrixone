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

package function

import (
	"fmt"
	"math"
	"strconv"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func integerDecimalCastTarget(t types.Type) any {
	switch t.Oid {
	case types.T_decimal64:
		return []types.Decimal64{}
	case types.T_decimal128:
		return []types.Decimal128{}
	default:
		return []types.Decimal256{}
	}
}

// Issue #34559 (backport of #30367/#30639): integer sources assigned to
// DECIMAL(p,s) must obey the declared precision exactly like string and
// decimal sources. They used to be scaled into the carrier without a width
// check, so 1101 was stored into DECIMAL(1,0).
func TestIntToDecimalWidthContract(t *testing.T) {
	proc := testutil.NewProcess(t)
	wide128, err := types.ParseDecimal128("9", 38, 37)
	require.NoError(t, err)
	wide256, err := types.ParseDecimal256("9", 76, 75)
	require.NoError(t, err)
	for _, tc := range []struct {
		name           string
		source, target types.Type
		values, want   any
		nulls          []bool
		wantErr        string
	}{
		{name: "issue34559_int32_to_decimal64_1_0_reject",
			source: types.T_int32.ToType(), target: types.New(types.T_decimal64, 1, 0),
			values: []int32{1101}, wantErr: "1101 beyond the range, can't be converted to Decimal64(1,0)."},
		{name: "issue34559_negative_int32_to_decimal64_1_0_reject",
			source: types.T_int32.ToType(), target: types.New(types.T_decimal64, 1, 0),
			values: []int32{-1102}, wantErr: "-1102 beyond the range, can't be converted to Decimal64(1,0)."},
		{name: "issue34559_decimal64_1_0_boundary_accept",
			source: types.T_int32.ToType(), target: types.New(types.T_decimal64, 1, 0),
			values: []int32{-9, 0, 9, 0}, nulls: []bool{false, false, false, true},
			want: []types.Decimal64{types.Decimal64(9).Minus(), 0, 9, 0}},
		{name: "issue34559_decimal64_1_0_first_outside_reject",
			source: types.T_int8.ToType(), target: types.New(types.T_decimal64, 1, 0),
			values: []int8{9, 10}, wantErr: "Decimal64(1,0)"},
		{name: "scaled_int32_to_decimal64_2_2_reject",
			source: types.T_int32.ToType(), target: types.New(types.T_decimal64, 2, 2),
			values: []int32{1}, wantErr: "Decimal64(2,2)"},
		{name: "scaled_int16_negative_boundary_accept",
			source: types.T_int16.ToType(), target: types.New(types.T_decimal64, 4, 2),
			values: []int16{-99, 99}, want: []types.Decimal64{types.Decimal64(9900).Minus(), 9900}},
		{name: "scaled_int16_negative_boundary_reject",
			source: types.T_int16.ToType(), target: types.New(types.T_decimal64, 4, 2),
			values: []int16{-100}, wantErr: "Decimal64(4,2)"},
		{name: "decimal64_18_2_boundary_accept",
			source: types.T_int64.ToType(), target: types.New(types.T_decimal64, 18, 2),
			values: []int64{9999999999999999}, want: []types.Decimal64{999999999999999900}},
		{name: "decimal64_18_2_reject",
			source: types.T_int64.ToType(), target: types.New(types.T_decimal64, 18, 2),
			values: []int64{10000000000000000}, wantErr: "Decimal64(18,2)"},
		{name: "int64_max_decimal64_18_0_reject",
			source: types.T_int64.ToType(), target: types.New(types.T_decimal64, 18, 0),
			values: []int64{math.MaxInt64}, wantErr: "Decimal64(18,0)"},
		{name: "uint64_max_decimal64_does_not_wrap",
			source: types.T_uint64.ToType(), target: types.New(types.T_decimal64, 18, 0),
			values: []uint64{math.MaxUint64}, wantErr: "18446744073709551615 beyond the range"},
		{name: "bit_decimal64_18_0_reject",
			source: types.New(types.T_bit, 64, 0), target: types.New(types.T_decimal64, 18, 0),
			values: []uint64{1000000000000000000}, wantErr: "Decimal64(18,0)"},
		{name: "scale_overflow_is_reported",
			source: types.T_int64.ToType(), target: types.New(types.T_decimal64, 18, 18),
			values: []int64{1 << 62}, wantErr: "Decimal64(18,18)"},
		{name: "decimal64_18_1_positive_sign_wrap",
			source: types.T_int64.ToType(), target: types.New(types.T_decimal64, 18, 1),
			values: []int64{1844674407370955161}, wantErr: "Decimal64(18,1)"},
		{name: "decimal64_18_1_negative_sign_wrap",
			source: types.T_int64.ToType(), target: types.New(types.T_decimal64, 18, 1),
			values: []int64{-1844674407370955161}, wantErr: "Decimal64(18,1)"},
		{name: "decimal64_18_1_unsigned_sign_wrap",
			source: types.T_uint64.ToType(), target: types.New(types.T_decimal64, 18, 1),
			values: []uint64{1844674407370955161}, wantErr: "Decimal64(18,1)"},
		{name: "decimal64_18_1_bit_sign_wrap",
			source: types.New(types.T_bit, 64, 0), target: types.New(types.T_decimal64, 18, 1),
			values: []uint64{1844674407370955161}, wantErr: "Decimal64(18,1)"},
		{name: "decimal64_undeclared_width_scaled_overflow",
			source: types.T_int64.ToType(), target: types.New(types.T_decimal64, 0, 16),
			values: []int64{1844}, wantErr: "Decimal64 scale overflow"},
		{name: "decimal64_undeclared_width_scaled_fit",
			source: types.T_int64.ToType(), target: types.New(types.T_decimal64, 0, 16),
			values: []int64{0, 922, -922}, want: []types.Decimal64{0, 9220000000000000000, types.Decimal64(9220000000000000000).Minus()}},
		{name: "decimal64_min_int64",
			source: types.T_int64.ToType(), target: types.New(types.T_decimal64, 18, 1),
			values: []int64{math.MinInt64}, wantErr: "Decimal64(18,1)"},
		{name: "decimal64_scale_greater_than_width_accept_zero",
			source: types.T_uint64.ToType(), target: types.New(types.T_decimal64, 9, 10),
			values: []uint64{0}, want: []types.Decimal64{0}},
		{name: "decimal64_scale_greater_than_width_reject_nonzero",
			source: types.T_uint64.ToType(), target: types.New(types.T_decimal64, 9, 10),
			values: []uint64{1}, wantErr: "Decimal64(9,10)"},
		{name: "decimal128_38_25_unsigned_carrier_overflow",
			source: types.T_uint64.ToType(), target: types.New(types.T_decimal128, 38, 25),
			values: []uint64{math.MaxUint64}, wantErr: "Decimal128(38,25)"},
		{name: "decimal128_38_38_signed_sign_bit",
			source: types.T_int64.ToType(), target: types.New(types.T_decimal128, 38, 38),
			values: []int64{-2}, wantErr: "Decimal128(38,38)"},
		{name: "decimal128_38_38_bit_sign_bit",
			source: types.New(types.T_bit, 8, 0), target: types.New(types.T_decimal128, 38, 38),
			values: []uint64{2}, wantErr: "Decimal128(38,38)"},
		{name: "decimal256_76_76_signed_sign_bit",
			source: types.T_int64.ToType(), target: types.New(types.T_decimal256, 76, 76),
			values: []int64{-6}, wantErr: "Decimal256(76,76)"},
		{name: "decimal256_76_76_unsigned_sign_bit",
			source: types.T_uint64.ToType(), target: types.New(types.T_decimal256, 76, 76),
			values: []uint64{6}, wantErr: "Decimal256(76,76)"},
		{name: "decimal256_76_76_bit_carrier_overflow",
			source: types.New(types.T_bit, 8, 0), target: types.New(types.T_decimal256, 76, 76),
			values: []uint64{12}, wantErr: "Decimal256(76,76)"},
		{name: "int64_max_decimal128_19_0_accept",
			source: types.T_int64.ToType(), target: types.New(types.T_decimal128, 19, 0),
			values: []int64{math.MaxInt64}, want: []types.Decimal128{{B0_63: math.MaxInt64}}},
		{name: "uint64_max_decimal128_20_0_accept",
			source: types.T_uint64.ToType(), target: types.New(types.T_decimal128, 20, 0),
			values: []uint64{math.MaxUint64}, want: []types.Decimal128{{B0_63: math.MaxUint64}}},
		{name: "uint64_max_decimal128_19_0_reject",
			source: types.T_uint64.ToType(), target: types.New(types.T_decimal128, 19, 0),
			values: []uint64{math.MaxUint64}, wantErr: "Decimal128(19,0)"},
		{name: "decimal128_38_2_accepts_uint64_domain",
			source: types.T_uint64.ToType(), target: types.New(types.T_decimal128, 38, 2),
			values: []uint64{math.MaxUint64}, want: []types.Decimal128{{B0_63: 18446744073709551516, B64_127: 99}}},
		{name: "decimal128_38_37_signed_accept",
			source: types.T_int64.ToType(), target: types.New(types.T_decimal128, 38, 37),
			values: []int64{9, -9, 0, 0}, nulls: []bool{false, false, false, true},
			want: []types.Decimal128{wide128, wide128.Minus(), {}, {}}},
		{name: "decimal128_38_37_signed_positive_reject",
			source: types.T_int64.ToType(), target: types.New(types.T_decimal128, 38, 37),
			values: []int64{9, 10}, wantErr: "Decimal128(38,37)"},
		{name: "decimal128_38_37_signed_negative_reject",
			source: types.T_int64.ToType(), target: types.New(types.T_decimal128, 38, 37),
			values: []int64{-9, -10}, wantErr: "Decimal128(38,37)"},
		{name: "decimal128_38_37_unsigned_reject",
			source: types.T_uint64.ToType(), target: types.New(types.T_decimal128, 38, 37),
			values: []uint64{9, 10}, wantErr: "Decimal128(38,37)"},
		{name: "decimal256_76_75_signed_accept",
			source: types.T_int64.ToType(), target: types.New(types.T_decimal256, 76, 75),
			values: []int64{9, -9, 0, 0}, nulls: []bool{false, false, false, true},
			want: []types.Decimal256{wide256, wide256.Minus(), {}, {}}},
		{name: "decimal256_76_75_signed_negative_reject",
			source: types.T_int64.ToType(), target: types.New(types.T_decimal256, 76, 75),
			values: []int64{-9, -10}, wantErr: "Decimal256(76,75)"},
		{name: "decimal256_76_75_unsigned_reject",
			source: types.T_uint64.ToType(), target: types.New(types.T_decimal256, 76, 75),
			values: []uint64{9, 10}, wantErr: "Decimal256(76,75)"},
		{name: "decimal256_10_2_reject",
			source: types.T_int64.ToType(), target: types.New(types.T_decimal256, 10, 2),
			values: []int64{12345678901}, wantErr: "Decimal256(10,2)"},
		// A zero width marks a synthesized cast without declared precision
		// (for example the binder's unary-minus uint64 -> decimal128 promotion).
		{name: "zero_width_decimal128_is_not_bounded",
			source: types.T_uint64.ToType(), target: types.New(types.T_decimal128, 0, 0),
			values: []uint64{math.MaxUint64}, want: []types.Decimal128{{B0_63: math.MaxUint64}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fc := NewFunctionTestCase(proc,
				[]FunctionTestInput{
					NewFunctionTestInput(tc.source, tc.values, tc.nulls),
					NewFunctionTestInput(tc.target, integerDecimalCastTarget(tc.target), nil),
				},
				NewFunctionTestResult(tc.target, tc.want == nil, tc.want, tc.nulls),
				NewCast)
			defer fc.Free()
			if tc.want == nil {
				require.NoError(t, fc.result.PreExtendAndReset(fc.fnLength))
				_, err := fc.DebugRun()
				require.Error(t, err)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "error %v", err)
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			ok, info := fc.Run()
			require.True(t, ok, info)
		})
	}
}

func TestIntToDecimalScaledSourceTypes(t *testing.T) {
	proc := testutil.NewProcess(t)
	d128, err := types.ParseDecimal128("9", 38, 37)
	require.NoError(t, err)
	d256, err := types.ParseDecimal256("9", 65, 64)
	require.NoError(t, err)

	for _, dest := range []struct {
		typ  types.Type
		want any
	}{
		{types.New(types.T_decimal64, 16, 15), []types.Decimal64{9_000_000_000_000_000, 0}},
		{types.New(types.T_decimal128, 38, 37), []types.Decimal128{d128, {}}},
		{types.New(types.T_decimal256, 65, 64), []types.Decimal256{d256, {}}},
	} {
		for _, source := range []struct {
			typ    types.Type
			values any // 9 fits, 10 is the first integer outside the range
		}{
			{types.T_int8.ToType(), []int8{9, 10}},
			{types.T_int16.ToType(), []int16{9, 10}},
			{types.T_int32.ToType(), []int32{9, 10}},
			{types.T_int64.ToType(), []int64{9, 10}},
			{types.T_uint8.ToType(), []uint8{9, 10}},
			{types.T_uint16.ToType(), []uint16{9, 10}},
			{types.T_uint32.ToType(), []uint32{9, 10}},
			{types.T_uint64.ToType(), []uint64{9, 10}},
			{types.New(types.T_bit, 8, 0), []uint64{9, 10}},
			{types.T_enum.ToType(), []types.Enum{9, 10}},
		} {
			t.Run(fmt.Sprintf("%s_to_%s", source.typ.Oid, dest.typ.Oid), func(t *testing.T) {
				target := NewFunctionTestInput(dest.typ, integerDecimalCastTarget(dest.typ), nil)
				nulls := []bool{false, true}
				fit := NewFunctionTestCase(proc,
					[]FunctionTestInput{NewFunctionTestInput(source.typ, source.values, nulls), target},
					NewFunctionTestResult(dest.typ, false, dest.want, nulls), NewCast)
				defer fit.Free()
				ok, info := fit.Run()
				require.True(t, ok, info)

				overflow := NewFunctionTestCase(proc,
					[]FunctionTestInput{NewFunctionTestInput(source.typ, source.values, nil), target},
					NewFunctionTestResult(dest.typ, true, nil, nil), NewCast)
				defer overflow.Free()
				require.NoError(t, overflow.result.PreExtendAndReset(overflow.fnLength))
				_, err := overflow.DebugRun()
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "error %v", err)
				require.ErrorContains(t, err, "10 beyond the range")
			})
		}
	}
}

func TestBinaryLiteralDecimalAssignment(t *testing.T) {
	proc := testutil.NewProcess(t)
	for _, oid := range []types.T{types.T_decimal64, types.T_decimal128, types.T_decimal256} {
		for _, tc := range []struct {
			name   string
			target types.Type
			input  []string
			want   []string
			cast   fEvalFn
		}{
			{"scaled", types.New(oid, 4, 2), []string{"\x09", "\x00\x09"}, []string{"9.00", "9.00"}, NewCast},
			{"zero", types.New(oid, 2, 2), []string{"\x00", string(make([]byte, 40))}, []string{"0.00", "0.00"}, NewCast},
			{"mixed batch over width", types.New(oid, 1, 0), []string{"\x09", "\x0a"}, nil, NewCast},
			{"no integral digits", types.New(oid, 2, 2), []string{"\x01"}, nil, NewCast},
			{"oversized", types.New(oid, 1, 0), []string{"\x01" + string(make([]byte, 32))}, nil, NewCast},
			{"explicit oversized", types.New(oid, 4, 2), []string{"\x01" + string(make([]byte, 32))}, nil, NewExplicitCast},
			{"explicit sign bit", types.New(oid, 4, 2), []string{"\x80" + string(make([]byte, 31))}, nil, NewExplicitCast},
			{"explicit empty", types.New(oid, 4, 2), []string{""}, nil, NewExplicitCast},
			{"explicit clamp", types.New(oid, 1, 0), []string{"\x0a"}, []string{"9"}, NewExplicitCast},
		} {
			t.Run(oid.String()+"/"+tc.name, func(t *testing.T) {
				want := tc.want
				if want == nil {
					want = []string{}
				}
				fc := NewFunctionTestCase(proc, []FunctionTestInput{
					NewFunctionTestInput(types.T_varchar.ToType(), tc.input, nil),
					NewFunctionTestInput(tc.target, integerDecimalCastTarget(tc.target), nil),
				}, NewFunctionTestResult(tc.target, tc.want == nil, decimalTestValues(t, tc.target, want...), nil), tc.cast)
				defer fc.Free()
				fc.parameters[0].SetIsBin(true)
				if tc.want == nil {
					require.NoError(t, fc.result.PreExtendAndReset(fc.fnLength))
					_, err := fc.DebugRun()
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "%v", err)
					return
				}
				ok, info := fc.Run()
				require.True(t, ok, info)
			})
		}
	}
}

func TestSameScaleDecimalNarrowing(t *testing.T) {
	proc := testutil.NewProcess(t)
	for _, pair := range [][2]types.T{
		{types.T_decimal64, types.T_decimal64}, {types.T_decimal64, types.T_decimal128},
		{types.T_decimal128, types.T_decimal64}, {types.T_decimal128, types.T_decimal128},
		{types.T_decimal256, types.T_decimal128}, {types.T_decimal256, types.T_decimal256},
		{types.T_decimal64, types.T_decimal256}, {types.T_decimal128, types.T_decimal256},
		{types.T_decimal256, types.T_decimal64},
	} {
		for _, width := range []int32{0, 5} {
			t.Run(fmt.Sprintf("%s/%s/width%d", pair[0], pair[1], width), func(t *testing.T) {
				source, target := types.New(pair[0], width, 2), types.New(pair[1], 4, 2)
				valType := types.New(pair[0], 5, 2)
				for _, value := range []string{"99.99", "-99.99", "100.00", "-100.00"} {
					outside := value == "100.00" || value == "-100.00"
					var want any
					if !outside {
						want = decimalTestValues(t, target, value)
					}
					fc := NewFunctionTestCase(proc, []FunctionTestInput{
						NewFunctionTestInput(source, decimalTestValues(t, valType, value), nil),
						NewFunctionTestInput(target, integerDecimalCastTarget(target), nil),
					}, NewFunctionTestResult(target, outside, want, nil), NewCast)
					if outside {
						require.NoError(t, fc.result.PreExtendAndReset(fc.fnLength))
						_, err := fc.DebugRun()
						require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "%v", err)
					} else {
						ok, info := fc.Run()
						require.True(t, ok, info)
					}
					require.Equal(t, source, *fc.parameters[0].GetType())
					fc.Free()
				}
			})
		}
	}
}

func TestDecimalNarrowingSelectionAndConstNull(t *testing.T) {
	proc := testutil.NewProcess(t)
	source := types.New(types.T_decimal256, 65, 2)
	target := types.New(types.T_decimal64, 4, 2)
	fc := NewFunctionTestCase(proc, []FunctionTestInput{
		NewFunctionTestInput(source, decimalTestValues(t, source, "99.99", "100.00"), nil),
		NewFunctionTestInput(target, integerDecimalCastTarget(target), nil),
	}, NewFunctionTestResult(target, false, decimalTestValues(t, target, "99.99", "0.00"), []bool{false, true}), NewCast).
		WithSelectList(&FunctionSelectList{AnyNull: true, SelectList: []bool{true, false}})
	defer fc.Free()
	ok, detail := fc.Run()
	require.True(t, ok, detail)
	require.Equal(t, source, *fc.parameters[0].GetType())

	null := vector.NewConstNull(source, 3, proc.Mp())
	defer null.Free(proc.Mp())
	result := vector.NewFunctionResultWrapper(target, proc.Mp())
	defer result.Free()
	require.NoError(t, result.PreExtendAndReset(3))
	require.NoError(t, NewCast([]*vector.Vector{null, fc.parameters[1]}, result, proc, 3, nil))
	for i := range 3 {
		require.True(t, result.GetResultVector().IsNull(uint64(i)))
	}
}

func decimalIntegerSourceDigits(t types.Type) int32 {
	digits, _ := IntegerDecimalDigits(t)
	return digits
}

// BIT(n) holds 0..2^n-1. Its decimal domain follows the declared width
// instead of always assuming UINT64's 20 digits.
func TestIntegerDecimalDigitsFollowBitWidth(t *testing.T) {
	for width := int32(1); width <= types.MaxBitLen; width++ {
		maxValue := uint64(math.MaxUint64) >> (types.MaxBitLen - width)
		digits, ok := IntegerDecimalDigits(types.New(types.T_bit, width, 0))
		require.True(t, ok)
		require.Equal(t, int32(len(strconv.FormatUint(maxValue, 10))), digits, "BIT(%d)", width)
	}
	for width, want := range map[int32]int32{1: 1, 3: 1, 4: 2, 8: 3, 10: 4, 16: 5, 32: 10, 63: 19, 64: 20} {
		got, _ := IntegerDecimalDigits(types.New(types.T_bit, width, 0))
		require.Equal(t, want, got, "BIT(%d)", width)
	}
	// An undeclared or invalid width keeps the full 64-bit domain.
	for _, width := range []int32{0, -1, 65, math.MaxInt32} {
		got, ok := IntegerDecimalDigits(types.New(types.T_bit, width, 0))
		require.True(t, ok)
		require.Equal(t, int32(20), got, "BIT width %d", width)
	}
	got, _ := IntegerDecimalDigits(types.T_bit.ToType())
	require.Equal(t, int32(20), got)

	for _, oid := range []types.T{types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64} {
		got, ok := IntegerDecimalDigits(oid.ToType())
		require.True(t, ok)
		require.Equal(t, integerIntegralWidth(oid), got, "%s", oid)
	}
	for _, typ := range []types.Type{types.New(types.T_decimal64, 18, 2), types.T_float64.ToType(),
		types.T_varchar.ToType(), types.New(types.T_time, 0, 0)} {
		_, ok := IntegerDecimalDigits(typ)
		require.False(t, ok, "%s", typ.Oid)
	}
}

// decimalTestValues parses decimal text into the vector value slice of target.
func decimalTestValues(t *testing.T, target types.Type, values ...string) any {
	t.Helper()
	switch target.Oid {
	case types.T_decimal64:
		out := make([]types.Decimal64, len(values))
		for i, s := range values {
			var err error
			out[i], err = types.ParseDecimal64(s, target.Width, target.Scale)
			require.NoError(t, err)
		}
		return out
	case types.T_decimal128:
		out := make([]types.Decimal128, len(values))
		for i, s := range values {
			var err error
			out[i], err = types.ParseDecimal128(s, target.Width, target.Scale)
			require.NoError(t, err)
		}
		return out
	case types.T_decimal256:
		out := make([]types.Decimal256, len(values))
		for i, s := range values {
			var err error
			out[i], err = types.ParseDecimal256(s, target.Width, target.Scale)
			require.NoError(t, err)
		}
		return out
	default:
		t.Fatalf("unexpected decimal target %s", target.Oid)
		return nil
	}
}

// The width check makes every integer -> DECIMAL cast enforce its target
// precision, so synthesized (non-assignment) targets must hold the integer
// operand's full domain. Before the backport, comparisons and arithmetic
// with TIME/DATETIME/TIMESTAMP/DECIMAL64 synthesized BIGINT/UINT64/BIT as
// DECIMAL64(18,0), which would now reject in-domain values.
func TestSynthesizedIntegerDecimalTargetsHoldDomain(t *testing.T) {
	integers := []types.Type{
		types.T_int32.ToType(), types.T_int64.ToType(), types.T_uint32.ToType(),
		types.T_uint64.ToType(), types.New(types.T_bit, 8, 0), types.New(types.T_bit, 64, 0),
	}
	peers := []types.Type{
		types.New(types.T_time, 0, 0), types.New(types.T_time, 0, 6),
		types.New(types.T_datetime, 0, 0), types.New(types.T_datetime, 0, 6),
		types.New(types.T_timestamp, 0, 0), types.New(types.T_timestamp, 0, 6),
		types.New(types.T_decimal64, 18, 0), types.New(types.T_decimal64, 18, 6),
		types.New(types.T_decimal64, 10, 2), types.New(types.T_decimal64, 1, 0),
		types.New(types.T_decimal128, 20, 4),
	}
	ops := []string{"=", "<=>", "<", "<=", ">", ">=", "<>", "+", "-", "*", "%", "/", "div"}
	checked := 0
	for _, integer := range integers {
		for _, peer := range peers {
			for _, op := range ops {
				for _, reverse := range []bool{false, true} {
					args := []types.Type{integer, peer}
					idx := 0
					if reverse {
						args[0], args[1], idx = peer, integer, 1
					}
					name := fmt.Sprintf("%s %s %s", args[0].Oid, op, args[1].Oid)
					resolved, err := GetFunctionByName(t.Context(), op, args)
					if err != nil {
						// Unsupported pairs are outside this contract.
						continue
					}
					targets, cast := resolved.ShouldDoImplicitTypeCast()
					if !cast || !targets[idx].Oid.IsDecimal() || targets[idx].Width <= 0 {
						continue
					}
					checked++
					require.GreaterOrEqual(t, targets[idx].Width-targets[idx].Scale,
						decimalIntegerSourceDigits(integer), "%s: %v", name, targets)
				}
			}
		}
	}
	require.Greater(t, checked, 100, "the matrix must select synthesized decimal targets")

	// BETWEEN derives its decimal domain per bound pair.
	for _, integer := range []types.Type{types.T_int64.ToType(), types.T_uint64.ToType(), types.New(types.T_bit, 64, 0)} {
		for _, peer := range []types.Type{types.New(types.T_time, 0, 0), types.New(types.T_datetime, 0, 0)} {
			for _, args := range [][]types.Type{{integer, peer, peer}, {peer, integer, integer}} {
				resolved, err := GetFunctionByName(t.Context(), "between", args)
				require.NoError(t, err, "%v", args)
				targets, cast := resolved.ShouldDoImplicitTypeCast()
				require.True(t, cast)
				require.Equal(t, targets[0], targets[1], "between operands share one domain")
				require.Equal(t, targets[0], targets[2], "between operands share one domain")
				require.GreaterOrEqual(t, targets[0].Width-targets[0].Scale, decimalIntegerSourceDigits(integer))
			}
		}
	}
}

func TestComparisonWidensOnlyInsufficientIntegerDecimalTargets(t *testing.T) {
	for _, tc := range []struct {
		name        string
		left, right types.Type
		want        types.Type
	}{
		{"bigint time", types.T_int64.ToType(), types.New(types.T_time, 0, 0), types.New(types.T_decimal128, 19, 0)},
		{"bigint fractional time", types.T_int64.ToType(), types.New(types.T_time, 0, 6), types.New(types.T_decimal128, 25, 6)},
		{"uint64 time", types.T_uint64.ToType(), types.New(types.T_time, 0, 0), types.New(types.T_decimal128, 20, 0)},
		{"bit time", types.New(types.T_bit, 64, 0), types.New(types.T_time, 0, 0), types.New(types.T_decimal128, 20, 0)},
		{"bit fractional datetime", types.New(types.T_bit, 64, 0), types.New(types.T_datetime, 0, 6), types.New(types.T_decimal128, 26, 6)},
		{"bit fractional timestamp", types.New(types.T_bit, 64, 0), types.New(types.T_timestamp, 0, 6), types.New(types.T_decimal128, 26, 6)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, operands := range [][2]types.Type{{tc.left, tc.right}, {tc.right, tc.left}} {
				hasCast, left, right := comparisonTypeCastRule(operands[0], operands[1])
				require.True(t, hasCast)
				require.Equal(t, tc.want, left)
				require.Equal(t, tc.want, right)
			}
		})
	}

	// Controls: targets that already hold the integer domain are unchanged.
	for _, operands := range [][2]types.Type{
		{types.T_int32.ToType(), types.New(types.T_time, 0, 0)},
		{types.T_int64.ToType(), types.New(types.T_decimal128, 20, 4)},
		{types.New(types.T_decimal64, 10, 2), types.New(types.T_decimal64, 12, 4)},
	} {
		for _, pair := range [][2]types.Type{operands, {operands[1], operands[0]}} {
			wantCast, wantLeft, wantRight := fixedTypeCastRule1(pair[0], pair[1])
			hasCast, left, right := comparisonTypeCastRule(pair[0], pair[1])
			require.Equal(t, wantCast, hasCast, "%v", pair)
			require.Equal(t, wantLeft, left, "%v", pair)
			require.Equal(t, wantRight, right, "%v", pair)
		}
	}
}

func TestBetweenRejectsCrossPairDecimalScaleMismatch(t *testing.T) {
	// betweenImpl compares raw coefficients. Widening derives a domain per
	// bound pair, so different pair scales must stay a type-check failure.
	_, err := GetFunctionByName(t.Context(), "between",
		[]types.Type{types.T_int64.ToType(), types.New(types.T_time, 0, 0), types.New(types.T_time, 0, 6)})
	require.Error(t, err)
}

func TestArithmeticWidensOnlyInsufficientIntegerDecimalTargets(t *testing.T) {
	// TIME(3) + BIGINT keeps the operand scales and shares one precision
	// envelope wide enough for BIGINT.
	resolved, err := GetFunctionByName(t.Context(), "+",
		[]types.Type{types.New(types.T_time, 0, 3), types.T_int64.ToType()})
	require.NoError(t, err)
	targets, cast := resolved.ShouldDoImplicitTypeCast()
	require.True(t, cast)
	require.Equal(t, []types.Type{types.New(types.T_decimal128, 19, 3), types.New(types.T_decimal128, 19, 0)}, targets)

	// BIGINT * DECIMAL64 no longer narrows BIGINT to DECIMAL64(18,0).
	resolved, err = GetFunctionByName(t.Context(), "*",
		[]types.Type{types.T_int64.ToType(), types.New(types.T_decimal64, 10, 2)})
	require.NoError(t, err)
	targets, cast = resolved.ShouldDoImplicitTypeCast()
	require.True(t, cast)
	require.Equal(t, types.T_decimal128, targets[0].Oid)
	require.GreaterOrEqual(t, targets[0].Width-targets[0].Scale, int32(19))

	// Control: INT * DECIMAL64 keeps the DECIMAL64 multiply fast path.
	resolved, err = GetFunctionByName(t.Context(), "*",
		[]types.Type{types.T_int32.ToType(), types.New(types.T_decimal64, 10, 2)})
	require.NoError(t, err)
	targets, cast = resolved.ShouldDoImplicitTypeCast()
	require.True(t, cast)
	require.Equal(t, types.T_decimal64, targets[0].Oid)
	require.Equal(t, types.T_decimal64, targets[1].Oid)

	// Control: sufficient targets are untouched by the widening helper.
	left, right := types.New(types.T_decimal128, 38, 0), types.New(types.T_decimal128, 38, 2)
	gotLeft, gotRight := widenArithmeticDecimalIntegerTargets(types.T_int64.ToType(), types.New(types.T_decimal64, 10, 2), left, right)
	require.Equal(t, left, gotLeft)
	require.Equal(t, right, gotRight)
}

// The widened synthesized domain must execute every value of the integer
// domain, including the boundaries that used to wrap inside DECIMAL64.
func TestWidenedComparisonTargetCastsIntegerBoundaries(t *testing.T) {
	proc := testutil.NewProcess(t)
	for _, tc := range []struct {
		source types.Type
		values any
		text   []string
	}{
		{types.T_int64.ToType(), []int64{math.MinInt64, -1, 0, math.MaxInt64, 0},
			[]string{"-9223372036854775808", "-1", "0", "9223372036854775807", "0"}},
		{types.T_uint64.ToType(), []uint64{0, 999999999999999999, math.MaxUint64, 0},
			[]string{"0", "999999999999999999", "18446744073709551615", "0"}},
		{types.New(types.T_bit, 64, 0), []uint64{0, 1000000000000000000, math.MaxUint64, 0},
			[]string{"0", "1000000000000000000", "18446744073709551615", "0"}},
	} {
		for _, scale := range []int32{0, 6} {
			t.Run(fmt.Sprintf("%s/scale%d", tc.source.Oid, scale), func(t *testing.T) {
				_, target, _ := comparisonTypeCastRule(tc.source, types.New(types.T_time, 0, scale))
				require.Equal(t, types.T_decimal128, target.Oid)
				nulls := make([]bool, len(tc.text))
				nulls[len(nulls)-1] = true
				want := make([]types.Decimal128, len(tc.text))
				for i, s := range tc.text {
					var err error
					want[i], err = types.ParseDecimal128(s, target.Width, target.Scale)
					require.NoError(t, err)
				}
				fc := NewFunctionTestCase(proc,
					[]FunctionTestInput{
						NewFunctionTestInput(tc.source, tc.values, nulls),
						NewFunctionTestInput(target, []types.Decimal128{}, nil),
					},
					NewFunctionTestResult(target, false, want, nulls), NewCast)
				defer fc.Free()
				ok, info := fc.Run()
				require.True(t, ok, info)
			})
		}
	}
}

// The width validators run per row on INSERT/UPDATE/COPY ALTER. Successful
// rows must not allocate (for example by boxing the source value for the
// error text), so allocations stay independent of the batch size.
func TestIntegerDecimalCastWidthCheckDoesNotAllocatePerRow(t *testing.T) {
	proc := testutil.NewProcess(t)
	allocs := func(t *testing.T, target types.Type, unsigned bool, rows int) float64 {
		values := make([]int64, rows)
		uvalues := make([]uint64, rows)
		for i := range values {
			values[i] = int64(1000 + i)
			uvalues[i] = uint64(values[i])
		}
		source := NewFunctionTestInput(types.T_int64.ToType(), values, nil)
		if unsigned {
			source = NewFunctionTestInput(types.T_uint64.ToType(), uvalues, nil)
		}
		fc := NewFunctionTestCase(proc,
			[]FunctionTestInput{source, NewFunctionTestInput(target, integerDecimalCastTarget(target), nil)},
			NewFunctionTestResult(target, false, nil, nil), NewCast)
		defer fc.Free()
		run := func() {
			require.NoError(t, fc.result.PreExtendAndReset(fc.fnLength))
			_, err := fc.DebugRun()
			require.NoError(t, err)
		}
		run()
		return testing.AllocsPerRun(5, run)
	}
	for _, target := range []types.Type{
		types.New(types.T_decimal64, 18, 2),
		types.New(types.T_decimal128, 38, 2),
		types.New(types.T_decimal256, 65, 2),
	} {
		for _, unsigned := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/unsigned%v", target.Oid, unsigned), func(t *testing.T) {
				small := allocs(t, target, unsigned, 16)
				large := allocs(t, target, unsigned, 4096)
				require.LessOrEqual(t, large, small, "allocations must not grow with rows")
			})
		}
	}
}

// GREATEST/LEAST with BIT and DECIMAL synthesize one DECIMAL target for every
// operand. It must hold the declared BIT(n) domain, or the BIT -> DECIMAL cast
// now rejects in-domain values that the comparison used to return. Sizing
// BIT(8) like UINT64 would instead push DECIMAL(65,60) past DECIMAL256 and
// fall back to a lossy DOUBLE.
func TestLeastGreatestBitDecimalTargetHoldsBitDomain(t *testing.T) {
	proc := testutil.NewProcess(t)
	const scale60 = "0.123456789012345678901234567890123456789012345678901234567891"
	for _, tc := range []struct {
		name     string
		bit, dec types.Type
		target   types.Type
		bits     []uint64
		decimal  string
		greatest []string
		least    []string
	}{
		{"bit8 decimal(4,2)", types.New(types.T_bit, 8, 0), types.New(types.T_decimal64, 4, 2),
			types.New(types.T_decimal64, 5, 2),
			[]uint64{100, 99, 255}, "12.34", []string{"100.00", "99.00", "255.00"}, []string{"12.34", "12.34", "12.34"}},
		{"bit64 decimal(18,2)", types.New(types.T_bit, 64, 0), types.New(types.T_decimal64, 18, 2),
			types.New(types.T_decimal128, 22, 2),
			[]uint64{math.MaxUint64, 1}, "12.34", []string{"18446744073709551615.00", "12.34"}, []string{"12.34", "1.00"}},
		{"bit8 decimal(65,60)", types.New(types.T_bit, 8, 0), types.New(types.T_decimal256, 65, 60),
			types.New(types.T_decimal256, 65, 60),
			[]uint64{100, 0}, scale60, []string{"100", scale60}, []string{scale60, "0"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, name := range []string{"greatest", "least"} {
				for _, args := range [][]types.Type{{tc.bit, tc.dec}, {tc.dec, tc.bit}} {
					resolved, err := GetFunctionByName(t.Context(), name, args)
					require.NoError(t, err)
					targets, cast := resolved.ShouldDoImplicitTypeCast()
					require.True(t, cast)
					require.Equal(t, tc.target, targets[0], "%s%v", name, args)
					require.Equal(t, tc.target, targets[1], "%s%v", name, args)
					require.Equal(t, tc.target, resolved.GetReturnType(), "%s%v", name, args)
					require.GreaterOrEqual(t, tc.target.Width-tc.target.Scale, decimalIntegerSourceDigits(tc.bit))
				}
			}
			bitText := make([]string, len(tc.bits))
			for i, v := range tc.bits {
				bitText[i] = strconv.FormatUint(v, 10)
			}
			// The implicit BIT -> DECIMAL cast keeps every BIT value exactly.
			cast := NewFunctionTestCase(proc,
				[]FunctionTestInput{
					NewFunctionTestInput(tc.bit, tc.bits, nil),
					NewFunctionTestInput(tc.target, decimalTestValues(t, tc.target), nil),
				},
				NewFunctionTestResult(tc.target, false, decimalTestValues(t, tc.target, bitText...), nil), NewCast)
			ok, info := cast.Run()
			require.True(t, ok, info)
			cast.Free()

			decimals := make([]string, len(tc.bits))
			for i := range decimals {
				decimals[i] = tc.decimal
			}
			for _, run := range []struct {
				fn   func([]*vector.Vector, vector.FunctionResultWrapper, *process.Process, int, *FunctionSelectList) error
				want []string
			}{{greatestFn, tc.greatest}, {leastFn, tc.least}} {
				fc := NewFunctionTestCase(proc,
					[]FunctionTestInput{
						NewFunctionTestInput(tc.target, decimalTestValues(t, tc.target, bitText...), nil),
						NewFunctionTestInput(tc.target, decimalTestValues(t, tc.target, decimals...), nil),
					},
					NewFunctionTestResult(tc.target, false, decimalTestValues(t, tc.target, run.want...), nil), run.fn)
				ok, info := fc.Run()
				require.True(t, ok, info)
				fc.Free()
			}
		})
	}
}

// Issue #34559: BIT(64) needs 20 integral digits, so BIT(64) with
// DECIMAL(65,60) has no exact DECIMAL256 common type (80 digits). GREATEST
// and LEAST compare as DECIMAL256(76,60) instead of DOUBLE: every BIT value
// below 10^16 and the 60-digit fraction compare exactly, and a larger BIT
// value fails its cast instead of being rounded. Operands other than BIT that
// exceed DECIMAL256 still compare as DOUBLE.
func TestLeastGreatestWideBitKeepsDecimalScale(t *testing.T) {
	proc := testutil.NewProcess(t)
	const scale60 = "0.123456789012345678901234567890123456789012345678901234567891"
	bit64, bit8 := types.New(types.T_bit, 64, 0), types.New(types.T_bit, 8, 0)
	dec := types.New(types.T_decimal256, 65, 60)
	target := types.New(types.T_decimal256, 76, 60)
	for _, name := range []string{"greatest", "least"} {
		for _, args := range [][]types.Type{{bit64, dec}, {dec, bit64}, {bit64, dec, bit8}} {
			resolved, err := GetFunctionByName(t.Context(), name, args)
			require.NoError(t, err)
			targets, cast := resolved.ShouldDoImplicitTypeCast()
			require.True(t, cast)
			for i := range args {
				require.Equal(t, target, targets[i], "%s%v", name, args)
			}
			require.Equal(t, target, resolved.GetReturnType(), "%s%v", name, args)
		}
	}
	for _, args := range [][]types.Type{
		{types.T_uint64.ToType(), dec},
		{bit64, types.T_uint64.ToType(), dec},
		{types.New(types.T_decimal128, 38, 38), types.New(types.T_decimal256, 76, 0), bit8},
	} {
		got, ok := leastGreatestCommonNumericType(args)
		require.True(t, ok)
		require.Equal(t, types.T_float64, got.Oid, "%v", args)
	}

	bits := []uint64{0, 100, 99999, 1000000000000000, 9999999999999999}
	bitText := make([]string, len(bits))
	for i, v := range bits {
		bitText[i] = strconv.FormatUint(v, 10)
	}
	cast := NewFunctionTestCase(proc,
		[]FunctionTestInput{
			NewFunctionTestInput(bit64, bits, nil),
			NewFunctionTestInput(target, decimalTestValues(t, target), nil),
		},
		NewFunctionTestResult(target, false, decimalTestValues(t, target, bitText...), nil), NewCast)
	ok, info := cast.Run()
	require.True(t, ok, info)
	cast.Free()

	overflow := NewFunctionTestCase(proc,
		[]FunctionTestInput{
			NewFunctionTestInput(bit64, []uint64{10000000000000000}, nil),
			NewFunctionTestInput(target, decimalTestValues(t, target), nil),
		},
		NewFunctionTestResult(target, true, nil, nil), NewCast)
	require.NoError(t, overflow.result.PreExtendAndReset(overflow.fnLength))
	_, err := overflow.DebugRun()
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "error %v", err)
	require.ErrorContains(t, err, "10000000000000000 beyond the range, can't be converted to Decimal256(76,60)")
	overflow.Free()

	decimals := []string{scale60, scale60, scale60, scale60, scale60}
	for _, run := range []struct {
		fn   func([]*vector.Vector, vector.FunctionResultWrapper, *process.Process, int, *FunctionSelectList) error
		want []string
	}{
		{greatestFn, []string{scale60, "100", "99999", "1000000000000000", "9999999999999999"}},
		{leastFn, []string{"0", scale60, scale60, scale60, scale60}},
	} {
		fc := NewFunctionTestCase(proc,
			[]FunctionTestInput{
				NewFunctionTestInput(target, decimalTestValues(t, target, bitText...), nil),
				NewFunctionTestInput(target, decimalTestValues(t, target, decimals...), nil),
			},
			NewFunctionTestResult(target, false, decimalTestValues(t, target, run.want...), nil), run.fn)
		ok, info := fc.Run()
		require.True(t, ok, info)
		fc.Free()
	}
}

// Assert each resolver's return type, coercion, and evaluated value through
// its registered overload, including the existing unsigned BIT control flow.
func TestMultiArgDecimalTargetsHoldBitDomain(t *testing.T) {
	proc := testutil.NewProcess(t)
	bit := types.New(types.T_bit, 8, 0)
	dec := types.New(types.T_decimal64, 4, 2)
	decimal := types.New(types.T_decimal64, 5, 2)
	unsigned := types.T_uint64.ToType()
	boolType := types.T_bool.ToType()
	for _, call := range []struct {
		name  string
		args  []types.Type
		want  types.Type
		value string
	}{
		{"greatest", []types.Type{bit, dec}, decimal, "99.00"},
		{"greatest", []types.Type{dec, bit}, decimal, "99.00"},
		{"least", []types.Type{bit, dec}, decimal, "12.34"},
		{"least", []types.Type{dec, bit}, decimal, "12.34"},
		{"coalesce", []types.Type{bit, dec}, unsigned, "99"},
		{"coalesce", []types.Type{dec, bit}, unsigned, "12"},
		{"case", []types.Type{boolType, bit, dec}, unsigned, "99"},
		{"case", []types.Type{boolType, dec, bit}, unsigned, "12"},
		{"iff", []types.Type{boolType, bit, dec}, unsigned, "99"},
		{"if", []types.Type{boolType, dec, bit}, unsigned, "12"},
	} {
		t.Run(fmt.Sprintf("%s%v", call.name, call.args), func(t *testing.T) {
			resolved, err := GetFunctionByName(t.Context(), call.name, call.args)
			require.NoError(t, err)
			require.Equal(t, call.want, resolved.GetReturnType())
			targets, cast := resolved.ShouldDoImplicitTypeCast()
			require.True(t, cast)
			inputs := make([]*vector.Vector, len(targets))
			for i, source := range call.args {
				if source.Oid == types.T_bool {
					require.Equal(t, boolType, targets[i])
					inputs[i], err = vector.NewConstFixed(boolType, true, 1, proc.Mp())
					require.NoError(t, err)
					defer inputs[i].Free(proc.Mp())
					continue
				}
				require.Equal(t, call.want, targets[i])
				if call.want.IsDecimal() {
					value := types.Decimal64(1234)
					if source.Oid == types.T_bit {
						value = 9900
					}
					inputs[i], err = vector.NewConstFixed(call.want, value, 1, proc.Mp())
				} else {
					value := uint64(12)
					if source.Oid == types.T_bit {
						value = 99
					}
					inputs[i], err = vector.NewConstFixed(call.want, value, 1, proc.Mp())
				}
				require.NoError(t, err)
				defer inputs[i].Free(proc.Mp())
			}
			got, err := RunFunctionDirectly(proc, resolved.GetEncodedOverloadID(), inputs, 1)
			require.NoError(t, err)
			defer got.Free(proc.Mp())
			require.Equal(t, call.value, got.RowToString(0))
		})
	}
}
