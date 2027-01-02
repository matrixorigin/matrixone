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
	"context"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/assert"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestGetFunctionByIdWithoutErrorRejectsInvalidOverload(t *testing.T) {
	_, ok := GetFunctionByIdWithoutError(EncodeOverloadID(PLUS, 0))
	require.True(t, ok)
	_, ok = GetFunctionByIdWithoutError(EncodeOverloadID(PLUS, 1<<30))
	require.False(t, ok)
	_, ok = GetFunctionByIdWithoutError((int64(PLUS) << 32) | int64(^uint32(0)))
	require.False(t, ok)
}

func TestWidenFloatCast(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	src, dst := types.New(types.T_float32, 20, 18), types.New(types.T_float64, 22, 18)
	ordinary, err := GetFunctionByName(proc.Ctx, "cast", []types.Type{src, dst})
	require.NoError(t, err)
	require.Equal(t, EncodeOverloadID(CAST, 0), ordinary.GetEncodedOverloadID())

	values := []float32{-1e-18, 1e-18, 0, 0.1}
	input := testutil.NewVector(len(values), src, proc.Mp(), false, values)
	defer input.Free(proc.Mp())
	input.GetNulls().Add(2)
	target := vector.NewConstNull(dst, 1, proc.Mp())
	defer target.Free(proc.Mp())
	out, err := RunFunctionDirectly(proc, EncodeOverloadID(CAST, WidenFloatCastOverload),
		[]*vector.Vector{input, target}, len(values))
	require.NoError(t, err)
	defer out.Free(proc.Mp())
	require.Equal(t, dst, *out.GetType())
	got := vector.MustFixedColWithTypeCheck[float64](out)
	for i, v := range values {
		require.Equal(t, i == 2, out.GetNulls().Contains(uint64(i)))
		if i != 2 {
			require.Equal(t, float64(v), got[i])
		}
	}
}

func TestBitwiseAggregateCastOverloadRegistration(t *testing.T) {
	ctx := context.Background()
	args := []types.Type{types.T_float64.ToType(), types.T_int64.ToType()}

	for _, reserved := range []int32{2, 3} {
		id := EncodeOverloadID(CAST, reserved)
		_, ok := GetFunctionByIdWithoutError(id)
		require.False(t, ok)
		_, err := GetFunctionById(ctx, id)
		require.Error(t, err)
		_, err = GetFunctionIsZonemappableById(ctx, id)
		require.Error(t, err)
		_, err = GetFunctionByNameWithOverload(ctx, "cast", args, reserved)
		require.Error(t, err)
	}

	got, err := GetFunctionByNameWithOverload(ctx, "cast", args, BitwiseAggregateCastOverload)
	require.NoError(t, err)
	require.Equal(t, EncodeOverloadID(CAST, 4), got.GetEncodedOverloadID())
	_, err = GetFunctionById(ctx, got.GetEncodedOverloadID())
	require.NoError(t, err)

	ordinary, err := GetFunctionByName(ctx, "cast", args)
	require.NoError(t, err)
	require.Equal(t, EncodeOverloadID(CAST, 0), ordinary.GetEncodedOverloadID())
}

func TestBitwiseAggregateCastNumericBoundaries(t *testing.T) {
	decimal128 := types.T_decimal128.ToType()
	decimal128.Scale = 20
	belowHalf, err := types.ParseDecimal128("-0.49999999999999999999", decimal128.Width, decimal128.Scale)
	require.NoError(t, err)
	atHalf, err := types.ParseDecimal128("-0.50000000000000000000", decimal128.Width, decimal128.Scale)
	require.NoError(t, err)

	decimal256 := types.T_decimal256.ToType()
	decimal256.Scale = 1
	maxBits, err := types.ParseDecimal256("18446744073709551615.4", decimal256.Width, decimal256.Scale)
	require.NoError(t, err)
	overflow, err := types.ParseDecimal256("18446744073709551615.5", decimal256.Width, decimal256.Scale)
	require.NoError(t, err)
	negativeHalf, err := types.ParseDecimal256("-1.5", decimal256.Width, decimal256.Scale)
	require.NoError(t, err)

	int64Type := types.T_int64.ToType()
	for _, tc := range []struct {
		name     string
		input    FunctionTestInput
		want     []int64
		wantCode uint16
	}{
		{"float32 ties to even", inputColumn(types.T_float32, []float32{2.5, 3.5}), []int64{2, 4}, 0},
		{"float64 saturates", inputColumn(types.T_float64, []float64{math.Inf(-1), math.Inf(1)}), []int64{math.MinInt64, math.MaxInt64}, 0},
		{"float64 NaN rejected", inputColumn(types.T_float64, []float64{math.NaN()}), nil, moerr.ErrInvalidInput},
		{"decimal128 high scale", NewFunctionTestInput(decimal128, []types.Decimal128{belowHalf, atHalf}, nil), []int64{0, -1}, 0},
		{"decimal256 preserves bits", NewFunctionTestInput(decimal256, []types.Decimal256{maxBits, negativeHalf}, nil), []int64{-1, -2}, 0},
		{"decimal256 rounds past uint64", NewFunctionTestInput(decimal256, []types.Decimal256{overflow}, nil), nil, moerr.ErrOutOfRange},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			defer proc.Free()
			test := NewFunctionTestCase(proc, []FunctionTestInput{
				tc.input, NewFunctionTestInput(int64Type, []int64{}, nil),
			}, NewFunctionTestResult(int64Type, tc.wantCode != 0, tc.want, nil), newBitwiseAggregateCast)
			defer test.Free()
			require.NoError(t, test.result.PreExtendAndReset(test.fnLength))
			result, err := test.DebugRun()
			if tc.wantCode != 0 {
				require.Error(t, err)
				require.True(t, moerr.IsMoErrCode(err, tc.wantCode), "%v", err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, vector.MustFixedColWithTypeCheck[int64](result))
			require.Equal(t, len(tc.want), result.Length())
			require.False(t, result.GetNulls().Any())
		})
	}
}

func TestFixedCastRuleDirections(t *testing.T) {
	for _, tc := range []struct {
		left, right                  types.T
		wantArithmetic, wantDivision types.T
	}{
		{types.T_int8, types.T_uint16, types.T_int32, types.T_float64},
		{types.T_uint16, types.T_int8, types.T_int16, types.T_float64},
		{types.T_int64, types.T_uint32, types.T_int64, types.T_int64},
		{types.T_uint32, types.T_int64, types.T_int64, types.T_float64},
		{types.T_decimal64, types.T_decimal256, types.T_decimal256, types.T_decimal256},
		{types.T_decimal256, types.T_decimal128, types.T_decimal256, types.T_decimal256},
	} {
		left, right := tc.left.ToType(), tc.right.ToType()
		ok, a, b := fixedTypeCastRule1(left, right)
		require.True(t, ok, "%s and %s", tc.left, tc.right)
		require.Equal(t, tc.wantArithmetic, a.Oid)
		require.Equal(t, tc.wantArithmetic, b.Oid)
		ok, a, b = fixedTypeCastRule2(left, right)
		require.True(t, ok, "%s / %s", tc.left, tc.right)
		require.Equal(t, tc.wantDivision, a.Oid)
		require.Equal(t, tc.wantDivision, b.Oid)
	}
	// These pairs fall through to overload resolution.
	for _, pair := range [][2]types.T{
		{types.T_float32, types.T_float64}, {types.T_float64, types.T_float32},
		{types.T_date, types.T_decimal256}, {types.T_int32, types.T_array_float32},
	} {
		ok, _, _ := fixedTypeCastRule2(pair[0].ToType(), pair[1].ToType())
		require.False(t, ok, "%s / %s", pair[0], pair[1])
	}
}

func TestImplicitCastPreferences(t *testing.T) {
	for _, tc := range []struct {
		from, to types.T
		cost     int
	}{
		{types.T_int16, types.T_float32, 1}, {types.T_int32, types.T_float32, 2},
		{types.T_uint16, types.T_int64, 2}, {types.T_uint32, types.T_int64, 1},
		{types.T_char, types.T_int64, 1}, {types.T_binary, types.T_int64, 2},
		{types.T_varchar, types.T_array_int8, 2}, {types.T_char, types.T_array_int8, 0},
		{types.T_array_float32, types.T_array_float64, 2}, {types.T_array_float64, types.T_array_float32, 1},
		{types.T_enum, types.T_uint16, 1}, {types.T_enum, types.T_uint128, 2},
	} {
		ok, cost := fixedImplicitTypeCast(tc.from.ToType(), tc.to)
		require.Equal(t, tc.cost != 0, ok, "%s to %s", tc.from, tc.to)
		require.Equal(t, tc.cost, cost, "%s to %s", tc.from, tc.to)
	}
}

func Test_fixedTypeCastRule1(t *testing.T) {
	inputs := []struct {
		shouldCast bool
		in         [2]types.Type
		want       [2]types.Type
	}{
		{
			shouldCast: true,
			in:         [2]types.Type{types.T_enum.ToType(), types.T_uint16.ToType()},
			want:       [2]types.Type{types.T_uint16.ToType(), types.T_uint16.ToType()},
		},
		{
			shouldCast: true,
			in:         [2]types.Type{types.T_uint16.ToType(), types.T_enum.ToType()},
			want:       [2]types.Type{types.T_uint16.ToType(), types.T_uint16.ToType()},
		},
		{in: [2]types.Type{types.T_enum.ToType(), types.T_enum.ToType()}},
		{in: [2]types.Type{types.T_uint16.ToType(), types.T_uint16.ToType()}},
		{
			shouldCast: true,
			in:         [2]types.Type{types.T_int64.ToType(), types.T_int32.ToType()},
			want:       [2]types.Type{types.T_int64.ToType(), types.T_int64.ToType()},
		},

		{
			shouldCast: false,
			in:         [2]types.Type{types.T_int64.ToType(), types.T_int64.ToType()},
		},

		{
			shouldCast: true,
			in:         [2]types.Type{types.T_binary.ToType(), types.T_varbinary.ToType()},
			want:       [2]types.Type{types.T_varbinary.ToType(), types.T_varbinary.ToType()},
		},

		{
			shouldCast: true,
			in:         [2]types.Type{types.T_varbinary.ToType(), types.T_binary.ToType()},
			want:       [2]types.Type{types.T_varbinary.ToType(), types.T_varbinary.ToType()},
		},

		{
			shouldCast: true,
			in:         [2]types.Type{types.T_binary.ToType(), types.T_blob.ToType()},
			want:       [2]types.Type{types.T_blob.ToType(), types.T_blob.ToType()},
		},

		{
			shouldCast: true,
			in:         [2]types.Type{types.T_blob.ToType(), types.T_binary.ToType()},
			want:       [2]types.Type{types.T_blob.ToType(), types.T_blob.ToType()},
		},

		{
			shouldCast: true,
			in:         [2]types.Type{types.T_binary.ToType(), types.T_text.ToType()},
			want:       [2]types.Type{types.T_blob.ToType(), types.T_blob.ToType()},
		},

		{
			shouldCast: true,
			in:         [2]types.Type{types.T_text.ToType(), types.T_binary.ToType()},
			want:       [2]types.Type{types.T_blob.ToType(), types.T_blob.ToType()},
		},

		{
			shouldCast: true,
			in: [2]types.Type{
				{Oid: types.T_decimal64, Width: 38, Size: 16, Scale: 6},
				{Oid: types.T_decimal128, Width: 38, Size: 16, Scale: 4},
			},
			want: [2]types.Type{
				{Oid: types.T_decimal128, Width: 38, Size: 16, Scale: 6},
				{Oid: types.T_decimal128, Width: 38, Size: 16, Scale: 4},
			},
		},

		// special rule, null + null
		// we just cast it as int64 + int64
		{
			shouldCast: true,
			in:         [2]types.Type{types.T_any.ToType(), types.T_any.ToType()},
			want:       [2]types.Type{types.T_int64.ToType(), types.T_int64.ToType()},
		},
	}

	for i, in := range inputs {
		msg := fmt.Sprintf("i = %d", i)

		cast, t1, t2 := fixedTypeCastRule1(in.in[0], in.in[1])
		require.Equal(t, in.shouldCast, cast, msg)
		if in.shouldCast {
			require.Equal(t, in.want[0], t1, msg)
			require.Equal(t, in.want[1], t2, msg)
		}
	}
}

func TestEnumDecimalComparisonUsesDouble(t *testing.T) {
	for _, pair := range [][2]types.Type{
		{types.T_enum.ToType(), types.T_decimal128.ToType()},
		{types.T_decimal256.ToType(), types.T_enum.ToType()},
	} {
		ok, left, right := comparisonTypeCastRule(pair[0], pair[1])
		require.True(t, ok)
		require.Equal(t, types.T_float64, left.Oid)
		require.Equal(t, types.T_float64, right.Oid)
	}
}

func Test_fixedTypeCastRule2(t *testing.T) {
	inputs := []struct {
		shouldCast bool
		in         [2]types.Type
		want       [2]types.Type
	}{
		{
			shouldCast: true,
			in:         [2]types.Type{types.T_int64.ToType(), types.T_int32.ToType()},
			want:       [2]types.Type{types.T_float64.ToType(), types.T_float64.ToType()},
		},
		{
			shouldCast: true,
			in:         [2]types.Type{types.T_uint64.ToType(), types.T_int64.ToType()},
			want:       [2]types.Type{types.T_decimal128.ToType(), types.T_decimal128.ToType()},
		},
		{
			shouldCast: true,
			in:         [2]types.Type{types.T_int64.ToType(), types.T_uint64.ToType()},
			want:       [2]types.Type{types.T_decimal128.ToType(), types.T_decimal128.ToType()},
		},

		{
			shouldCast: false,
			in:         [2]types.Type{types.T_float64.ToType(), types.T_float64.ToType()},
		},

		{
			shouldCast: true,
			in: [2]types.Type{
				{Oid: types.T_decimal64, Width: 38, Size: 16, Scale: 6},
				types.T_float64.ToType(),
			},
			// After optimization: decimal64 + float64 converts to float64
			// This balances performance and precision (float64 has 15-16 digits)
			want: [2]types.Type{
				{Oid: types.T_float64, Width: 0, Size: 8, Scale: 6},
				{Oid: types.T_float64, Width: 0, Size: 8, Scale: 0},
			},
		},

		{
			shouldCast: true,
			in: [2]types.Type{
				{Oid: types.T_decimal64, Width: 38, Size: 16, Scale: 6},
				{Oid: types.T_decimal128, Width: 38, Size: 16, Scale: 4},
			},
			want: [2]types.Type{
				{Oid: types.T_decimal128, Width: 38, Size: 16, Scale: 6},
				{Oid: types.T_decimal128, Width: 38, Size: 16, Scale: 4},
			},
		},

		// special rule, null / null
		// we just cast it as float64 / float64
		{
			shouldCast: true,
			in:         [2]types.Type{types.T_any.ToType(), types.T_any.ToType()},
			want:       [2]types.Type{types.T_float64.ToType(), types.T_float64.ToType()},
		},
	}

	for i, in := range inputs {
		msg := fmt.Sprintf("i = %d", i)

		cast, t1, t2 := fixedTypeCastRule2(in.in[0], in.in[1])
		require.Equal(t, in.shouldCast, cast, msg)
		if in.shouldCast {
			require.Equal(t, in.want[0], t1, msg)
			require.Equal(t, in.want[1], t2, msg)
		}
	}
}

func TestEnumDivisionCoercion(t *testing.T) {
	peers := []types.T{
		types.T_enum, types.T_any, types.T_bool, types.T_bit,
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64, types.T_decimal64, types.T_decimal128, types.T_decimal256,
	}
	for _, peer := range peers {
		for _, reversed := range []bool{false, true} {
			left, right := types.T_enum.ToType(), peer.ToType()
			if reversed {
				left, right = right, left
			}
			ok, left, right := fixedTypeCastRule2(left, right)
			require.True(t, ok, "%v, reversed=%v", peer, reversed)
			require.True(t, divOperatorSupports(left, right), "%v, reversed=%v, %v / %v", peer, reversed, left, right)
			require.True(t, integerDivOperatorSupports(left, right), "%v, reversed=%v, %v DIV %v", peer, reversed, left, right)
		}
	}
}

func Test_fixedImplicitTypeCast_Decimal256MirrorsDecimal128(t *testing.T) {
	for _, target := range []types.T{types.T_bool, types.T_timestamp} {
		can128, cost128 := fixedImplicitTypeCast(types.T_decimal128.ToType(), target)
		require.True(t, can128)

		can256, cost256 := fixedImplicitTypeCast(types.T_decimal256.ToType(), target)
		require.Equal(t, can128, can256, target.String())
		require.Equal(t, cost128, cost256, target.String())
	}
}

func Test_GetFunctionByName(t *testing.T) {
	type fInput struct {
		name string
		args []types.Type

		// expected
		shouldErr bool

		requireFid int32
		requireOid int32

		shouldCast bool
		requireTyp []types.Type

		requireRet types.Type
	}

	cs := []fInput{
		{
			name: "ascii", args: []types.Type{types.T_uint32.ToType()},
			requireFid: ASCII, requireOid: 9,
			requireRet: types.T_uint8.ToType(),
		},
		{
			name: "ltrim", args: []types.Type{types.T_blob.ToType()},
			requireFid: LTRIM, requireOid: 1,
			requireRet: types.T_blob.ToType(),
		},
		{
			name: "abs", args: []types.Type{types.New(types.T_decimal64, 16, 5)},
			requireFid: ABS, requireOid: 3,
			requireRet: types.New(types.T_decimal64, 16, 5),
		},
		{
			name: "+", args: []types.Type{types.T_int8.ToType(), types.T_int16.ToType()},
			requireFid: PLUS, requireOid: 0,
			shouldCast: true, requireTyp: []types.Type{types.T_int16.ToType(), types.T_int16.ToType()},
			requireRet: types.T_int16.ToType(),
		},

		{
			name: "+", args: []types.Type{types.T_int64.ToType(), types.T_int64.ToType()},
			requireFid: PLUS, requireOid: 0,
			requireRet: types.T_int64.ToType(),
		},

		{
			name: "/", args: []types.Type{types.T_int8.ToType(), types.T_int16.ToType()},
			requireFid: DIV, requireOid: 0,
			shouldCast: true, requireTyp: []types.Type{types.T_float64.ToType(), types.T_float64.ToType()},
			requireRet: types.T_float64.ToType(),
		},
		{
			name: "/", args: []types.Type{types.T_uint64.ToType(), types.T_int64.ToType()},
			requireFid: DIV, requireOid: 0,
			shouldCast: true, requireTyp: []types.Type{types.T_decimal128.ToType(), types.T_decimal128.ToType()},
			requireRet: types.New(types.T_decimal128, 38, 6),
		},
		{
			name: "/", args: []types.Type{types.T_int64.ToType(), types.T_uint64.ToType()},
			requireFid: DIV, requireOid: 0,
			shouldCast: true, requireTyp: []types.Type{types.T_decimal128.ToType(), types.T_decimal128.ToType()},
			requireRet: types.New(types.T_decimal128, 38, 6),
		},

		{
			name: "from_unixtime", args: []types.Type{types.New(types.T_decimal256, 65, 0)},
			requireFid: FROM_UNIXTIME, requireOid: 3,
			requireRet: types.New(types.T_datetime, 0, 0),
		},

		{
			name: "internal_numeric_scale", args: []types.Type{types.T_char.ToType()},
			requireFid: INTERNAL_NUMERIC_SCALE, requireOid: 0,
			shouldCast: true, requireTyp: []types.Type{types.T_varchar.ToType()},
			requireRet: types.T_int64.ToType(),
		},

		{
			name: "internal_numeric_scale", args: []types.Type{types.T_char.ToType(), types.T_int64.ToType()},
			requireFid: INTERNAL_NUMERIC_SCALE, requireOid: 1,
			shouldCast: true, requireTyp: []types.Type{types.T_varchar.ToType(), types.T_varchar.ToType()},
			requireRet: types.T_int64.ToType(),
		},
		{
			name: "internal_numeric_scale", args: []types.Type{types.T_char.ToType(), types.T_int64.ToType(), types.T_int64.ToType()},
			shouldErr: true,
		},
		{
			name: "char_length", args: []types.Type{types.T_binary.ToType()},
			requireFid: LENGTH_UTF8, requireOid: 3,
			requireRet: types.T_uint64.ToType(),
		},
		{
			name: "char_length", args: []types.Type{types.T_varbinary.ToType()},
			requireFid: LENGTH_UTF8, requireOid: 4,
			requireRet: types.T_uint64.ToType(),
		},
		{
			name: "char_length", args: []types.Type{types.T_blob.ToType()},
			requireFid: LENGTH_UTF8, requireOid: 5,
			requireRet: types.T_uint64.ToType(),
		},
		{
			name: "character_length", args: []types.Type{types.T_varbinary.ToType()},
			requireFid: LENGTH_UTF8, requireOid: 4,
			requireRet: types.T_uint64.ToType(),
		},

		{
			name: "iff", args: []types.Type{types.T_bool.ToType(), types.T_any.ToType(), types.T_int64.ToType()},
			requireFid: IFF, requireOid: 0,
			shouldCast: true, requireTyp: []types.Type{types.T_bool.ToType(), types.T_int64.ToType(), types.T_int64.ToType()},
			requireRet: types.T_int64.ToType(),
		},
		{
			name: "elt", args: []types.Type{types.T_uint64.ToType(), types.T_varchar.ToType(), types.T_varchar.ToType()},
			requireFid: ELT, requireOid: 0,
			requireRet: types.T_varchar.ToType(),
		},
		{
			name: "elt", args: []types.Type{types.T_bit.ToType(), types.T_varchar.ToType(), types.T_varchar.ToType()},
			requireFid: ELT, requireOid: 0,
			requireRet: types.T_varchar.ToType(),
		},
		{
			name: "uuid_to_bin", args: []types.Type{types.T_varchar.ToType(), types.T_float64.ToType()},
			requireFid: UUID_TO_BIN, requireOid: 0,
			requireRet: types.T_varbinary.ToType(),
		},
		{
			name: "bin_to_uuid", args: []types.Type{types.T_varbinary.ToType(), types.T_float64.ToType()},
			requireFid: BIN_TO_UUID, requireOid: 0,
			requireRet: types.T_varchar.ToType(),
		},
		{
			name: "date_trunc", args: []types.Type{types.T_varchar.ToType(), types.T_varchar.ToType()},
			shouldErr: true,
		},
		{
			name: "date_trunc", args: []types.Type{types.T_varchar.ToType(), types.T_datetime.ToTypeWithScale(6)},
			requireFid: DATE_TRUNC, requireOid: 0,
			requireRet: types.T_datetime.ToType(),
		},
		{
			name: "date_trunc", args: []types.Type{types.T_varchar.ToType(), types.T_timestamp.ToType()},
			requireFid: DATE_TRUNC, requireOid: 2,
			requireRet: types.T_timestamp.ToType(),
		},
	}

	proc := testutil.NewProcess(t)
	for i, c := range cs {
		msg := fmt.Sprintf("%dth case", i)

		get, err := GetFunctionByName(proc.Ctx, c.name, c.args)
		if c.shouldErr {
			require.True(t, err != nil, msg)
		} else {
			require.NoError(t, err, msg)
			require.Equal(t, c.requireFid, get.fid, msg)
			require.Equal(t, c.requireOid, get.overloadId, msg)
			require.Equal(t, c.shouldCast, get.needCast, msg)
			if c.shouldCast {
				require.Equal(t, len(c.requireTyp), len(get.targetTypes), msg)
				for j := range c.requireTyp {
					require.Equal(t, c.requireTyp[j], get.targetTypes[j], msg)
				}
			}
			require.Equal(t, c.requireRet, get.retType, msg)
		}
	}
}

func TestMakeTimeReturnScale(t *testing.T) {
	proc := testutil.NewProcess(t)

	integerResult, err := GetFunctionByName(proc.Ctx, "maketime", []types.Type{
		types.T_int64.ToType(),
		types.T_int64.ToType(),
		types.T_int64.ToType(),
	})
	require.NoError(t, err)
	require.Equal(t, types.T_time.ToType(), integerResult.retType)

	fractionalResult, err := GetFunctionByName(proc.Ctx, "maketime", []types.Type{
		types.T_int64.ToType(),
		types.T_int64.ToType(),
		types.New(types.T_decimal128, 20, 6),
	})
	require.NoError(t, err)
	require.True(t, fractionalResult.needCast)
	require.Equal(t, types.T_varchar, fractionalResult.targetTypes[2].Oid)
	require.Equal(t, int32(6), fractionalResult.targetTypes[2].Scale)
	require.Equal(t, types.T_time.ToTypeWithScale(6), fractionalResult.retType)

	defaultFloatResult, err := GetFunctionByName(proc.Ctx, "maketime", []types.Type{
		types.T_int64.ToType(),
		types.T_int64.ToType(),
		{Oid: types.T_float64, Size: 8, Scale: -1},
	})
	require.NoError(t, err)
	require.Equal(t, types.T_time.ToTypeWithScale(6), defaultFloatResult.retType)
}

func TestUnixTimestampTemporalReturnScale(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	integerResult, err := GetFunctionByName(proc.Ctx, "unix_timestamp", []types.Type{
		types.T_timestamp.ToType(),
	})
	require.NoError(t, err)
	require.False(t, integerResult.needCast)
	require.Equal(t, types.T_int64.ToType(), integerResult.retType)

	for scale := int32(1); scale <= 6; scale++ {
		ts := types.T_timestamp.ToTypeWithScale(scale)
		catalogDecimal := types.New(types.T_decimal128, 38, 6)
		decimal := types.New(types.T_decimal128, 38, scale)
		typed, err := GetFunctionByName(proc.Ctx, "unix_timestamp", []types.Type{ts})
		require.NoError(t, err)
		require.False(t, typed.needCast)
		require.Equal(t, catalogDecimal, typed.retType)

		dt := types.T_datetime.ToTypeWithScale(scale)
		converted, err := GetFunctionByName(proc.Ctx, "unix_timestamp", []types.Type{dt})
		require.NoError(t, err)
		require.True(t, converted.needCast)
		require.Equal(t, []types.Type{ts}, converted.targetTypes)
		require.Equal(t, catalogDecimal, converted.retType)

		roundTrip, err := GetFunctionByName(proc.Ctx, "from_unixtime", []types.Type{decimal})
		require.NoError(t, err)
		require.Equal(t, EncodeOverloadID(FROM_UNIXTIME, 3), roundTrip.GetEncodedOverloadID())
		require.True(t, roundTrip.needCast)
		require.Len(t, roundTrip.targetTypes, 1)
		require.Equal(t, types.T_decimal256, roundTrip.targetTypes[0].Oid)
		require.Equal(t, scale, roundTrip.targetTypes[0].Scale)
		require.Equal(t, types.T_datetime, roundTrip.retType.Oid)
		require.Equal(t, scale, roundTrip.retType.Scale)

		formatted, err := GetFunctionByName(proc.Ctx, "from_unixtime", []types.Type{decimal, types.T_varchar.ToType()})
		require.NoError(t, err)
		require.Equal(t, EncodeOverloadID(FROM_UNIXTIME, 7), formatted.GetEncodedOverloadID())
		require.True(t, formatted.needCast)
		require.Equal(t, types.T_decimal256, formatted.targetTypes[0].Oid)
		require.Equal(t, scale, formatted.targetTypes[0].Scale)

		fraction := "123456"[:scale]
		stamp, err := types.ParseTimestamp(time.UTC, "2024-02-29 23:59:59."+fraction, scale)
		require.NoError(t, err)
		expect := mustDecimal128(t, "1709251199."+fraction, 38, 6)
		requireFunction(t, proc, builtInUnixTimestamp,
			NewFunctionTestResult(catalogDecimal, false, []types.Decimal128{expect}, nil),
			NewFunctionTestInput(ts, []types.Timestamp{stamp}, nil))
	}

	for _, oid := range []types.T{types.T_char, types.T_varchar, types.T_text} {
		quoted, err := GetFunctionByName(proc.Ctx, "from_unixtime", []types.Type{oid.ToType()})
		require.NoError(t, err)
		require.Equal(t, []types.Type{types.T_decimal256.ToTypeWithScale(6)}, quoted.targetTypes)
		require.EqualValues(t, 6, quoted.retType.Scale)
	}

	integral, err := GetFunctionByName(proc.Ctx, "from_unixtime", []types.Type{integerResult.retType})
	require.NoError(t, err)
	require.EqualValues(t, 0, integral.retType.Scale)
}

func TestMakeTimeDecimalHourMinuteUseExactOverloads(t *testing.T) {
	proc := testutil.NewProcess(t)
	decimalType := types.New(types.T_decimal128, 30, 20)
	decimal256Type := types.New(types.T_decimal256, 65, 30)

	tests := []struct {
		inputs []types.Type
		args   []types.T
	}{
		{[]types.Type{decimalType, types.T_int64.ToType(), types.T_int64.ToType()}, []types.T{types.T_decimal128, types.T_float64, types.T_float64}},
		{[]types.Type{decimalType, types.T_varchar.ToType(), types.T_int64.ToType()}, []types.T{types.T_decimal128, types.T_varchar, types.T_float64}},
		{[]types.Type{decimalType, decimalType, types.T_int64.ToType()}, []types.T{types.T_decimal128, types.T_decimal128, types.T_float64}},
		{[]types.Type{decimalType, types.T_int64.ToType(), types.T_varchar.ToType()}, []types.T{types.T_decimal128, types.T_float64, types.T_varchar}},
		{[]types.Type{decimalType, types.T_varchar.ToType(), types.T_varchar.ToType()}, []types.T{types.T_decimal128, types.T_varchar, types.T_varchar}},
		{[]types.Type{types.T_int64.ToType(), decimalType, types.T_int64.ToType()}, []types.T{types.T_float64, types.T_decimal128, types.T_float64}},
		{[]types.Type{types.T_varchar.ToType(), decimalType, types.T_int64.ToType()}, []types.T{types.T_varchar, types.T_decimal128, types.T_float64}},
		{[]types.Type{types.T_int64.ToType(), decimalType, types.T_varchar.ToType()}, []types.T{types.T_float64, types.T_decimal128, types.T_varchar}},
		{[]types.Type{types.T_varchar.ToType(), decimalType, types.T_varchar.ToType()}, []types.T{types.T_varchar, types.T_decimal128, types.T_varchar}},
		{[]types.Type{decimalType, decimalType, types.New(types.T_decimal128, 20, 6)}, []types.T{types.T_decimal128, types.T_decimal128, types.T_varchar}},
		{[]types.Type{decimal256Type, types.T_int64.ToType(), types.T_int64.ToType()}, []types.T{types.T_decimal256, types.T_float64, types.T_float64}},
		{[]types.Type{types.T_int64.ToType(), decimal256Type, types.T_int64.ToType()}, []types.T{types.T_float64, types.T_decimal256, types.T_float64}},
		{[]types.Type{decimal256Type, decimalType, types.T_varchar.ToType()}, []types.T{types.T_decimal256, types.T_decimal128, types.T_varchar}},
		{[]types.Type{decimalType, decimal256Type, types.T_varchar.ToType()}, []types.T{types.T_decimal128, types.T_decimal256, types.T_varchar}},
		{[]types.Type{decimal256Type, decimal256Type, types.T_varchar.ToType()}, []types.T{types.T_decimal256, types.T_decimal256, types.T_varchar}},
	}

	for _, test := range tests {
		result, err := GetFunctionByName(proc.Ctx, "maketime", test.inputs)
		require.NoError(t, err)
		require.True(t, result.needCast)
		selected, err := GetFunctionById(proc.Ctx, result.GetEncodedOverloadID())
		require.NoError(t, err)
		require.Equal(t, test.args, selected.args)
	}
}

func TestMakeTimeDecimal256OverloadMatrix(t *testing.T) {
	proc := testutil.NewProcess(t)
	decimal128Type := types.New(types.T_decimal128, 30, 20)
	decimal256Type := types.New(types.T_decimal256, 65, 30)
	type typeChoice struct {
		input  types.Type
		target types.T
	}
	hourMinuteChoices := []typeChoice{
		{types.T_int64.ToType(), types.T_float64},
		{types.T_varchar.ToType(), types.T_varchar},
		{decimal128Type, types.T_decimal128},
		{decimal256Type, types.T_decimal256},
	}
	secondChoices := []typeChoice{
		{types.T_int64.ToType(), types.T_float64},
		{types.T_varchar.ToType(), types.T_varchar},
	}

	for _, hour := range hourMinuteChoices {
		for _, minute := range hourMinuteChoices {
			if hour.target != types.T_decimal256 && minute.target != types.T_decimal256 {
				continue
			}
			for _, second := range secondChoices {
				result, err := GetFunctionByName(proc.Ctx, "maketime", []types.Type{hour.input, minute.input, second.input})
				require.NoError(t, err)
				selected, err := GetFunctionById(proc.Ctx, result.GetEncodedOverloadID())
				require.NoError(t, err)
				require.Equal(t, []types.T{hour.target, minute.target, second.target}, selected.args)
			}
		}
	}
}

func TestMakeTimeStringSecondUsesExactOverload(t *testing.T) {
	proc := testutil.NewProcess(t)

	result, err := GetFunctionByName(proc.Ctx, "maketime", []types.Type{
		types.T_int64.ToType(),
		types.T_int64.ToType(),
		types.T_varchar.ToType(),
	})
	require.NoError(t, err)
	require.True(t, result.needCast)
	require.Len(t, result.targetTypes, 3)
	require.Equal(t, types.T_float64, result.targetTypes[0].Oid)
	require.Equal(t, types.T_float64, result.targetTypes[1].Oid)
	require.Equal(t, types.T_varchar, result.targetTypes[2].Oid)
	require.Equal(t, int32(-1), result.targetTypes[2].Scale)
	require.Equal(t, types.T_time.ToTypeWithScale(6), result.retType)
}

func TestMakeTimeStringArgumentTargets(t *testing.T) {
	proc := testutil.NewProcess(t)
	defaultFloat := types.T_float64.ToType()
	defaultFloat.Scale = -1
	scaledFloat := types.T_float64.ToTypeWithScale(1)

	tests := []struct {
		name         string
		inputs       []types.Type
		overloadArgs []types.T
		needCast     bool
		targets      []types.Type
		returnType   types.Type
	}{
		{
			name: "varchar hour and minute with double second",
			inputs: []types.Type{
				types.T_varchar.ToType(), types.T_varchar.ToType(), defaultFloat,
			},
			overloadArgs: []types.T{types.T_varchar, types.T_varchar, types.T_float64},
			returnType:   types.T_time.ToTypeWithScale(6),
		},
		{
			name: "all varchar",
			inputs: []types.Type{
				types.T_varchar.ToType(), types.T_varchar.ToType(), types.T_varchar.ToType(),
			},
			overloadArgs: []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
			needCast:     true,
			targets: []types.Type{
				types.T_varchar.ToType(), types.T_varchar.ToType(), types.T_varchar.ToTypeWithScale(-1),
			},
			returnType: types.T_time.ToTypeWithScale(6),
		},
		{
			name: "only hour is varchar",
			inputs: []types.Type{
				types.T_varchar.ToType(), scaledFloat, scaledFloat,
			},
			overloadArgs: []types.T{types.T_varchar, types.T_float64, types.T_float64},
			returnType:   types.T_time.ToTypeWithScale(1),
		},
		{
			name: "only minute is varchar",
			inputs: []types.Type{
				scaledFloat, types.T_varchar.ToType(), scaledFloat,
			},
			overloadArgs: []types.T{types.T_float64, types.T_varchar, types.T_float64},
			returnType:   types.T_time.ToTypeWithScale(1),
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			result, err := GetFunctionByName(proc.Ctx, "maketime", test.inputs)
			require.NoError(t, err)
			require.Equal(t, test.needCast, result.needCast)
			require.Equal(t, test.targets, result.targetTypes)
			require.Equal(t, test.returnType, result.retType)

			selected, err := GetFunctionById(proc.Ctx, result.GetEncodedOverloadID())
			require.NoError(t, err)
			require.Equal(t, test.overloadArgs, selected.args)
		})
	}
}

func TestMakeTimeBinaryArgumentsUseNumericOverloads(t *testing.T) {
	proc := testutil.NewProcess(t)
	binaryTypes := []types.T{types.T_binary, types.T_varbinary, types.T_blob}

	for _, binaryType := range binaryTypes {
		for position := range 3 {
			inputs := []types.Type{
				types.T_int64.ToType(),
				types.T_int64.ToType(),
				types.T_int64.ToType(),
			}
			inputs[position] = binaryType.ToType()

			result, err := GetFunctionByName(proc.Ctx, "maketime", inputs)
			require.NoError(t, err)
			require.True(t, result.needCast)
			require.Equal(t, types.T_int64, result.targetTypes[position].Oid)
		}
	}
}

func TestGetFunctionByNameAESDecryptReturnsBlob(t *testing.T) {
	proc := testutil.NewProcess(t)
	tests := []struct {
		name string
		args []types.Type
	}{
		{
			name: "blob input",
			args: []types.Type{types.T_blob.ToType(), types.T_varchar.ToType()},
		},
		{
			name: "varchar input",
			args: []types.Type{types.T_varchar.ToType(), types.T_varchar.ToType()},
		},
		{
			name: "char input",
			args: []types.Type{types.T_char.ToType(), types.T_varchar.ToType()},
		},
		{
			name: "text input",
			args: []types.Type{types.T_text.ToType(), types.T_varchar.ToType()},
		},
		{
			name: "blob input with iv",
			args: []types.Type{types.T_blob.ToType(), types.T_varchar.ToType(), types.T_varchar.ToType()},
		},
		{
			name: "varchar input with iv",
			args: []types.Type{types.T_varchar.ToType(), types.T_varchar.ToType(), types.T_varchar.ToType()},
		},
		{
			name: "char input with iv",
			args: []types.Type{types.T_char.ToType(), types.T_varchar.ToType(), types.T_varchar.ToType()},
		},
		{
			name: "text input with iv",
			args: []types.Type{types.T_text.ToType(), types.T_varchar.ToType(), types.T_varchar.ToType()},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			get, err := GetFunctionByName(proc.Ctx, "aes_decrypt", tc.args)
			require.NoError(t, err)
			require.Equal(t, int32(AES_DECRYPT), get.fid)
			require.Equal(t, types.T_blob.ToType(), get.retType)
		})
	}
}

func TestGetFunctionIsWinfunByName(t *testing.T) {
	assert.Equal(t, true, GetFunctionIsWinFunByName("rank"))
	assert.Equal(t, false, GetFunctionIsWinFunByName("floor"))
}

func TestGetFunctionIsVolatileOrRealTimeRelatedByName(t *testing.T) {
	assert.True(t, GetFunctionIsVolatileOrRealTimeRelatedByName("rand"))
	assert.True(t, GetFunctionIsVolatileOrRealTimeRelatedByName("random_bytes"))
	assert.True(t, GetFunctionIsVolatileOrRealTimeRelatedByName("uuid"))
	assert.True(t, GetFunctionIsVolatileOrRealTimeRelatedByName("now"))
	assert.True(t, GetFunctionIsVolatileOrRealTimeRelatedByName("current_timestamp"))
	assert.False(t, GetFunctionIsVolatileOrRealTimeRelatedByName("abs"))
	assert.False(t, GetFunctionIsVolatileOrRealTimeRelatedByName("unknown_function"))
}

func TestEffectfulBuiltinsAreNeverFoldable(t *testing.T) {
	for id, hasEffect := range executionEffectIDs {
		if !hasEffect {
			continue
		}
		for index, overload := range allSupportedFunctions[id].Overloads {
			require.Truef(t, overload.CannotFold(), "effectful function %d overload %d", id, index)
		}
	}
}

func TestRandomBytesEvaluationContract(t *testing.T) {
	for _, typ := range []types.T{types.T_int64, types.T_uint64} {
		t.Run(typ.String(), func(t *testing.T) {
			proc := testutil.NewProcess(t)
			defer proc.Free()
			fn, err := GetFunctionByName(proc.Ctx, "random_bytes", []types.Type{typ.ToType()})
			require.NoError(t, err)
			overload, ok := GetFunctionByIdWithoutError(fn.GetEncodedOverloadID())
			require.True(t, ok)
			require.True(t, overload.CannotFold())

			var arg *vector.Vector
			if typ == types.T_int64 {
				arg, err = vector.NewConstFixed(typ.ToType(), int64(1), 3, proc.Mp())
			} else {
				arg, err = vector.NewConstFixed(typ.ToType(), uint64(1), 3, proc.Mp())
			}
			require.NoError(t, err)
			defer arg.Free(proc.Mp())
			result, err := RunFunctionDirectly(proc, fn.GetEncodedOverloadID(), []*vector.Vector{arg}, 3)
			require.NoError(t, err)
			defer result.Free(proc.Mp())
			require.False(t, result.IsConst())
			require.Equal(t, 3, result.Length())
			for i := 0; i < 3; i++ {
				require.Len(t, result.GetBytesAt(i), 1)
			}

			nullArg := vector.NewConstNull(typ.ToType(), 3, proc.Mp())
			defer nullArg.Free(proc.Mp())
			nullResult, err := RunFunctionDirectly(proc, fn.GetEncodedOverloadID(), []*vector.Vector{nullArg}, 3)
			require.NoError(t, err)
			defer nullResult.Free(proc.Mp())
			for i := uint64(0); i < 3; i++ {
				require.True(t, nullResult.IsNull(i))
			}
		})
	}
}

func TestRunFunctionDirectlyKeepsVolatileResults(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	result, err := RunFunctionDirectly(proc, EncodeOverloadID(UUID, 0), nil, 3)
	if result != nil {
		defer result.Free(proc.Mp())
	}
	require.NoError(t, err)
	require.Equal(t, 3, result.Length())
	require.False(t, result.IsConst())
}

func TestProducesNoNullUsesFunctionContract(t *testing.T) {
	require.True(t, ProducesNoNull(EncodeOverloadID(ISNULL, 0)))
	require.False(t, ProducesNoNull(EncodeOverloadID(JSON_EXTRACT, 0)),
		"STRICT only describes NULL-input propagation; a missing JSON path still returns SQL NULL")
	require.False(t, ProducesNoNull(-1))
}

func TestDeduceNotNullableForZeroDivisorFunctions(t *testing.T) {
	notNull := &plan.Expr{Typ: plan.Type{NotNullable: true}}
	for _, fid := range []int32{DIV, INTEGER_DIV, MOD} {
		fn := allSupportedFunctions[fid]
		require.NotEmpty(t, fn.Overloads)
		for _, overload := range fn.Overloads {
			require.False(t, DeduceNotNullable(EncodeOverloadID(fid, int32(overload.overloadId)), []*plan.Expr{notNull, notNull}),
				"function %d overload %d may return NULL for a zero divisor", fid, overload.overloadId)
		}
	}
	require.True(t, DeduceNotNullable(EncodeOverloadID(PLUS, 0), []*plan.Expr{notNull, notNull}))
	require.True(t, DeduceNotNullable(EncodeOverloadID(ISNULL, 0), []*plan.Expr{{}}))
}

func TestDeduceNotNullableForUnixTimeAndDateFormat(t *testing.T) {
	notNull := &plan.Expr{Typ: plan.Type{NotNullable: true}}
	for _, fid := range []int32{DATABASE, FROM_UNIXTIME, DATE_FORMAT} {
		fn := allSupportedFunctions[fid]
		require.NotEmpty(t, fn.Overloads)
		for _, overload := range fn.Overloads {
			args := make([]*plan.Expr, len(overload.args))
			for i := range args {
				args[i] = notNull
			}
			require.False(t, DeduceNotNullable(EncodeOverloadID(fid, int32(overload.overloadId)), args),
				"function %d overload %d may return NULL for NOT NULL inputs", fid, overload.overloadId)
		}
	}
}

func TestDeduceNotNullableForAggregates(t *testing.T) {
	notNull := &plan.Expr{Typ: plan.Type{NotNullable: true}}
	for _, fid := range []int32{MIN, MAX, SUM, AVG} {
		require.False(t, DeduceNotNullable(EncodeOverloadID(fid, 0), []*plan.Expr{notNull}),
			"aggregate %d can return NULL on empty input", fid)
	}
	for _, fid := range []int32{COUNT, STARCOUNT} {
		require.True(t, DeduceNotNullable(EncodeOverloadID(fid, 0), []*plan.Expr{notNull}),
			"count has a non-null empty-input result")
	}
	distinctCount := int64(uint64(EncodeOverloadID(COUNT, 0)) | Distinct)
	require.True(t, DeduceNotNullable(distinctCount, []*plan.Expr{notNull}))
}

func TestDeduceNotNullableForValueWindowFunctions(t *testing.T) {
	notNull := &plan.Expr{Typ: plan.Type{NotNullable: true}}
	nullable := &plan.Expr{Typ: plan.Type{NotNullable: false}}

	for _, tt := range []struct {
		name string
		fid  int32
		args []*plan.Expr
		want bool
	}{
		{name: "lag without default", fid: LAG, args: []*plan.Expr{notNull}},
		{name: "lag with offset only", fid: LAG, args: []*plan.Expr{notNull, notNull}},
		{name: "lag with non-null default", fid: LAG, args: []*plan.Expr{notNull, notNull, notNull}, want: true},
		{name: "lag with nullable default", fid: LAG, args: []*plan.Expr{notNull, notNull, nullable}},
		{name: "lead without default", fid: LEAD, args: []*plan.Expr{notNull}},
		{name: "lead with non-null default", fid: LEAD, args: []*plan.Expr{notNull, notNull, notNull}, want: true},
		{name: "first value can see empty frame", fid: FIRST_VALUE, args: []*plan.Expr{notNull}},
		{name: "last value can see empty frame", fid: LAST_VALUE, args: []*plan.Expr{notNull}},
		{name: "nth value can miss requested row", fid: NTH_VALUE, args: []*plan.Expr{notNull, notNull}},
		{name: "row number remains non-null", fid: ROW_NUMBER, want: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, DeduceNotNullable(EncodeOverloadID(tt.fid, 0), tt.args))
		})
	}
}

func TestUserLevelLockBuiltinRegistration(t *testing.T) {
	cases := []struct {
		name string
		id   int
		args []types.T
		ret  types.Type
	}{
		{name: "get_lock", id: GET_LOCK, args: []types.T{types.T_varchar, types.T_float64}, ret: types.T_int64.ToType()},
		{name: "release_lock", id: RELEASE_LOCK, args: []types.T{types.T_varchar}, ret: types.T_int64.ToType()},
		{name: "is_free_lock", id: IS_FREE_LOCK, args: []types.T{types.T_varchar}, ret: types.T_int64.ToType()},
		{name: "is_used_lock", id: IS_USED_LOCK, args: []types.T{types.T_varchar}, ret: types.T_uint64.ToType()},
		{name: "release_all_locks", id: RELEASE_ALL_LOCKS, args: []types.T{}, ret: types.T_int64.ToType()},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var fn *FuncNew
			for i := range supportedControlBuiltIns {
				if supportedControlBuiltIns[i].functionId == tc.id {
					fn = &supportedControlBuiltIns[i]
					break
				}
			}
			require.NotNil(t, fn)
			require.Equal(t, plan.Function_STRICT, fn.class)
			require.Equal(t, STANDARD_FUNCTION, fn.layout)
			require.Len(t, fn.Overloads, 1)

			overload := fn.Overloads[0]
			require.Equal(t, tc.args, overload.args)
			require.True(t, overload.volatile)
			require.True(t, overload.realTimeRelated)
			require.Equal(t, tc.ret, overload.retType(nil))
			require.NotNil(t, overload.newOp())
		})
	}
}

func TestIvfF32L2Score(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	input := testutil.NewVector(4, types.T_float64.ToType(), proc.Mp(), false,
		[]float64{math.Sqrt2, math.Inf(1), 2 * float64(math.MaxFloat32), 0})
	defer input.Free(proc.Mp())

	score, err := RunFunctionDirectly(proc, EncodeOverloadID(IVF_F32_L2_SCORE, 0), []*vector.Vector{input}, input.Length())
	require.NoError(t, err)
	defer score.Free(proc.Mp())
	require.Equal(t, types.T_float64, score.GetType().Oid)
	require.Equal(t, []float64{1.4142135381698608, math.Inf(1), math.Inf(1), 0},
		vector.MustFixedColNoTypeCheck[float64](score))

	_, err = GetFunctionByName(proc.Ctx, "_ivf_f32_l2_score", []types.Type{types.T_float64.ToType()})
	require.Error(t, err)
}

func TestRunPositionCharFunctionDirectly(t *testing.T) {
	proc := testutil.NewProcess(t)
	inputs := []*vector.Vector{
		testutil.NewVector(2, types.T_char.ToType(), proc.Mp(), false, []string{"y", "a"}),
		testutil.NewVector(2, types.T_char.ToType(), proc.Mp(), false, []string{"xyz", "bbb"}),
	}
	startMp := proc.Mp().CurrNB()

	v, err := RunFunctionDirectly(proc, EncodeOverloadID(POSITION, 1), inputs, 2)
	require.NoError(t, err)
	require.Equal(t, types.T_int64, v.GetType().Oid)
	require.Equal(t, 2, v.Length())
	require.Equal(t, []int64{2, 0}, vector.MustFixedColNoTypeCheck[int64](v))

	v.Free(proc.Mp())
	proc.Free()
	require.Equal(t, startMp, proc.Mp().CurrNB())
}

func TestRunFunctionDirectly(t *testing.T) {
	// fold case.
	{
		proc := testutil.NewProcess(t)
		v0, err1 := vector.NewConstFixed(types.T_bool.ToType(), true, 10, proc.Mp())
		require.NoError(t, err1)
		v1, err2 := vector.NewConstFixed(types.T_bool.ToType(), true, 10, proc.Mp())
		require.NoError(t, err2)
		inputs := []*vector.Vector{v0, v1}
		startMp := proc.Mp().CurrNB()

		v, err := RunFunctionDirectly(proc, AndFunctionEncodedID, inputs, 10)
		require.NoError(t, err)

		require.Equal(t, 10, v.Length())
		wrapper := vector.GenerateFunctionFixedTypeParameter[bool](v)
		for i := 0; i < 10; i++ {
			value, null := wrapper.GetValue(uint64(i))
			require.Equal(t, false, null)
			require.Equal(t, true, value)
		}

		v.Free(proc.Mp())
		proc.Free()
		require.Equal(t, startMp, proc.Mp().CurrNB())
	}

	// non-fold case.
	{
		proc := testutil.NewProcess(t)
		inputs := []*vector.Vector{
			testutil.NewVector(2, types.T_bool.ToType(), proc.Mp(), false, []bool{true, true}),
			testutil.NewVector(2, types.T_bool.ToType(), proc.Mp(), false, []bool{true, true}),
		}
		startMp := proc.Mp().CurrNB()

		v, err := RunFunctionDirectly(proc, AndFunctionEncodedID, inputs, 2)
		require.NoError(t, err)

		require.Equal(t, 2, v.Length())
		wrapper := vector.GenerateFunctionFixedTypeParameter[bool](v)
		for i := 0; i < 2; i++ {
			value, null := wrapper.GetValue(uint64(i))
			require.Equal(t, false, null)
			require.Equal(t, true, value)
		}

		v.Free(proc.Mp())
		require.Equal(t, startMp, proc.Mp().CurrNB())
	}
}

func TestCastNanoToTimestamp(t *testing.T) {
	inputs := []string{
		"2021-04-13 08:00:00.000000099",
		"2021-04-13 08:00:00.000000101",
		"2021-04-13 08:00:00",
	}
	outputs := make([]int64, len(inputs))
	for i, in := range inputs {
		outputs[i] = convertStringToTimeUtcNano(in)
	}

	testCases := initCastNanoToTimestampTestCase(inputs, outputs)

	proc := testutil.NewProcess(t)
	defer proc.Free()
	for _, tc := range testCases {
		tc.check(t, proc, CastNanoToTimestamp)
	}

}

func initCastNanoToTimestampTestCase(inputs []string, outputs []int64) []functionCase {
	res := make([]functionCase, len(inputs))
	for i := range inputs {
		res[i] = newFunctionCase(fmt.Sprintf("case %d", i),
			wantColumn(types.T_varchar, []string{inputs[i]}),
			int64Col(outputs[i]))
	}
	return res
}

func convertStringToTimeUtcNano(str string) int64 {
	ts, _ := time.Parse("2006-01-02 15:04:05.999999999", str)
	return ts.UTC().UnixNano()
}

func TestFulltextPlanSlots(t *testing.T) {
	for _, fn := range []struct {
		name string
		id   int32
	}{
		{"fulltext_match", FULLTEXT_MATCH},
		{"fulltext_match_score", FULLTEXT_MATCH_SCORE},
	} {
		for _, tc := range []struct {
			slot int32
			keys []types.T
		}{
			{0, []types.T{types.T_varchar}},
			{4, []types.T{types.T_datalink}},
			{5, []types.T{types.T_varchar, types.T_varchar}},
			{18, []types.T{types.T_text, types.T_json}},
			{30, []types.T{types.T_varchar, types.T_varchar, types.T_varchar}},
			{154, []types.T{types.T_datalink, types.T_datalink, types.T_datalink}},
		} {
			inputs := []types.Type{types.T_varchar.ToType(), types.T_int64.ToType()}
			for _, key := range tc.keys {
				inputs = append(inputs, key.ToType())
			}
			got, err := GetFunctionByName(context.Background(), fn.name, inputs)
			require.NoError(t, err)
			require.Equal(t, EncodeOverloadID(fn.id, tc.slot), got.GetEncodedOverloadID())
			require.Equal(t, types.T_float32.ToType(), got.GetReturnType())
		}
	}
}

func TestFixedSignatureSelection(t *testing.T) {
	signatures := []overload{
		{args: []types.T{types.T_int64}},
		{args: []types.T{types.T_varchar, types.T_int64}},
		{args: []types.T{types.T_varchar, types.T_int32}},
	}
	text := types.New(types.T_varchar, 23, 0)
	unknown := types.T_any.ToType()
	exact := []types.Type{text, types.T_int32.ToType()}
	// An exact match wins over an earlier widening cast. Equally good
	// matches keep registration order and preserve the original text width.
	require.Equal(t, newCheckResultWithSuccess(2), fixedTypeMatch(signatures, exact))
	require.Equal(t, newCheckResultWithCast(1, []types.Type{text, types.T_int64.ToType()}), fixedTypeMatch(signatures, []types.Type{text, unknown}))
	require.Equal(t, newCheckResultWithSuccess(1), fixedDirectlyTypeMatch(signatures, []types.Type{unknown, unknown}))
	require.Equal(t, newCheckResultWithSuccess(2), fixedDirectlyTypeMatch(signatures, []types.Type{unknown, exact[1]}))
	require.Equal(t, newCheckResultWithFailure(failedFunctionParametersWrong), fixedDirectlyTypeMatch(signatures, []types.Type{unknown, types.T_bool.ToType()}))
}
