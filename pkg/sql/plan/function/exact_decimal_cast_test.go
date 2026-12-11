// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package function

import (
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestExactDecimalAggregateCastIntegerBounds(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	mp := proc.Mp()
	fromType := types.New(types.T_decimal256, 65, 0)
	for _, tc := range []struct {
		value string
		typ   types.T
		valid bool
	}{
		{"-9223372036854775808", types.T_int64, true},
		{"9223372036854775807", types.T_int64, true},
		{"-9223372036854775809", types.T_int64, false},
		{"9223372036854775808", types.T_int64, false},
		{"18446744073709551615", types.T_uint64, true},
		{"18446744073709551616", types.T_uint64, false},
	} {
		t.Run(fmt.Sprintf("%s/%s", tc.typ, tc.value), func(t *testing.T) {
			v, err := types.ParseDecimal256(tc.value, 65, 0)
			require.NoError(t, err)
			input := vector.NewVec(fromType)
			defer input.Free(mp)
			require.NoError(t, vector.AppendFixed(input, v, false, mp))
			target := vector.NewConstNull(tc.typ.ToType(), 1, mp)
			defer target.Free(mp)
			out, err := RunFunctionDirectly(proc, EncodeOverloadID(CAST, 0), []*vector.Vector{input, target}, 1)
			if !tc.valid {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrOutOfRange), "%v", err)
				return
			}
			require.NoError(t, err)
			defer out.Free(mp)
			var got string
			if tc.typ == types.T_int64 {
				got = fmt.Sprint(vector.MustFixedColNoTypeCheck[int64](out)[0])
			} else {
				got = fmt.Sprint(vector.MustFixedColNoTypeCheck[uint64](out)[0])
			}
			require.Equal(t, tc.value, got)
		})
	}
}

func TestExactDecimalAggregateCast(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	mp := proc.Mp()
	fromType := types.New(types.T_decimal256, 65, 0)
	toType := types.New(types.T_decimal128, 38, 0)
	target := vector.NewConstNull(toType, 1, mp)
	defer target.Free(mp)
	fn, err := GetFunctionByNameWithOverload(proc.Ctx, "cast", []types.Type{fromType, toType}, ExactDecimalCastOverload)
	require.NoError(t, err)

	for _, tc := range []struct {
		value string
		valid bool
	}{
		{"0", true},
		{"99999999999999999999999999999999999999", true},
		{"110000000000000000000000000000000000000", true},
		{"170141183460469231731687303715884105727", true},
		{"-170141183460469231731687303715884105728", true},
		{"170141183460469231731687303715884105728", false},
		{"-170141183460469231731687303715884105729", false},
	} {
		t.Run(tc.value, func(t *testing.T) {
			value, err := types.ParseDecimal256(tc.value, 65, 0)
			require.NoError(t, err)
			input := vector.NewVec(fromType)
			defer input.Free(mp)
			require.NoError(t, vector.AppendFixed(input, value, false, mp))
			output, err := RunFunctionDirectly(proc, fn.GetEncodedOverloadID(), []*vector.Vector{input, target}, 1)
			if !tc.valid {
				require.ErrorContains(t, err, "Decimal128 sum overflow")
				return
			}
			require.NoError(t, err)
			defer output.Free(mp)
			require.Equal(t, tc.value, vector.MustFixedColNoTypeCheck[types.Decimal128](output)[0].Format(0))
		})
	}

	nullInput := vector.NewConstNull(fromType, 1, mp)
	defer nullInput.Free(mp)
	output, err := RunFunctionDirectly(proc, fn.GetEncodedOverloadID(), []*vector.Vector{nullInput, target}, 1)
	require.NoError(t, err)
	defer output.Free(mp)
	require.True(t, output.IsNull(0))

	// The internal aggregate conversion must not change user-written CAST.
	input := vector.NewVec(fromType)
	defer input.Free(mp)
	value, err := types.ParseDecimal256("110000000000000000000000000000000000000", 65, 0)
	require.NoError(t, err)
	require.NoError(t, vector.AppendFixed(input, value, false, mp))
	explicit, err := RunFunctionDirectly(proc, EncodeOverloadID(CAST, 1), []*vector.Vector{input, target}, 1)
	require.NoError(t, err)
	defer explicit.Free(mp)
	require.Equal(t, "99999999999999999999999999999999999999",
		vector.MustFixedColNoTypeCheck[types.Decimal128](explicit)[0].Format(0))
}

func TestExactDecimalAggregateCastScale(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	mp := proc.Mp()
	fromType := types.New(types.T_decimal256, 65, 2)
	toType := types.New(types.T_decimal128, 38, 2)
	value, err := types.ParseDecimal256("-123.45", 65, 2)
	require.NoError(t, err)
	input := vector.NewVec(fromType)
	defer input.Free(mp)
	require.NoError(t, vector.AppendFixed(input, value, false, mp))
	target := vector.NewConstNull(toType, 1, mp)
	defer target.Free(mp)
	output, err := RunFunctionDirectly(proc, EncodeOverloadID(CAST, ExactDecimalCastOverload), []*vector.Vector{input, target}, 1)
	require.NoError(t, err)
	defer output.Free(mp)
	require.Equal(t, "-123.45", vector.MustFixedColNoTypeCheck[types.Decimal128](output)[0].Format(2))

	wrongScale := types.New(types.T_decimal128, 38, 3)
	wrongTarget := vector.NewConstNull(wrongScale, 1, mp)
	defer wrongTarget.Free(mp)
	_, err = RunFunctionDirectly(proc, EncodeOverloadID(CAST, ExactDecimalCastOverload), []*vector.Vector{input, wrongTarget}, 1)
	require.ErrorContains(t, err, "invalid exact decimal aggregate cast")
}

func TestExactDecimalAggregateCastMaskedOverflow(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	mp := proc.Mp()
	fromType := types.New(types.T_decimal256, 65, 0)
	toType := types.New(types.T_decimal128, 38, 0)
	overflow, err := types.ParseDecimal256("170141183460469231731687303715884105728", 65, 0)
	require.NoError(t, err)
	input := vector.NewVec(fromType)
	defer input.Free(mp)
	require.NoError(t, vector.AppendFixedList(input, []types.Decimal256{{}, overflow}, nil, mp))
	target := vector.NewConstNull(toType, 2, mp)
	defer target.Free(mp)
	result := vector.NewFunctionResultWrapper(toType, mp)
	defer result.Free()
	require.NoError(t, result.PreExtendAndReset(2))
	require.NoError(t, exactDecimal256To128([]*vector.Vector{input, target}, result, proc, 2,
		&FunctionSelectList{AnyNull: true, SelectList: []bool{true, false}}))
	require.True(t, result.GetResultVector().IsNull(1))
}
