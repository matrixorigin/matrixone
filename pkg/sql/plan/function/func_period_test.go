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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestPeriodMonthArithmetic(t *testing.T) {
	for _, tc := range []struct {
		period, full, delta, expected int64
	}{
		{1, 200001, -1, 199912},
		{12, 200012, 1, 200101},
		{101, 200101, -12, 200001},
		{6912, 206912, 1, 207001},
		{7001, 197001, -1, 196912},
		{9912, 199912, 1, 200001},
		{10001, 10001, 1, 10002},
		{999912, 999912, 1, 1000001},
	} {
		same, ok := diffPeriodMonths(tc.period, tc.full)
		require.True(t, ok)
		require.Zero(t, same)
		next, ok := addPeriodMonths(tc.period, tc.delta)
		require.True(t, ok)
		require.Equal(t, tc.expected, next)
		diff, ok := diffPeriodMonths(next, tc.period)
		require.True(t, ok)
		require.Equal(t, tc.delta, diff)
	}
}

func TestPeriodInvalidAndMaskedRows(t *testing.T) {
	proc := testutil.NewProcess(t)
	i64 := types.T_int64.ToType()
	for _, tc := range []struct {
		name string
		fn   executeLogicOfOverload
	}{
		{"PERIOD_ADD", PeriodAdd},
		{"PERIOD_DIFF", PeriodDiff},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := testutil.MakeInt64Vector([]int64{9912, 0, -1, 202400, 202413}, nil, proc.Mp())
			defer a.Free(proc.Mp())
			b := testutil.MakeInt64Vector([]int64{1, 1, 1, 1, 1}, []uint64{1}, proc.Mp())
			defer b.Free(proc.Mp())
			rs := vector.NewFunctionResultWrapper(i64, proc.Mp())
			defer rs.Free()
			require.NoError(t, rs.PreExtendAndReset(a.Length()))
			mask := &FunctionSelectList{AnyNull: true, SelectList: []bool{true, true, false, false, false}}
			require.NoError(t, tc.fn([]*vector.Vector{a, b}, rs, proc, a.Length(), mask))
			out := rs.GetResultVector()
			require.Equal(t, a.Length(), out.Length())
			want := int64(-1)
			if tc.name == "PERIOD_ADD" {
				want = 200001
			}
			require.Equal(t, want, vector.MustFixedColWithTypeCheck[int64](out)[0])
			for i := 1; i < out.Length(); i++ {
				require.True(t, out.IsNull(uint64(i)))
			}
			require.NoError(t, rs.PreExtendAndReset(a.Length()))
			require.NoError(t, tc.fn([]*vector.Vector{a, b}, rs, proc, a.Length(), nil))
			out = rs.GetResultVector()
			require.Equal(t, a.Length(), out.Length())
			require.Equal(t, want, vector.MustFixedColWithTypeCheck[int64](out)[0])
			for i := 1; i < out.Length(); i++ {
				require.True(t, out.IsNull(uint64(i)))
			}
		})
	}
}

func TestReleasedPeriodOverloads(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	i64 := types.T_int64.ToType()
	for _, tc := range []struct {
		name              string
		id                int32
		right, freshValue int64
	}{
		{"period_add", 375, 0, 200001},
		{"period_diff", 376, 200001, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			left := testutil.MakeInt64Vector([]int64{1}, nil, proc.Mp())
			defer left.Free(proc.Mp())
			right := testutil.MakeInt64Vector([]int64{tc.right}, nil, proc.Mp())
			defer right.Free(proc.Mp())
			args := []*vector.Vector{left, right}
			legacy, err := RunFunctionDirectly(proc, EncodeOverloadID(tc.id, 0), args, 1)
			require.NoError(t, err)
			defer legacy.Free(proc.Mp())
			require.True(t, legacy.IsNull(0))

			overload, err := GetFunctionByName(t.Context(), tc.name, []types.Type{i64, i64})
			require.NoError(t, err)
			require.Equal(t, EncodeOverloadID(tc.id, 7), overload.GetEncodedOverloadID())
			fresh, err := RunFunctionDirectly(proc, overload.GetEncodedOverloadID(), args, 1)
			require.NoError(t, err)
			defer fresh.Free(proc.Mp())
			require.False(t, fresh.IsNull(0))
			require.Equal(t, tc.freshValue, vector.MustFixedColNoTypeCheck[int64](fresh)[0])
		})
	}
}
