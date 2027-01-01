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
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestPeriodMonthArithmetic(t *testing.T) {
	proc := testutil.NewProcess(t)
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
		p := NewFunctionTestInput(types.T_int64.ToType(), []int64{tc.period}, nil)
		full := NewFunctionTestInput(types.T_int64.ToType(), []int64{tc.full}, nil)
		delta := NewFunctionTestInput(types.T_int64.ToType(), []int64{tc.delta}, nil)
		next := NewFunctionTestInput(types.T_int64.ToType(), []int64{tc.expected}, nil)
		checkFunction(t, proc, PeriodDiff, NewFunctionTestResult(types.T_int64.ToType(), false, []int64{0}, nil), p, full)
		checkFunction(t, proc, PeriodAdd, NewFunctionTestResult(types.T_int64.ToType(), false, []int64{tc.expected}, nil), p, delta)
		checkFunction(t, proc, PeriodDiff, NewFunctionTestResult(types.T_int64.ToType(), false, []int64{tc.delta}, nil), next, p)
	}
}

func TestPeriodInvalidAndNullRows(t *testing.T) {
	proc := testutil.NewProcess(t)
	i64 := types.T_int64.ToType()
	for _, tc := range []struct {
		name string
		fn   executeLogicOfOverload
		want int64
	}{
		{"PERIOD_ADD", PeriodAdd, 200001},
		{"PERIOD_DIFF", PeriodDiff, -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			left := NewFunctionTestInput(i64, []int64{9912, 0, -1, 202400, 202413, 9912, 9912}, []bool{false, false, false, false, false, true, false})
			right := NewFunctionTestInput(i64, []int64{1, 1, 1, 1, 1, 1, 1}, []bool{false, false, false, false, false, false, true})
			want := NewFunctionTestResult(i64, false, []int64{tc.want, 0, 0, 0, 0, 0, 0}, []bool{false, true, true, true, true, true, true})
			checkFunction(t, proc, tc.fn, want, left, right)
		})
	}
}

func TestReleasedPeriodOverloads(t *testing.T) {
	proc := testutil.NewProcess(t)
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

			freshOverload, err := GetFunctionByName(t.Context(), tc.name, []types.Type{i64, i64})
			require.NoError(t, err)
			fresh, err := RunFunctionDirectly(proc, freshOverload.GetEncodedOverloadID(), args, 1)
			require.NoError(t, err)
			defer fresh.Free(proc.Mp())
			require.False(t, fresh.IsNull(0))
			require.Equal(t, tc.freshValue, vector.MustFixedColNoTypeCheck[int64](fresh)[0])
			require.Equal(t, EncodeOverloadID(tc.id, 7), freshOverload.GetEncodedOverloadID())

			legacy, err := RunFunctionDirectly(proc, EncodeOverloadID(tc.id, 0), args, 1)
			require.NoError(t, err)
			defer legacy.Free(proc.Mp())
			require.True(t, legacy.IsNull(0))
		})
		t.Run(tc.name+"_physical_slots", func(t *testing.T) {
			signatures := [][2]types.T{
				{types.T_int64, types.T_int64},
				{types.T_uint64, types.T_int64},
				{types.T_int64, types.T_uint64},
				{types.T_uint64, types.T_uint64},
				{types.T_float64, types.T_int64},
				{types.T_int64, types.T_float64},
				{types.T_float64, types.T_float64},
			}
			for slot := 0; slot < 14; slot++ {
				t.Run(fmt.Sprintf("slot_%d", slot), func(t *testing.T) {
					id := EncodeOverloadID(tc.id, int32(slot))
					physical, err := GetFunctionById(t.Context(), id)
					require.NoError(t, err)
					signature := signatures[slot%len(signatures)]
					require.Equal(t, signature[:], physical.args)
					args := make([]*vector.Vector, len(signature))
					planArgs := make([]*plan.Expr, len(signature))
					for i, typ := range signature {
						value := int64(1)
						if i == 1 {
							value = tc.right
						}
						var v *vector.Vector
						var err error
						switch typ {
						case types.T_int64:
							v, err = vector.NewConstFixed(typ.ToType(), value, 1, proc.Mp())
						case types.T_uint64:
							v, err = vector.NewConstFixed(typ.ToType(), uint64(value), 1, proc.Mp())
						case types.T_float64:
							v, err = vector.NewConstFixed(typ.ToType(), float64(value), 1, proc.Mp())
						}
						require.NoError(t, err)
						defer v.Free(proc.Mp())
						args[i] = v
						planArgs[i] = &plan.Expr{Typ: plan.Type{Id: int32(typ), NotNullable: true}}
					}
					require.False(t, DeduceNotNullable(id, planArgs))
					out, err := RunFunctionDirectly(proc, id, args, 1)
					require.NoError(t, err)
					defer out.Free(proc.Mp())
					if slot < 7 {
						require.True(t, out.IsNull(0))
					} else {
						require.False(t, out.IsNull(0))
						require.Equal(t, tc.freshValue, vector.MustFixedColNoTypeCheck[int64](out)[0])
					}
				})
			}
		})
	}
}

func TestPeriodR2BoundaryKernels(t *testing.T) {
	proc := testutil.NewProcess(t)
	i64 := types.T_int64.ToType()
	left := NewFunctionTestInput(i64, []int64{101, 9912, 202312, 999912, 200013}, nil)
	right := NewFunctionTestInput(i64, []int64{1, 1, 1, 1, 1}, nil)
	checkFunction(t, proc, legacyPeriodAdd, NewFunctionTestResult(i64, false, []int64{200102, 200001, 202401, 0, 0}, []bool{false, false, false, true, true}), left, right)
	checkFunction(t, proc, PeriodAdd, NewFunctionTestResult(i64, false, []int64{0}, nil), NewFunctionTestInput(i64, []int64{1}, nil), NewFunctionTestInput(i64, []int64{-24000}, nil))

	// A malformed persisted physical input must fail before evaluating rows.
	bad := testutil.MakeInt32Vector([]int32{1}, nil, proc.Mp())
	defer bad.Free(proc.Mp())
	valid := testutil.MakeInt64Vector([]int64{1}, nil, proc.Mp())
	defer valid.Free(proc.Mp())
	for _, args := range [][]*vector.Vector{{bad, valid}, {valid, bad}} {
		require.ErrorContains(t, PeriodAdd(args, nil, proc, 0), "period operand")
	}
}
