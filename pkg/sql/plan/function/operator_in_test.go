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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestOperatorInNullableListUsesThreeValuedLogic(t *testing.T) {
	proc := testutil.NewProcess(t)

	tc := NewFunctionTestCase(
		proc,
		[]FunctionTestInput{
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"keep", "key", ""}, []bool{false, false, true}),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"keep", ""}, []bool{false, true}),
		},
		NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true, false, false}, []bool{false, true, true}),
		newOpOperatorStrIn().operatorIn,
	)

	ok, errInfo := tc.Run()
	require.True(t, ok, errInfo)
}

func TestOperatorNotInNullableListUsesThreeValuedLogic(t *testing.T) {
	proc := testutil.NewProcess(t)

	tc := NewFunctionTestCase(
		proc,
		[]FunctionTestInput{
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"keep", "key", ""}, []bool{false, false, true}),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"keep", ""}, []bool{false, true}),
		},
		NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false, false, false}, []bool{false, true, true}),
		newOpOperatorStrIn().operatorNotIn,
	)

	ok, errInfo := tc.Run()
	require.True(t, ok, errInfo)
}

func TestOperatorFixedInConstListUsesThreeValuedLogic(t *testing.T) {
	proc := testutil.NewProcess(t)

	tc := NewFunctionTestCase(
		proc,
		[]FunctionTestInput{
			NewFunctionTestInput(types.T_int32.ToType(), []int32{1, 2, 0}, []bool{false, false, true}),
			NewFunctionTestConstInput(types.T_int32.ToType(), []int32{1}, []bool{false}),
		},
		NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true, false, false}, []bool{false, false, true}),
		newOpOperatorFixedIn[int32]().operatorIn,
	)

	ok, errInfo := tc.Run()
	require.True(t, ok, errInfo)
}

func TestOperatorFixedInConstNullListUsesThreeValuedLogic(t *testing.T) {
	proc := testutil.NewProcess(t)

	tc := NewFunctionTestCase(
		proc,
		[]FunctionTestInput{
			NewFunctionTestInput(types.T_int32.ToType(), []int32{1, 2}, []bool{false, false}),
			NewFunctionTestConstInput(types.T_int32.ToType(), []int32{0}, []bool{true}),
		},
		NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false, false}, []bool{true, true}),
		newOpOperatorFixedIn[int32]().operatorIn,
	)

	ok, errInfo := tc.Run()
	require.True(t, ok, errInfo)
}

func TestOperatorEnumInUsesOrdinalEquality(t *testing.T) {
	proc := testutil.NewProcess(t)

	tc := NewFunctionTestCase(
		proc,
		[]FunctionTestInput{
			NewFunctionTestInput(
				types.T_enum.ToType(),
				[]types.Enum{1, 2, 3, 0},
				[]bool{false, false, false, true}),
			NewFunctionTestInput(
				types.T_enum.ToType(),
				[]types.Enum{1, 3},
				[]bool{false, false}),
		},
		NewFunctionTestResult(
			types.T_bool.ToType(),
			false,
			[]bool{true, false, true, false},
			[]bool{false, false, false, true}),
		newOpOperatorFixedIn[types.Enum]().operatorIn,
	)

	ok, errInfo := tc.Run()
	require.True(t, ok, errInfo)
}

func TestOperatorFixedNotInNullableListUsesThreeValuedLogic(t *testing.T) {
	proc := testutil.NewProcess(t)

	tc := NewFunctionTestCase(
		proc,
		[]FunctionTestInput{
			NewFunctionTestInput(types.T_int32.ToType(), []int32{1, 2, 0}, []bool{false, false, true}),
			NewFunctionTestInput(types.T_int32.ToType(), []int32{1, 0}, []bool{false, true}),
		},
		NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false, false, false}, []bool{false, true, true}),
		newOpOperatorFixedIn[int32]().operatorNotIn,
	)

	ok, errInfo := tc.Run()
	require.True(t, ok, errInfo)
}

func TestOperatorStrInConstListUsesThreeValuedLogic(t *testing.T) {
	proc := testutil.NewProcess(t)

	tc := NewFunctionTestCase(
		proc,
		[]FunctionTestInput{
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"keep", "key", ""}, []bool{false, false, true}),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"keep"}, []bool{false}),
		},
		NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true, false, false}, []bool{false, false, true}),
		newOpOperatorStrIn().operatorIn,
	)

	ok, errInfo := tc.Run()
	require.True(t, ok, errInfo)
}

func TestOperatorStrInConstNullListUsesThreeValuedLogic(t *testing.T) {
	proc := testutil.NewProcess(t)

	tc := NewFunctionTestCase(
		proc,
		[]FunctionTestInput{
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"keep", "key"}, []bool{false, false}),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{""}, []bool{true}),
		},
		NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false, false}, []bool{true, true}),
		newOpOperatorStrIn().operatorIn,
	)

	ok, errInfo := tc.Run()
	require.True(t, ok, errInfo)
}

// The plan carries a slot, which is not always the declared overload ID.
func TestMembershipPlanSlots(t *testing.T) {
	for _, tc := range []struct {
		id, slot int32
		declared int
		oid      types.T
	}{
		{IN, 12, 100, types.T_decimal256},
		{NOT_IN, 12, 100, types.T_decimal256},
		{IN, 25, 24, types.T_year},
		{NOT_IN, 25, 24, types.T_year},
		{IN, 26, 24, types.T_array_float32},
		{IN, 27, 25, types.T_array_float64},
		{IN, 28, 101, types.T_enum},
		{NOT_IN, 26, 101, types.T_enum},
	} {
		ov, ok := GetFunctionByIdWithoutError(EncodeOverloadID(tc.id, tc.slot))
		require.True(t, ok)
		require.Equal(t, tc.declared, ov.overloadId)
		require.Equal(t, []types.T{tc.oid, tc.oid}, ov.args)
	}
}

func TestMembershipExecutorsKeepSeparateLists(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer mpool.DeleteMPool(proc.Mp())
	defer proc.Free()
	for _, tc := range []struct {
		slot                 int32
		oid                  types.T
		input, first, second any
	}{
		{6, types.T_int32, []int32{1, 2}, []int32{1}, []int32{2}},
		{13, types.T_varchar, []string{"a", "b"}, []string{"a"}, []string{"b"}},
	} {
		for _, id := range []int32{IN, NOT_IN} {
			ov, ok := GetFunctionByIdWithoutError(EncodeOverloadID(id, tc.slot))
			require.True(t, ok)
			typ := tc.oid.ToType()
			for i, list := range []any{tc.first, tc.second} {
				exec, _, _, _ := ov.GetExecuteMethod()
				firstMatches := i == 0
				if id == NOT_IN {
					firstMatches = !firstMatches
				}
				c := NewFunctionTestCase(proc, []FunctionTestInput{
					NewFunctionTestInput(typ, tc.input, nil),
					NewFunctionTestInput(typ, list, nil),
				}, NewFunctionTestResult(types.T_bool.ToType(), false, []bool{firstMatches, !firstMatches}, nil), fEvalFn(exec))
				pass, why := c.RunAndFree()
				require.True(t, pass, "function %d, type %v, list %v: %s", id, tc.oid, list, why)
			}
		}
	}
}
