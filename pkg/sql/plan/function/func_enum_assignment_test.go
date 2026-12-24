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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestCollatedEnumAssignment(t *testing.T) {
	text, number, enum := types.T_varchar.ToType(), types.T_int64.ToType(), types.T_enum.ToType()
	proc := testutil.NewProcess(t)
	proc.SetStmtProfile(&process.StmtProfile{})
	domains := []string{"2#1:a1:A", "2#1:a1:A", "2#3:a,b1:E", "2#3:a,b1:E", "2#3:a,b1:E", "2#3:a,b1:E"}
	nulls := []bool{false, false, false, false, false, true}
	inputs := []FunctionTestInput{
		NewFunctionTestInput(text, domains, nil),
		NewFunctionTestInput(text, []string{"A", "a", "A,B", "2", "0", "E"}, nulls),
		NewFunctionTestConstInput(number, []int64{1, 1, 1, 1, 1, 1}, nil),
		NewFunctionTestInput(number, []int64{2, 2, 3, 3, 3, 3}, nil),
	}
	check := NewFunctionTestCase(proc, inputs,
		NewFunctionTestResult(enum, false, []types.Enum{2, 1, 1, 2, 0, 0}, nulls), castCollatedEnumValueToIndex)
	ok, info := check.RunAndFree()
	require.True(t, ok, info)

	// A malformed descriptor is an error even when an invalid value would be
	// adjusted by INSERT IGNORE.
	proc.GetStmtProfile().SetStatementRuntimeProfile("Insert", "DML", true)
	check = NewFunctionTestCase(proc, []FunctionTestInput{
		NewFunctionTestInput(text, []string{"1#2:a"}, nil),
		NewFunctionTestInput(text, []string{"x"}, nil),
		NewFunctionTestInput(number, []int64{1}, nil),
		NewFunctionTestInput(number, []int64{2}, nil),
	}, NewFunctionTestResult(enum, true, nil, nil), castCollatedEnumValueToIndex)
	ok, info = check.RunAndFree()
	require.True(t, ok, info)
}

func TestCrossDomainEnumAssignment(t *testing.T) {
	text, number, enum := types.T_varchar.ToType(), types.T_int64.ToType(), types.T_enum.ToType()
	proc := testutil.NewProcess(t)
	proc.SetStmtProfile(&process.StmtProfile{})
	inputs := []FunctionTestInput{
		NewFunctionTestConstInput(text, []string{"2#1:a1:A", "2#1:a1:A", "2#1:a1:A", "2#1:a1:A"}, nil),
		NewFunctionTestInput(enum, []types.Enum{1, 2, 0, 1}, []bool{false, false, false, true}),
		NewFunctionTestConstInput(number, []int64{1, 1, 1, 1}, nil),
		NewFunctionTestConstInput(number, []int64{2, 2, 2, 2}, nil),
		NewFunctionTestConstInput(text, []string{"2#1:A1:a", "2#1:A1:a", "2#1:A1:a", "2#1:A1:a"}, nil),
		NewFunctionTestConstInput(number, []int64{1, 1, 1, 1}, nil),
	}
	check := NewFunctionTestCase(proc, inputs,
		NewFunctionTestResult(enum, false, []types.Enum{2, 1, 0, 0}, []bool{false, false, false, true}), castEnumToEnum)
	ok, info := check.RunAndFree()
	require.True(t, ok, info)

	proc.GetStmtProfile().SetStatementRuntimeProfile("Insert", "DML", true)
	inputs[1] = NewFunctionTestInput(enum, []types.Enum{3, 3, 3, 3}, nil)
	check = NewFunctionTestCase(proc, inputs, NewFunctionTestResult(enum, true, nil, nil), castEnumToEnum)
	ok, info = check.RunAndFree()
	require.True(t, ok, info, "IGNORE cannot hide a corrupt source ordinal")
}

func TestTaggedEnumNumericAssignment(t *testing.T) {
	text, number, enum := types.T_varchar.ToType(), types.T_int64.ToType(), types.T_enum.ToType()
	proc := testutil.NewProcess(t)
	proc.SetStmtProfile(&process.StmtProfile{})
	proc.GetStmtProfile().SetStatementRuntimeProfile("Insert", "DML", true)
	check := NewFunctionTestCase(proc, []FunctionTestInput{
		NewFunctionTestConstInput(text, []string{"2#1:a1:b", "2#1:a1:b", "2#1:a1:b", "2#1:a1:b"}, nil),
		NewFunctionTestInput(number, []int64{2, 0, -1, 65537}, nil),
		NewFunctionTestConstInput(number, []int64{1, 1, 1, 1}, nil),
	}, NewFunctionTestResult(enum, false, []types.Enum{2, 0, 0, 0}, nil), castTaggedIntegerToEnum[int64])
	ok, info := check.RunAndFree()
	require.True(t, ok, info)
}

func TestValidateExtractedEnumOrdinal(t *testing.T) {
	text, number, enum := types.T_varchar.ToType(), types.T_int64.ToType(), types.T_enum.ToType()
	proc := testutil.NewProcess(t)
	defer proc.Free()
	inputs := []FunctionTestInput{
		NewFunctionTestConstInput(text, []string{"2#1:a1:A"}, nil),
		NewFunctionTestInput(enum, []types.Enum{0, 1, 2, 0}, []bool{false, false, false, true}),
		NewFunctionTestConstInput(number, []int64{1}, nil),
	}
	check := NewFunctionTestCase(proc, inputs,
		NewFunctionTestResult(enum, false, []types.Enum{0, 1, 2, 0}, []bool{false, false, false, true}), validateEnumOrdinal)
	ok, info := check.RunAndFree()
	require.True(t, ok, info)
	inputs[1] = NewFunctionTestInput(enum, []types.Enum{3}, nil)
	check = NewFunctionTestCase(proc, inputs, NewFunctionTestResult(enum, true, nil, nil), validateEnumOrdinal)
	ok, info = check.RunAndFree()
	require.True(t, ok, info)
}

// mo_enum_ignore_fill is coalesce for two values of one ENUM type: the stored
// value, or the fill where it is NULL. It applies no assignment rules, so the
// empty error value 0 passes outside IGNORE too (#35858).
func TestEnumIgnoreFill(t *testing.T) {
	enum := types.T_enum.ToType()
	proc := testutil.NewProcess(t)
	proc.SetStmtProfile(&process.StmtProfile{})
	run := func(values []types.Enum, nulls []bool, fill types.Enum, fillNull bool, want []types.Enum, wantNulls []bool) {
		t.Helper()
		check := NewFunctionTestCase(proc, []FunctionTestInput{
			NewFunctionTestInput(enum, values, nulls),
			NewFunctionTestConstInput(enum, []types.Enum{fill}, []bool{fillNull}),
		}, NewFunctionTestResult(enum, false, want, wantNulls), enumIgnoreFill)
		ok, info := check.RunAndFree()
		require.True(t, ok, info)
	}
	run([]types.Enum{0, 1, 2, 0}, []bool{false, false, false, true}, 1, false,
		[]types.Enum{0, 1, 2, 1}, []bool{false, false, false, false})
	run([]types.Enum{2, 0}, []bool{false, true}, 0, false,
		[]types.Enum{2, 0}, []bool{false, false})
	run([]types.Enum{2, 0}, []bool{false, true}, 0, true,
		[]types.Enum{2, 0}, []bool{false, true})
}
