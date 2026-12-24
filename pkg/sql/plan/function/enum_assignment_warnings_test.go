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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestEnumAssignmentWarningsAndNumericBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name   string
		typ    types.T
		values any
		want   []types.Enum
		count  uint64
		fn     fEvalFn
	}{
		{"signed", types.T_int64, []int64{-1, 1, 65537, 2}, []types.Enum{0, 1, 0, 2}, 2, castNumericToEnum[int64]},
		{"unsigned", types.T_uint64, []uint64{0, 1, 65536, 3}, []types.Enum{0, 1, 0, 3}, 2, castNumericToEnum[uint64]},
		{"fractional", types.T_float64, []float64{0.5, 1.9, 2.5, 3.9}, []types.Enum{0, 1, 2, 3}, 1, castNumericToEnum[float64]},
		{"labels and quoted zero", types.T_varchar, []string{"a", "bad", "0", "z"}, []types.Enum{1, 0, 0, 0}, 2, CastValueToIndex},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			budget := process.NewWarningDiagnosticBudget(4096)
			warnings := process.NewWarningDiagnosticBatch(10, true, budget)
			proc.SetWarningDiagnosticBatch(warnings)
			inputs := []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"a,b,c", "a,b,c", "a,b,c", "a,b,c"}, nil),
				NewFunctionTestInput(tc.typ.ToType(), tc.values, nil),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{0, 0, 0, 0}, nil),
			}
			if tc.typ == types.T_varchar {
				inputs = append(inputs, NewFunctionTestInput(types.T_int64.ToType(), []int64{int64(types.EnumCollationGeneralCI), int64(types.EnumCollationGeneralCI), int64(types.EnumCollationGeneralCI), int64(types.EnumCollationGeneralCI)}, nil))
			}
			test := NewFunctionTestCase(proc, inputs, NewFunctionTestResult(types.T_enum.ToType(), false, tc.want, nil), tc.fn)
			defer test.result.Free()
			defer func() {
				for _, v := range test.parameters {
					v.Free(proc.Mp())
				}
			}()
			ok, info := test.Run()
			require.True(t, ok, info)
			total, records, owner, charge, _ := warnings.Take()
			require.Equal(t, tc.count, total)
			require.Len(t, records, int(tc.count))
			for _, rec := range records {
				require.Equal(t, uint16(1265), rec.Code)
				require.Equal(t, "Warning", rec.Level)
			}
			owner.Release(charge)
			require.Zero(t, budget.Used())
		})
	}
}

func TestEnumAssignmentResolvesModeOnlyForTruncation(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.SetStmtProfile(&process.StmtProfile{})
	proc.GetStmtProfile().SetStatementRuntimeProfile("Insert", "DML", false)
	mode, lookups := "", 0
	proc.SetResolveVariableFunc(func(name string, _, _ bool) (any, error) {
		require.Equal(t, "sql_mode", name)
		lookups++
		return mode, nil
	})
	test := NewFunctionTestCase(proc, []FunctionTestInput{
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"a,b", "a,b", "a,b"}, nil),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"a", "bad", "bad"}, nil),
	}, NewFunctionTestResult(types.T_enum.ToType(), false, nil, nil), CastValueToIndex)
	defer test.result.Free()
	for _, v := range test.parameters {
		defer v.Free(proc.Mp())
	}
	eval := func(selection *FunctionSelectList) error {
		require.NoError(t, test.result.PreExtendAndReset(test.fnLength))
		return CastValueToIndex(test.parameters, test.result, proc, test.fnLength, selection)
	}
	require.NoError(t, eval(&FunctionSelectList{AnyNull: true, SelectList: []bool{true, false, false}}))
	require.Zero(t, lookups)
	require.NoError(t, eval(nil))
	require.Equal(t, []types.Enum{1, 0, 0}, vector.MustFixedColWithTypeCheck[types.Enum](test.result.GetResultVector()))
	require.Equal(t, 1, lookups)
	mode = "STRICT_TRANS_TABLES"
	require.ErrorContains(t, eval(nil), "bad")
	require.Equal(t, 2, lookups)
}

func TestEnumAssignmentStrictError(t *testing.T) {
	proc := testutil.NewProcess(t)
	test := NewFunctionTestCase(proc, []FunctionTestInput{
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"a,b"}, nil),
		NewFunctionTestInput(types.T_int64.ToType(), []int64{65537}, nil),
	}, NewFunctionTestResult(types.T_enum.ToType(), true, nil, nil), castNumericToEnum[int64])
	defer test.result.Free()
	defer func() {
		for _, v := range test.parameters {
			v.Free(proc.Mp())
		}
	}()
	require.NoError(t, test.result.PreExtendAndReset(1))
	_, err := test.DebugRun()
	var moErr *moerr.Error
	require.ErrorAs(t, err, &moErr)
	require.Equal(t, uint16(1265), moErr.MySQLCode())
}

func TestEnumAssignmentAcrossStoredExpressionShapes(t *testing.T) {
	for _, tc := range []struct {
		name, domain, input string
		args                int
		encoding            int64
		want                types.Enum
		wantErr             bool
	}{
		{"released label", "a,b", "a", 2, 0, 1, false},
		{"released numeric text", "a,b", "2", 3, 0, 2, false},
		{"released octal", "a,b,c,d,e,f,g,h,i,j", "010", 2, 0, 8, false},
		{"released framed hexadecimal", "2#1:a1:b", "0x2", 3, 1, 2, false},
		{"numeric member label", "010,b", "010", 2, 0, 1, false},
		{"hex-like member label", "0x1,b", "0x1", 2, 0, 1, false},
		{"released invalid octal", "a,b,c,d,e,f,g,h", "08", 2, 0, 0, true},
		{"released two-argument overflow", "a,b", "65537", 2, 0, 0, true},
		{"released three-argument overflow", "a,b", "65537", 3, 0, 0, true},
		{"current decimal", "a,b,c,d,e,f,g,h,i,j", "010", 4, 0, 10, false},
		{"current invalid hexadecimal", "a,b", "0x2", 4, 0, 0, true},
		{"current expression overflow", "a,b", "65537", 4, 0, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			args := []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{tc.domain}, nil),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{tc.input}, nil),
			}
			if tc.args >= 3 {
				args = append(args, NewFunctionTestInput(types.T_int64.ToType(), []int64{tc.encoding}, nil))
			}
			if tc.args == 4 {
				args = append(args, NewFunctionTestInput(types.T_int64.ToType(), []int64{0}, nil))
			}
			fn := CastValueToIndex
			if tc.args < 4 {
				fn = castReleasedValueToIndex
			}
			test := NewFunctionTestCase(proc, args, NewFunctionTestResult(types.T_enum.ToType(), tc.wantErr, []types.Enum{tc.want}, nil), fn)
			defer test.result.Free()
			defer func() {
				for _, v := range test.parameters {
					v.Free(proc.Mp())
				}
			}()
			ok, info := test.Run()
			require.True(t, ok, info)
		})
	}
}

func TestReleasedEnumAssignmentNullSelectionAndWarnings(t *testing.T) {
	proc := testutil.NewProcess(t)
	budget := process.NewWarningDiagnosticBudget(4096)
	warnings := process.NewWarningDiagnosticBatch(10, true, budget)
	proc.SetWarningDiagnosticBatch(warnings)
	test := NewFunctionTestCase(proc, []FunctionTestInput{
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"a,b,c,d,e,f,g,h,i,j", "a,b", "a,b", "a,b", "a,b"}, nil),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"010", "0x2", "bad", "bad", "bad"}, []bool{false, false, true, false, false}),
	}, NewFunctionTestResult(types.T_enum.ToType(), false, nil, nil), castReleasedValueToIndex)
	defer test.result.Free()
	defer func() {
		for _, v := range test.parameters {
			v.Free(proc.Mp())
		}
	}()

	require.NoError(t, test.result.PreExtendAndReset(test.fnLength))
	selection := &FunctionSelectList{AnyNull: true, SelectList: []bool{true, true, true, false, true}}
	require.NoError(t, castReleasedValueToIndex(test.parameters, test.result, proc, test.fnLength, selection))
	result := test.result.GetResultVector()
	require.Equal(t, types.Enum(8), vector.GetFixedAtWithTypeCheck[types.Enum](result, 0))
	require.Equal(t, types.Enum(2), vector.GetFixedAtWithTypeCheck[types.Enum](result, 1))
	require.True(t, result.IsNull(2))
	require.True(t, result.IsNull(3))
	require.Equal(t, types.Enum(0), vector.GetFixedAtWithTypeCheck[types.Enum](result, 4))
	total, records, owner, charge, _ := warnings.Take()
	require.EqualValues(t, 1, total)
	require.Len(t, records, 1)
	owner.Release(charge)
	require.Zero(t, budget.Used())
}

type countedEnumValue struct{ calls *int }

func (v countedEnumValue) String() string {
	(*v.calls)++
	return "bad"
}

func TestEnumWarningDoesNotFormatDiscardedDetails(t *testing.T) {
	budget := process.NewWarningDiagnosticBudget(0)
	warnings := process.NewWarningDiagnosticBatch(0, true, budget)
	calls := 0
	require.NoError(t, RecordEnumTruncation(nil, warnings, true, countedEnumValue{calls: &calls}))
	total, records, _, _, _ := warnings.Take()
	require.EqualValues(t, 1, total)
	require.Empty(t, records)
	require.Zero(t, calls)
}

func TestSetInvalidMemberM4A(t *testing.T) {
	for _, permissive := range []bool{false, true} {
		proc := testutil.NewProcess(t)
		warnings := process.NewWarningDiagnosticBatch(10, true, process.NewWarningDiagnosticBudget(4096))
		if permissive {
			proc.SetWarningDiagnosticBatch(warnings)
		}
		tc := NewFunctionTestCase(proc, []FunctionTestInput{
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"a,b"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"a,bad,b"}, nil),
			NewFunctionTestInput(types.T_int64.ToType(), []int64{int64(types.EnumCollationGeneralCI)}, nil),
		}, NewFunctionTestResult(types.T_uint64.ToType(), false, []uint64{3}, nil), CastSetValueToIndex)
		defer tc.result.Free()
		for _, v := range tc.parameters {
			defer v.Free(proc.Mp())
		}
		if permissive {
			ok, info := tc.Run()
			require.True(t, ok, info)
			total, records, owner, charge, _ := warnings.Take()
			defer owner.Release(charge)
			require.EqualValues(t, 1, total)
			require.Len(t, records, 1)
			require.EqualValues(t, 1265, records[0].Code)
		} else {
			require.NoError(t, tc.result.PreExtendAndReset(1))
			_, err := tc.DebugRun()
			var diagnostic *moerr.Error
			require.ErrorAs(t, err, &diagnostic)
			require.EqualValues(t, 1265, diagnostic.MySQLCode())
		}
	}
}

func TestEnumAssignmentStrictDataWriteIgnoresScalarWarningBatch(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.SetStmtProfile(&process.StmtProfile{})
	proc.GetStmtProfile().SetStatementRuntimeProfile("Insert", "DML", false)
	proc.SetResolveVariableFunc(func(name string, _, _ bool) (any, error) {
		require.Equal(t, "sql_mode", name)
		return "STRICT_TRANS_TABLES", nil
	})
	budget := process.NewWarningDiagnosticBudget(4096)
	warnings := process.NewWarningDiagnosticBatch(10, true, budget)
	proc.SetWarningDiagnosticBatch(warnings)

	gotWarnings, allowAdjustment := enumAssignmentWarnings(proc)
	require.Nil(t, gotWarnings)
	require.False(t, allowAdjustment)

	// INSERT IGNORE relaxes strict data writes and preserves the warning batch.
	proc.GetStmtProfile().SetStatementRuntimeProfile("Insert", "DML", true)
	gotWarnings, allowAdjustment = enumAssignmentWarnings(proc)
	require.Same(t, warnings, gotWarnings)
	require.True(t, allowAdjustment)
	warnings.Discard()
	require.Zero(t, budget.Used())
}
