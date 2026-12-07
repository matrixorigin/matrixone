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
		want                types.Enum
		wantErr             bool
	}{
		{"released label", "a,b", "a", 2, 1, false},
		{"released numeric text", "a,b", "2", 3, 2, false},
		{"numeric member label", "65537,b", "65537", 2, 1, false},
		{"hex-like member label", "0x1,b", "0x1", 2, 1, false},
		{"released two-argument overflow", "a,b", "65537", 2, 0, true},
		{"released three-argument overflow", "a,b", "65537", 3, 0, true},
		{"current expression overflow", "a,b", "65537", 4, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			args := []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{tc.domain}, nil),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{tc.input}, nil),
			}
			for len(args) < tc.args {
				args = append(args, NewFunctionTestInput(types.T_int64.ToType(), []int64{0}, nil))
			}
			test := NewFunctionTestCase(proc, args, NewFunctionTestResult(types.T_enum.ToType(), tc.wantErr, []types.Enum{tc.want}, nil), CastValueToIndex)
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
