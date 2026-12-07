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
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestYearAssignmentConversion(t *testing.T) {
	for _, tc := range []struct {
		name        string
		typ         types.T
		values      any
		nulls       []bool
		mode        string
		fn          fEvalFn
		want        []types.MoYear
		wantNull    []bool
		wantError   bool
		warningCode uint16
	}{
		{"strict signed overflow", types.T_int64, []int64{1, 2156}, nil, "STRICT_TRANS_TABLES", NewAssignCast, nil, nil, true, 0},
		{"strict unsigned valid", types.T_uint64, []uint64{0, 2, 1901, 2155}, nil, "STRICT_TRANS_TABLES", NewAssignCast, []types.MoYear{0, 2002, 1901, 2155}, nil, false, 0},
		{"strict unsigned overflow", types.T_uint64, []uint64{math.MaxUint64}, nil, "STRICT_TRANS_TABLES", NewAssignCast, nil, nil, true, 0},
		{"ignore unsigned overflow", types.T_uint64, []uint64{math.MaxUint64}, nil, "STRICT_TRANS_TABLES", NewAssignIgnoreCast, []types.MoYear{0}, nil, false, moerr.ER_WARN_DATA_OUT_OF_RANGE},
		{"nonstrict signed overflow", types.T_int64, []int64{2156}, nil, "", NewAssignCast, []types.MoYear{0}, nil, false, moerr.ER_WARN_DATA_OUT_OF_RANGE},
		{"strict invalid string", types.T_varchar, []string{"bad"}, nil, "STRICT_TRANS_TABLES", NewAssignCast, nil, nil, true, 0},
		{"assignment trims string whitespace", types.T_varchar, []string{" 2024 ", " 0 "}, nil, "STRICT_TRANS_TABLES", NewAssignCast, []types.MoYear{2024, 2000}, nil, false, 0},
		{"explicit cast trims string whitespace", types.T_varchar, []string{" 2024 ", " 0 "}, nil, "STRICT_TRANS_TABLES", NewExplicitCast, []types.MoYear{2024, 2000}, nil, false, 0},
		{"ignore invalid string", types.T_varchar, []string{"bad"}, nil, "STRICT_TRANS_TABLES", NewAssignIgnoreCast, []types.MoYear{0}, nil, false, moerr.ER_TRUNCATED_WRONG_VALUE_FOR_FIELD},
		{"ignore numeric string overflow", types.T_varchar, []string{"18446744073709551615"}, nil, "STRICT_TRANS_TABLES", NewAssignIgnoreCast, []types.MoYear{0}, nil, false, moerr.ER_WARN_DATA_OUT_OF_RANGE},
		{"null survives", types.T_int64, []int64{2156}, []bool{true}, "STRICT_TRANS_TABLES", NewAssignCast, []types.MoYear{0}, []bool{true}, false, 0},
		{"query cast invalid remains null", types.T_int64, []int64{2156}, nil, "STRICT_TRANS_TABLES", NewCast, []types.MoYear{0}, []bool{true}, false, 0},
		{"float rounding", types.T_float64, []float64{2.1, 2.5, 69.9}, nil, "STRICT_TRANS_TABLES", NewAssignCast, []types.MoYear{2002, 2003, 1970}, nil, false, 0},
		{"float negative fraction rounds to zero", types.T_float64, []float64{-0.1}, nil, "STRICT_TRANS_TABLES", NewAssignCast, []types.MoYear{0}, nil, false, 0},
		{"float32 negative fraction rounds to zero", types.T_float32, []float32{-0.1, 2.5}, nil, "STRICT_TRANS_TABLES", NewAssignCast, []types.MoYear{0, 2003}, nil, false, 0},
		{"float negative half is invalid", types.T_float64, []float64{-0.5}, nil, "STRICT_TRANS_TABLES", NewAssignCast, nil, nil, true, 0},
		{"ignore invalid float", types.T_float64, []float64{2155.5}, nil, "STRICT_TRANS_TABLES", NewAssignIgnoreCast, []types.MoYear{0}, nil, false, moerr.ER_WARN_DATA_OUT_OF_RANGE},
		{"ignore non-finite float", types.T_float64, []float64{math.Inf(1)}, nil, "STRICT_TRANS_TABLES", NewAssignIgnoreCast, []types.MoYear{0}, nil, false, moerr.ER_WARN_DATA_OUT_OF_RANGE},
		{"explicit float rounds to zero", types.T_float64, []float64{-0.1}, nil, "STRICT_TRANS_TABLES", NewExplicitCast, []types.MoYear{0}, nil, false, 0},
		{"explicit invalid float is null", types.T_float64, []float64{-0.5}, nil, "STRICT_TRANS_TABLES", NewExplicitCast, []types.MoYear{0}, []bool{true}, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			if tc.mode == "" {
				proc.Base.SessionInfo.SqlMode = process.EmptySqlModeSentinel
			} else {
				proc.Base.SessionInfo.SqlMode = tc.mode
			}
			budget := process.NewWarningDiagnosticBudget(4096)
			warnings := process.NewWarningDiagnosticBatch(10, true, budget)
			proc.SetWarningDiagnosticBatch(warnings)
			test := NewFunctionTestCase(proc, []FunctionTestInput{
				NewFunctionTestInput(tc.typ.ToType(), tc.values, tc.nulls),
				NewFunctionTestInput(types.T_year.ToType(), []types.MoYear{}, nil),
			}, NewFunctionTestResult(types.T_year.ToType(), tc.wantError, nil, nil), tc.fn)
			defer test.Free()
			require.NoError(t, test.result.PreExtendAndReset(test.fnLength))
			result, err := test.DebugRun()
			if tc.wantError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				require.Equal(t, len(tc.want), result.Length())
				for i, want := range tc.want {
					if len(tc.wantNull) != 0 && tc.wantNull[i] {
						require.True(t, result.IsNull(uint64(i)))
					} else {
						require.False(t, result.IsNull(uint64(i)))
						require.Equal(t, want, vector.GetFixedAtWithTypeCheck[types.MoYear](result, i))
					}
				}
			}
			total, records, owner, charge, _ := warnings.Take()
			if tc.warningCode == 0 {
				require.Zero(t, total)
			} else {
				require.EqualValues(t, 1, total)
				require.Len(t, records, 1)
				require.Equal(t, tc.warningCode, records[0].Code)
			}
			if owner != nil {
				owner.Release(charge)
			}
			require.Zero(t, budget.Used())
		})
	}
}

func TestYearAssignmentSkipsUnselectedRows(t *testing.T) {
	for _, tc := range []struct {
		name   string
		typ    types.T
		values any
	}{
		{"integer", types.T_int64, []int64{2, 2156, 3}},
		{"float", types.T_float64, []float64{2, 2156, 3}},
		{"decimal", types.T_decimal64, []types.Decimal64{2, 2156, 3}},
		{"text", types.T_varchar, []string{"2", "bad", "3"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			proc.Base.SessionInfo.SqlMode = "STRICT_TRANS_TABLES"
			fc := NewFunctionTestCase(proc, []FunctionTestInput{
				NewFunctionTestInput(tc.typ.ToType(), tc.values, nil),
				NewFunctionTestInput(types.T_year.ToType(), []types.MoYear{}, nil),
			}, NewFunctionTestResult(types.T_year.ToType(), false, nil, nil), NewAssignCast)
			defer fc.Free()
			for _, mask := range []struct {
				name string
				list *FunctionSelectList
				all  bool
			}{
				{"partial", &FunctionSelectList{AnyNull: true, SelectList: []bool{true, false, true}}, false},
				{"all", &FunctionSelectList{AllNull: true}, true},
			} {
				t.Run(mask.name, func(t *testing.T) {
					require.NoError(t, fc.result.PreExtendAndReset(fc.fnLength))
					require.NoError(t, NewAssignCast(fc.parameters, fc.result, proc, fc.fnLength, mask.list))
					result := fc.result.GetResultVector()
					require.True(t, result.IsNull(1), "the invalid masked value must not fail the cast")
					if mask.all {
						require.True(t, result.IsNull(0))
						require.True(t, result.IsNull(2))
					} else {
						require.Equal(t, types.MoYear(2002), vector.GetFixedAtWithTypeCheck[types.MoYear](result, 0))
						require.Equal(t, types.MoYear(2003), vector.GetFixedAtWithTypeCheck[types.MoYear](result, 2))
					}
				})
			}
		})
	}
}

func TestPreparedNumericYearPrecision(t *testing.T) {
	for _, tc := range []struct {
		input string
		kind  vector.PrepareParamKind
		want  types.MoYear
		valid bool
	}{
		{"0", vector.PrepareParamInteger, 0, true},
		{"2.49999999999999999999", vector.PrepareParamDecimal, 2002, true},
		{"2.5", vector.PrepareParamDecimal, 2003, true},
		{"-0.01", vector.PrepareParamDecimal, 0, true},
		{"-0.49", vector.PrepareParamDecimal, 0, true},
		{"-0.5", vector.PrepareParamDecimal, 0, false},
		{"-0.1", vector.PrepareParamFloat, 0, true},
		{"-0.1", vector.PrepareParamFloat32, 0, true},
		{"-0.5", vector.PrepareParamFloat, 0, false},
		{"2155.1", vector.PrepareParamFloat, 2155, true},
		{"2155.5", vector.PrepareParamFloat, 0, false},
		{"NaN", vector.PrepareParamFloat, 0, false},
		{"18446744073709551615", vector.PrepareParamInteger, 0, false},
		{"true", vector.PrepareParamBoolean, 2001, true},
	} {
		t.Run(tc.input, func(t *testing.T) {
			got, err := preparedValueToYear(tc.input, tc.kind)
			if !tc.valid {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}
