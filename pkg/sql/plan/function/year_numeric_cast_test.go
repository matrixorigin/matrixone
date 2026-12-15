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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestYearCastNumericAndNull(t *testing.T) {
	proc := testutil.NewProcess(t)
	nulls := []bool{false, true}
	year := types.T_year.ToType()
	boundedFloat := types.New(types.T_float32, 3, 1)
	boundedDouble := types.New(types.T_float64, 3, 1)
	for _, tc := range []struct {
		name   string
		target FunctionTestInput
		expect FunctionTestResult
	}{
		{"year", NewFunctionTestInput(year, []types.MoYear{}, nil), NewFunctionTestResult(year, false, []types.MoYear{2024, 0}, nulls)},
		{"integer", NewFunctionTestInput(types.T_int64.ToType(), []int64{}, nil), NewFunctionTestResult(types.T_int64.ToType(), false, []int64{2024, 0}, nulls)},
		{"float", NewFunctionTestInput(types.T_float64.ToType(), []float64{}, nil), NewFunctionTestResult(types.T_float64.ToType(), false, []float64{2024, 0}, nulls)},
		{"bounded float", NewFunctionTestInput(boundedFloat, []float32{}, nil), NewFunctionTestResult(boundedFloat, false, []float32{2024, 0}, nulls)},
		{"bounded double", NewFunctionTestInput(boundedDouble, []float64{}, nil), NewFunctionTestResult(boundedDouble, false, []float64{2024, 0}, nulls)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := NewFunctionTestInput(year, []types.MoYear{2024, 0}, nulls)
			test := NewFunctionTestCase(proc, []FunctionTestInput{input, tc.target}, tc.expect, NewCast)
			ok, info := test.RunAndFree()
			require.True(t, ok, info)
		})
	}
}

func TestYearCastIntegerRangeAndAssignment(t *testing.T) {
	nulls := []bool{false, false, true}
	for _, tc := range []struct {
		name        string
		target      types.Type
		want        any
		wantErr     bool
		wantWarning bool
		sqlMode     string
		fn          executeLogicOfOverload
	}{
		{name: "strict signed", target: types.T_int8.ToType(), wantErr: true, fn: NewStrictCast},
		{name: "strict unsigned", target: types.T_uint8.ToType(), wantErr: true, fn: NewStrictCast},
		{name: "ordinary signed", target: types.T_int8.ToType(), wantErr: true, fn: NewCast},
		{name: "explicit signed", target: types.T_int8.ToType(), wantErr: true, fn: NewExplicitCast},
		{name: "strict smallint", target: types.T_int16.ToType(), want: []int16{2024, 0, 0}, fn: NewStrictCast},
		{name: "nonstrict signed", target: types.T_int8.ToType(), want: []int8{127, 0, 0}, wantWarning: true, fn: NewAssignCast},
		{name: "nonstrict unsigned", target: types.T_uint8.ToType(), want: []uint8{255, 0, 0}, wantWarning: true, fn: NewAssignCast},
		{name: "ignore signed", target: types.T_int8.ToType(), want: []int8{127, 0, 0}, wantWarning: true, sqlMode: "STRICT_TRANS_TABLES", fn: NewAssignIgnoreCast},
		{name: "ignore unsigned", target: types.T_uint8.ToType(), want: []uint8{255, 0, 0}, wantWarning: true, sqlMode: "STRICT_TRANS_TABLES", fn: NewAssignIgnoreCast},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := newMemoryFunctionTestProcess(t)
			t.Cleanup(func() {
				proc.Free()
				require.Zero(t, proc.Mp().CurrNB())
			})
			proc.SetResolveVariableFunc(func(name string, _, _ bool) (interface{}, error) {
				if name == "sql_mode" {
					return tc.sqlMode, nil
				}
				return nil, nil
			})
			warnings := &numericWarningSession{}
			proc.WarningSink = warnings

			inputs := []FunctionTestInput{
				NewFunctionTestInput(types.T_year.ToType(), []types.MoYear{2024, 0, 0}, nulls),
				NewFunctionTestInput(tc.target, emptyCastTargetValues(tc.target), nil),
			}
			test := NewFunctionTestCase(proc, inputs,
				NewFunctionTestResult(tc.target, tc.wantErr, tc.want, nulls), tc.fn)
			ok, info := test.RunAndFree()
			require.True(t, ok, info)
			if tc.wantWarning {
				require.Equal(t, []numericWarning{{
					code: moerr.ER_WARN_DATA_OUT_OF_RANGE,
					msg:  "Out of range value for " + tc.target.Oid.String() + " assignment at row 1",
				}}, warnings.warnings)
			} else {
				require.Empty(t, warnings.warnings)
			}
		})
	}
}

func TestYearCastTinyMetadataChecksPhysicalRange(t *testing.T) {
	for _, tc := range []struct {
		name      string
		target    types.Type
		rangeType string
	}{
		{name: "signed", target: types.New(types.T_int8, 3, 1), rangeType: "int8"},
		{name: "unsigned", target: types.New(types.T_uint8, 3, 1), rangeType: "uint8"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := newMemoryFunctionTestProcess(t)
			t.Cleanup(func() {
				proc.Free()
				require.Zero(t, proc.Mp().CurrNB())
			})
			test := NewFunctionTestCase(proc, []FunctionTestInput{
				NewFunctionTestInput(types.T_year.ToType(), []types.MoYear{2024}, nil),
				NewFunctionTestInput(tc.target, emptyCastTargetValues(tc.target), nil),
			}, NewFunctionTestResult(tc.target, false, nil, nil), NewStrictCast)
			t.Cleanup(test.Free)
			_, err := test.DebugRun()
			require.Error(t, err)
			require.Contains(t, err.Error(), "data type "+tc.rangeType+", value '2024'")
		})
	}
}
