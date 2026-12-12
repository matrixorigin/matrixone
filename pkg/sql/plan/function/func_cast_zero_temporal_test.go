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
	"fmt"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// Empty string payloads retain the 4.2 nullable TIME contract regardless of
// transport, source vector, or strict mode. IGNORE has its own adjustment rule.
func TestEmptyTimeConversionPreservesReleaseContract(t *testing.T) {
	for _, sqlMode := range []string{"", "STRICT_TRANS_TABLES"} {
		for _, source := range []types.T{types.T_varchar, types.T_varbinary} {
			for _, binary := range []bool{false, true} {
				for name, fn := range map[string]executeLogicOfOverload{"expression": NewCast, "explicit": NewExplicitCast, "assignment": NewAssignCast} {
					t.Run(fmt.Sprintf("%s/%s/bin=%t/%s", sqlMode, source, binary, name), func(t *testing.T) {
						proc := testutil.NewProcess(t)
						proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) { return sqlMode, nil })
						session := &numericWarningSession{}
						proc.Session = session
						inputs := []FunctionTestInput{
							NewFunctionTestInput(source.ToType(), []string{"", " ", "15", "", "bad"}, []bool{false, false, false, true, true}),
							NewFunctionTestInput(types.T_time.ToType(), []types.Time{}, nil),
						}
						expect := NewFunctionTestResult(types.T_time.ToType(), false,
							[]types.Time{0, 0, 15 * types.MicroSecsPerSec, 0, 0}, []bool{true, false, false, true, true})
						tc := NewFunctionTestCase(proc, inputs, expect, fn)
						defer tc.Free()
						tc.result.SetArgumentIsBin([]bool{binary})
						ok, info := tc.Run()
						require.True(t, ok, info)
						if source == types.T_varchar && !binary && name != "assignment" {
							require.Len(t, session.warnings, 1)
							require.Equal(t, "Truncated incorrect time value: ''", session.warnings[0].msg)
						} else {
							require.Empty(t, session.warnings)
						}
					})
				}
			}
		}
	}
}

func TestCastZeroTemporalToNumericUsesZero(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.GetSessionInfo().TimeZone = time.FixedZone("UTC+8", 8*60*60)
	zeroDecimal, err := types.ParseDecimal128("0.000000", 20, 6)
	require.NoError(t, err)

	for _, tc := range []struct {
		name   string
		inputs []FunctionTestInput
		expect FunctionTestResult
	}{
		{
			name: "zero date to signed",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_date.ToType(), []types.Date{types.ZeroDate}, nil),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{}, nil),
			},
			expect: NewFunctionTestResult(types.T_int64.ToType(), false, []int64{0}, nil),
		},
		{
			name: "zero datetime to decimal",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_datetime.ToTypeWithScale(6), []types.Datetime{types.ZeroDatetime}, nil),
				NewFunctionTestInput(types.New(types.T_decimal128, 20, 6), []types.Decimal128{}, nil),
			},
			expect: NewFunctionTestResult(types.New(types.T_decimal128, 20, 6), false, []types.Decimal128{zeroDecimal}, nil),
		},
		{
			name: "zero timestamp to decimal",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_timestamp.ToTypeWithScale(6), []types.Timestamp{types.ZeroTimestamp}, nil),
				NewFunctionTestInput(types.New(types.T_decimal128, 20, 6), []types.Decimal128{}, nil),
			},
			expect: NewFunctionTestResult(types.New(types.T_decimal128, 20, 6), false, []types.Decimal128{zeroDecimal}, nil),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fcTC := NewFunctionTestCase(proc, tc.inputs, tc.expect, NewCast)
			succeed, info := fcTC.RunAndFree()
			require.True(t, succeed, info)
		})
	}
}

func TestCastZeroTemporalStringsProducesNonNullSentinels(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.GetSessionInfo().TimeZone = time.FixedZone("UTC+8", 8*60*60)

	for _, tc := range []struct {
		name   string
		inputs []FunctionTestInput
		expect FunctionTestResult
	}{
		{
			name: "string to zero date",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"0000-00-00"}, nil),
				NewFunctionTestInput(types.T_date.ToType(), []types.Date{}, nil),
			},
			expect: NewFunctionTestResult(types.T_date.ToType(), false, []types.Date{types.ZeroDate}, nil),
		},
		{
			name: "zero datetime string to zero date",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"0000-00-00 00:00:00"}, nil),
				NewFunctionTestInput(types.T_date.ToType(), []types.Date{}, nil),
			},
			expect: NewFunctionTestResult(types.T_date.ToType(), false, []types.Date{types.ZeroDate}, nil),
		},
		{
			name: "string to zero datetime",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"0000-00-00 00:00:00"}, nil),
				NewFunctionTestInput(types.T_datetime.ToType(), []types.Datetime{}, nil),
			},
			expect: NewFunctionTestResult(types.T_datetime.ToType(), false, []types.Datetime{types.ZeroDatetime}, nil),
		},
		{
			name: "string to zero timestamp",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"0000-00-00 00:00:00"}, nil),
				NewFunctionTestInput(types.T_timestamp.ToType(), []types.Timestamp{}, nil),
			},
			expect: NewFunctionTestResult(types.T_timestamp.ToType(), false, []types.Timestamp{types.ZeroTimestamp}, nil),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fcTC := NewFunctionTestCase(proc, tc.inputs, tc.expect, NewCast)
			succeed, info := fcTC.RunAndFree()
			require.True(t, succeed, info)
		})
	}
}

func TestExplicitCastZeroTemporalStringsHonorStrictNoZeroDate(t *testing.T) {
	for _, tc := range []struct {
		name      string
		input     string
		target    types.Type
		wantNull  bool
		configure func(*process.Process)
	}{
		{
			name:     "strict and no zero date returns null for date",
			input:    "0000-00-00",
			target:   types.T_date.ToType(),
			wantNull: true,
			configure: func(proc *process.Process) {
				proc.SetResolveVariableFunc(func(varName string, isSystemVar, isGlobalVar bool) (interface{}, error) {
					require.Equal(t, "sql_mode", varName)
					return "STRICT_TRANS_TABLES,NO_ZERO_DATE", nil
				})
			},
		},
		{
			name:     "strict and no zero date returns null for datetime",
			input:    "0000-00-00 00:00:00",
			target:   types.T_datetime.ToType(),
			wantNull: true,
			configure: func(proc *process.Process) {
				proc.SetResolveVariableFunc(func(varName string, isSystemVar, isGlobalVar bool) (interface{}, error) {
					require.Equal(t, "sql_mode", varName)
					return "STRICT_ALL_TABLES,NO_ZERO_DATE", nil
				})
			},
		},
		{
			name:     "strict and no zero date returns null for timestamp",
			input:    "0000-00-00 00:00:00",
			target:   types.T_timestamp.ToType(),
			wantNull: true,
			configure: func(proc *process.Process) {
				proc.SetResolveVariableFunc(func(varName string, isSystemVar, isGlobalVar bool) (interface{}, error) {
					require.Equal(t, "sql_mode", varName)
					return "STRICT_TRANS_TABLES,NO_ZERO_DATE", nil
				})
			},
		},
		{
			name:     "traditional returns null for date",
			input:    "0000-00-00",
			target:   types.T_date.ToType(),
			wantNull: true,
			configure: func(proc *process.Process) {
				proc.SetResolveVariableFunc(func(varName string, isSystemVar, isGlobalVar bool) (interface{}, error) {
					require.Equal(t, "sql_mode", varName)
					return "TRADITIONAL", nil
				})
			},
		},
		{
			name:     "remote strict no zero date policy returns null without resolver",
			input:    "0000-00-00",
			target:   types.T_date.ToType(),
			wantNull: true,
			configure: func(proc *process.Process) {
				proc.GetSessionInfo().ExplicitZeroTemporalCastReturnsNull = true
			},
		},
		{
			name:     "strict without no zero date keeps sentinel",
			input:    "0000-00-00",
			target:   types.T_date.ToType(),
			wantNull: false,
			configure: func(proc *process.Process) {
				proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) {
					return "STRICT_TRANS_TABLES", nil
				})
			},
		},
		{
			name:     "no zero date without strict nulls expression",
			input:    "0000-00-00 00:00:00",
			target:   types.T_datetime.ToType(),
			wantNull: true,
			configure: func(proc *process.Process) {
				proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) {
					return "NO_ZERO_DATE", nil
				})
			},
		},
		{
			name:     "resolver nil keeps sentinel",
			input:    "0000-00-00 00:00:00",
			target:   types.T_timestamp.ToType(),
			wantNull: false,
			configure: func(proc *process.Process) {
				proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) {
					return nil, nil
				})
			},
		},
		{
			name:     "resolver non string keeps sentinel",
			input:    "0000-00-00",
			target:   types.T_date.ToType(),
			wantNull: false,
			configure: func(proc *process.Process) {
				proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) {
					return int64(1), nil
				})
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			proc.GetSessionInfo().TimeZone = time.UTC
			tc.configure(proc)

			result := runStringTemporalCast(t, proc, NewCast, tc.input, tc.target)
			require.Equal(t, tc.wantNull, result.nulls[0])
		})
	}
}

func TestAssignmentCastZeroTemporalStringsPreserveSentinels(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.GetSessionInfo().TimeZone = time.UTC
	proc.SetResolveVariableFunc(func(varName string, isSystemVar, isGlobalVar bool) (interface{}, error) {
		require.Equal(t, "sql_mode", varName)
		return "STRICT_TRANS_TABLES,NO_ZERO_DATE", nil
	})

	for _, tc := range []struct {
		name   string
		input  string
		target types.Type
	}{
		{name: "date", input: "0000-00-00", target: types.T_date.ToType()},
		{name: "datetime", input: "0000-00-00 00:00:00", target: types.T_datetime.ToType()},
		{name: "timestamp", input: "0000-00-00 00:00:00", target: types.T_timestamp.ToType()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			explicit := runStringTemporalCast(t, proc, NewCast, tc.input, tc.target)
			require.True(t, explicit.nulls[0], "explicit cast should return SQL NULL before assignment")

			assignment := runStringTemporalCast(t, proc, NewStrictCast, tc.input, tc.target)
			require.False(t, assignment.nulls[0], "assignment cast should preserve zero temporal sentinel")
		})
	}
}

func TestAssignmentDateCastRejectsInvalidStrings(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.GetSessionInfo().TimeZone = time.UTC

	for _, input := range []string{"2020-00-00", "2024-02-31"} {
		t.Run(input, func(t *testing.T) {
			// Invalid DATE values in an expression keep the existing CAST
			// behavior and evaluate to SQL NULL.
			expression := runStringTemporalCast(
				t,
				proc,
				NewCast,
				input,
				types.T_date.ToType(),
			)
			require.True(t, expression.nulls[0])

			// Runtime DML assignments, including prepared parameters, use
			// cast_strict and must not silently persist the invalid value as
			// NULL when the equivalent literal assignment is rejected.
			inputVec := testutil.MakeVarcharVector([]string{input}, nil, proc.Mp())
			defer inputVec.Free(proc.Mp())
			targetType := vector.NewConstNull(types.T_date.ToType(), 1, proc.Mp())
			defer targetType.Free(proc.Mp())
			result := vector.NewFunctionResultWrapper(types.T_date.ToType(), proc.Mp())
			defer result.Free()
			require.NoError(t, result.PreExtendAndReset(1))

			err := NewStrictCast(
				[]*vector.Vector{inputVec, targetType},
				result,
				proc,
				1,
			)
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidArg), err)
			require.Contains(t, err.Error(), input)
		})
	}
}

func TestDateAssignmentDiagnosesDatetimeNarrowing(t *testing.T) {
	explicitProc := testutil.NewProcess(t)
	explicit := runStringTemporalCast(t, explicitProc, NewExplicitCast,
		"2026-10-21 10:20:30", types.T_date.ToType())
	require.False(t, explicit.nulls[0])
	for _, value := range []string{
		"2026-10-21 10:20:30",
		"2026-10-21 10-20-30",
		"2026-10-21 23:59:59.9999999",
		"2026-10-21 00:00:00.0000001",
	} {
		for _, tc := range []struct {
			name, mode string
			ignore     bool
			wantError  bool
		}{
			{"strict", "STRICT_TRANS_TABLES", false, true},
			{"nonstrict", "", false, false},
			{"ignore", "STRICT_TRANS_TABLES", true, false},
		} {
			t.Run(fmt.Sprintf("%s/%s", tc.name, value), func(t *testing.T) {
				proc := testutil.NewProcess(t)
				proc.SetResolveVariableFunc(func(name string, _, _ bool) (interface{}, error) {
					if name == "sql_mode" {
						return tc.mode, nil
					}
					return nil, nil
				})
				warnings := &numericWarningSession{}
				proc.WarningSink = warnings
				input := testutil.MakeVarcharVector([]string{value}, nil, proc.Mp())
				defer input.Free(proc.Mp())
				target := vector.NewConstNull(types.T_date.ToType(), 1, proc.Mp())
				defer target.Free(proc.Mp())
				result := vector.NewFunctionResultWrapper(types.T_date.ToType(), proc.Mp())
				defer result.Free()
				require.NoError(t, result.PreExtendAndReset(1))
				fn := NewAssignCast
				if tc.ignore {
					fn = NewAssignIgnoreCast
				}
				err := fn([]*vector.Vector{input, target}, result, proc, 1)
				if tc.wantError {
					require.Error(t, err)
					require.Empty(t, warnings.warnings)
					return
				}
				require.NoError(t, err)
				require.Len(t, warnings.warnings, 1)
				require.Equal(t, moerr.ER_TRUNCATED_WRONG_VALUE, warnings.warnings[0].code)
				require.Equal(t, types.DateFromCalendar(2026, 10, 21), vector.GetFixedAtNoTypeCheck[types.Date](result.GetResultVector(), 0))
			})
		}
	}
}

func TestTypedDatetimeAssignmentDiagnosesDateNarrowing(t *testing.T) {
	value := types.DatetimeFromClock(2026, 10, 21, 10, 20, 30, 0)
	for _, tc := range []struct {
		name, mode string
		ignore     bool
		wantError  bool
	}{
		{"strict", "STRICT_TRANS_TABLES", false, true},
		{"nonstrict", "", false, false},
		{"ignore", "STRICT_TRANS_TABLES", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			proc.SetResolveVariableFunc(func(name string, _, _ bool) (interface{}, error) {
				if name == "sql_mode" {
					return tc.mode, nil
				}
				return nil, nil
			})
			warnings := &numericWarningSession{}
			proc.WarningSink = warnings
			input := vector.NewVec(types.T_datetime.ToType(), proc.Mp())
			defer input.Free(proc.Mp())
			require.NoError(t, vector.AppendFixed(input, value, false, proc.Mp()))
			target := vector.NewConstNull(types.T_date.ToType(), 1, proc.Mp())
			defer target.Free(proc.Mp())
			result := vector.NewFunctionResultWrapper(types.T_date.ToType(), proc.Mp())
			defer result.Free()
			require.NoError(t, result.PreExtendAndReset(1))
			fn := NewAssignCast
			if tc.ignore {
				fn = NewAssignIgnoreCast
			}
			err := fn([]*vector.Vector{input, target}, result, proc, 1)
			if tc.wantError {
				require.Error(t, err)
				require.Empty(t, warnings.warnings)
				return
			}
			require.NoError(t, err)
			require.Len(t, warnings.warnings, 1)
			require.Equal(t, types.DateFromCalendar(2026, 10, 21), vector.GetFixedAtNoTypeCheck[types.Date](result.GetResultVector(), 0))
		})
	}
}

func TestDatetimeExpressionCastInvalidStrings(t *testing.T) {
	for _, source := range []types.T{types.T_char, types.T_varchar, types.T_text, types.T_binary, types.T_varbinary, types.T_blob} {
		for name, fn := range map[string]executeLogicOfOverload{"ordinary": NewCast, "explicit": NewExplicitCast} {
			t.Run(source.String()+"/"+name, func(t *testing.T) {
				proc := testutil.NewProcess(t)
				warnings := &numericWarningSession{}
				proc.WarningSink = warnings
				target := types.T_datetime.ToTypeWithScale(6)
				fc := NewFunctionTestCase(proc, []FunctionTestInput{
					NewFunctionTestInput(source.ToType(),
						[]string{"2026-02-30", "2026-13-01", "not a date", "", " ", "ignored", "2024-02-29 12:34:56.123456", "masked"},
						[]bool{false, false, false, false, false, true, false, true}),
					NewFunctionTestInput(target, []types.Datetime{}, nil),
				}, NewFunctionTestResult(target, false,
					[]types.Datetime{0, 0, 0, 0, 0, 0, types.DatetimeFromClock(2024, 2, 29, 12, 34, 56, 123456), 0},
					[]bool{true, true, true, true, true, true, false, true}), fn)
				ok, info := fc.RunAndFree()
				require.True(t, ok, info)
				if isTemporalTextSource(source) {
					require.Len(t, warnings.warnings, 5)
				} else {
					require.Empty(t, warnings.warnings)
				}
			})
		}
	}
	for _, sqlMode := range []string{"", "STRICT_TRANS_TABLES,NO_ZERO_DATE", "TIME_TRUNCATE_FRACTIONAL"} {
		for _, scale := range []int32{0, 6} {
			t.Run(fmt.Sprintf("precision/%s/%d", sqlMode, scale), func(t *testing.T) {
				proc := testutil.NewProcess(t)
				proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) { return sqlMode, nil })
				result := runStringTemporalCast(t, proc, NewCast, "bad", types.T_datetime.ToTypeWithScale(scale),
					"2024-02-29 12:34:56.9999999")
				want := types.DatetimeFromClock(2024, 2, 29, 12, 34, 57, 0)
				if sqlMode == "TIME_TRUNCATE_FRACTIONAL" {
					fraction := uint32(0)
					if scale == 6 {
						fraction = 999999
					}
					want = types.DatetimeFromClock(2024, 2, 29, 12, 34, 56, fraction)
				}
				require.Equal(t, []bool{true, false}, result.nulls)
				require.Equal(t, want, result.datetimes[1])
			})
		}
	}
}

func TestDatetimeInvalidCastRetainsRestrictedDomains(t *testing.T) {
	for _, tc := range []struct {
		name    string
		fn      executeLogicOfOverload
		sqlMode string
		binary  bool
	}{
		{name: "strict assignment", fn: NewStrictCast},
		{name: "runtime strict assignment", fn: NewAssignCast, sqlMode: "STRICT_TRANS_TABLES"},
		{name: "non-strict assignment", fn: NewAssignCast},
		{name: "binary ignore", fn: NewAssignIgnoreCast, binary: true},
		{name: "comparison", fn: NewComparisonCast},
		{name: "set operation", fn: NewSetOperationCast},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) { return tc.sqlMode, nil })
			target := types.T_datetime.ToTypeWithScale(6)
			fc := NewFunctionTestCase(proc, []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"2026-02-30"}, nil),
				NewFunctionTestInput(target, []types.Datetime{}, nil),
			}, NewFunctionTestResult(target, true, []types.Datetime{}, nil), tc.fn)
			defer fc.Free()
			fc.result.SetArgumentIsBin([]bool{tc.binary})
			require.NoError(t, fc.result.PreExtendAndReset(1))
			err := tc.fn(fc.parameters, fc.result, proc, 1)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), err)
		})
	}
	// These types share string dispatch but are outside the tolerant text domain.
	for _, source := range []types.T{types.T_datalink, types.T_geometry} {
		t.Run(source.String(), func(t *testing.T) {
			proc := testutil.NewProcess(t)
			input := newVectorByType(proc.Mp(), source.ToType(), []string{"not a date"}, nil)
			defer input.Free(proc.Mp())
			result := vector.NewFunctionResultWrapper(types.T_datetime.ToType(), proc.Mp())
			defer result.Free()
			require.NoError(t, result.PreExtendAndReset(1))
			err := strToDatetime(proc, vector.GenerateFunctionStrParameter(input),
				vector.MustFunctionResult[types.Datetime](result), 1, castModeNormal)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), err)
		})
	}
	// The classification must never absorb an unrelated evaluator failure.
	require.False(t, isTemporalLexicalConversionError(moerr.NewInternalErrorNoCtx("unrelated")))
}

func TestExplicitCastZeroTemporalResolverErrorPropagates(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.GetSessionInfo().TimeZone = time.UTC
	proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) {
		return nil, fmt.Errorf("sql_mode lookup failed")
	})

	for _, tc := range []struct {
		name   string
		target types.Type
		fn     executeLogicOfOverload
	}{
		{name: "date cast", target: types.T_date.ToType(), fn: NewCast},
		{name: "datetime cast", target: types.T_datetime.ToType(), fn: NewCast},
		{name: "date function", target: types.T_date.ToType(), fn: DateStringToDate},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inputVec := testutil.MakeVarcharVector([]string{"0000-00-00"}, nil, proc.Mp())
			defer inputVec.Free(proc.Mp())
			targetType := vector.NewConstNull(tc.target, 1, proc.Mp())
			defer targetType.Free(proc.Mp())
			result := vector.NewFunctionResultWrapper(tc.target, proc.Mp())
			defer result.Free()
			require.NoError(t, result.PreExtendAndReset(1))
			err := tc.fn([]*vector.Vector{inputVec, targetType}, result, proc, 1)
			require.ErrorContains(t, err, "sql_mode lookup failed")
		})
	}
}

type temporalCastResult struct {
	nulls      []bool
	dates      []types.Date
	datetimes  []types.Datetime
	timestamps []types.Timestamp
}

func runStringTemporalCast(
	t *testing.T,
	proc *process.Process,
	fn executeLogicOfOverload,
	input string,
	target types.Type,
	extraInputs ...string,
) temporalCastResult {
	t.Helper()

	values := append([]string{input}, extraInputs...)
	inputVec := testutil.MakeVarcharVector(values, nil, proc.Mp())
	defer inputVec.Free(proc.Mp())
	targetType := vector.NewConstNull(target, len(values), proc.Mp())
	defer targetType.Free(proc.Mp())
	result := vector.NewFunctionResultWrapper(target, proc.Mp())
	defer result.Free()
	require.NoError(t, result.PreExtendAndReset(len(values)))
	require.NoError(t, fn([]*vector.Vector{inputVec, targetType}, result, proc, len(values)))

	rsVec := result.GetResultVector()
	out := temporalCastResult{nulls: make([]bool, len(values))}
	for i := range values {
		out.nulls[i] = rsVec.GetNulls().Contains(uint64(i))
	}

	switch target.Oid {
	case types.T_date:
		out.dates = append([]types.Date(nil), vector.MustFixedColNoTypeCheck[types.Date](rsVec)...)
	case types.T_datetime:
		out.datetimes = append([]types.Datetime(nil), vector.MustFixedColNoTypeCheck[types.Datetime](rsVec)...)
	case types.T_timestamp:
		out.timestamps = append([]types.Timestamp(nil), vector.MustFixedColNoTypeCheck[types.Timestamp](rsVec)...)
	default:
		t.Fatalf("unsupported target type %s", target)
	}
	return out
}

func TestUnixTimestampZeroValueReturnsNull(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.GetSessionInfo().TimeZone = time.UTC
	varcharInput := []FunctionTestInput{
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"0000-00-00 00:00:00"}, nil),
	}

	for _, tc := range []struct {
		name   string
		inputs []FunctionTestInput
		expect FunctionTestResult
		fn     executeLogicOfOverload
	}{
		{
			name: "typed timestamp",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_timestamp.ToType(), []types.Timestamp{types.ZeroTimestamp}, nil),
			},
			expect: NewFunctionTestResult(types.T_int64.ToType(), false, []int64{0}, []bool{true}),
			fn:     builtInUnixTimestamp,
		},
		{
			name: "typed timestamp decimal",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_timestamp.ToTypeWithScale(6), []types.Timestamp{types.ZeroTimestamp}, nil),
			},
			expect: NewFunctionTestResult(types.New(types.T_decimal128, 38, 6), false, []types.Decimal128{{}}, []bool{true}),
			fn:     builtInUnixTimestamp,
		},
		{
			name:   "varchar int64",
			inputs: varcharInput,
			expect: NewFunctionTestResult(types.T_int64.ToType(), false, []int64{0}, []bool{true}),
			fn:     builtInUnixTimestampVarcharToInt64,
		},
		{
			name:   "varchar float64",
			inputs: varcharInput,
			expect: NewFunctionTestResult(types.T_float64.ToType(), false, []float64{0}, []bool{true}),
			fn:     builtInUnixTimestampVarcharToFloat64,
		},
		{
			name:   "varchar decimal128",
			inputs: varcharInput,
			expect: NewFunctionTestResult(types.New(types.T_decimal128, 38, 6), false, []types.Decimal128{{}}, []bool{true}),
			fn:     builtInUnixTimestampVarcharToDecimal128,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fcTC := NewFunctionTestCase(proc, tc.inputs, tc.expect, tc.fn)
			succeed, info := fcTC.RunAndFree()
			require.True(t, succeed, info)
		})
	}
}

func TestUnixTimestampInvalidPreEpochAndNull(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.GetSessionInfo().TimeZone = time.UTC
	preEpoch, err := types.ParseTimestamp(time.UTC, "1969-12-31 23:59:59.999999", 6)
	require.NoError(t, err)
	epoch, err := types.ParseTimestamp(time.UTC, "1970-01-01 00:00:00.000000", 6)
	require.NoError(t, err)
	postEpoch, err := types.ParseTimestamp(time.UTC, "1970-01-01 00:00:01.500000", 6)
	require.NoError(t, err)

	stringValues := []string{
		"2021-02-29",
		"not-a-datetime",
		"0000-00-00 00:00:00",
		"1969-12-31 23:59:59.999999",
		"1970-01-01 00:00:00.000000",
		"1970-01-01 00:00:01.500000",
		"",
	}
	stringNulls := []bool{false, false, false, false, false, false, true}

	for _, test := range []struct {
		name   string
		inputs []FunctionTestInput
		expect FunctionTestResult
		fn     executeLogicOfOverload
	}{
		{
			name: "typed integer",
			inputs: []FunctionTestInput{NewFunctionTestInput(types.T_timestamp.ToType(),
				[]types.Timestamp{types.ZeroTimestamp, preEpoch, epoch, postEpoch, 0},
				[]bool{false, false, false, false, true})},
			expect: NewFunctionTestResult(types.T_int64.ToType(), false,
				[]int64{0, 0, 0, 1, 0}, []bool{true, false, false, false, true}),
			fn: builtInUnixTimestamp,
		},
		{
			name: "typed decimal",
			inputs: []FunctionTestInput{NewFunctionTestInput(types.T_timestamp.ToTypeWithScale(6),
				[]types.Timestamp{types.ZeroTimestamp, preEpoch, epoch, postEpoch, 0},
				[]bool{false, false, false, false, true})},
			expect: NewFunctionTestResult(types.New(types.T_decimal128, 38, 6), false,
				[]types.Decimal128{{}, {}, {}, mustDecimal128(t, "1.500000", 38, 6), {}},
				[]bool{true, false, false, false, true}),
			fn: builtInUnixTimestamp,
		},
		{
			name:   "string integer",
			inputs: []FunctionTestInput{NewFunctionTestInput(types.T_varchar.ToType(), stringValues, stringNulls)},
			expect: NewFunctionTestResult(types.T_int64.ToType(), false,
				[]int64{0, 0, 0, 0, 0, 1, 0}, []bool{false, false, true, false, false, false, true}),
			fn: builtInUnixTimestampVarcharToInt64,
		},
		{
			name:   "string float",
			inputs: []FunctionTestInput{NewFunctionTestInput(types.T_varchar.ToType(), stringValues, stringNulls)},
			expect: NewFunctionTestResult(types.T_float64.ToType(), false,
				[]float64{0, 0, 0, 0, 0, 1.5, 0}, []bool{false, false, true, false, false, false, true}),
			fn: builtInUnixTimestampVarcharToFloat64,
		},
		{
			name:   "string decimal",
			inputs: []FunctionTestInput{NewFunctionTestInput(types.T_varchar.ToType(), stringValues, stringNulls)},
			expect: NewFunctionTestResult(types.New(types.T_decimal128, 38, 6), false,
				[]types.Decimal128{{}, {}, {}, {}, {}, mustDecimal128(t, "1.500000", 38, 6), {}},
				[]bool{false, false, true, false, false, false, true}),
			fn: builtInUnixTimestampVarcharToDecimal128,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			fcTC := NewFunctionTestCase(proc, test.inputs, test.expect, test.fn)
			ok, info := fcTC.RunAndFree()
			require.True(t, ok, info)
		})
	}
}

func TestUnixTimestampPreEpochWholeSecondIsNonNullZero(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.GetSessionInfo().TimeZone = time.UTC
	preEpoch, err := types.ParseTimestamp(time.UTC, "1969-12-31 23:59:00", 6)
	require.NoError(t, err)
	fcTC := NewFunctionTestCase(proc,
		[]FunctionTestInput{NewFunctionTestInput(types.T_timestamp.ToType(), []types.Timestamp{preEpoch}, []bool{false})},
		NewFunctionTestResult(types.T_int64.ToType(), false, []int64{0}, []bool{false}),
		builtInUnixTimestamp)
	ok, info := fcTC.RunAndFree()
	require.True(t, ok, info)
}

func TestUnixTimestampArgumentBounds(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.GetSessionInfo().TimeZone = time.UTC
	values := []string{
		"1970-01-01 00:00:00.000000",
		"1970-01-01 00:00:00.000001",
		"1970-01-01 00:00:00.999999",
		"1970-01-01 00:00:01.000000",
		"3001-01-18 23:59:59.999998",
		"3001-01-18 23:59:59.999999",
		"3001-01-19 00:00:00.000000",
		"9999-12-31 23:59:59.000000",
	}
	stamps := make([]types.Timestamp, len(values))
	datetimes := make([]types.Datetime, len(values))
	for i, value := range values {
		var err error
		stamps[i], err = types.ParseTimestamp(time.UTC, value, 6)
		require.NoError(t, err)
		datetimes[i], err = types.ParseDatetime(value, 6)
		require.NoError(t, err)
	}
	intValues := []int64{0, 0, 0, 1, 32536771199, 32536771199, 0, 0}
	decimalValues := []types.Decimal128{
		{}, {}, {}, mustDecimal128(t, "1.000000", 38, 6),
		mustDecimal128(t, "32536771199.999998", 38, 6),
		mustDecimal128(t, "32536771199.999999", 38, 6), {}, {},
	}
	for _, input := range []struct {
		name   string
		values FunctionTestInput
		intFn  executeLogicOfOverload
		decFn  executeLogicOfOverload
	}{
		{"TIMESTAMP", NewFunctionTestInput(types.T_timestamp.ToTypeWithScale(6), stamps, nil), builtInUnixTimestamp, builtInUnixTimestamp},
		{"DATETIME", NewFunctionTestInput(types.T_datetime.ToTypeWithScale(6), datetimes, nil), builtInUnixTimestampDatetime, builtInUnixTimestampDatetime},
		{"VARCHAR", NewFunctionTestInput(types.T_varchar.ToType(), values, nil), builtInUnixTimestampVarcharToInt64, builtInUnixTimestampVarcharToDecimal128},
	} {
		t.Run(input.name+"/integer", func(t *testing.T) {
			fcTC := NewFunctionTestCase(proc, []FunctionTestInput{input.values},
				NewFunctionTestResult(types.T_int64.ToType(), false, intValues, nil), input.intFn)
			ok, info := fcTC.RunAndFree()
			require.True(t, ok, info)
		})
		t.Run(input.name+"/decimal", func(t *testing.T) {
			fcTC := NewFunctionTestCase(proc, []FunctionTestInput{input.values},
				NewFunctionTestResult(types.New(types.T_decimal128, 38, 6), false, decimalValues, nil), input.decFn)
			ok, info := fcTC.RunAndFree()
			require.True(t, ok, info)
		})
	}

	proc.GetSessionInfo().TimeZone = time.FixedZone("UTC+08", 8*60*60)
	localValues := []string{"1970-01-01 08:00:00.999999", "1970-01-01 08:00:01.000000"}
	localDatetimes := make([]types.Datetime, len(localValues))
	for i, value := range localValues {
		var err error
		localDatetimes[i], err = types.ParseDatetime(value, 6)
		require.NoError(t, err)
	}
	for _, input := range []struct {
		name   string
		values FunctionTestInput
		fn     executeLogicOfOverload
	}{
		{"DATETIME", NewFunctionTestInput(types.T_datetime.ToTypeWithScale(6), localDatetimes, nil), builtInUnixTimestampDatetime},
		{"VARCHAR", NewFunctionTestInput(types.T_varchar.ToType(), localValues, nil), builtInUnixTimestampVarcharToDecimal128},
	} {
		t.Run(input.name+"/non-UTC", func(t *testing.T) {
			fcTC := NewFunctionTestCase(proc, []FunctionTestInput{input.values},
				NewFunctionTestResult(types.New(types.T_decimal128, 38, 6), false,
					[]types.Decimal128{{}, mustDecimal128(t, "1.000000", 38, 6)}, nil), input.fn)
			ok, info := fcTC.RunAndFree()
			require.True(t, ok, info)
		})
	}
}

func TestUnixTimestampSavedAndNewOverloadRanges(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.GetSessionInfo().TimeZone = time.UTC
	const future = "3001-01-20 00:00:00"
	stamp, err := types.ParseTimestamp(time.UTC, future, 6)
	require.NoError(t, err)
	datetime, err := types.ParseDatetime(future, 6)
	require.NoError(t, err)
	decimalType := types.New(types.T_decimal128, 38, 6)
	for _, tc := range []struct {
		name       string
		input      FunctionTestInput
		resultType types.Type
		old, now   any
		oldFn      executeLogicOfOverload
		newFn      executeLogicOfOverload
	}{
		{"timestamp", NewFunctionTestInput(types.T_timestamp.ToType(), []types.Timestamp{stamp}, nil),
			types.T_int64.ToType(), []int64{32536857600}, []int64{0}, builtInUnixTimestampLegacy, builtInUnixTimestamp},
		{"datetime", NewFunctionTestInput(types.T_datetime.ToType(), []types.Datetime{datetime}, nil),
			types.T_int64.ToType(), []int64{32536857600}, []int64{0}, builtInUnixTimestampDatetimeLegacy, builtInUnixTimestampDatetime},
		{"varchar-int", NewFunctionTestInput(types.T_varchar.ToType(), []string{future}, nil),
			types.T_int64.ToType(), []int64{32536857600}, []int64{0}, builtInUnixTimestampVarcharToInt64Legacy, builtInUnixTimestampVarcharToInt64},
		{"varchar-decimal", NewFunctionTestInput(types.T_varchar.ToType(), []string{future}, nil),
			decimalType, []types.Decimal128{mustDecimal128(t, "32536857600.000000", 38, 6)}, []types.Decimal128{{}},
			builtInUnixTimestampVarcharToDecimal128Legacy, builtInUnixTimestampVarcharToDecimal128},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, binding := range []struct {
				name string
				fn   executeLogicOfOverload
				want any
			}{{"saved", tc.oldFn, tc.old}, {"new", tc.newFn, tc.now}} {
				t.Run(binding.name, func(t *testing.T) {
					caseUnderTest := NewFunctionTestCase(proc, []FunctionTestInput{tc.input},
						NewFunctionTestResult(tc.resultType, false, binding.want, nil), binding.fn)
					ok, info := caseUnderTest.RunAndFree()
					require.True(t, ok, info)
				})
			}
		})
	}
}

func TestUnixTimestampReleasedStringNullSemantics(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.GetSessionInfo().TimeZone = time.UTC
	for _, tc := range []struct {
		name   string
		fn     executeLogicOfOverload
		values []string
		want   []int64
		nulls  []bool
	}{
		{
			name:   "released",
			fn:     builtInUnixTimestampVarcharToInt64Legacy,
			values: []string{"1969-12-31 23:59:59", "1969-12-31 23:59:59.999999", "1970-01-01 00:00:00", "1970-01-01 00:00:01", "not-a-date"},
			want:   []int64{0, 0, 0, 1, 0},
			nulls:  []bool{true, false, false, false, true},
		},
		{
			name:   "new",
			fn:     builtInUnixTimestampVarcharToInt64,
			values: []string{"1969-12-31 23:59:59", "1969-12-31 23:59:59.999999", "1970-01-01 00:00:00", "1970-01-01 00:00:01", "not-a-date"},
			want:   []int64{0, 0, 0, 1, 0},
			nulls:  []bool{false, false, false, false, false},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			caseUnderTest := NewFunctionTestCase(proc,
				[]FunctionTestInput{NewFunctionTestInput(types.T_varchar.ToType(), tc.values, nil)},
				NewFunctionTestResult(types.T_int64.ToType(), false, tc.want, tc.nulls), tc.fn)
			ok, info := caseUnderTest.RunAndFree()
			require.True(t, ok, info)
		})
	}
}

func TestUnixTimestampReleasedTypedAndDecimalNullSemantics(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.GetSessionInfo().TimeZone = time.UTC
	beforeEpoch, err := types.ParseTimestamp(time.UTC, "1969-12-31 23:59:59", 6)
	require.NoError(t, err)
	beforeEpochFraction, err := types.ParseTimestamp(time.UTC, "1969-12-31 23:59:59.999999", 6)
	require.NoError(t, err)
	epoch, err := types.ParseTimestamp(time.UTC, "1970-01-01 00:00:00", 6)
	require.NoError(t, err)
	afterEpoch, err := types.ParseTimestamp(time.UTC, "1970-01-01 00:00:01", 6)
	require.NoError(t, err)

	typed := NewFunctionTestCase(proc,
		[]FunctionTestInput{NewFunctionTestInput(types.T_timestamp.ToType(),
			[]types.Timestamp{beforeEpoch, beforeEpochFraction, epoch, afterEpoch}, nil)},
		NewFunctionTestResult(types.T_int64.ToType(), false,
			[]int64{0, 0, 0, 1}, []bool{true, false, false, false}),
		builtInUnixTimestampLegacy)
	ok, info := typed.RunAndFree()
	require.True(t, ok, info)

	decimal := NewFunctionTestCase(proc,
		[]FunctionTestInput{NewFunctionTestInput(types.T_varchar.ToType(),
			[]string{"1970-01-01 00:00:00", "1970-01-01 00:00:00.000001", "not-a-date"}, nil)},
		NewFunctionTestResult(types.New(types.T_decimal128, 38, 6), false,
			[]types.Decimal128{{}, mustDecimal128(t, "0.000001", 38, 6), {}},
			[]bool{true, false, true}),
		builtInUnixTimestampVarcharToDecimal128Legacy)
	ok, info = decimal.RunAndFree()
	require.True(t, ok, info)
}

func TestUnixTimestampTypedTimestampPreservesFraction(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.GetSessionInfo().TimeZone = time.UTC
	ts, err := types.ParseTimestamp(time.UTC, "2024-02-29 23:59:59.999999", 6)
	require.NoError(t, err)
	ts0, err := types.ParseTimestamp(time.UTC, "2024-02-29 23:59:59", 0)
	require.NoError(t, err)

	fcTC := NewFunctionTestCase(
		proc,
		[]FunctionTestInput{
			NewFunctionTestInput(types.T_timestamp.ToTypeWithScale(6), []types.Timestamp{ts}, nil),
		},
		NewFunctionTestResult(
			types.New(types.T_decimal128, 38, 6),
			false,
			[]types.Decimal128{mustDecimal128(t, "1709251199.999999", 38, 6)},
			[]bool{false},
		),
		builtInUnixTimestamp,
	)
	succeed, info := fcTC.RunAndFree()
	require.True(t, succeed, info)

	fcTC = NewFunctionTestCase(
		proc,
		[]FunctionTestInput{
			NewFunctionTestInput(types.T_timestamp.ToType(), []types.Timestamp{ts0}, nil),
		},
		NewFunctionTestResult(types.T_int64.ToType(), false, []int64{1709251199}, []bool{false}),
		builtInUnixTimestamp,
	)
	succeed, info = fcTC.RunAndFree()
	require.True(t, succeed, info)
}

func TestUnixTimestampTypedDatetimeDSTGap(t *testing.T) {
	proc := testutil.NewProcess(t)
	zone, err := time.LoadLocation("America/New_York")
	require.NoError(t, err)
	proc.GetSessionInfo().TimeZone = zone

	gap := types.DatetimeFromClock(2024, 3, 10, 2, 30, 0, 123456)
	control := types.DatetimeFromClock(2024, 3, 10, 3, 30, 0, 123456)
	preEpoch := types.DatetimeFromClock(1969, 12, 31, 18, 59, 59, 999999)
	for _, tc := range []struct {
		name   string
		input  types.Type
		expect FunctionTestResult
	}{
		{
			name:   "whole seconds",
			input:  types.T_datetime.ToType(),
			expect: NewFunctionTestResult(types.T_int64.ToType(), false, []int64{1710054000, 1710055800, 0, 0, 0}, []bool{false, false, false, true, true}),
		},
		{
			name:  "fractional seconds",
			input: types.T_datetime.ToTypeWithScale(6),
			expect: NewFunctionTestResult(types.New(types.T_decimal128, 38, 6), false,
				[]types.Decimal128{mustDecimal128(t, "1710054000.123456", 38, 6), mustDecimal128(t, "1710055800.123456", 38, 6), {}, {}, {}},
				[]bool{false, false, false, true, true}),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fcTC := NewFunctionTestCase(proc,
				[]FunctionTestInput{NewFunctionTestInput(tc.input,
					[]types.Datetime{gap, control, preEpoch, types.ZeroDatetime, 0}, []bool{false, false, false, false, true})},
				tc.expect, builtInUnixTimestampDatetime)
			ok, info := fcTC.RunAndFree()
			require.True(t, ok, info)
		})
	}
}

func TestUnixTimestampTypedTimestampDecimalNulls(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.GetSessionInfo().TimeZone = time.UTC
	ts, err := types.ParseTimestamp(time.UTC, "2024-02-29 23:59:59.999999", 6)
	require.NoError(t, err)
	preEpoch := types.Timestamp(types.UnixToTimestamp(0) - 1)

	fcTC := NewFunctionTestCase(
		proc,
		[]FunctionTestInput{
			NewFunctionTestInput(
				types.T_timestamp.ToTypeWithScale(6),
				[]types.Timestamp{preEpoch, ts},
				[]bool{false, true},
			),
		},
		NewFunctionTestResult(
			types.New(types.T_decimal128, 38, 6),
			false,
			[]types.Decimal128{{}, {}},
			[]bool{false, true},
		),
		builtInUnixTimestamp,
	)
	succeed, info := fcTC.RunAndFree()
	require.True(t, succeed, info)
}

func TestUnixTimestampNoArgReturnsIntegerSeconds(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.Base.UnixTime = 1704067200123456000
	result := vector.NewFunctionResultWrapper(types.T_int64.ToType(), proc.Mp())
	defer result.Free()
	require.NoError(t, result.PreExtendAndReset(1))

	require.NoError(t, builtInUnixTimestamp(nil, result, proc, 1))

	vec := result.GetResultVector()
	require.False(t, vec.IsNull(0))
	got := vector.MustFixedColNoTypeCheck[int64](vec)[0]
	want := int64(1704067200)
	require.Equal(t, want, got)
}

func TestZeroTemporalIntervalAndDayNumberFunctionsReturnNull(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.GetSessionInfo().TimeZone = time.UTC

	for _, tc := range []struct {
		name    string
		fn      func() error
		isError func(error) bool
	}{
		{
			name: "date add",
			fn: func() error {
				_, err := doDateInterval(types.ZeroDate, 1, types.Day, false)
				return err
			},
			isError: isDatetimeOverflowMaxError,
		},
		{
			name: "datetime add",
			fn: func() error {
				_, err := doCalendarInterval(types.ZeroDatetime, 1, types.Day, false)
				return err
			},
			isError: isDatetimeOverflowMaxError,
		},
		{
			name: "timestamp add",
			fn: func() error {
				_, err := doTimestampInterval(time.UTC, types.ZeroTimestamp, 1, types.Day, false)
				return err
			},
			isError: isDatetimeOverflowMaxError,
		},
		{
			name: "date sub",
			fn: func() error {
				_, err := doDateInterval(types.ZeroDate, 1, types.Day, true)
				return err
			},
			isError: isDatetimeOverflowMaxError,
		},
		{
			name: "datetime sub",
			fn: func() error {
				_, err := doCalendarInterval(types.ZeroDatetime, 1, types.Day, true)
				return err
			},
			isError: isDatetimeOverflowMaxError,
		},
		{
			name: "timestamp sub",
			fn: func() error {
				_, err := doTimestampInterval(time.UTC, types.ZeroTimestamp, 1, types.Day, true)
				return err
			},
			isError: isDatetimeOverflowMaxError,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.True(t, tc.isError(tc.fn()))
		})
	}

	for _, tc := range []struct {
		name string
		fn   executeLogicOfOverload
	}{
		{name: "to days", fn: builtInToDays},
		{name: "to seconds", fn: builtInToSeconds},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fcTC := NewFunctionTestCase(
				proc,
				[]FunctionTestInput{
					NewFunctionTestInput(types.T_datetime.ToType(), []types.Datetime{types.ZeroDatetime}, nil),
				},
				NewFunctionTestResult(types.T_int64.ToType(), false, []int64{0}, []bool{true}),
				tc.fn,
			)
			succeed, info := fcTC.RunAndFree()
			require.True(t, succeed, info)
		})
	}
}

func TestZeroTemporalIntervalOperatorsReturnNull(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.GetSessionInfo().TimeZone = time.UTC
	intervalType := int64(types.Day)

	for _, tc := range []struct {
		name   string
		inputs []FunctionTestInput
		expect FunctionTestResult
		fn     executeLogicOfOverload
	}{
		{
			name: "date sub",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_date.ToType(), []types.Date{types.ZeroDate}, nil),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{1}, nil),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{intervalType}, nil),
			},
			expect: NewFunctionTestResult(types.T_date.ToType(), false, []types.Date{0}, []bool{true}),
			fn:     DateSub,
		},
		{
			name: "timestamp add",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_timestamp.ToType(), []types.Timestamp{types.ZeroTimestamp}, nil),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{1}, nil),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{intervalType}, nil),
			},
			expect: NewFunctionTestResult(types.T_timestamp.ToType(), false, []types.Timestamp{0}, []bool{true}),
			fn:     TimestampAdd,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fcTC := NewFunctionTestCase(proc, tc.inputs, tc.expect, tc.fn)
			succeed, info := fcTC.RunAndFree()
			require.True(t, succeed, info)
		})
	}
}

func TestCompleteDateFunctionsReturnNullForZeroTemporal(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.GetSessionInfo().TimeZone = time.UTC

	for _, tc := range []struct {
		name   string
		input  FunctionTestInput
		expect FunctionTestResult
		fn     executeLogicOfOverload
	}{
		{name: "dayofyear date", input: NewFunctionTestInput(types.T_date.ToType(), []types.Date{types.ZeroDate}, nil), expect: NewFunctionTestResult(types.T_int32.ToType(), false, []int32{0}, []bool{true}), fn: DayOfYear},
		{name: "week date", input: NewFunctionTestInput(types.T_date.ToType(), []types.Date{types.ZeroDate}, nil), expect: NewFunctionTestResult(types.T_int32.ToType(), false, []int32{0}, []bool{true}), fn: DateToWeek},
		{name: "week datetime", input: NewFunctionTestInput(types.T_datetime.ToType(), []types.Datetime{types.ZeroDatetime}, nil), expect: NewFunctionTestResult(types.T_int32.ToType(), false, []int32{0}, []bool{true}), fn: DatetimeToWeek},
		{name: "weekofyear date", input: NewFunctionTestInput(types.T_date.ToType(), []types.Date{types.ZeroDate}, nil), expect: NewFunctionTestResult(types.T_int64.ToType(), false, []int64{0}, []bool{true}), fn: DateToWeekOfYear},
		{name: "weekofyear datetime", input: NewFunctionTestInput(types.T_datetime.ToType(), []types.Datetime{types.ZeroDatetime}, nil), expect: NewFunctionTestResult(types.T_int64.ToType(), false, []int64{0}, []bool{true}), fn: DatetimeToWeekOfYear},
		{name: "weekofyear timestamp", input: NewFunctionTestInput(types.T_timestamp.ToType(), []types.Timestamp{types.ZeroTimestamp}, nil), expect: NewFunctionTestResult(types.T_int64.ToType(), false, []int64{0}, []bool{true}), fn: TimestampToWeekOfYear},
		{name: "yearweek date", input: NewFunctionTestInput(types.T_date.ToType(), []types.Date{types.ZeroDate}, nil), expect: NewFunctionTestResult(types.T_int64.ToType(), false, []int64{0}, []bool{true}), fn: YearWeekDate},
		{name: "yearweek datetime", input: NewFunctionTestInput(types.T_datetime.ToType(), []types.Datetime{types.ZeroDatetime}, nil), expect: NewFunctionTestResult(types.T_int64.ToType(), false, []int64{0}, []bool{true}), fn: YearWeekDatetime},
		{name: "yearweek timestamp", input: NewFunctionTestInput(types.T_timestamp.ToType(), []types.Timestamp{types.ZeroTimestamp}, nil), expect: NewFunctionTestResult(types.T_int64.ToType(), false, []int64{0}, []bool{true}), fn: YearWeekTimestamp},
		{name: "yearweek string", input: NewFunctionTestInput(types.T_varchar.ToType(), []string{"0000-00-00"}, nil), expect: NewFunctionTestResult(types.T_int64.ToType(), false, []int64{0}, []bool{true}), fn: YearWeekString},
		{name: "weekday date", input: NewFunctionTestInput(types.T_date.ToType(), []types.Date{types.ZeroDate}, nil), expect: NewFunctionTestResult(types.T_int64.ToType(), false, []int64{0}, []bool{true}), fn: DateToWeekday},
		{name: "weekday datetime", input: NewFunctionTestInput(types.T_datetime.ToType(), []types.Datetime{types.ZeroDatetime}, nil), expect: NewFunctionTestResult(types.T_int64.ToType(), false, []int64{0}, []bool{true}), fn: DatetimeToWeekday},
		{name: "dayofweek date", input: NewFunctionTestInput(types.T_date.ToType(), []types.Date{types.ZeroDate}, nil), expect: NewFunctionTestResult(types.T_int64.ToType(), false, []int64{0}, []bool{true}), fn: DateToDayOfWeek},
		{name: "dayofweek datetime", input: NewFunctionTestInput(types.T_datetime.ToType(), []types.Datetime{types.ZeroDatetime}, nil), expect: NewFunctionTestResult(types.T_int64.ToType(), false, []int64{0}, []bool{true}), fn: DatetimeToDayOfWeek},
		{name: "dayofweek timestamp", input: NewFunctionTestInput(types.T_timestamp.ToType(), []types.Timestamp{types.ZeroTimestamp}, nil), expect: NewFunctionTestResult(types.T_int64.ToType(), false, []int64{0}, []bool{true}), fn: TimestampToDayOfWeek},
		{name: "dayname date const", input: NewFunctionTestConstInput(types.T_date.ToType(), []types.Date{types.ZeroDate, types.ZeroDate}, nil), expect: NewFunctionTestResult(types.T_varchar.ToType(), false, []string{"", ""}, []bool{true, true}), fn: DateToDayName},
		{name: "dayname datetime", input: NewFunctionTestInput(types.T_datetime.ToType(), []types.Datetime{types.ZeroDatetime}, nil), expect: NewFunctionTestResult(types.T_varchar.ToType(), false, []string{""}, []bool{true}), fn: DatetimeToDayName},
		{name: "dayname timestamp", input: NewFunctionTestInput(types.T_timestamp.ToType(), []types.Timestamp{types.ZeroTimestamp}, nil), expect: NewFunctionTestResult(types.T_varchar.ToType(), false, []string{""}, []bool{true}), fn: TimestampToDayName},
		{name: "monthname date", input: NewFunctionTestInput(types.T_date.ToType(), []types.Date{types.ZeroDate}, nil), expect: NewFunctionTestResult(types.T_varchar.ToType(), false, []string{""}, []bool{true}), fn: DateToMonthName},
		{name: "monthname datetime", input: NewFunctionTestInput(types.T_datetime.ToType(), []types.Datetime{types.ZeroDatetime}, nil), expect: NewFunctionTestResult(types.T_varchar.ToType(), false, []string{""}, []bool{true}), fn: DatetimeToMonthName},
		{name: "monthname timestamp", input: NewFunctionTestInput(types.T_timestamp.ToType(), []types.Timestamp{types.ZeroTimestamp}, nil), expect: NewFunctionTestResult(types.T_varchar.ToType(), false, []string{""}, []bool{true}), fn: TimestampToMonthName},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fcTC := NewFunctionTestCase(proc, []FunctionTestInput{tc.input}, tc.expect, tc.fn)
			succeed, info := fcTC.RunAndFree()
			require.True(t, succeed, info)
		})
	}
}

func TestDateNameFunctionsHonorLocale(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.GetSessionInfo().TimeZone = time.UTC
	proc.SetResolveVariableFunc(func(name string, _, _ bool) (interface{}, error) {
		if name == "lc_time_names" {
			return "fr_FR", nil
		}
		return "", nil
	})
	date := types.DateFromCalendar(2024, 12, 25)
	datetime := types.DatetimeFromClock(2024, 12, 25, 1, 2, 3, 0)
	ts, err := types.ParseTimestamp(time.UTC, "2024-12-25 01:02:03", 0)
	require.NoError(t, err)
	for _, tc := range []struct {
		name  string
		input FunctionTestInput
		fn    executeLogicOfOverload
		want  string
	}{
		{name: "year-zero string day", input: NewFunctionTestInput(types.T_varchar.ToType(), []string{"0000-01-01"}, nil), fn: DateStringToDayName, want: "dimanche"},
		{name: "date day", input: NewFunctionTestInput(types.T_date.ToType(), []types.Date{date}, nil), fn: DateToDayName, want: "mercredi"},
		{name: "datetime day", input: NewFunctionTestInput(types.T_datetime.ToType(), []types.Datetime{datetime}, nil), fn: DatetimeToDayName, want: "mercredi"},
		{name: "timestamp day", input: NewFunctionTestInput(types.T_timestamp.ToType(), []types.Timestamp{ts}, nil), fn: TimestampToDayName, want: "mercredi"},
		{name: "date month", input: NewFunctionTestInput(types.T_date.ToType(), []types.Date{date}, nil), fn: DateToMonthName, want: "décembre"},
		{name: "datetime month", input: NewFunctionTestInput(types.T_datetime.ToType(), []types.Datetime{datetime}, nil), fn: DatetimeToMonthName, want: "décembre"},
		{name: "timestamp month", input: NewFunctionTestInput(types.T_timestamp.ToType(), []types.Timestamp{ts}, nil), fn: TimestampToMonthName, want: "décembre"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			caseTest := NewFunctionTestCase(proc, []FunctionTestInput{tc.input}, NewFunctionTestResult(types.T_varchar.ToType(), false, []string{tc.want}, nil), tc.fn)
			succeed, info := caseTest.RunAndFree()
			require.True(t, succeed, info)
		})
	}
}

func TestTimestampCastDSTGapPolicy(t *testing.T) {
	zone, err := time.LoadLocation("America/New_York")
	require.NoError(t, err)
	ordinary := types.DatetimeFromClock(2024, 3, 10, 1, 30, 0, 123456)
	gap := types.DatetimeFromClock(2024, 3, 10, 2, 30, 0, 123456)
	boundary := time.Date(2024, 3, 10, 3, 0, 0, 123456000, zone)
	for _, source := range []string{"datetime", "string"} {
		for _, policy := range []string{"strict", "nonstrict", "ignore"} {
			t.Run(source+"/"+policy, func(t *testing.T) {
				proc := testutil.NewProcess(t)
				proc.GetSessionInfo().TimeZone = zone
				proc.SetResolveVariableFunc(func(name string, _, _ bool) (interface{}, error) {
					if name == "sql_mode" && policy != "nonstrict" {
						return "STRICT_TRANS_TABLES", nil
					}
					return "", nil
				})
				warnings := &numericWarningSession{}
				proc.WarningSink = warnings
				input := NewFunctionTestInput(types.T_datetime.ToTypeWithScale(6), []types.Datetime{ordinary, gap, 0}, []bool{false, false, true})
				if source == "string" {
					input = NewFunctionTestInput(types.T_varchar.ToType(), []string{"2024-03-10 01:30:00.123456", "2024-03-10 02:30:00.123456", "invalid"}, []bool{false, false, true})
				}
				fn := NewAssignCast
				if policy == "ignore" {
					fn = NewAssignIgnoreCast
					proc.SetStmtProfile(&process.StmtProfile{})
					proc.GetStmtProfile().SetStatementRuntimeProfile("Insert", "DML", true)
				}
				c := NewFunctionTestCase(proc, []FunctionTestInput{input,
					NewFunctionTestInput(types.T_timestamp.ToTypeWithScale(6), []types.Timestamp{}, nil)},
					NewFunctionTestResult(types.T_timestamp.ToTypeWithScale(6), policy == "strict",
						[]types.Timestamp{ordinary.ToTimestamp(zone), types.UnixMicroToTimestamp(boundary.UnixMicro()), 0}, []bool{false, false, true}), fn)
				ok, info := c.RunAndFree()
				require.True(t, ok, info)
				if policy == "strict" {
					require.Empty(t, warnings.warnings)
				} else {
					require.Len(t, warnings.warnings, 1)
				}
			})
		}
	}
}

func TestPartialDateFunctionsKeepZeroForZeroTemporal(t *testing.T) {
	proc := testutil.NewProcess(t)

	for _, tc := range []struct {
		name   string
		input  FunctionTestInput
		expect FunctionTestResult
		fn     executeLogicOfOverload
	}{
		{name: "dayofmonth date", input: NewFunctionTestInput(types.T_date.ToType(), []types.Date{types.ZeroDate}, nil), expect: NewFunctionTestResult(types.T_uint8.ToType(), false, []uint8{0}, nil), fn: DateToDay},
		{name: "dayofmonth datetime", input: NewFunctionTestInput(types.T_datetime.ToType(), []types.Datetime{types.ZeroDatetime}, nil), expect: NewFunctionTestResult(types.T_uint8.ToType(), false, []uint8{0}, nil), fn: DatetimeToDay},
		{name: "month date", input: NewFunctionTestInput(types.T_date.ToType(), []types.Date{types.ZeroDate}, nil), expect: NewFunctionTestResult(types.T_uint8.ToType(), false, []uint8{0}, nil), fn: DateToMonth},
		{name: "month datetime", input: NewFunctionTestInput(types.T_datetime.ToType(), []types.Datetime{types.ZeroDatetime}, nil), expect: NewFunctionTestResult(types.T_uint8.ToType(), false, []uint8{0}, nil), fn: DatetimeToMonth},
		{name: "quarter date", input: NewFunctionTestInput(types.T_date.ToType(), []types.Date{types.ZeroDate}, nil), expect: NewFunctionTestResult(types.T_uint8.ToType(), false, []uint8{0}, nil), fn: DateToQuarter},
		{name: "quarter datetime", input: NewFunctionTestInput(types.T_datetime.ToType(), []types.Datetime{types.ZeroDatetime}, nil), expect: NewFunctionTestResult(types.T_uint8.ToType(), false, []uint8{0}, nil), fn: DatetimeToQuarter},
		{name: "year date", input: NewFunctionTestInput(types.T_date.ToType(), []types.Date{types.ZeroDate}, nil), expect: NewFunctionTestResult(types.T_int64.ToType(), false, []int64{0}, nil), fn: DateToYear},
		{name: "year datetime", input: NewFunctionTestInput(types.T_datetime.ToType(), []types.Datetime{types.ZeroDatetime}, nil), expect: NewFunctionTestResult(types.T_int64.ToType(), false, []int64{0}, nil), fn: DatetimeToYear},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fcTC := NewFunctionTestCase(proc, []FunctionTestInput{tc.input}, tc.expect, tc.fn)
			succeed, info := fcTC.RunAndFree()
			require.True(t, succeed, info)
		})
	}
}

func TestDateDiffZeroTemporalReturnsNull(t *testing.T) {
	proc := testutil.NewProcess(t)
	valid := types.DateFromCalendar(2024, 1, 1)
	fcTC := NewFunctionTestCase(
		proc,
		[]FunctionTestInput{
			NewFunctionTestInput(types.T_date.ToType(), []types.Date{types.ZeroDate, valid}, nil),
			NewFunctionTestInput(types.T_date.ToType(), []types.Date{valid, types.ZeroDate}, nil),
		},
		NewFunctionTestResult(types.T_int64.ToType(), false, []int64{0, 0}, []bool{true, true}),
		builtInDateDiff,
	)
	succeed, info := fcTC.RunAndFree()
	require.True(t, succeed, info)
}

func TestTimestampDiffZeroTemporalReturnsNull(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.GetSessionInfo().TimeZone = time.UTC
	validDate := types.DateFromCalendar(2024, 1, 1)
	validDatetime := validDate.ToDatetime()
	validTimestamp := validDatetime.ToTimestamp(time.UTC)
	units := NewFunctionTestInput(types.T_varchar.ToType(), []string{"day", "day"}, nil)
	expect := NewFunctionTestResult(types.T_int64.ToType(), false, []int64{0, 0}, []bool{true, true})

	for _, tc := range []struct {
		name   string
		inputs []FunctionTestInput
		fn     executeLogicOfOverload
	}{
		{
			name: "datetime",
			inputs: []FunctionTestInput{
				units,
				NewFunctionTestInput(types.T_datetime.ToType(), []types.Datetime{types.ZeroDatetime, validDatetime}, nil),
				NewFunctionTestInput(types.T_datetime.ToType(), []types.Datetime{validDatetime, types.ZeroDatetime}, nil),
			},
			fn: TimestampDiff,
		},
		{
			name: "date",
			inputs: []FunctionTestInput{
				units,
				NewFunctionTestInput(types.T_date.ToType(), []types.Date{types.ZeroDate, validDate}, nil),
				NewFunctionTestInput(types.T_date.ToType(), []types.Date{validDate, types.ZeroDate}, nil),
			},
			fn: TimestampDiffDate,
		},
		{
			name: "timestamp",
			inputs: []FunctionTestInput{
				units,
				NewFunctionTestInput(types.T_timestamp.ToType(), []types.Timestamp{types.ZeroTimestamp, validTimestamp}, nil),
				NewFunctionTestInput(types.T_timestamp.ToType(), []types.Timestamp{validTimestamp, types.ZeroTimestamp}, nil),
			},
			fn: TimestampDiffTimestamp,
		},
		{
			name: "string",
			inputs: []FunctionTestInput{
				units,
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"0000-00-00 00:00:00", "2024-01-01 00:00:00"}, nil),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"2024-01-01 00:00:00", "0000-00-00 00:00:00"}, nil),
			},
			fn: TimestampDiffString,
		},
		{
			name: "date string",
			inputs: []FunctionTestInput{
				units,
				NewFunctionTestInput(types.T_date.ToType(), []types.Date{types.ZeroDate, validDate}, nil),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"2024-01-01 00:00:00", "0000-00-00 00:00:00"}, nil),
			},
			fn: TimestampDiffDateString,
		},
		{
			name: "string date",
			inputs: []FunctionTestInput{
				units,
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"0000-00-00 00:00:00", "2024-01-01 00:00:00"}, nil),
				NewFunctionTestInput(types.T_date.ToType(), []types.Date{validDate, types.ZeroDate}, nil),
			},
			fn: TimestampDiffStringDate,
		},
		{
			name: "timestamp date",
			inputs: []FunctionTestInput{
				units,
				NewFunctionTestInput(types.T_timestamp.ToType(), []types.Timestamp{types.ZeroTimestamp, validTimestamp}, nil),
				NewFunctionTestInput(types.T_date.ToType(), []types.Date{validDate, types.ZeroDate}, nil),
			},
			fn: TimestampDiffTimestampDate,
		},
		{
			name: "date timestamp",
			inputs: []FunctionTestInput{
				units,
				NewFunctionTestInput(types.T_date.ToType(), []types.Date{types.ZeroDate, validDate}, nil),
				NewFunctionTestInput(types.T_timestamp.ToType(), []types.Timestamp{validTimestamp, types.ZeroTimestamp}, nil),
			},
			fn: TimestampDiffDateTimestamp,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fcTC := NewFunctionTestCase(proc, tc.inputs, expect, tc.fn)
			succeed, info := fcTC.RunAndFree()
			require.True(t, succeed, info)
		})
	}
}
