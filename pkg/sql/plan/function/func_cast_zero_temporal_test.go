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
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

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
			succeed, info := fcTC.Run()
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
			succeed, info := fcTC.Run()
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
			name:     "no zero date without strict keeps sentinel",
			input:    "0000-00-00 00:00:00",
			target:   types.T_datetime.ToType(),
			wantNull: false,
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

			result := runStringTemporalCast(t, proc, NewCast, tc.input, tc.target, nil)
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
			explicit := runStringTemporalCast(t, proc, NewCast, tc.input, tc.target, nil)
			require.True(t, explicit.nulls[0], "explicit cast should return SQL NULL before assignment")

			assignment := runStringTemporalCast(t, proc, NewStrictCast, tc.input, tc.target, nil)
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
				nil,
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
				nil,
			)
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidArg), err)
			require.Contains(t, err.Error(), input)
		})
	}
}

func TestExplicitCastZeroTemporalResolverErrorPropagates(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.GetSessionInfo().TimeZone = time.UTC
	proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) {
		return nil, fmt.Errorf("sql_mode lookup failed")
	})

	inputVec := testutil.MakeVarcharVector([]string{"0000-00-00"}, nil, proc.Mp())
	defer inputVec.Free(proc.Mp())
	targetType := vector.NewConstNull(types.T_date.ToType(), 1, proc.Mp())
	defer targetType.Free(proc.Mp())
	result := vector.NewFunctionResultWrapper(types.T_date.ToType(), proc.Mp())
	defer result.Free()
	require.NoError(t, result.PreExtendAndReset(1))

	err := NewCast([]*vector.Vector{inputVec, targetType}, result, proc, 1, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "sql_mode lookup failed")
}

func TestExplicitCastZeroTemporalSkippedRowsAreNotParsed(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.GetSessionInfo().TimeZone = time.UTC
	proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) {
		return "STRICT_TRANS_TABLES,NO_ZERO_DATE", nil
	})

	selectList := &FunctionSelectList{
		AnyNull:    true,
		SelectList: []bool{false, true, true},
	}
	result := runStringTemporalCast(
		t,
		proc,
		NewCast,
		"not-a-timestamp",
		types.T_timestamp.ToType(),
		selectList,
		"0000-00-00 00:00:00",
		"2024-01-02 03:04:05",
	)

	require.True(t, result.nulls[0], "skipped rows should append NULL without parsing")
	require.True(t, result.nulls[1], "strict+NO_ZERO_DATE explicit cast should return NULL")
	require.False(t, result.nulls[2], "non-zero timestamp should still be parsed")

	expected, err := types.ParseTimestamp(time.UTC, "2024-01-02 03:04:05", 0)
	require.NoError(t, err)
	require.Equal(t, expected, result.timestamps[2])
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
	fn fEvalFn,
	input string,
	target types.Type,
	selectList *FunctionSelectList,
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
	require.NoError(t, fn([]*vector.Vector{inputVec, targetType}, result, proc, len(values), selectList))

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
	defer proc.Free()
	proc.GetSessionInfo().TimeZone = time.UTC
	varcharInput := []FunctionTestInput{
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"0000-00-00 00:00:00"}, nil),
	}

	for _, tc := range []struct {
		name   string
		inputs []FunctionTestInput
		expect FunctionTestResult
		fn     fEvalFn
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

func TestUnixTimestampStoredAndFresh(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.GetSessionInfo().TimeZone = time.UTC
	ts := types.T_timestamp.ToTypeWithScale(6)
	text := types.T_varchar.ToType()
	integer := types.T_int64.ToType()
	decimal := types.New(types.T_decimal128, 38, 6)
	timestamps := NewFunctionTestInput(ts, []types.Timestamp{
		types.UnixToTimestamp(-1), types.UnixMicroToTimestamp(-500000),
		types.UnixToTimestamp(0), types.UnixMicroToTimestamp(1),
		types.UnixMicroToTimestamp(1709251199999999), types.UnixMicroToTimestamp(32536771199999999),
		types.UnixToTimestamp(32536771200), types.ZeroTimestamp, 0,
	}, []bool{false, false, false, false, false, false, false, false, true})
	strings := NewFunctionTestInput(text, []string{
		"1969-12-31 23:59:59.500000", "1970-01-01 00:00:00", "1970-01-01 00:00:00.000001",
		"1970-01-01 00:00:01", "3001-01-18 23:59:59.999999", "3001-01-19 00:00:00",
		"invalid", "0000-00-00 00:00:00", "",
	}, []bool{false, false, false, false, false, false, false, false, true})
	intSelector := NewFunctionTestConstInput(integer, []int64{0}, nil)
	decimalSelector := NewFunctionTestConstInput(decimal, []types.Decimal128{{}}, []bool{true})
	beforeEpoch := int64(-500000)
	last := types.Decimal128{B0_63: 32536771199999999}
	for _, tc := range []struct {
		id     int32
		inputs []FunctionTestInput
		want   FunctionTestResult
	}{
		{1, []FunctionTestInput{timestamps}, NewFunctionTestResult(integer, false,
			[]int64{0, 0, 0, 0, 1709251199, 32536771199, 32536771200, 0, 0},
			[]bool{true, false, false, false, false, false, false, true, true})},
		{2, []FunctionTestInput{strings, intSelector}, NewFunctionTestResult(integer, false,
			[]int64{0, 0, 0, 1, 32536771199, 32536771200, 0, 0, 0},
			[]bool{false, false, false, false, false, false, true, true, true})},
		{3, []FunctionTestInput{strings, decimalSelector}, NewFunctionTestResult(decimal, false,
			[]types.Decimal128{{B0_63: uint64(beforeEpoch)}, {}, {B0_63: 1}, {B0_63: 1000000}, last, {B0_63: 32536771200000000}, {}, {}, {}},
			[]bool{false, true, false, false, false, false, true, true, true})},
		{5, []FunctionTestInput{timestamps}, NewFunctionTestResult(decimal, false,
			[]types.Decimal128{{}, {}, {}, {}, {B0_63: 1709251199999999}, last, {}, {}, {}},
			[]bool{false, false, false, false, false, false, false, true, true})},
		{6, []FunctionTestInput{strings, intSelector}, NewFunctionTestResult(integer, false,
			[]int64{0, 0, 0, 1, 32536771199, 0, 0, 0, 0},
			[]bool{false, false, false, false, false, false, false, true, true})},
		{7, []FunctionTestInput{strings, decimalSelector}, NewFunctionTestResult(decimal, false,
			[]types.Decimal128{{}, {}, {}, {B0_63: 1000000}, last, {}, {}, {}, {}},
			[]bool{false, false, false, false, false, false, false, true, true})},
	} {
		t.Run(fmt.Sprintf("slot_%d", tc.id), func(t *testing.T) {
			ov, err := GetFunctionById(t.Context(), EncodeOverloadID(UNIX_TIMESTAMP, tc.id))
			require.NoError(t, err)
			require.True(t, ov.volatile)
			require.False(t, ov.IsRealTimeRelated())
			args := make([]types.Type, 0, len(tc.inputs))
			for _, input := range tc.inputs {
				args = append(args, input.typ)
			}
			require.Equal(t, tc.want.typ, ov.retType(args))
			check := NewFunctionTestCase(proc, tc.inputs, tc.want, fEvalFn(ov.newOp()))
			ok, info := check.RunAndFree()
			require.True(t, ok, info)
		})
	}
}

func TestUnixTimestampNoArgReturnsStatementSecond(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.Base.UnixTime = time.Unix(1709251199, 999999999).UnixNano()
	result, err := RunFunctionDirectly(proc, EncodeOverloadID(UNIX_TIMESTAMP, 0), nil, 2)
	require.NoError(t, err)
	defer result.Free(proc.Mp())
	require.Equal(t, []int64{1709251199, 1709251199}, vector.MustFixedColNoTypeCheck[int64](result))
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
				_, err := doDateAdd(types.ZeroDate, 1, types.Day)
				return err
			},
			isError: isDateOverflowMaxError,
		},
		{
			name: "datetime add",
			fn: func() error {
				_, err := doDatetimeAdd(types.ZeroDatetime, 1, types.Day)
				return err
			},
			isError: isDatetimeOverflowMaxError,
		},
		{
			name: "timestamp add",
			fn: func() error {
				_, err := doTimestampAdd(time.UTC, types.ZeroTimestamp, 1, types.Day)
				return err
			},
			isError: isDatetimeOverflowMaxError,
		},
		{
			name: "date sub",
			fn: func() error {
				_, err := doDateSub(types.ZeroDate, 1, types.Day)
				return err
			},
			isError: isDatetimeOverflowMaxError,
		},
		{
			name: "datetime sub",
			fn: func() error {
				_, err := doDatetimeSub(types.ZeroDatetime, 1, types.Day)
				return err
			},
			isError: isDatetimeOverflowMaxError,
		},
		{
			name: "timestamp sub",
			fn: func() error {
				_, err := doTimestampSub(time.UTC, types.ZeroTimestamp, 1, types.Day)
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
		fn   fEvalFn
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
			succeed, info := fcTC.Run()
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
		fn     fEvalFn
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
			succeed, info := fcTC.Run()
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
		fn     fEvalFn
	}{
		{name: "dayofyear date", input: NewFunctionTestInput(types.T_date.ToType(), []types.Date{types.ZeroDate}, nil), expect: NewFunctionTestResult(types.T_uint16.ToType(), false, []uint16{0}, []bool{true}), fn: DayOfYear},
		{name: "week date", input: NewFunctionTestInput(types.T_date.ToType(), []types.Date{types.ZeroDate}, nil), expect: NewFunctionTestResult(types.T_uint8.ToType(), false, []uint8{0}, []bool{true}), fn: DateToWeek},
		{name: "week datetime", input: NewFunctionTestInput(types.T_datetime.ToType(), []types.Datetime{types.ZeroDatetime}, nil), expect: NewFunctionTestResult(types.T_uint8.ToType(), false, []uint8{0}, []bool{true}), fn: DatetimeToWeek},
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
			succeed, info := fcTC.Run()
			require.True(t, succeed, info)
		})
	}
}

func TestPartialDateFunctionsKeepZeroForZeroTemporal(t *testing.T) {
	proc := testutil.NewProcess(t)

	for _, tc := range []struct {
		name   string
		input  FunctionTestInput
		expect FunctionTestResult
		fn     fEvalFn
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
			succeed, info := fcTC.Run()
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
	succeed, info := fcTC.Run()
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
		fn     fEvalFn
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
			succeed, info := fcTC.Run()
			require.True(t, succeed, info)
		})
	}
}

func TestUnixTimestampOverloadCompatibility(t *testing.T) {
	for _, tc := range []struct {
		args []types.Type
		want int32
	}{
		{nil, 0},
		{[]types.Type{types.T_timestamp.ToType()}, 5},
		{[]types.Type{types.T_varchar.ToType(), types.T_int64.ToType()}, 6},
		{[]types.Type{types.T_varchar.ToType(), types.T_decimal128.ToType()}, 7},
		{[]types.Type{types.T_datetime.ToType()}, 5},
	} {
		bound, err := GetFunctionByName(t.Context(), "unix_timestamp", tc.args)
		require.NoError(t, err)
		require.Equal(t, encodeOverloadID(UNIX_TIMESTAMP, tc.want), bound.GetEncodedOverloadID())
	}
	_, ok := GetFunctionByIdWithoutError(encodeOverloadID(UNIX_TIMESTAMP, 4))
	require.False(t, ok)
	_, err := GetFunctionById(t.Context(), encodeOverloadID(UNIX_TIMESTAMP, 4))
	require.Error(t, err)
}

func TestUnixTimestampStrictDecimalExponent(t *testing.T) {
	for _, n := range []int{75, 76, 77} {
		zeros := strings.Repeat("0", n)
		for _, tc := range []struct{ input, want string }{
			{zeros + "1.0e+1", "10.000000"},
			{" +" + zeros + "125E-2 ", "1.250000"},
			{"-" + zeros + "1e+1", "-10.000000"},
			{"1." + zeros + "E1", "10.000000"},
			{"." + zeros + "125e" + fmt.Sprint(n+1), "1.250000"},
			{"125" + zeros + "E-" + fmt.Sprint(n+2), "1.250000"},
			{"1.0000004" + strings.Repeat("9", n) + "e0", "1.000000"},
			{"1.0000005" + zeros + "e0", "1.000001"},
			{zeros + ".0e-1", "0.000000"},
		} {
			got, err := parseStrictDecimal256CastString(tc.input, 76, 6)
			require.NoError(t, err, tc.input)
			require.Equal(t, tc.want, got.Format(6), tc.input)
		}
		for _, suffix := range []string{"1.0e+", "1.0e1junk", "1+2", "1.0e2147483648", "1.0e+100"} {
			_, err := parseStrictDecimal256CastString(zeros+suffix, 76, 6)
			require.Error(t, err, suffix)
		}
	}
}
