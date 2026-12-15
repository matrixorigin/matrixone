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
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestTemporalToBigIntAssignmentRoundsBeforePacking(t *testing.T) {
	target := types.T_int64.ToType()
	nulls := []bool{false, false, true}
	for _, source := range []struct {
		input              FunctionTestInput
		rounded, truncated []int64
	}{
		{
			NewFunctionTestInput(types.T_datetime.ToTypeWithScale(3), []types.Datetime{
				types.DatetimeFromClock(2024, 2, 29, 23, 59, 59, 400000),
				types.DatetimeFromClock(2024, 2, 29, 23, 59, 59, 500000),
				0,
			}, nulls),
			[]int64{20240229235959, 20240301000000, 0},
			[]int64{20240229235959, 20240229235959, 0},
		},
		{
			NewFunctionTestInput(types.T_time.ToTypeWithScale(3), []types.Time{
				types.TimeFromClock(false, 12, 34, 59, 400000),
				types.TimeFromClock(true, 12, 34, 59, 500000),
				0,
			}, nulls),
			[]int64{123459, -123500, 0},
			[]int64{123459, -123459, 0},
		},
	} {
		for _, tc := range []struct {
			name string
			mode castMode
			want []int64
		}{
			{"strict", castModeStrictStringWidth, source.rounded},
			{"assignment", castModeAssignment, source.rounded},
			{"ignore", castModeAssignmentIgnore, source.rounded},
			{"ordinary", castModeNormal, source.truncated},
		} {
			t.Run(source.input.typ.Oid.String()+"/"+tc.name, func(t *testing.T) {
				proc := newMemoryFunctionTestProcess(t)
				t.Cleanup(func() {
					proc.Free()
					require.Zero(t, proc.Mp().CurrNB())
				})
				test := NewFunctionTestCase(proc, []FunctionTestInput{
					source.input,
					NewFunctionTestInput(target, []int64{}, nil),
				}, NewFunctionTestResult(target, false, tc.want, nulls),
					func(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
						return newCast(parameters, result, proc, length, tc.mode, false)
					})
				ok, info := test.RunAndFree()
				require.True(t, ok, info)
			})
		}
	}
}

func TestIntegerAssignmentClampsTypedSourceOutsideStrictMode(t *testing.T) {
	for _, tc := range []struct {
		name, sqlMode string
		ignore        bool
		wantError     bool
	}{
		{"strict", "STRICT_TRANS_TABLES", false, true},
		{"nonstrict", "", false, false},
		{"ignore", "STRICT_TRANS_TABLES", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := newMemoryFunctionTestProcess(t)
			defer proc.Free()
			proc.SetResolveVariableFunc(func(name string, _, _ bool) (interface{}, error) {
				if name == "sql_mode" {
					return tc.sqlMode, nil
				}
				return nil, nil
			})
			warnings := &numericWarningSession{}
			proc.WarningSink = warnings
			proc.WarningRowOffset = 40
			inputs := []FunctionTestInput{
				NewFunctionTestInput(types.T_int64.ToType(), []int64{300, -1}, nil),
				NewFunctionTestInput(types.T_uint8.ToType(), []uint8{0, 0}, nil),
			}
			fn := NewAssignCast
			if tc.ignore {
				fn = NewAssignIgnoreCast
			}
			testCase := NewFunctionTestCase(proc, inputs,
				NewFunctionTestResult(types.T_uint8.ToType(), tc.wantError, []uint8{255, 0}, nil), fn)
			ok, info := testCase.RunAndFree()
			require.True(t, ok, info)
			if tc.wantError {
				require.Empty(t, warnings.warnings)
			} else {
				require.Equal(t, []numericWarning{
					{code: moerr.ER_WARN_DATA_OUT_OF_RANGE, msg: "Out of range value for TINYINT UNSIGNED assignment at row 41"},
					{code: moerr.ER_WARN_DATA_OUT_OF_RANGE, msg: "Out of range value for TINYINT UNSIGNED assignment at row 42"},
				}, warnings.warnings)
			}
			require.Zero(t, proc.Mp().CurrNB())
		})
	}
}

func TestIntegerAssignmentClampsExact64BitBoundaries(t *testing.T) {
	proc := newMemoryFunctionTestProcess(t)
	defer proc.Free()
	proc.SetResolveVariableFunc(func(name string, _, _ bool) (interface{}, error) {
		if name == "sql_mode" {
			return "", nil
		}
		return nil, nil
	})
	for _, tc := range []struct {
		name   string
		input  FunctionTestInput
		target FunctionTestInput
		want   FunctionTestResult
	}{
		{"signed narrow", NewFunctionTestInput(types.T_int64.ToType(), []int64{-129, 128}, nil),
			NewFunctionTestInput(types.T_int8.ToType(), []int8{0, 0}, nil),
			NewFunctionTestResult(types.T_int8.ToType(), false, []int8{-128, 127}, nil)},
		{"unsigned to signed", NewFunctionTestInput(types.T_uint64.ToType(), []uint64{math.MaxUint64}, nil),
			NewFunctionTestInput(types.T_int64.ToType(), []int64{0}, nil),
			NewFunctionTestResult(types.T_int64.ToType(), false, []int64{math.MaxInt64}, nil)},
		{"signed to unsigned", NewFunctionTestInput(types.T_int64.ToType(), []int64{math.MinInt64}, nil),
			NewFunctionTestInput(types.T_uint64.ToType(), []uint64{0}, nil),
			NewFunctionTestResult(types.T_uint64.ToType(), false, []uint64{0}, nil)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testCase := NewFunctionTestCase(proc, []FunctionTestInput{tc.input, tc.target}, tc.want, NewAssignCast)
			ok, info := testCase.RunAndFree()
			require.True(t, ok, info)
		})
	}
	require.Zero(t, proc.Mp().CurrNB())
}

func TestFloatAssignmentClampsOutsideStrictMode(t *testing.T) {
	for _, ignore := range []bool{false, true} {
		proc := newMemoryFunctionTestProcess(t)
		proc.SetResolveVariableFunc(func(name string, _, _ bool) (interface{}, error) {
			if name == "sql_mode" {
				if ignore {
					return "STRICT_TRANS_TABLES", nil
				}
				return "", nil
			}
			return nil, nil
		})
		warnings := &numericWarningSession{}
		proc.WarningSink = warnings
		fn := NewAssignCast
		if ignore {
			fn = NewAssignIgnoreCast
		}
		inputs := []FunctionTestInput{
			NewFunctionTestInput(types.T_float64.ToType(), []float64{300.4, -1}, nil),
			NewFunctionTestInput(types.T_uint8.ToType(), []uint8{0, 0}, nil),
		}
		testCase := NewFunctionTestCase(proc, inputs,
			NewFunctionTestResult(types.T_uint8.ToType(), false, []uint8{255, 0}, nil), fn)
		ok, info := testCase.RunAndFree()
		require.True(t, ok, info)
		require.Len(t, warnings.warnings, 2)
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	}
}

func TestNonStrictIntegerAssignmentAdjustsTextSources(t *testing.T) {
	for _, ignore := range []bool{false, true} {
		proc := newMemoryFunctionTestProcess(t)
		proc.SetResolveVariableFunc(func(name string, _, _ bool) (interface{}, error) {
			if name == "sql_mode" {
				if ignore {
					return "STRICT_TRANS_TABLES", nil
				}
				return "", nil
			}
			return nil, nil
		})
		warnings := &numericWarningSession{}
		proc.WarningSink = warnings
		fn := NewAssignCast
		if ignore {
			fn = NewAssignIgnoreCast
		}
		inputs := []FunctionTestInput{
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"300", "bad"}, nil),
			NewFunctionTestInput(types.T_uint8.ToType(), []uint8{0, 0}, nil),
		}
		testCase := NewFunctionTestCase(proc, inputs,
			NewFunctionTestResult(types.T_uint8.ToType(), false, []uint8{255, 0}, nil), fn)
		ok, info := testCase.RunAndFree()
		require.True(t, ok, info)
		require.Len(t, warnings.warnings, 2)
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	}
}

func TestStrictIntegerAssignmentRejectsTextOverflow(t *testing.T) {
	proc := newMemoryFunctionTestProcess(t)
	defer proc.Free()
	proc.SetResolveVariableFunc(func(name string, _, _ bool) (interface{}, error) {
		if name == "sql_mode" {
			return "STRICT_TRANS_TABLES", nil
		}
		return nil, nil
	})
	inputs := []FunctionTestInput{
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"300"}, nil),
		NewFunctionTestInput(types.T_uint8.ToType(), []uint8{0}, nil),
	}
	testCase := NewFunctionTestCase(proc, inputs,
		NewFunctionTestResult(types.T_uint8.ToType(), true, []uint8{0}, nil), NewAssignCast)
	ok, info := testCase.RunAndFree()
	require.True(t, ok, info)
	require.Zero(t, proc.Mp().CurrNB())
}

func TestIntegerAssignmentContracts(t *testing.T) {
	proc := newMemoryFunctionTestProcess(t)
	t.Cleanup(func() {
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})
	t.Run("decimal unsigned rounding", func(t *testing.T) {
		t.Cleanup(func() { require.Zero(t, proc.Mp().CurrNB()) })
		for _, oid := range []types.T{types.T_decimal64, types.T_decimal128, types.T_decimal256} {
			t.Run(oid.String(), func(t *testing.T) {
				typ := oid.ToType()
				typ.Scale = 1
				var values any
				switch oid {
				case types.T_decimal64:
					values = []types.Decimal64{25, 35, 0}
				case types.T_decimal128:
					values = []types.Decimal128{{B0_63: 25}, {B0_63: 35}, {}}
				case types.T_decimal256:
					values = []types.Decimal256{{B0_63: 25}, {B0_63: 35}, {}}
				}
				for _, tc := range []struct {
					target         types.T
					want, ordinary any
				}{
					{types.T_uint8, []uint8{3, 4, 0}, []uint8{2, 3, 0}},
					{types.T_uint16, []uint16{3, 4, 0}, []uint16{2, 3, 0}},
					{types.T_uint32, []uint32{3, 4, 0}, []uint32{2, 3, 0}},
					{types.T_uint64, []uint64{3, 4, 0}, []uint64{2, 3, 0}},
				} {

					inputs := []FunctionTestInput{
						NewFunctionTestInput(typ, values, []bool{false, false, true}),
						NewFunctionTestInput(tc.target.ToType(), tc.want, nil),
					}
					expected := NewFunctionTestResult(tc.target.ToType(), false, tc.want, []bool{false, false, true})
					testCase := NewFunctionTestCase(proc, inputs, expected, NewAssignCast)
					ok, info := testCase.RunAndFree()
					require.True(t, ok, "source=%s target=%s op=assignment: %s", oid, tc.target, info)
					testCase = NewFunctionTestCase(proc, inputs, expected, NewAssignIgnoreCast)
					ok, info = testCase.RunAndFree()
					require.True(t, ok, "source=%s target=%s op=ignore assignment: %s", oid, tc.target, info)
					expected = NewFunctionTestResult(tc.target.ToType(), false, tc.ordinary, []bool{false, false, true})
					testCase = NewFunctionTestCase(proc, inputs, expected, NewCast)
					ok, info = testCase.RunAndFree()
					require.True(t, ok, "source=%s target=%s op=ordinary: %s", oid, tc.target, info)

				}
			})
		}
	})
	t.Run("float integer rounding", func(t *testing.T) {
		t.Cleanup(func() { require.Zero(t, proc.Mp().CurrNB()) })
		for _, tc := range []struct {
			target types.T
			want   any
		}{
			{types.T_int8, []int8{2, 4, 0}}, {types.T_int16, []int16{2, 4, 0}},
			{types.T_int32, []int32{2, 4, 0}}, {types.T_int64, []int64{2, 4, 0}},
			{types.T_uint8, []uint8{2, 4, 0}}, {types.T_uint16, []uint16{2, 4, 0}},
			{types.T_uint32, []uint32{2, 4, 0}}, {types.T_uint64, []uint64{2, 4, 0}},
		} {

			for _, src := range []FunctionTestInput{
				NewFunctionTestInput(types.T_float32.ToType(), []float32{2.5, 3.5, 0}, []bool{false, false, true}),
				NewFunctionTestInput(types.T_float64.ToType(), []float64{2.5, 3.5, 0}, []bool{false, false, true}),
			} {
				inputs := []FunctionTestInput{src, NewFunctionTestInput(tc.target.ToType(), tc.want, nil)}
				expected := NewFunctionTestResult(tc.target.ToType(), false, tc.want, []bool{false, false, true})
				testCase := NewFunctionTestCase(proc, inputs, expected, NewAssignCast)
				ok, info := testCase.RunAndFree()
				require.True(t, ok, "source=%s target=%s op=assignment: %s", src.typ.Oid, tc.target, info)
				testCase = NewFunctionTestCase(proc, inputs, expected, NewAssignIgnoreCast)
				ok, info = testCase.RunAndFree()
				require.True(t, ok, "source=%s target=%s op=ignore assignment: %s", src.typ.Oid, tc.target, info)
			}

		}
	})
	t.Run("bounds and reuse", func(t *testing.T) {
		t.Cleanup(func() { require.Zero(t, proc.Mp().CurrNB()) })
		for _, tc := range []struct {
			name   string
			target types.T
			input  float64
			want   any
			fails  bool
		}{
			{"negative_even", types.T_int64, -2.5, []int64{-2}, false},
			{"negative_odd", types.T_int64, -3.5, []int64{-4}, false},
			{"signed_min_tie", types.T_int8, -128.5, []int8{-128}, false},
			{"signed_max_tie", types.T_int8, 127.5, []int8{0}, true},
			{"unsigned_negative", types.T_uint64, -1, []uint64{0}, true},
			{"signed_2pow63", types.T_int64, math.Ldexp(1, 63), []int64{0}, true},
			{"signed_min", types.T_int64, -math.Ldexp(1, 63), []int64{math.MinInt64}, false},
			{"unsigned_2pow64", types.T_uint64, math.Ldexp(1, 64), []uint64{0}, true},
			{"unsigned_predecessor", types.T_uint64, math.Nextafter(math.Ldexp(1, 64), 0), []uint64{math.MaxUint64 - 2047}, false},
			{"nan", types.T_int64, math.NaN(), []int64{0}, true},
			{"infinity", types.T_int64, math.Inf(1), []int64{0}, true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				inputs := []FunctionTestInput{
					NewFunctionTestInput(types.T_float64.ToType(), []float64{tc.input}, nil),
					NewFunctionTestInput(tc.target.ToType(), tc.want, nil),
				}
				expected := NewFunctionTestResult(tc.target.ToType(), tc.fails, tc.want, nil)
				testCase := NewFunctionTestCase(proc, inputs, expected, NewAssignCast)
				if tc.fails {
					defer testCase.Free()
					_, err := testCase.DebugRun()
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrOutOfRange), "expected OutOfRange, got %v", err)
				} else {
					ok, info := testCase.RunAndFree()
					require.True(t, ok, info)
				}
			})
		}
		t.Run("batch transitions", func(t *testing.T) {
			for _, tc := range []struct {
				name     string
				source   FunctionTestInput
				setValid func(*vector.Vector) error
			}{
				{"float32", NewFunctionTestInput(types.T_float32.ToType(), []float32{7, 255.5, 9}, nil), func(v *vector.Vector) error { return vector.SetFixedAtWithTypeCheck(v, 1, float32(8)) }},
				{"float64", NewFunctionTestInput(types.T_float64.ToType(), []float64{7, 255.5, 9}, nil), func(v *vector.Vector) error { return vector.SetFixedAtWithTypeCheck(v, 1, float64(8)) }},
				{"decimal64", NewFunctionTestInput(types.T_decimal64.ToTypeWithScale(1), []types.Decimal64{70, 2555, 90}, nil), func(v *vector.Vector) error { return vector.SetFixedAtWithTypeCheck(v, 1, types.Decimal64(80)) }},
				{"decimal128", NewFunctionTestInput(types.T_decimal128.ToTypeWithScale(1), []types.Decimal128{{B0_63: 70}, {B0_63: 2555}, {B0_63: 90}}, nil), func(v *vector.Vector) error { return vector.SetFixedAtWithTypeCheck(v, 1, types.Decimal128{B0_63: 80}) }},
				{"decimal256", NewFunctionTestInput(types.T_decimal256.ToTypeWithScale(1), []types.Decimal256{{B0_63: 70}, {B0_63: 2555}, {B0_63: 90}}, nil), func(v *vector.Vector) error { return vector.SetFixedAtWithTypeCheck(v, 1, types.Decimal256{B0_63: 80}) }},
			} {
				t.Run(tc.name, func(t *testing.T) {
					baseline := proc.Mp().CurrNB()
					fc := NewFunctionTestCase(proc, []FunctionTestInput{tc.source,
						NewFunctionTestInput(types.T_uint8.ToType(), []uint8{}, nil),
					}, NewFunctionTestResult(types.T_uint8.ToType(), false, []uint8{7, 0, 9}, []bool{false, true, false}), NewAssignCast)
					t.Cleanup(func() { fc.Free(); require.Equal(t, baseline, proc.Mp().CurrNB()) })
					steps := []string{"overflow", "NULL", "valid"}
					// uint8 result reset has the same owner for every source.
					if tc.source.typ.Oid == types.T_float64 {
						steps = []string{"overflow", "NULL", "overflow again", "valid"}
					}
					for _, step := range steps {
						fc.parameters[0].GetNulls().Reset()
						fc.expected.nullList = []bool{false, true, false}
						switch step {
						case "NULL":
							fc.parameters[0].GetNulls().Add(1)
						case "valid":
							require.NoError(t, tc.setValid(fc.parameters[0]), "step=%s", step)
							fc.expected.wanted = []uint8{7, 8, 9}
							fc.expected.nullList = nil
						}
						if step == "overflow" || step == "overflow again" {
							v, err := fc.DebugRun()
							require.True(t, moerr.IsMoErrCode(err, moerr.ErrOutOfRange), "step=%s: expected OutOfRange, got %v", step, err)
							require.Equal(t, types.T_uint8.ToType(), *v.GetType(), "step=%s", step)
							value, isNull := vector.GenerateFunctionFixedTypeParameter[uint8](v).GetValue(0)
							require.Equal(t, uint8(7), value, "step=%s", step)
							require.False(t, isNull, "step=%s", step)
						} else {
							ok, info := fc.Run()
							require.True(t, ok, "step=%s: %s", step, info)
						}

					}
				})
			}
		})
	})
}

func TestMediumIntAssignmentBounds(t *testing.T) {
	newProc := func(sqlMode string) *process.Process {
		proc := newMemoryFunctionTestProcess(t)
		proc.SetResolveVariableFunc(func(name string, _, _ bool) (interface{}, error) {
			if name == "sql_mode" {
				return sqlMode, nil
			}
			return nil, moerr.NewInternalError(proc.Ctx, "unexpected variable "+name)
		})
		return proc
	}

	for _, tc := range []struct {
		name   string
		source types.Type
		values any
		target types.Type
		want   any
		fail   bool
	}{
		{
			name:   "signed inclusive boundaries",
			source: types.T_int32.ToType(), values: []int32{-1 << 23, (1 << 23) - 1},
			target: types.New(types.T_int32, 24, -1), want: []int32{-1 << 23, (1 << 23) - 1},
		},
		{
			name:   "signed upper overflow",
			source: types.T_int32.ToType(), values: []int32{1 << 23},
			target: types.New(types.T_int32, 24, -1), want: []int32{0}, fail: true,
		},
		{
			name:   "signed lower overflow",
			source: types.T_int32.ToType(), values: []int32{-(1 << 23) - 1},
			target: types.New(types.T_int32, 24, -1), want: []int32{0}, fail: true,
		},
		{
			name:   "unsigned inclusive boundaries",
			source: types.T_uint32.ToType(), values: []uint32{0, (1 << 24) - 1},
			target: types.New(types.T_uint32, 24, -1), want: []uint32{0, (1 << 24) - 1},
		},
		{
			name:   "unsigned upper overflow",
			source: types.T_uint32.ToType(), values: []uint32{1 << 24},
			target: types.New(types.T_uint32, 24, -1), want: []uint32{0}, fail: true,
		},
		{
			name:   "same medium type still checks legacy value",
			source: types.New(types.T_int32, 24, -1), values: []int32{1 << 23},
			target: types.New(types.T_int32, 24, -1), want: []int32{0}, fail: true,
		},
		{
			name:   "widening legacy medium value to int preserves stored value",
			source: types.New(types.T_int32, 24, -1), values: []int32{1 << 23},
			target: types.T_int32.ToType(), want: []int32{1 << 23},
		},
		{
			name:   "rounded float overflow",
			source: types.T_float64.ToType(), values: []float64{8388607.6},
			target: types.New(types.T_int32, 24, -1), want: []int32{0}, fail: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := newProc("STRICT_TRANS_TABLES")
			t.Cleanup(func() {
				proc.Free()
				require.Zero(t, proc.Mp().CurrNB())
			})
			inputs := []FunctionTestInput{
				NewFunctionTestInput(tc.source, tc.values, nil),
				NewFunctionTestInput(tc.target, tc.want, nil),
			}
			testCase := NewFunctionTestCase(proc, inputs,
				NewFunctionTestResult(tc.target, tc.fail, tc.want, nil), NewAssignCast)
			ok, info := testCase.RunAndFree()
			require.True(t, ok, info)
		})
	}

	t.Run("non-strict clips representable overflow", func(t *testing.T) {
		proc := newProc("")
		t.Cleanup(func() {
			proc.Free()
			require.Zero(t, proc.Mp().CurrNB())
		})
		warnings := &numericWarningSession{}
		proc.WarningSink = warnings
		proc.WarningRowOffset = 10
		for i, tc := range []struct {
			source types.Type
			values any
			target types.Type
			want   any
		}{
			{types.T_int32.ToType(), []int32{1 << 23}, types.New(types.T_int32, 24, -1), []int32{(1 << 23) - 1}},
			{types.T_int32.ToType(), []int32{-(1 << 23) - 1}, types.New(types.T_int32, 24, -1), []int32{-1 << 23}},
			{types.T_uint32.ToType(), []uint32{1 << 24}, types.New(types.T_uint32, 24, -1), []uint32{(1 << 24) - 1}},
		} {
			inputs := []FunctionTestInput{
				NewFunctionTestInput(tc.source, tc.values, nil),
				NewFunctionTestInput(tc.target, tc.want, nil),
			}
			testCase := NewFunctionTestCase(proc, inputs,
				NewFunctionTestResult(tc.target, false, tc.want, nil), NewAssignCast)
			ok, info := testCase.RunAndFree()
			require.True(t, ok, info)
			require.Len(t, warnings.warnings, i+1)
			require.Equal(t, numericWarning{
				code: moerr.ER_WARN_DATA_OUT_OF_RANGE,
				msg:  "Out of range value for column 'mediumint' at row 11",
			}, warnings.warnings[i])
		}
	})
}

func TestParseDecimalInteger(t *testing.T) {
	for _, tc := range []struct {
		input, want string
		wantErr     bool
	}{
		{input: "1.9", want: "2"}, {input: "-1.9", want: "-2"}, {input: "2.5", want: "3"},
		{input: "2.5e0", want: "3"}, {input: "-0.1", want: "-0"}, {input: ".5", want: "1"},
		{input: "1e2", want: "100"}, {input: "9007199254740993.0", want: "9007199254740993"},
		{input: "18446744073709551615.4", want: "18446744073709551615"},
		{input: "18446744073709551615.5", wantErr: true},
		{input: "10000000000000000000000000000000000000000e-40", want: "1"},
		{input: "1e-99999999999999999", want: "0"}, {input: "0e99999999999999999", want: "0"},
		{input: "1e99999999999999999", wantErr: true},
		{input: "", wantErr: true}, {input: "abc", wantErr: true}, {input: "1x", wantErr: true},
		{input: "1e", wantErr: true}, {input: "1e+", wantErr: true}, {input: "1 2", wantErr: true},
		{input: "1+2", wantErr: true}, {input: "NaN", wantErr: true}, {input: "Inf", wantErr: true},
		{input: "0x1p2", wantErr: true}, {input: "1_0.5", wantErr: true},
	} {
		t.Run(tc.input, func(t *testing.T) {
			got, err := ParseDecimalInteger(tc.input)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}
