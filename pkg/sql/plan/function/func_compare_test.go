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
	"math"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDatetimeTimestampComparisonPreservesInstantSemantics(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	zone, err := time.LoadLocation("America/New_York")
	require.NoError(t, err)
	proc.GetSessionInfo().TimeZone = zone

	datetime, err := types.ParseDatetime("2024-11-03 01:30:00", 6)
	require.NoError(t, err)
	secondFoldTimestamp, err := types.ParseTimestamp(time.UTC, "2024-11-03 06:15:00", 6)
	require.NoError(t, err)
	datetimeAsTimestamp := datetime.ToTimestamp(zone)

	tests := []struct {
		name string
		fn   fEvalFn
		want bool
	}{
		{name: "equal", fn: equalFn, want: datetimeAsTimestamp == secondFoldTimestamp},
		{name: "not equal", fn: notEqualFn, want: datetimeAsTimestamp != secondFoldTimestamp},
		{name: "greater", fn: greatThanFn, want: datetimeAsTimestamp > secondFoldTimestamp},
		{name: "greater equal", fn: greatEqualFn, want: datetimeAsTimestamp >= secondFoldTimestamp},
		{name: "less", fn: lessThanFn, want: datetimeAsTimestamp < secondFoldTimestamp},
		{name: "less equal", fn: lessEqualFn, want: datetimeAsTimestamp <= secondFoldTimestamp},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			inputs := []FunctionTestInput{
				NewFunctionTestInput(types.T_datetime.ToTypeWithScale(6), []types.Datetime{datetime, datetime}, []bool{false, true}),
				NewFunctionTestInput(types.T_timestamp.ToTypeWithScale(6), []types.Timestamp{secondFoldTimestamp, secondFoldTimestamp}, nil),
			}
			expect := NewFunctionTestResult(types.T_bool.ToType(), false, []bool{test.want, false}, []bool{false, true})
			testCase := NewFunctionTestCase(proc, inputs, expect, test.fn)
			ok, info := testCase.RunAndFree()
			require.True(t, ok, info)
		})
	}

	t.Run("reversed operands", func(t *testing.T) {
		inputs := []FunctionTestInput{
			NewFunctionTestInput(types.T_timestamp.ToTypeWithScale(6), []types.Timestamp{secondFoldTimestamp}, []bool{false}),
			NewFunctionTestInput(types.T_datetime.ToTypeWithScale(6), []types.Datetime{datetime}, []bool{false}),
		}
		expect := NewFunctionTestResult(types.T_bool.ToType(), false,
			[]bool{secondFoldTimestamp > datetimeAsTimestamp}, []bool{false})
		testCase := NewFunctionTestCase(proc, inputs, expect, greatThanFn)
		ok, info := testCase.RunAndFree()
		require.True(t, ok, info)
	})

	t.Run("datetime microseconds survive a lower timestamp scale", func(t *testing.T) {
		preciseDatetime, err := types.ParseDatetime("2024-01-10 12:00:00.123456", 6)
		require.NoError(t, err)
		millisecondTimestamp := preciseDatetime.ToTimestamp(zone).TruncateToScale(3)
		inputs := []FunctionTestInput{
			NewFunctionTestInput(types.T_datetime.ToTypeWithScale(6), []types.Datetime{preciseDatetime}, nil),
			NewFunctionTestInput(types.T_timestamp.ToTypeWithScale(3), []types.Timestamp{millisecondTimestamp}, nil),
		}
		legacy := NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true}, nil)
		testCase := NewFunctionTestCase(proc, inputs, legacy, equalFn)
		ok, info := testCase.RunAndFree()
		require.True(t, ok, info)

		precise := NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false}, nil)
		bound, err := GetFunctionByName(proc.Ctx, "=", []types.Type{types.T_datetime.ToTypeWithScale(6), types.T_timestamp.ToTypeWithScale(3)})
		require.NoError(t, err)
		require.True(t, IsFullPrecisionTemporalComparison(bound.GetEncodedOverloadID()))
		overload, err := GetFunctionById(proc.Ctx, bound.GetEncodedOverloadID())
		require.NoError(t, err)
		run, _, _, _ := overload.GetExecuteMethod()
		testCase = NewFunctionTestCase(proc, inputs, precise, fEvalFn(run))
		ok, info = testCase.RunAndFree()
		require.True(t, ok, info)
	})
}

func TestJsonOrderingOperatorsUseExactComparison(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	encode := func(t *testing.T, value string) string {
		t.Helper()
		encoded, err := encodeJsonOrderingParam([]byte(value))
		require.NoError(t, err)
		return string(encoded)
	}

	tests := []struct {
		name  string
		fn    fEvalFn
		left  string
		right string
	}{
		{name: "less adjacent integers", fn: lessThanFn, left: "9007199254740992", right: "9007199254740993"},
		{name: "greater adjacent integers", fn: greatThanFn, left: "9007199254740993", right: "9007199254740992"},
		{name: "less equal precise decimals", fn: lessEqualFn, left: "0.123456789123456788", right: "0.123456789123456789"},
		{name: "greater equal precise decimals", fn: greatEqualFn, left: "0.123456789123456789", right: "0.123456789123456788"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			inputs := []FunctionTestInput{
				NewFunctionTestInput(types.T_json.ToType(), []string{encode(t, test.left)}, []bool{false}),
				NewFunctionTestInput(types.T_json.ToType(), []string{encode(t, test.right)}, []bool{false}),
			}
			expect := NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true}, []bool{false})
			testCase := NewFunctionTestCase(proc, inputs, expect, test.fn)
			ok, info := testCase.Run()
			require.True(t, ok, info)
		})
	}

	t.Run("null propagates", func(t *testing.T) {
		inputs := []FunctionTestInput{
			NewFunctionTestInput(types.T_json.ToType(), []string{encode(t, "0")}, []bool{true}),
			NewFunctionTestInput(types.T_json.ToType(), []string{encode(t, "1")}, []bool{false}),
		}
		expect := NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false}, []bool{true})
		testCase := NewFunctionTestCase(proc, inputs, expect, lessThanFn)
		ok, info := testCase.Run()
		require.True(t, ok, info)
	})
}

func TestJSONBinaryEqualityUsesSubtypeAndRawPayload(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	encode := func(t *testing.T, value bytejson.ByteJson) string {
		t.Helper()
		encoded, err := types.EncodeJson(value)
		require.NoError(t, err)
		return string(encoded)
	}
	run := func(t *testing.T, fn fEvalFn, left, right bytejson.ByteJson, want bool) {
		t.Helper()
		inputs := []FunctionTestInput{
			NewFunctionTestInput(types.T_json.ToType(), []string{encode(t, left)}, []bool{false}),
			NewFunctionTestInput(types.T_json.ToType(), []string{encode(t, right)}, []bool{false}),
		}
		expect := NewFunctionTestResult(types.T_bool.ToType(), false, []bool{want}, []bool{false})
		testCase := NewFunctionTestCase(proc, inputs, expect, fn)
		ok, info := testCase.Run()
		require.True(t, ok, info)
	}

	legacyBlob := newTypedByteJson(bytejson.TpCodeBlob, "AA==")
	rawBlob := newTypedByteJson(bytejson.TpCodeOpaque, string([]byte{0x00}))
	bit := newTypedByteJson(bytejson.TpCodeBit, string([]byte{0x00}))

	run(t, equalFn, legacyBlob, rawBlob, true)
	run(t, nullSafeEqualFn, legacyBlob, rawBlob, true)
	run(t, notEqualFn, legacyBlob, rawBlob, false)
	run(t, equalFn, bit, rawBlob, false)
	run(t, lessThanFn, bit, rawBlob, true)
}

func TestOperatorOpBitAndUint64Fn(t *testing.T) {
	// 1 & 2 = 0
	// max uint64 & 2 = 2
	// null & 2 = null
	tc := tcTemp{
		info: "& test",
		inputs: []FunctionTestInput{
			NewFunctionTestInput(types.T_uint64.ToType(),
				[]uint64{1, math.MaxUint64, 0}, []bool{false, false, true}),
			NewFunctionTestInput(types.T_uint64.ToType(),
				[]uint64{2, 2, 2}, []bool{false, false, false}),
		},
		expect: NewFunctionTestResult(types.T_uint64.ToType(), false,
			[]uint64{0, 2, 0}, []bool{false, false, true}),
	}

	proc := testutil.NewProcess(t)
	fcTC := NewFunctionTestCase(proc,
		tc.inputs, tc.expect, operatorOpBitAndUint64Fn)
	s, info := fcTC.Run()
	require.True(t, s, info, tc.info)
}

func TestOperatorOpBitOrUint64Fn(t *testing.T) {
	// 1 | 2 = 3
	// max uint64 | 2 = max uint64
	// null | 2 = null
	tc := tcTemp{
		info: "| test",
		inputs: []FunctionTestInput{
			NewFunctionTestInput(types.T_uint64.ToType(),
				[]uint64{1, math.MaxUint64, 0}, []bool{false, false, true}),
			NewFunctionTestInput(types.T_uint64.ToType(),
				[]uint64{2, 2, 2}, []bool{false, false, false}),
		},
		expect: NewFunctionTestResult(types.T_uint64.ToType(), false,
			[]uint64{3, math.MaxUint64, 0}, []bool{false, false, true}),
	}

	proc := testutil.NewProcess(t)
	fcTC := NewFunctionTestCase(proc,
		tc.inputs, tc.expect, operatorOpBitOrUint64Fn)
	s, info := fcTC.Run()
	require.True(t, s, info, tc.info)
}

func TestOperatorOpBitXorUint64Fn(t *testing.T) {
	// 1 ^ 2 = 3
	// max uint64 ^ 2 = max uint64 - 2
	// null ^ 2 = null
	tc := tcTemp{
		info: "^ test",
		inputs: []FunctionTestInput{
			NewFunctionTestInput(types.T_uint64.ToType(),
				[]uint64{1, math.MaxUint64, 0}, []bool{false, false, true}),
			NewFunctionTestInput(types.T_uint64.ToType(),
				[]uint64{2, 2, 2}, []bool{false, false, false}),
		},
		expect: NewFunctionTestResult(types.T_uint64.ToType(), false,
			[]uint64{3, math.MaxUint64 - 2, 0}, []bool{false, false, true}),
	}

	proc := testutil.NewProcess(t)
	fcTC := NewFunctionTestCase(proc,
		tc.inputs, tc.expect, operatorOpBitXorUint64Fn)
	s, info := fcTC.Run()
	require.True(t, s, info, tc.info)
}

func TestOperatorOpBitRightShiftUint64Fn(t *testing.T) {
	// 1024 >> 2 = 256
	// (max uint64 - 4) >> 2 = 4611686018427387902
	// 2 >> max uint64 = 0
	// null >> 2 = null
	tc := tcTemp{
		info: ">> test",
		inputs: []FunctionTestInput{
			NewFunctionTestInput(types.T_uint64.ToType(),
				[]uint64{1024, math.MaxUint64 - 4, 2, 0}, []bool{false, false, false, true}),
			NewFunctionTestInput(types.T_uint64.ToType(),
				[]uint64{2, 2, math.MaxUint64, 2}, []bool{false, false, false, true}),
		},
		expect: NewFunctionTestResult(types.T_uint64.ToType(), false,
			[]uint64{256, (math.MaxUint64 - 4) >> 2, 0, 0}, []bool{false, false, false, true}),
	}

	proc := testutil.NewProcess(t)
	fcTC := NewFunctionTestCase(proc,
		tc.inputs, tc.expect, operatorOpBitShiftRightUint64Fn)
	s, info := fcTC.Run()
	require.True(t, s, info, tc.info)
}

func TestOperatorOpBitLeftShiftUint64Fn(t *testing.T) {
	// 1 << 2 = 4
	// max uint64 << 2 = max uint64 - 3
	// 2 << max uint64 = 0
	// null << 2 = null
	tc := tcTemp{
		info: ">> test",
		inputs: []FunctionTestInput{
			NewFunctionTestInput(types.T_uint64.ToType(),
				[]uint64{1, math.MaxUint64, 2, 0}, []bool{false, false, false, true}),
			NewFunctionTestInput(types.T_uint64.ToType(),
				[]uint64{2, 2, math.MaxUint64, 2}, []bool{false, false, false, true}),
		},
		expect: NewFunctionTestResult(types.T_uint64.ToType(), false,
			[]uint64{4, math.MaxUint64 - 3, 0, 0}, []bool{false, false, false, true}),
	}

	proc := testutil.NewProcess(t)
	fcTC := NewFunctionTestCase(proc,
		tc.inputs, tc.expect, operatorOpBitShiftLeftUint64Fn)
	s, info := fcTC.Run()
	require.True(t, s, info, tc.info)
}

func TestNullSafeGeometryDomain(t *testing.T) {
	null := types.T_any.ToType()
	for _, oid := range []types.T{types.T_geometry, types.T_geometry32} {
		g := oid.ToType()
		g.Width = 4326
		for _, args := range [][]types.Type{{g, null}, {null, g}} {
			fn, err := GetFunctionByName(t.Context(), "<=>", args)
			require.NoError(t, err)
			targets, cast := fn.ShouldDoImplicitTypeCast()
			require.True(t, cast)
			require.Equal(t, []types.Type{g, g}, targets)
		}
	}
	_, err := GetFunctionByName(t.Context(), "<=>", []types.Type{types.T_geometry.ToType(), types.T_geometry32.ToType()})
	require.Error(t, err, "distinct WKB widths cannot be compared directly")
}

func TestNullSafeEqualFn(t *testing.T) {
	// 1 <=> 1 = true
	// 1 <=> 0 = false
	// 1 <=> null = false
	// null <=> 1 = false
	// null <=> null = true
	tcInt64 := tcTemp{
		info: "<=> int64 test",
		inputs: []FunctionTestInput{
			NewFunctionTestInput(types.T_int64.ToType(),
				[]int64{1, 1, 1, 0, 0}, []bool{false, false, false, true, true}),
			NewFunctionTestInput(types.T_int64.ToType(),
				[]int64{1, 0, 0, 1, 0}, []bool{false, false, true, false, true}),
		},
		expect: NewFunctionTestResult(types.T_bool.ToType(), false,
			[]bool{true, false, false, false, true}, []bool{false, false, false, false, false}),
	}

	proc := testutil.NewProcess(t)
	fcTCInt64 := NewFunctionTestCase(proc,
		tcInt64.inputs, tcInt64.expect, nullSafeEqualFn)
	s, info := fcTCInt64.Run()
	require.True(t, s, info, tcInt64.info)

	// Float64 Test
	tcFloat := tcTemp{
		info: "<=> float64 test",
		inputs: []FunctionTestInput{
			NewFunctionTestInput(types.T_float64.ToType(),
				[]float64{1.1, 1.1, 1.1, 0.0}, []bool{false, false, false, true}),
			NewFunctionTestInput(types.T_float64.ToType(),
				[]float64{1.1, 0.0, 0.0, 0.0}, []bool{false, false, true, true}),
		},
		expect: NewFunctionTestResult(types.T_bool.ToType(), false,
			[]bool{true, false, false, true}, []bool{false, false, false, false}),
	}
	fcTCFloat := NewFunctionTestCase(proc,
		tcFloat.inputs, tcFloat.expect, nullSafeEqualFn)
	s, info = fcTCFloat.Run()
	require.True(t, s, info, tcFloat.info)

	// Varchar Test
	tcStr := tcTemp{
		info: "<=> varchar test",
		inputs: []FunctionTestInput{
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{"a", "a", "a", ""}, []bool{false, false, false, true}),
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{"a", "b", "", ""}, []bool{false, false, true, true}),
		},
		expect: NewFunctionTestResult(types.T_bool.ToType(), false,
			[]bool{true, false, false, true}, []bool{false, false, false, false}),
	}
	fcTCStr := NewFunctionTestCase(proc,
		tcStr.inputs, tcStr.expect, nullSafeEqualFn)
	s, info = fcTCStr.Run()
	require.True(t, s, info, tcStr.info)

	// Bool Test
	tcBool := tcTemp{
		info: "<=> bool test",
		inputs: []FunctionTestInput{
			NewFunctionTestInput(types.T_bool.ToType(),
				[]bool{true, true, true, false}, []bool{false, false, false, true}),
			NewFunctionTestInput(types.T_bool.ToType(),
				[]bool{true, false, false, false}, []bool{false, false, true, true}),
		},
		expect: NewFunctionTestResult(types.T_bool.ToType(), false,
			[]bool{true, false, false, true}, []bool{false, false, false, false}),
	}
	fcTCBool := NewFunctionTestCase(proc,
		tcBool.inputs, tcBool.expect, nullSafeEqualFn)
	s, info = fcTCBool.Run()
	require.True(t, s, info, tcBool.info)

	// Date Test
	d1, _ := types.ParseDateCast("2022-01-01")
	d2, _ := types.ParseDateCast("2022-01-02")
	tcDate := tcTemp{
		info: "<=> date test",
		inputs: []FunctionTestInput{
			NewFunctionTestInput(types.T_date.ToType(), []types.Date{d1, d1, d1, d2}, []bool{false, false, false, true}),
			NewFunctionTestInput(types.T_date.ToType(), []types.Date{d1, d2, d2, d2}, []bool{false, false, true, true}),
		},
		expect: NewFunctionTestResult(types.T_bool.ToType(), false,
			[]bool{true, false, false, true}, []bool{false, false, false, false}),
	}
	fcTCDate := NewFunctionTestCase(proc,
		tcDate.inputs, tcDate.expect, nullSafeEqualFn)
	s, info = fcTCDate.Run()
	require.True(t, s, info, tcDate.info)

	// Time Test
	t1, _ := types.ParseTime("12:00:00", 0)
	t2, _ := types.ParseTime("13:00:00", 0)
	tcTime := tcTemp{
		info: "<=> time test",
		inputs: []FunctionTestInput{
			NewFunctionTestInput(types.T_time.ToType(), []types.Time{t1, t1, t1, t2}, []bool{false, false, false, true}),
			NewFunctionTestInput(types.T_time.ToType(), []types.Time{t1, t2, t2, t2}, []bool{false, false, true, true}),
		},
		expect: NewFunctionTestResult(types.T_bool.ToType(), false,
			[]bool{true, false, false, true}, []bool{false, false, false, false}),
	}
	fcTCTime := NewFunctionTestCase(proc,
		tcTime.inputs, tcTime.expect, nullSafeEqualFn)
	s, info = fcTCTime.Run()
	require.True(t, s, info, tcTime.info)

	// Timestamp Test
	ts1, _ := types.ParseTimestamp(time.UTC, "2022-01-01 12:00:00", 6)
	ts2, _ := types.ParseTimestamp(time.UTC, "2022-01-01 13:00:00", 6)
	tcTimestamp := tcTemp{
		info: "<=> timestamp test",
		inputs: []FunctionTestInput{
			NewFunctionTestInput(types.T_timestamp.ToType(), []types.Timestamp{ts1, ts1, ts1, ts2}, []bool{false, false, false, true}),
			NewFunctionTestInput(types.T_timestamp.ToType(), []types.Timestamp{ts1, ts2, ts2, ts2}, []bool{false, false, true, true}),
		},
		expect: NewFunctionTestResult(types.T_bool.ToType(), false,
			[]bool{true, false, false, true}, []bool{false, false, false, false}),
	}
	fcTCTimestamp := NewFunctionTestCase(proc,
		tcTimestamp.inputs, tcTimestamp.expect, nullSafeEqualFn)
	s, info = fcTCTimestamp.Run()
	require.True(t, s, info, tcTimestamp.info)

	// Decimal64 Test
	dec64_1, _ := types.ParseDecimal64("1.1", 10, 2)
	dec64_2, _ := types.ParseDecimal64("2.2", 10, 2)
	tcDecimal64 := tcTemp{
		info: "<=> decimal64 test",
		inputs: []FunctionTestInput{
			NewFunctionTestInput(types.T_decimal64.ToType(), []types.Decimal64{dec64_1, dec64_1, dec64_1, dec64_2}, []bool{false, false, false, true}),
			NewFunctionTestInput(types.T_decimal64.ToType(), []types.Decimal64{dec64_1, dec64_2, dec64_2, dec64_2}, []bool{false, false, true, true}),
		},
		expect: NewFunctionTestResult(types.T_bool.ToType(), false,
			[]bool{true, false, false, true}, []bool{false, false, false, false}),
	}
	fcTCDecimal64 := NewFunctionTestCase(proc,
		tcDecimal64.inputs, tcDecimal64.expect, nullSafeEqualFn)
	s, info = fcTCDecimal64.Run()
	require.True(t, s, info, tcDecimal64.info)

	// Decimal128 Test
	dec128_1, _ := types.ParseDecimal128("1.1", 30, 2)
	dec128_2, _ := types.ParseDecimal128("2.2", 30, 2)
	tcDecimal128 := tcTemp{
		info: "<=> decimal128 test",
		inputs: []FunctionTestInput{
			NewFunctionTestInput(types.T_decimal128.ToType(), []types.Decimal128{dec128_1, dec128_1, dec128_1, dec128_2}, []bool{false, false, false, true}),
			NewFunctionTestInput(types.T_decimal128.ToType(), []types.Decimal128{dec128_1, dec128_2, dec128_2, dec128_2}, []bool{false, false, true, true}),
		},
		expect: NewFunctionTestResult(types.T_bool.ToType(), false,
			[]bool{true, false, false, true}, []bool{false, false, false, false}),
	}
	fcTCDecimal128 := NewFunctionTestCase(proc,
		tcDecimal128.inputs, tcDecimal128.expect, nullSafeEqualFn)
	s, info = fcTCDecimal128.Run()
	require.True(t, s, info, tcDecimal128.info)

	// UUID Test
	uuid1, _ := types.ParseUuid("00000000-0000-0000-0000-000000000001")
	uuid2, _ := types.ParseUuid("00000000-0000-0000-0000-000000000002")
	tcUuid := tcTemp{
		info: "<=> uuid test",
		inputs: []FunctionTestInput{
			NewFunctionTestInput(types.T_uuid.ToType(), []types.Uuid{uuid1, uuid1, uuid1, uuid2}, []bool{false, false, false, true}),
			NewFunctionTestInput(types.T_uuid.ToType(), []types.Uuid{uuid1, uuid2, uuid2, uuid2}, []bool{false, false, true, true}),
		},
		expect: NewFunctionTestResult(types.T_bool.ToType(), false,
			[]bool{true, false, false, true}, []bool{false, false, false, false}),
	}
	fcTCUuid := NewFunctionTestCase(proc,
		tcUuid.inputs, tcUuid.expect, nullSafeEqualFn)
	s, info = fcTCUuid.Run()
	require.True(t, s, info, tcUuid.info)

	// Int8 Test
	tcInt8 := tcTemp{
		info: "<=> int8 test",
		inputs: []FunctionTestInput{
			NewFunctionTestInput(types.T_int8.ToType(), []int8{1, 1, 1, 0, 0}, []bool{false, false, false, true, true}),
			NewFunctionTestInput(types.T_int8.ToType(), []int8{1, 0, 0, 1, 0}, []bool{false, false, true, false, true}),
		},
		expect: NewFunctionTestResult(types.T_bool.ToType(), false,
			[]bool{true, false, false, false, true}, []bool{false, false, false, false, false}),
	}
	fcTCInt8 := NewFunctionTestCase(proc, tcInt8.inputs, tcInt8.expect, nullSafeEqualFn)
	s, info = fcTCInt8.Run()
	require.True(t, s, info, tcInt8.info)

	// Int16 Test
	tcInt16 := tcTemp{
		info: "<=> int16 test",
		inputs: []FunctionTestInput{
			NewFunctionTestInput(types.T_int16.ToType(), []int16{1, 1, 1, 0, 0}, []bool{false, false, false, true, true}),
			NewFunctionTestInput(types.T_int16.ToType(), []int16{1, 0, 0, 1, 0}, []bool{false, false, true, false, true}),
		},
		expect: NewFunctionTestResult(types.T_bool.ToType(), false,
			[]bool{true, false, false, false, true}, []bool{false, false, false, false, false}),
	}
	fcTCInt16 := NewFunctionTestCase(proc, tcInt16.inputs, tcInt16.expect, nullSafeEqualFn)
	s, info = fcTCInt16.Run()
	require.True(t, s, info, tcInt16.info)

	// Int32 Test
	tcInt32 := tcTemp{
		info: "<=> int32 test",
		inputs: []FunctionTestInput{
			NewFunctionTestInput(types.T_int32.ToType(), []int32{1, 1, 1, 0, 0}, []bool{false, false, false, true, true}),
			NewFunctionTestInput(types.T_int32.ToType(), []int32{1, 0, 0, 1, 0}, []bool{false, false, true, false, true}),
		},
		expect: NewFunctionTestResult(types.T_bool.ToType(), false,
			[]bool{true, false, false, false, true}, []bool{false, false, false, false, false}),
	}
	fcTCInt32 := NewFunctionTestCase(proc, tcInt32.inputs, tcInt32.expect, nullSafeEqualFn)
	s, info = fcTCInt32.Run()
	require.True(t, s, info, tcInt32.info)

	// Uint8 Test
	tcUint8 := tcTemp{
		info: "<=> uint8 test",
		inputs: []FunctionTestInput{
			NewFunctionTestInput(types.T_uint8.ToType(), []uint8{1, 1, 1, 0, 0}, []bool{false, false, false, true, true}),
			NewFunctionTestInput(types.T_uint8.ToType(), []uint8{1, 0, 0, 1, 0}, []bool{false, false, true, false, true}),
		},
		expect: NewFunctionTestResult(types.T_bool.ToType(), false,
			[]bool{true, false, false, false, true}, []bool{false, false, false, false, false}),
	}
	fcTCUint8 := NewFunctionTestCase(proc, tcUint8.inputs, tcUint8.expect, nullSafeEqualFn)
	s, info = fcTCUint8.Run()
	require.True(t, s, info, tcUint8.info)

	// Uint16 Test
	tcUint16 := tcTemp{
		info: "<=> uint16 test",
		inputs: []FunctionTestInput{
			NewFunctionTestInput(types.T_uint16.ToType(), []uint16{1, 1, 1, 0, 0}, []bool{false, false, false, true, true}),
			NewFunctionTestInput(types.T_uint16.ToType(), []uint16{1, 0, 0, 1, 0}, []bool{false, false, true, false, true}),
		},
		expect: NewFunctionTestResult(types.T_bool.ToType(), false,
			[]bool{true, false, false, false, true}, []bool{false, false, false, false, false}),
	}
	fcTCUint16 := NewFunctionTestCase(proc, tcUint16.inputs, tcUint16.expect, nullSafeEqualFn)
	s, info = fcTCUint16.Run()
	require.True(t, s, info, tcUint16.info)

	// Uint32 Test
	tcUint32 := tcTemp{
		info: "<=> uint32 test",
		inputs: []FunctionTestInput{
			NewFunctionTestInput(types.T_uint32.ToType(), []uint32{1, 1, 1, 0, 0}, []bool{false, false, false, true, true}),
			NewFunctionTestInput(types.T_uint32.ToType(), []uint32{1, 0, 0, 1, 0}, []bool{false, false, true, false, true}),
		},
		expect: NewFunctionTestResult(types.T_bool.ToType(), false,
			[]bool{true, false, false, false, true}, []bool{false, false, false, false, false}),
	}
	fcTCUint32 := NewFunctionTestCase(proc, tcUint32.inputs, tcUint32.expect, nullSafeEqualFn)
	s, info = fcTCUint32.Run()
	require.True(t, s, info, tcUint32.info)

	// Uint64 Test
	tcUint64 := tcTemp{
		info: "<=> uint64 test",
		inputs: []FunctionTestInput{
			NewFunctionTestInput(types.T_uint64.ToType(), []uint64{1, 1, 1, 0, 0}, []bool{false, false, false, true, true}),
			NewFunctionTestInput(types.T_uint64.ToType(), []uint64{1, 0, 0, 1, 0}, []bool{false, false, true, false, true}),
		},
		expect: NewFunctionTestResult(types.T_bool.ToType(), false,
			[]bool{true, false, false, false, true}, []bool{false, false, false, false, false}),
	}
	fcTCUint64 := NewFunctionTestCase(proc, tcUint64.inputs, tcUint64.expect, nullSafeEqualFn)
	s, info = fcTCUint64.Run()
	require.True(t, s, info, tcUint64.info)

	// Float32 Test
	tcFloat32 := tcTemp{
		info: "<=> float32 test",
		inputs: []FunctionTestInput{
			NewFunctionTestInput(types.T_float32.ToType(), []float32{1.1, 1.1, 1.1, 0.0}, []bool{false, false, false, true}),
			NewFunctionTestInput(types.T_float32.ToType(), []float32{1.1, 0.0, 0.0, 0.0}, []bool{false, false, true, true}),
		},
		expect: NewFunctionTestResult(types.T_bool.ToType(), false,
			[]bool{true, false, false, true}, []bool{false, false, false, false}),
	}
	fcTCFloat32 := NewFunctionTestCase(proc, tcFloat32.inputs, tcFloat32.expect, nullSafeEqualFn)
	s, info = fcTCFloat32.Run()
	require.True(t, s, info, tcFloat32.info)

	// Enum Test
	tcEnum := tcTemp{
		info: "<=> enum test",
		inputs: []FunctionTestInput{
			NewFunctionTestInput(types.T_enum.ToType(), []types.Enum{1, 1, 1, 0, 0}, []bool{false, false, false, true, true}),
			NewFunctionTestInput(types.T_enum.ToType(), []types.Enum{1, 0, 0, 1, 0}, []bool{false, false, true, false, true}),
		},
		expect: NewFunctionTestResult(types.T_bool.ToType(), false,
			[]bool{true, false, false, false, true}, []bool{false, false, false, false, false}),
	}
	fcTCEnum := NewFunctionTestCase(proc, tcEnum.inputs, tcEnum.expect, nullSafeEqualFn)
	s, info = fcTCEnum.Run()
	require.True(t, s, info, tcEnum.info)

	// Datetime Test
	dt1, _ := types.ParseDatetime("2022-01-01 12:00:00", 6)
	dt2, _ := types.ParseDatetime("2022-01-01 13:00:00", 6)
	tcDatetime := tcTemp{
		info: "<=> datetime test",
		inputs: []FunctionTestInput{
			NewFunctionTestInput(types.T_datetime.ToType(), []types.Datetime{dt1, dt1, dt1, dt2}, []bool{false, false, false, true}),
			NewFunctionTestInput(types.T_datetime.ToType(), []types.Datetime{dt1, dt2, dt2, dt2}, []bool{false, false, true, true}),
		},
		expect: NewFunctionTestResult(types.T_bool.ToType(), false,
			[]bool{true, false, false, true}, []bool{false, false, false, false}),
	}
	fcTCDatetime := NewFunctionTestCase(proc, tcDatetime.inputs, tcDatetime.expect, nullSafeEqualFn)
	s, info = fcTCDatetime.Run()
	require.True(t, s, info, tcDatetime.info)

	// Year Test
	y1 := types.MoYear(2022)
	y2 := types.MoYear(2023)
	tcYear := tcTemp{
		info: "<=> year test",
		inputs: []FunctionTestInput{
			NewFunctionTestInput(types.T_year.ToType(), []types.MoYear{y1, y1, y1, y2}, []bool{false, false, false, true}),
			NewFunctionTestInput(types.T_year.ToType(), []types.MoYear{y1, y2, y2, y2}, []bool{false, false, true, true}),
		},
		expect: NewFunctionTestResult(types.T_bool.ToType(), false,
			[]bool{true, false, false, true}, []bool{false, false, false, false}),
	}
	fcTCYear := NewFunctionTestCase(proc, tcYear.inputs, tcYear.expect, nullSafeEqualFn)
	s, info = fcTCYear.Run()
	require.True(t, s, info, tcYear.info)

	// Float32 with Scale Test
	f32Type := types.T_float32.ToType()
	f32Type.Scale = 2
	tcFloat32Scale := tcTemp{
		info: "<=> float32 scale test",
		inputs: []FunctionTestInput{
			NewFunctionTestInput(f32Type, []float32{1.111, 1.114, 1.115}, []bool{false, false, false}),
			NewFunctionTestInput(f32Type, []float32{1.11, 1.11, 1.12}, []bool{false, false, false}),
		},
		expect: NewFunctionTestResult(types.T_bool.ToType(), false,
			[]bool{true, true, true}, []bool{false, false, false}),
	}
	fcTCFloat32Scale := NewFunctionTestCase(proc, tcFloat32Scale.inputs, tcFloat32Scale.expect, nullSafeEqualFn)
	s, info = fcTCFloat32Scale.Run()
	require.True(t, s, info, tcFloat32Scale.info)

	// JSON Test
	tcJson := tcTemp{
		info: "<=> json test",
		inputs: []FunctionTestInput{
			NewFunctionTestInput(types.T_json.ToType(), []string{`{"a":1}`, `{"a":1}`}, []bool{false, true}),
			NewFunctionTestInput(types.T_json.ToType(), []string{`{"a":1}`, `{"a":1}`}, []bool{false, true}),
		},
		expect: NewFunctionTestResult(types.T_bool.ToType(), false,
			[]bool{true, true}, []bool{false, false}),
	}
	fcTCJson := NewFunctionTestCase(proc, tcJson.inputs, tcJson.expect, nullSafeEqualFn)
	s, info = fcTCJson.Run()
	require.True(t, s, info, tcJson.info)

	// Bit Test
	tcBit := tcTemp{
		info: "<=> bit test",
		inputs: []FunctionTestInput{
			NewFunctionTestInput(types.T_bit.ToType(), []uint64{1, 1, 1, 0, 0}, []bool{false, false, false, true, true}),
			NewFunctionTestInput(types.T_bit.ToType(), []uint64{1, 0, 0, 1, 0}, []bool{false, false, true, false, true}),
		},
		expect: NewFunctionTestResult(types.T_bool.ToType(), false,
			[]bool{true, false, false, false, true}, []bool{false, false, false, false, false}),
	}
	fcTCBit := NewFunctionTestCase(proc, tcBit.inputs, tcBit.expect, nullSafeEqualFn)
	s, info = fcTCBit.Run()
	require.True(t, s, info, tcBit.info)

	// Rowid Test
	rid1 := types.Rowid([24]byte{1})
	rid2 := types.Rowid([24]byte{2})
	tcRowid := tcTemp{
		info: "<=> rowid test",
		inputs: []FunctionTestInput{
			NewFunctionTestInput(types.T_Rowid.ToType(), []types.Rowid{rid1, rid1, rid1, rid2}, []bool{false, false, false, true}),
			NewFunctionTestInput(types.T_Rowid.ToType(), []types.Rowid{rid1, rid2, rid2, rid2}, []bool{false, false, true, true}),
		},
		expect: NewFunctionTestResult(types.T_bool.ToType(), false,
			[]bool{true, false, false, true}, []bool{false, false, false, false}),
	}
	fcTCRowid := NewFunctionTestCase(proc, tcRowid.inputs, tcRowid.expect, nullSafeEqualFn)
	s, info = fcTCRowid.Run()
	require.True(t, s, info, tcRowid.info)

	// Array Float32 Test
	arr1 := []float32{1.0, 2.0}
	arr2 := []float32{3.0, 4.0}
	tcArrF32 := tcTemp{
		info: "<=> array float32 test",
		inputs: []FunctionTestInput{
			NewFunctionTestInput(types.T_array_float32.ToType(), [][]float32{arr1, arr1, arr1, arr2}, []bool{false, false, false, true}),
			NewFunctionTestInput(types.T_array_float32.ToType(), [][]float32{arr1, arr2, arr2, arr2}, []bool{false, false, true, true}),
		},
		expect: NewFunctionTestResult(types.T_bool.ToType(), false,
			[]bool{true, false, false, true}, []bool{false, false, false, false}),
	}
	fcTCArrF32 := NewFunctionTestCase(proc, tcArrF32.inputs, tcArrF32.expect, nullSafeEqualFn)
	s, info = fcTCArrF32.Run()
	require.True(t, s, info, tcArrF32.info)

	// Array Float64 Test
	arrD1 := []float64{1.0, 2.0}
	arrD2 := []float64{3.0, 4.0}
	tcArrF64 := tcTemp{
		info: "<=> array float64 test",
		inputs: []FunctionTestInput{
			NewFunctionTestInput(types.T_array_float64.ToType(), [][]float64{arrD1, arrD1, arrD1, arrD2}, []bool{false, false, false, true}),
			NewFunctionTestInput(types.T_array_float64.ToType(), [][]float64{arrD1, arrD2, arrD2, arrD2}, []bool{false, false, true, true}),
		},
		expect: NewFunctionTestResult(types.T_bool.ToType(), false,
			[]bool{true, false, false, true}, []bool{false, false, false, false}),
	}
	fcTCArrF64 := NewFunctionTestCase(proc, tcArrF64.inputs, tcArrF64.expect, nullSafeEqualFn)
	s, info = fcTCArrF64.Run()
	require.True(t, s, info, tcArrF64.info)

	// Narrow array types (bf16/f16/int8/uint8) — same <=> equality pattern.
	{
		bf1 := types.Float32ToBF16Slice([]float32{1, 2})
		bf2 := types.Float32ToBF16Slice([]float32{3, 4})
		tc := tcTemp{
			info: "<=> array bf16 test",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_array_bf16.ToType(), [][]types.BF16{bf1, bf1, bf1, bf2}, []bool{false, false, false, true}),
				NewFunctionTestInput(types.T_array_bf16.ToType(), [][]types.BF16{bf1, bf2, bf2, bf2}, []bool{false, false, true, true}),
			},
			expect: NewFunctionTestResult(types.T_bool.ToType(), false,
				[]bool{true, false, false, true}, []bool{false, false, false, false}),
		}
		fc := NewFunctionTestCase(proc, tc.inputs, tc.expect, nullSafeEqualFn)
		s, info = fc.Run()
		require.True(t, s, info, tc.info)
	}
	{
		f1 := types.Float32ToFloat16Slice([]float32{1, 2})
		f2 := types.Float32ToFloat16Slice([]float32{3, 4})
		tc := tcTemp{
			info: "<=> array f16 test",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_array_float16.ToType(), [][]types.Float16{f1, f1, f1, f2}, []bool{false, false, false, true}),
				NewFunctionTestInput(types.T_array_float16.ToType(), [][]types.Float16{f1, f2, f2, f2}, []bool{false, false, true, true}),
			},
			expect: NewFunctionTestResult(types.T_bool.ToType(), false,
				[]bool{true, false, false, true}, []bool{false, false, false, false}),
		}
		fc := NewFunctionTestCase(proc, tc.inputs, tc.expect, nullSafeEqualFn)
		s, info = fc.Run()
		require.True(t, s, info, tc.info)
	}
	{
		i1 := []int8{1, 2}
		i2 := []int8{3, 4}
		tc := tcTemp{
			info: "<=> array int8 test",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_array_int8.ToType(), [][]int8{i1, i1, i1, i2}, []bool{false, false, false, true}),
				NewFunctionTestInput(types.T_array_int8.ToType(), [][]int8{i1, i2, i2, i2}, []bool{false, false, true, true}),
			},
			expect: NewFunctionTestResult(types.T_bool.ToType(), false,
				[]bool{true, false, false, true}, []bool{false, false, false, false}),
		}
		fc := NewFunctionTestCase(proc, tc.inputs, tc.expect, nullSafeEqualFn)
		s, info = fc.Run()
		require.True(t, s, info, tc.info)
	}
	{
		u1 := []uint8{1, 2}
		u2 := []uint8{3, 4}
		tc := tcTemp{
			info: "<=> array uint8 test",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_array_uint8.ToType(), [][]uint8{u1, u1, u1, u2}, []bool{false, false, false, true}),
				NewFunctionTestInput(types.T_array_uint8.ToType(), [][]uint8{u1, u2, u2, u2}, []bool{false, false, true, true}),
			},
			expect: NewFunctionTestResult(types.T_bool.ToType(), false,
				[]bool{true, false, false, true}, []bool{false, false, false, false}),
		}
		fc := NewFunctionTestCase(proc, tc.inputs, tc.expect, nullSafeEqualFn)
		s, info = fc.Run()
		require.True(t, s, info, tc.info)
	}
}

func TestJSONNumericComparison(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	docs := []string{"1", "1.5", "\"1\"", "true", "false", "[1]", "{}", "null", "null", "1", "9007199254740993", "0.123456789123456789"}
	for i, doc := range docs {
		data, err := encodeJsonOrderingParam([]byte(doc))
		require.NoError(t, err)
		docs[i] = string(data)
	}
	for _, mode := range []int64{JSONCompareEquality, JSONCompareOrdering, JSONCompareNullSafe} {
		modes := make([]int64, len(docs))
		for i := range modes {
			modes[i] = mode
		}
		inputs := []FunctionTestInput{
			NewFunctionTestInput(types.T_json.ToType(), docs, nil),
			NewFunctionTestInput(types.T_int64.ToType(), []int64{1, 1, 1, 1, 1, 1, 1, 1, 0, 0, 9007199254740992, 1}, []bool{false, false, false, false, false, false, false, false, true, true, false, false}),
			NewFunctionTestInput(types.T_int64.ToType(), modes, nil),
		}
		null := mode != JSONCompareNullSafe
		want := NewFunctionTestResult(types.T_int64.ToType(), false, []int64{0, 1, 1, 1, 1, 1, 1, 1, 0, 1, 1, -1}, []bool{false, false, false, false, false, false, false, null, null, null, false, false})
		tc := NewFunctionTestCase(proc, inputs, want, jsonNumericCompare)
		ok, info := tc.RunAndFree()
		require.True(t, ok, info)
	}
}

func TestJSONNumericEqualityKeys(t *testing.T) {
	// Equality used for a join must agree with the same comparison against
	// a constant, including scale changes and the approximate SQL domain.
	for _, tc := range []struct {
		doc    string
		peer   any
		domain types.T
		equal  bool
	}{
		{"1.5", int64(1), types.T_int64, false},
		{"1.0", int64(1), types.T_int64, true},
		{"-1e2", int64(-100), types.T_int64, true},
		{"1e3", uint64(1000), types.T_uint64, true},
		{"-0.0", int64(0), types.T_int64, true},
		{"-0.0", float64(0), types.T_float64, true},
		{"0.1", float64(float32(0.1)), types.T_float32, true},
		{"0.1", float64(float32(0.1)), types.T_float64, false},
		{"1e100", float64(math.MaxFloat32), types.T_float32, false},
		{"9007199254740993", int64(9007199254740992), types.T_int64, false},
		{"18446744073709551615", uint64(math.MaxUint64), types.T_uint64, true},
		{"1.0", newTypedByteJson(bytejson.TpCodeDecimal, "1.000"), types.T_decimal64, true},
		{"1e-100", newTypedByteJson(bytejson.TpCodeDecimal, "0.000"), types.T_decimal128, false},
		{"true", int64(1), types.T_int64, false},
		{`"1"`, int64(1), types.T_int64, false},
	} {
		doc, err := types.ParseStringToByteJson(tc.doc)
		require.NoError(t, err)
		peer, err := bytejson.CreateByteJSON(tc.peer)
		require.NoError(t, err)
		cmp, err := compareJSONNumber(doc, peer, tc.domain == types.T_float32)
		require.NoError(t, err)
		require.Equal(t, tc.equal, cmp == 0, tc.doc)
		if tc.domain.IsInteger() {
			require.Equal(t, tc.equal, jsonIntegerValue(doc) == jsonIntegerValue(peer), tc.doc)
			continue
		}
		left, err := appendJSONNumericKey(nil, doc, tc.domain)
		require.NoError(t, err)
		right, err := appendJSONNumericKey(nil, peer, tc.domain)
		require.NoError(t, err)
		require.Equal(t, tc.equal, string(left) == string(right), tc.doc)
	}
}

func TestJSONNumericParameterTypes(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	data, err := encodeJsonOrderingParam([]byte(`"1"`))
	require.NoError(t, err)
	doc, err := vector.NewConstBytes(types.T_json.ToType(), data, 1, proc.Mp())
	require.NoError(t, err)
	defer doc.Free(proc.Mp())
	arg, err := vector.NewConstBytes(types.T_text.ToType(), []byte("1"), 1, proc.Mp())
	require.NoError(t, err)
	defer arg.Free(proc.Mp())
	mode, err := vector.NewConstFixed(types.T_int64.ToType(), JSONCompareEquality, 1, proc.Mp())
	require.NoError(t, err)
	defer mode.Free(proc.Mp())
	result := vector.NewFunctionResultWrapper(types.T_int64.ToType(), proc.Mp())
	defer result.Free()
	for _, tc := range []struct {
		kind vector.PrepareParamKind
		want int64
	}{
		{vector.PrepareParamInteger, 1},
		{vector.PrepareParamNone, 0},
		{vector.PrepareParamDecimal, 1},
		{vector.PrepareParamFloat, 1},
	} {
		arg.SetPrepareParamKind(tc.kind)
		require.NoError(t, result.PreExtendAndReset(1))
		require.NoError(t, jsonNumericCompare([]*vector.Vector{doc, arg, mode}, result, proc, 1, nil))
		require.False(t, result.GetResultVector().IsNull(0))
		require.Equal(t, tc.want, vector.GetFixedAtNoTypeCheck[int64](result.GetResultVector(), 0))
	}
}

func TestJSONIntegerKeyDecimalZero(t *testing.T) {
	for _, v := range []string{"-0", "0.00", "0e-5", "0e20", "-0.00e-5"} {
		require.Equal(t, types.Decimal128{}, jsonIntegerValue(newTypedByteJson(bytejson.TpCodeDecimal, v)), v)
	}
}

func TestJSONIntegralDoubleAgainstExactPeers(t *testing.T) {
	// The shortest decimal that round-trips to 2^60 is 24 larger than
	// its exact value. Use the stored binary value as the independent oracle.
	for _, tc := range []struct {
		value float64
		peer  any
		want  int
	}{
		{1 << 60, int64(1 << 60), 0},
		{1 << 60, int64(1<<60 - 1), 1},
		{1 << 60, int64(1<<60 + 1), -1},
		{1 << 60, int64(1152921504606847000), -1},
		{-1 << 60, int64(-1 << 60), 0},
		{-1 << 60, int64(-1152921504606847000), 1},
		{-1 << 63, int64(math.MinInt64), 0},
		{1 << 63, int64(math.MaxInt64), 1},
		{1 << 63, uint64(1 << 63), 0},
		{1 << 63, uint64(9223372036854776000), -1},
		{1 << 64, uint64(math.MaxUint64), 1},
		{1 << 60, "1152921504606846976.00", 0},
		{1 << 60, "1152921504606846976.01", -1},
		{1 << 64, "18446744073709551616", 0},
		{-1 << 64, "-18446744073709551616", 0},
		{1 << 80, "1208925819614629174706176", 0},
		{1 << 80, "1208925819614629200000000", -1},
		{0.1, "0.10", 0},
		{1 << 60, float64(1152921504606847000), 0},
	} {
		doc, err := bytejson.CreateByteJSON(tc.value)
		require.NoError(t, err)
		peer, err := bytejson.CreateByteJSON(tc.peer)
		require.NoError(t, err)
		domain := types.T_int64
		switch n := tc.peer.(type) {
		case string:
			domain = types.T_decimal128
			peer = newTypedByteJson(bytejson.TpCodeDecimal, n)
		case float64:
			domain = types.T_float64
		case uint64:
			domain = types.T_uint64
		}
		cmp, err := compareJSONNumber(doc, peer, false)
		require.NoError(t, err)
		assert.Equal(t, tc.want, cmp, "comparison of %v with %v", tc.value, tc.peer)
		if domain.IsInteger() {
			assert.Equal(t, tc.want == 0, jsonIntegerValue(doc) == jsonIntegerValue(peer), "integer key for %v and %v", tc.value, tc.peer)
			continue
		}
		a, err := appendJSONNumericKey(nil, doc, domain)
		require.NoError(t, err)
		b, err := appendJSONNumericKey(nil, peer, domain)
		require.NoError(t, err)
		assert.Equal(t, tc.want == 0, string(a) == string(b), "key for %v and %v", tc.value, tc.peer)
	}
}
