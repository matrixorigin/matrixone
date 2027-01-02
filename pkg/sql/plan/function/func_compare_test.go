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
	"strconv"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFloatArrayComparisonSignedZero(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer mpool.DeleteMPool(proc.Mp())
	defer proc.Free()
	neg := math.Copysign(0, -1)
	for _, inputs := range [][]FunctionTestInput{
		{inputColumn(types.T_array_float32, [][]float32{{float32(neg), 1}, {0, 1}, {1}, {0}}, 3),
			inputColumn(types.T_array_float32, [][]float32{{0, 1}, {float32(neg), 1}, {2}, {0}})},
		{inputColumn(types.T_array_float64, [][]float64{{neg, 1}, {0, 1}, {1}, {0}}, 3),
			inputColumn(types.T_array_float64, [][]float64{{0, 1}, {neg, 1}, {2}, {0}})},
		{inputColumn(types.T_array_float64, [][]float64{{neg, 1, 2}, {0, 1, 2}, {1}, {0}}, 3),
			inputColumn(types.T_array_float64, [][]float64{{0, 1, 2}, {neg, 1, 2}, {2}, {0}})},
	} {
		for _, tc := range []struct {
			op          fEvalFn
			equal, less bool
		}{
			{equalFn, true, false}, {notEqualFn, false, true},
			{lessThanFn, false, true}, {lessEqualFn, true, true},
			{greatThanFn, false, false}, {greatEqualFn, true, false},
		} {
			want := wantColumn(types.T_bool, []bool{tc.equal, tc.equal, tc.less, false}, 3)
			requireFunction(t, proc, tc.op, want, inputs...)
		}
		requireFunction(t, proc, nullSafeEqualFn, wantColumn(types.T_bool, []bool{true, true, false, false}), inputs...)
	}
}

func testInlineFloatEquality[T float32 | float64](t *testing.T, oid types.T, maxDim int) {
	t.Helper()
	proc := testutil.NewProcess(t)
	defer mpool.DeleteMPool(proc.Mp())
	defer proc.Free()
	neg := T(math.Copysign(0, -1))
	for dim := 1; dim <= maxDim; dim++ {
		zero := make([]T, dim)
		left, right := [][]T{zero}, [][]T{zero}
		want := []bool{true}
		for i := range zero {
			signed := make([]T, dim)
			signed[i] = neg
			pos, minus := make([]T, dim), make([]T, dim)
			pos[i], minus[i] = 1, -1
			left = append(left, signed, pos, zero)
			right = append(right, zero, minus, pos)
			want = append(want, true, false, false)
		}
		a, b := inputColumn(oid, left), inputColumn(oid, right)
		expected := wantColumn(types.T_bool, want)
		requireFunction(t, proc, equalFn, expected, a, b)
		c := NewFunctionTestCase(proc, []FunctionTestInput{a, b}, expected, equalFn).WithSelectList(&FunctionSelectList{})
		ok, why := c.RunAndFree()
		require.True(t, ok, why)
		values := inputColumn(oid, [][]T{left[1], right[2], zero}, 2)
		// Only row zero of a broadcast constant contributes to its NULL state.
		constant := constColumn(oid, [][]T{zero, zero}, 1)
		expect := wantColumn(types.T_bool, []bool{true, false, false}, 2)
		requireFunction(t, proc, equalFn, expect, values, constant)
		requireFunction(t, proc, equalFn, expect, constant, values)
	}
}

func TestInlineFloatArrayEquality(t *testing.T) {
	testInlineFloatEquality[float32](t, types.T_array_float32, types.VarlenaInlineSize/4)
	testInlineFloatEquality[float64](t, types.T_array_float64, types.VarlenaInlineSize/8)
}

func TestBitNotEqual(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer mpool.DeleteMPool(proc.Mp())
	defer proc.Free()
	requireFunction(t, proc, notEqualFn, wantColumn(types.T_bool, []bool{false, true, false}, 2),
		inputColumn(types.T_bit, []uint64{0, math.MaxUint64, 1}, 2),
		inputColumn(types.T_bit, []uint64{0, 1, 0}))
}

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
			requireFunction(t, proc, test.fn, wantColumn(types.T_bool, []bool{test.want, false}, 1),
				NewFunctionTestInput(types.T_datetime.ToTypeWithScale(6), []types.Datetime{datetime, datetime}, []bool{false, true}),
				NewFunctionTestInput(types.T_timestamp.ToTypeWithScale(6), []types.Timestamp{secondFoldTimestamp, secondFoldTimestamp}, nil))
		})
	}

	t.Run("reversed operands", func(t *testing.T) {
		requireFunction(t, proc, greatThanFn,
			wantColumn(types.T_bool, []bool{secondFoldTimestamp > datetimeAsTimestamp}),
			NewFunctionTestInput(types.T_timestamp.ToTypeWithScale(6), []types.Timestamp{secondFoldTimestamp}, nil),
			NewFunctionTestInput(types.T_datetime.ToTypeWithScale(6), []types.Datetime{datetime}, nil))
	})

	t.Run("datetime microseconds survive a lower timestamp scale", func(t *testing.T) {
		preciseDatetime, err := types.ParseDatetime("2024-01-10 12:00:00.123456", 6)
		require.NoError(t, err)
		millisecondTimestamp := preciseDatetime.ToTimestamp(zone).TruncateToScale(3)
		inputs := []FunctionTestInput{
			NewFunctionTestInput(types.T_datetime.ToTypeWithScale(6), []types.Datetime{preciseDatetime}, nil),
			NewFunctionTestInput(types.T_timestamp.ToTypeWithScale(3), []types.Timestamp{millisecondTimestamp}, nil),
		}
		legacy := wantColumn(types.T_bool, []bool{true})
		testCase := NewFunctionTestCase(proc, inputs, legacy, equalFn)
		ok, info := testCase.RunAndFree()
		require.True(t, ok, info)

		precise := wantColumn(types.T_bool, []bool{false})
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
			requireFunction(t, proc, test.fn, wantColumn(types.T_bool, []bool{true}),
				inputColumn(types.T_json, []string{encode(t, test.left)}),
				inputColumn(types.T_json, []string{encode(t, test.right)}))
		})
	}

	t.Run("null propagates", func(t *testing.T) {
		requireFunction(t, proc, lessThanFn, wantColumn(types.T_bool, []bool{false}, 0),
			inputColumn(types.T_json, []string{encode(t, "0")}, 0),
			inputColumn(types.T_json, []string{encode(t, "1")}))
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
		requireFunction(t, proc, fn, wantColumn(types.T_bool, []bool{want}),
			inputColumn(types.T_json, []string{encode(t, left)}),
			inputColumn(types.T_json, []string{encode(t, right)}))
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
	tc := newFunctionCase("& test", wantColumn(types.T_uint64, []uint64{0, 2, 0}, 2),
		inputColumn(types.T_uint64, []uint64{1, math.MaxUint64, 0}, 2),
		inputColumn(types.T_uint64, []uint64{2, 2, 2}))

	proc := testutil.NewProcess(t)
	defer proc.Free()
	tc.check(t, proc, operatorOpBitAndUint64Fn)
}

func TestOperatorOpBitOrUint64Fn(t *testing.T) {
	// 1 | 2 = 3
	// max uint64 | 2 = max uint64
	// null | 2 = null
	tc := newFunctionCase("| test", wantColumn(types.T_uint64, []uint64{3, math.MaxUint64, 0}, 2),
		inputColumn(types.T_uint64, []uint64{1, math.MaxUint64, 0}, 2),
		inputColumn(types.T_uint64, []uint64{2, 2, 2}))

	proc := testutil.NewProcess(t)
	defer proc.Free()
	tc.check(t, proc, operatorOpBitOrUint64Fn)
}

func TestOperatorOpBitXorUint64Fn(t *testing.T) {
	// 1 ^ 2 = 3
	// max uint64 ^ 2 = max uint64 - 2
	// null ^ 2 = null
	tc := newFunctionCase("^ test",
		wantColumn(types.T_uint64, []uint64{3, math.MaxUint64 - 2, 0}, 2),
		inputColumn(types.T_uint64, []uint64{1, math.MaxUint64, 0}, 2),
		inputColumn(types.T_uint64, []uint64{2, 2, 2}))

	proc := testutil.NewProcess(t)
	defer proc.Free()
	tc.check(t, proc, operatorOpBitXorUint64Fn)
}

func TestOperatorOpBitRightShiftUint64Fn(t *testing.T) {
	// 1024 >> 2 = 256
	// (max uint64 - 4) >> 2 = 4611686018427387902
	// 2 >> max uint64 = 0
	// null >> 2 = null
	tc := newFunctionCase(">> test",
		wantColumn(types.T_uint64, []uint64{256, (math.MaxUint64 - 4) >> 2, 0, 0}, 3),
		inputColumn(types.T_uint64, []uint64{1024, math.MaxUint64 - 4, 2, 0}, 3),
		inputColumn(types.T_uint64, []uint64{2, 2, math.MaxUint64, 2}, 3))

	proc := testutil.NewProcess(t)
	defer proc.Free()
	tc.check(t, proc, operatorOpBitShiftRightUint64Fn)
}

func TestOperatorOpBitLeftShiftUint64Fn(t *testing.T) {
	// 1 << 2 = 4
	// max uint64 << 2 = max uint64 - 3
	// 2 << max uint64 = 0
	// null << 2 = null
	tc := newFunctionCase(">> test",
		wantColumn(types.T_uint64, []uint64{4, math.MaxUint64 - 3, 0, 0}, 3),
		inputColumn(types.T_uint64, []uint64{1, math.MaxUint64, 2, 0}, 3),
		inputColumn(types.T_uint64, []uint64{2, 2, math.MaxUint64, 2}, 3))

	proc := testutil.NewProcess(t)
	defer proc.Free()
	tc.check(t, proc, operatorOpBitShiftLeftUint64Fn)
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

// Cover both operand orders for NULL and a non-NULL integer.
func nullSafeInteger[T types.Ints | types.UInts | types.Enum](oid types.T) functionCase {
	return newFunctionCase(oid.OidString(),
		wantColumn(types.T_bool, []bool{true, false, false, false, true}),
		NewFunctionTestInput(oid.ToType(), []T{1, 1, 1, 0, 0}, []bool{false, false, false, true, true}),
		NewFunctionTestInput(oid.ToType(), []T{1, 0, 0, 1, 0}, []bool{false, false, true, false, true}))
}

func nullSafePair[T any](oid types.T, a, b T) functionCase {
	return newFunctionCase(oid.OidString(),
		wantColumn(types.T_bool, []bool{true, false, false, true}),
		NewFunctionTestInput(oid.ToType(), []T{a, a, a, b}, []bool{false, false, false, true}),
		NewFunctionTestInput(oid.ToType(), []T{a, b, b, b}, []bool{false, false, true, true}))
}

func TestNullSafeEqualFn(t *testing.T) {
	d1, err := types.ParseDateCast("2022-01-01")
	require.NoError(t, err)
	d2, err := types.ParseDateCast("2022-01-02")
	require.NoError(t, err)
	t1, err := types.ParseTime("12:00:00", 0)
	require.NoError(t, err)
	t2, err := types.ParseTime("13:00:00", 0)
	require.NoError(t, err)
	ts1, err := types.ParseTimestamp(time.UTC, "2022-01-01 12:00:00", 6)
	require.NoError(t, err)
	ts2, err := types.ParseTimestamp(time.UTC, "2022-01-01 13:00:00", 6)
	require.NoError(t, err)
	dec64_1, err := types.ParseDecimal64("1.1", 10, 2)
	require.NoError(t, err)
	dec64_2, err := types.ParseDecimal64("2.2", 10, 2)
	require.NoError(t, err)
	dec128_1, err := types.ParseDecimal128("1.1", 30, 2)
	require.NoError(t, err)
	dec128_2, err := types.ParseDecimal128("2.2", 30, 2)
	require.NoError(t, err)
	uuid1, err := types.ParseUuid("00000000-0000-0000-0000-000000000001")
	require.NoError(t, err)
	uuid2, err := types.ParseUuid("00000000-0000-0000-0000-000000000002")
	require.NoError(t, err)
	dt1, err := types.ParseDatetime("2022-01-01 12:00:00", 6)
	require.NoError(t, err)
	dt2, err := types.ParseDatetime("2022-01-01 13:00:00", 6)
	require.NoError(t, err)
	scaled := types.T_float32.ToType()
	scaled.Scale = 2
	runFunctionCases(t, nullSafeEqualFn, []functionCase{
		nullSafeInteger[int8](types.T_int8),
		nullSafeInteger[int16](types.T_int16),
		nullSafeInteger[int32](types.T_int32),
		nullSafeInteger[int64](types.T_int64),
		nullSafeInteger[uint8](types.T_uint8),
		nullSafeInteger[uint16](types.T_uint16),
		nullSafeInteger[uint32](types.T_uint32),
		nullSafeInteger[uint64](types.T_uint64),
		nullSafeInteger[uint64](types.T_bit),
		nullSafeInteger[types.Enum](types.T_enum),
		nullSafePair(types.T_bool, true, false),
		nullSafePair(types.T_float32, float32(1.1), float32(0)),
		nullSafePair(types.T_float64, 1.1, 0.0),
		nullSafePair(types.T_decimal64, dec64_1, dec64_2),
		nullSafePair(types.T_decimal128, dec128_1, dec128_2),
		nullSafePair(types.T_date, d1, d2),
		nullSafePair(types.T_time, t1, t2),
		nullSafePair(types.T_timestamp, ts1, ts2),
		nullSafePair(types.T_datetime, dt1, dt2),
		nullSafePair(types.T_year, types.MoYear(2022), types.MoYear(2023)),
		nullSafePair(types.T_uuid, uuid1, uuid2),
		nullSafePair(types.T_Rowid, types.Rowid{1}, types.Rowid{2}),
		nullSafePair(types.T_array_float32, []float32{1, 2}, []float32{3, 4}),
		nullSafePair(types.T_array_float64, []float64{1, 2}, []float64{3, 4}),
		nullSafePair(types.T_array_bf16, types.Float32ToBF16Slice([]float32{1, 2}), types.Float32ToBF16Slice([]float32{3, 4})),
		nullSafePair(types.T_array_float16, types.Float32ToFloat16Slice([]float32{1, 2}), types.Float32ToFloat16Slice([]float32{3, 4})),
		nullSafePair(types.T_array_int8, []int8{1, 2}, []int8{3, 4}),
		nullSafePair(types.T_array_uint8, []uint8{1, 2}, []uint8{3, 4}),
		newFunctionCase("varchar", wantColumn(types.T_bool, []bool{true, false, false, true}),
			inputColumn(types.T_varchar, []string{"a", "a", "a", ""}, 3),
			inputColumn(types.T_varchar, []string{"a", "b", "", ""}, 2, 3)),
		newFunctionCase("float32 with scale", wantColumn(types.T_bool, []bool{true, true, true}),
			NewFunctionTestInput(scaled, []float32{1.111, 1.114, 1.115}, nil),
			NewFunctionTestInput(scaled, []float32{1.11, 1.11, 1.12}, nil)),
		newFunctionCase("JSON and SQL NULL", wantColumn(types.T_bool, []bool{true, true}),
			inputColumn(types.T_json, []string{`{"a":1}`, `{"a":1}`}, 1),
			inputColumn(types.T_json, []string{`{"a":1}`, `{"a":1}`}, 1)),
	})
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
			inputColumn(types.T_int64, []int64{1, 1, 1, 1, 1, 1, 1, 1, 0, 0, 9007199254740992, 1}, 8, 9),
			NewFunctionTestInput(types.T_int64.ToType(), modes, nil),
		}
		null := mode != JSONCompareNullSafe
		want := NewFunctionTestResult(types.T_int64.ToType(), false, []int64{0, 1, 1, 1, 1, 1, 1, 1, 0, 1, 1, -1}, []bool{false, false, false, false, false, false, false, null, null, null, false, false})
		requireFunction(t, proc, jsonNumericCompare, want, inputs...)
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

func TestJSONExtractTextParameterKinds(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	values, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte("01.0"), 1, proc.Mp())
	require.NoError(t, err)
	defer values.Free(proc.Mp())
	peer, err := vector.NewConstBytes(types.T_text.ToType(), []byte("1"), 1, proc.Mp())
	require.NoError(t, err)
	defer peer.Free(proc.Mp())
	mode, err := vector.NewConstFixed(types.T_int64.ToType(), JSONCompareEquality, 1, proc.Mp())
	require.NoError(t, err)
	defer mode.Free(proc.Mp())
	result := vector.NewFunctionResultWrapper(types.T_int64.ToType(), proc.Mp())
	defer result.Free()
	// Reuse the same result across parameter domains, with both masked and NULL input.
	docs := vector.NewVec(types.T_varchar.ToType())
	defer docs.Free(proc.Mp())
	require.NoError(t, vector.AppendStringList(docs, []string{"01.0", "0", "", "1", "2"}, []bool{false, false, true, false, false}, proc.Mp()))
	rows := &FunctionSelectList{AnyNull: true, SelectList: []bool{true, false, true, true, true}}
	for _, tc := range []struct {
		kind vector.PrepareParamKind
		want int64
	}{
		{vector.PrepareParamInteger, 0},
		{vector.PrepareParamNone, -1},
		{vector.PrepareParamDecimal, 0},
		{vector.PrepareParamBinaryString, -1},
		{vector.PrepareParamFloat, 0},
	} {
		peer.SetPrepareParamKind(tc.kind)
		require.NoError(t, result.PreExtendAndReset(1))
		require.NoError(t, jsonTextParamCompare([]*vector.Vector{values, peer, mode}, result, proc, 1, nil))
		require.False(t, result.GetResultVector().IsNull(0))
		require.Equal(t, tc.want, vector.GetFixedAtNoTypeCheck[int64](result.GetResultVector(), 0))

		require.NoError(t, result.PreExtendAndReset(5))
		require.NoError(t, jsonTextParamCompare([]*vector.Vector{docs, peer, mode}, result, proc, 5, rows))
		got := result.GetResultVector()
		for i, want := range []int64{tc.want, 0, 0, 0, 1} {
			require.Equal(t, i == 1 || i == 2, got.IsNull(uint64(i)))
			if !got.IsNull(uint64(i)) {
				require.Equal(t, want, vector.GetFixedAtNoTypeCheck[int64](got, i))
			}
		}
	}
}

func TestJSONExtractTextRange(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	value, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte("01"), 1, proc.Mp())
	require.NoError(t, err)
	defer value.Free(proc.Mp())
	lo, err := vector.NewConstBytes(types.T_text.ToType(), []byte("1"), 1, proc.Mp())
	require.NoError(t, err)
	defer lo.Free(proc.Mp())
	hi, err := vector.NewConstBytes(types.T_text.ToType(), []byte("1"), 1, proc.Mp())
	require.NoError(t, err)
	defer hi.Free(proc.Mp())
	result := vector.NewFunctionResultWrapper(types.T_bool.ToType(), proc.Mp())
	defer result.Free()
	for _, tc := range []struct {
		lower, upper vector.PrepareParamKind
		want         bool
	}{
		{vector.PrepareParamInteger, vector.PrepareParamNone, true},
		{vector.PrepareParamNone, vector.PrepareParamNone, false},
		{vector.PrepareParamNone, vector.PrepareParamDecimal, true},
	} {
		lo.SetPrepareParamKind(tc.lower)
		hi.SetPrepareParamKind(tc.upper)
		require.NoError(t, result.PreExtendAndReset(1))
		require.NoError(t, jsonTextBetween([]*vector.Vector{value, lo, hi}, result, proc, 1, nil))
		require.False(t, result.GetResultVector().IsNull(0))
		require.Equal(t, tc.want, vector.GetFixedAtNoTypeCheck[bool](result.GetResultVector(), 0))
	}
}

func TestJSONExtractTextRangeSubject(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	subject, err := vector.NewConstFixed(types.T_float64.ToType(), float64(16777216), 1, proc.Mp())
	require.NoError(t, err)
	defer subject.Free(proc.Mp())
	bound, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte("16777217"), 1, proc.Mp())
	require.NoError(t, err)
	defer bound.Free(proc.Mp())
	missing := vector.NewConstNull(types.T_varchar.ToType(), 1, proc.Mp())
	defer missing.Free(proc.Mp())
	result := vector.NewFunctionResultWrapper(types.T_bool.ToType(), proc.Mp())
	defer result.Free()
	for _, tc := range []struct {
		lo, hi     *vector.Vector
		want, null bool
	}{
		{subject, bound, true, false},
		{bound, missing, false, false},
		{missing, bound, false, true},
	} {
		require.NoError(t, result.PreExtendAndReset(1))
		require.NoError(t, jsonTextBetween([]*vector.Vector{subject, tc.lo, tc.hi}, result, proc, 1, nil))
		require.Equal(t, tc.null, result.GetResultVector().IsNull(0))
		if !tc.null {
			require.Equal(t, tc.want, vector.GetFixedAtNoTypeCheck[bool](result.GetResultVector(), 0))
		}
	}
}

func TestJSONExtractTextConstantWarnings(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.SetStmtProfile(&process.StmtProfile{})
	proc.SetResolveVariableFunc(func(string, bool, bool) (any, error) { return "STRICT_TRANS_TABLES", nil })
	proc.GetStmtProfile().SetStatementRuntimeProfile("Select", "DQL", false)
	for _, tc := range []struct {
		input string
		rows  *FunctionSelectList
		want  int
	}{
		{"x", nil, 3},
		{"2x", &FunctionSelectList{AnyNull: true, SelectList: []bool{true, false, true}}, 2},
		{"x", &FunctionSelectList{AnyNull: true, AllNull: true}, 0},
		{"2.5", nil, 0},
		{"", nil, 0},
		{" \t\r\n\v\f", nil, 0},
		{"\u00a0", nil, 3},
	} {
		func() {
			warnings := process.NewWarningDiagnosticBatch(1, true, process.NewWarningDiagnosticBudget(4096))
			proc.SetWarningDiagnosticBatch(warnings)
			defer warnings.Discard()
			input, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte(tc.input), 3, proc.Mp())
			require.NoError(t, err)
			defer input.Free(proc.Mp())
			result := vector.NewFunctionResultWrapper(types.T_float64.ToType(), proc.Mp())
			defer result.Free()
			require.NoError(t, result.PreExtendAndReset(3))
			require.NoError(t, jsonTextRealKey([]*vector.Vector{input}, result, proc, 3, tc.rows))
			count, records, budget, charge, _ := warnings.Take()
			budget.Release(charge)
			require.EqualValues(t, tc.want, count)
			require.Len(t, records, min(1, tc.want))
			for i := 0; i < 3; i++ {
				require.Equal(t, functionRowSkipped(tc.rows, uint64(i)), result.GetResultVector().IsNull(uint64(i)))
			}
		}()
	}
}

func TestJSONTextRealRounding(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	for _, input := range []string{"-0", "-.0", "+01", "0.1", "1.", ".03", "-23.0001", "999999999999999", "0.0000000000001", "9007199254740993", "1.0000000000000002", "1e-300"} {
		want, err := strconv.ParseFloat(input, 64)
		require.NoError(t, err)
		got, err := jsonTextReal(proc, SQLCompatibilityMySQL, input)
		require.NoError(t, err)
		require.Equal(t, math.Float64bits(want), math.Float64bits(got), input)
	}
}

func TestJSONExtractTextTruncation(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.SetStmtProfile(&process.StmtProfile{})
	proc.SetResolveVariableFunc(func(string, bool, bool) (any, error) { return "STRICT_TRANS_TABLES", nil })
	warnings := process.NewWarningDiagnosticBatch(2, true, process.NewWarningDiagnosticBudget(4096))
	proc.SetWarningDiagnosticBatch(warnings)
	defer warnings.Discard()
	proc.GetStmtProfile().SetStatementRuntimeProfile("Select", "DQL", false)
	for input, want := range map[string]float64{"x": 0, "1xyz": 1, " 1.5 ": 1.5, "1e0": 1} {
		got, err := jsonTextReal(proc, SQLCompatibilityMySQL, input)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	count, _, budget, charge, _ := warnings.Take()
	budget.Release(charge)
	require.EqualValues(t, 2, count)
	proc.GetStmtProfile().SetStatementRuntimeProfile("Delete", "DML", false)
	for _, input := range []string{"", " \t\r\n\v\f"} {
		got, err := jsonTextReal(proc, SQLCompatibilityMySQL, input)
		require.NoError(t, err)
		require.Zero(t, got)
	}
	_, err := jsonTextReal(proc, SQLCompatibilityMySQL, "x")
	require.EqualError(t, err, "Truncated incorrect DOUBLE value: 'x'")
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
