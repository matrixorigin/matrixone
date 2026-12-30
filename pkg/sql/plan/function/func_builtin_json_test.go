// Copyright 2025 Matrix Origin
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
	"context"
	"encoding/binary"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestJsonLengthCheckFn(t *testing.T) {
	// Valid: 1 arg (json)
	ret := jsonLengthCheckFn(nil, []types.Type{types.T_json.ToType()})
	require.Equal(t, succeedMatched, ret.status)

	// Valid: 1 arg (varchar)
	ret = jsonLengthCheckFn(nil, []types.Type{types.T_varchar.ToType()})
	require.Equal(t, succeedMatched, ret.status)

	// Valid: 2 args (json + varchar path)
	ret = jsonLengthCheckFn(nil, []types.Type{types.T_json.ToType(), types.T_varchar.ToType()})
	require.Equal(t, succeedMatched, ret.status)

	// Valid: 2 args with cast (int -> varchar cast for first arg)
	ret = jsonLengthCheckFn(nil, []types.Type{types.T_int64.ToType(), types.T_varchar.ToType()})
	require.Equal(t, succeedWithCast, ret.status)

	// Invalid: 0 args
	ret = jsonLengthCheckFn(nil, []types.Type{})
	require.Equal(t, failedFunctionParametersWrong, ret.status)

	// Invalid: first arg cannot cast to varchar
	ret = jsonLengthCheckFn(nil, []types.Type{types.T_geometry.ToType()})
	require.Equal(t, failedFunctionParametersWrong, ret.status)

	// Valid: 2 args with second arg castable to varchar (succeedWithCast on path)
	ret = jsonLengthCheckFn(nil, []types.Type{types.T_json.ToType(), types.T_int64.ToType()})
	require.Equal(t, succeedWithCast, ret.status)

	// Invalid: second arg cannot cast to varchar
	ret = jsonLengthCheckFn(nil, []types.Type{types.T_json.ToType(), types.T_geometry.ToType()})
	require.Equal(t, failedFunctionParametersWrong, ret.status)

	// Invalid: 3 args
	ret = jsonLengthCheckFn(nil, []types.Type{types.T_json.ToType(), types.T_varchar.ToType(), types.T_int64.ToType()})
	require.Equal(t, failedFunctionParametersWrong, ret.status)
}

func TestJsonLengthOperator(t *testing.T) {
	text := func(value string) FunctionTestInput {
		return NewFunctionTestInput(types.T_varchar.ToType(), []string{value}, nil)
	}
	length := func(n int64) FunctionTestResult {
		return NewFunctionTestResult(types.T_int64.ToType(), false, []int64{n}, nil)
	}
	null := NewFunctionTestResult(types.T_int64.ToType(), false, []int64{0}, []bool{true})
	sqlNull := NewFunctionTestInput(types.T_varchar.ToType(), []string{""}, []bool{true})
	runFunctionCases(t, jsonLength, []tcTemp{
		{info: "object", inputs: []FunctionTestInput{text(`{"a":1,"b":2}`)}, expect: length(2)},
		{info: "empty object", inputs: []FunctionTestInput{text(`{}`)}, expect: length(0)},
		{info: "array", inputs: []FunctionTestInput{text(`[1,2,3]`)}, expect: length(3)},
		{info: "empty array", inputs: []FunctionTestInput{text(`[]`)}, expect: length(0)},
		{info: "string", inputs: []FunctionTestInput{text(`"hello"`)}, expect: length(1)},
		{info: "number", inputs: []FunctionTestInput{text("42")}, expect: length(1)},
		{info: "true", inputs: []FunctionTestInput{text("true")}, expect: length(1)},
		{info: "false", inputs: []FunctionTestInput{text("false")}, expect: length(1)},
		{info: "JSON null", inputs: []FunctionTestInput{text("null")}, expect: null},
		{info: "SQL NULL", inputs: []FunctionTestInput{sqlNull}, expect: null},
		{info: "path", inputs: []FunctionTestInput{text(`{"a":{"b":[1,2,3]}}`), text("$.a.b")}, expect: length(3)},
		{info: "missing path", inputs: []FunctionTestInput{text(`{"a":1}`), text("$.x")}, expect: null},
		{info: "invalid document", inputs: []FunctionTestInput{text("not-json")}, expect: NewFunctionTestResult(types.T_int64.ToType(), true, nil, nil)},
		{info: "wildcard", inputs: []FunctionTestInput{text(`{"a":{"x":1,"y":2}}`), text("$.a.*")}, expect: length(2)},
	})
}

// ============================================================================
// newTypedByteJson
// ============================================================================

func TestNewTypedByteJson(t *testing.T) {
	tests := []struct {
		name string
		tp   bytejson.TpCode
		s    string
	}{
		{"date", bytejson.TpCodeDate, "2024-01-15"},
		{"time", bytejson.TpCodeTime, "14:30:00"},
		{"datetime", bytejson.TpCodeDatetime, "2024-01-15 14:30:00"},
		{"decimal", bytejson.TpCodeDecimal, "123.456"},
		{"blob", bytejson.TpCodeBlob, "hello"},
		{"empty_string", bytejson.TpCodeString, ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bj := newTypedByteJson(tt.tp, tt.s)
			require.Equal(t, tt.tp, bj.Type)

			// Verify uvarint-prefixed length encoding
			l, n := binary.Uvarint(bj.Data)
			require.Equal(t, int(l), len(tt.s), "uvarint length mismatch")
			require.Equal(t, tt.s, string(bj.Data[n:]), "data mismatch")
		})
	}
}

func TestJsonContainsNumericEqualDecimalAndFloat(t *testing.T) {
	scientificFloat, err := bytejson.CreateByteJSON(1e20)
	require.NoError(t, err)
	fractionalFloat, err := bytejson.CreateByteJSON(0.1)
	require.NoError(t, err)

	tests := []struct {
		name      string
		target    bytejson.ByteJson
		candidate bytejson.ByteJson
		expect    bool
	}{
		{
			name:      "decimal equals scientific float",
			target:    newTypedByteJson(bytejson.TpCodeDecimal, "100000000000000000000"),
			candidate: scientificFloat,
			expect:    true,
		},
		{
			name:      "scientific float equals decimal",
			target:    scientificFloat,
			candidate: newTypedByteJson(bytejson.TpCodeDecimal, "100000000000000000000"),
			expect:    true,
		},
		{
			name:      "decimal differs from nearby scientific float",
			target:    newTypedByteJson(bytejson.TpCodeDecimal, "100000000000000000001"),
			candidate: scientificFloat,
			expect:    false,
		},
		{
			name:      "decimal equals fractional float",
			target:    newTypedByteJson(bytejson.TpCodeDecimal, "0.1"),
			candidate: fractionalFloat,
			expect:    true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.expect, jsonContainsNumericEqual(tt.target, tt.candidate))
		})
	}
}

func TestJsonContainsBinaryUsesRawPayloadAndSubtype(t *testing.T) {
	legacyBlob := newTypedByteJson(bytejson.TpCodeBlob, "AA==")
	rawBlob := newTypedByteJson(bytejson.TpCodeOpaque, string([]byte{0x00}))
	bit := newTypedByteJson(bytejson.TpCodeBit, string([]byte{0x00}))

	require.True(t, jsonContainsScalar(legacyBlob, rawBlob))
	require.True(t, jsonContainsScalar(rawBlob, legacyBlob))
	require.False(t, jsonContainsScalar(bit, rawBlob))
}

// ============================================================================
// computeString / computeStringSimple (use raw JSON text, not internal encoding)
// ============================================================================

func makePath(t *testing.T, s string) *bytejson.Path {
	p, err := types.ParseStringToPath(s)
	require.NoError(t, err)
	return &p
}

func TestComputeString_ValidJson(t *testing.T) {
	raw := []byte(`{"a": 1, "b": "hello"}`)
	paths := []*bytejson.Path{makePath(t, "$.a")}

	bj, err := computeString(raw, paths)
	require.NoError(t, err)
	require.NotEqual(t, bytejson.Null, bj)
	require.Equal(t, bytejson.TpCodeInt64, bj.Type)
}

func TestComputeString_InvalidJson(t *testing.T) {
	raw := []byte(`not json`)
	paths := []*bytejson.Path{makePath(t, "$.a")}

	bj, err := computeString(raw, paths)
	require.Error(t, err)
	require.Equal(t, bytejson.Null, bj)
}

func TestComputeString_EmptyArray(t *testing.T) {
	raw := []byte(`[]`)
	paths := []*bytejson.Path{makePath(t, "$[0]")}

	bj, err := computeString(raw, paths)
	require.NoError(t, err)
	require.Equal(t, bytejson.Null, bj)
}

func TestComputeString_StringValue(t *testing.T) {
	raw := []byte(`{"a": "hello"}`)
	paths := []*bytejson.Path{makePath(t, "$.a")}

	bj, err := computeString(raw, paths)
	require.NoError(t, err)
	require.NotEqual(t, bytejson.Null, bj)
	require.Equal(t, bytejson.TpCodeString, bj.Type)
}

func TestComputeStringSimple_ValidJson(t *testing.T) {
	raw := []byte(`{"a": 1, "b": "hello"}`)
	paths := []*bytejson.Path{makePath(t, "$.a")}

	bj, err := computeStringSimple(raw, paths)
	require.NoError(t, err)
	require.NotEqual(t, bytejson.Null, bj)
	require.Equal(t, bytejson.TpCodeInt64, bj.Type)
}

func TestComputeStringSimple_InvalidJson(t *testing.T) {
	raw := []byte(`not json`)
	paths := []*bytejson.Path{makePath(t, "$.a")}

	bj, err := computeStringSimple(raw, paths)
	require.Error(t, err)
	require.Equal(t, bytejson.Null, bj)
}

func TestComputeStringSimple_SimplePath(t *testing.T) {
	raw := []byte(`{"a": {"b": 99}}`)
	paths := []*bytejson.Path{makePath(t, "$.a.b")}

	bj, err := computeStringSimple(raw, paths)
	require.NoError(t, err)
	require.NotEqual(t, bytejson.Null, bj)
	require.Equal(t, bytejson.TpCodeInt64, bj.Type)
}

// ============================================================================
// JSON text argument parsing and modification
// ============================================================================

func makeByteJsonInt(v int64) bytejson.ByteJson {
	bj, _ := types.ParseSliceToByteJson([]byte(itoa(v)))
	return bj
}

func itoa(v int64) string {
	if v < 0 {
		return "-" + itoa(-v)
	}
	if v < 10 {
		return string([]byte{byte('0' + v)})
	}
	return itoa(v/10) + itoa(v%10)
}

func TestComputeStringJsonSet_NewKey(t *testing.T) {
	raw := []byte(`{"a": 1}`)
	paths := []*bytejson.Path{makePath(t, "$.b")}
	newVal := []bytejson.ByteJson{makeByteJsonInt(42)}

	doc, err := parseJSONDocumentArgument(t.Context(), raw, false, 1, "json_set")
	require.NoError(t, err)
	bj, err := doc.Modify(paths, newVal, bytejson.JsonModifySet)
	require.NoError(t, err)
	require.NotEqual(t, bytejson.Null, bj)
}

func TestComputeStringJsonSet_OverwriteKey(t *testing.T) {
	raw := []byte(`{"a": 1}`)
	paths := []*bytejson.Path{makePath(t, "$.a")}
	newVal := []bytejson.ByteJson{makeByteJsonInt(99)}

	doc, err := parseJSONDocumentArgument(t.Context(), raw, false, 1, "json_set")
	require.NoError(t, err)
	bj, err := doc.Modify(paths, newVal, bytejson.JsonModifySet)
	require.NoError(t, err)
	require.NotEqual(t, bytejson.Null, bj)
}

func TestComputeStringJsonInsert_NewKey(t *testing.T) {
	raw := []byte(`{"a": 1}`)
	paths := []*bytejson.Path{makePath(t, "$.b")}
	newVal := []bytejson.ByteJson{makeByteJsonInt(42)}

	doc, err := parseJSONDocumentArgument(t.Context(), raw, false, 1, "json_insert")
	require.NoError(t, err)
	bj, err := doc.Modify(paths, newVal, bytejson.JsonModifyInsert)
	require.NoError(t, err)
	require.NotEqual(t, bytejson.Null, bj)
}

func TestComputeStringJsonInsert_ExistingKey(t *testing.T) {
	raw := []byte(`{"a": 1}`)
	paths := []*bytejson.Path{makePath(t, "$.a")}
	newVal := []bytejson.ByteJson{makeByteJsonInt(99)}

	// INSERT should NOT overwrite existing key
	doc, err := parseJSONDocumentArgument(t.Context(), raw, false, 1, "json_insert")
	require.NoError(t, err)
	bj, err := doc.Modify(paths, newVal, bytejson.JsonModifyInsert)
	require.NoError(t, err)
	require.NotEqual(t, bytejson.Null, bj)
}

func TestComputeStringJsonReplace_ExistingKey(t *testing.T) {
	raw := []byte(`{"a": 1}`)
	paths := []*bytejson.Path{makePath(t, "$.a")}
	newVal := []bytejson.ByteJson{makeByteJsonInt(99)}

	doc, err := parseJSONDocumentArgument(t.Context(), raw, false, 1, "json_replace")
	require.NoError(t, err)
	bj, err := doc.Modify(paths, newVal, bytejson.JsonModifyReplace)
	require.NoError(t, err)
	require.NotEqual(t, bytejson.Null, bj)
}

func TestComputeStringJsonReplace_MissingKey(t *testing.T) {
	raw := []byte(`{"a": 1}`)
	paths := []*bytejson.Path{makePath(t, "$.missing")}
	newVal := []bytejson.ByteJson{makeByteJsonInt(99)}

	// REPLACE does nothing for missing key
	doc, err := parseJSONDocumentArgument(t.Context(), raw, false, 1, "json_replace")
	require.NoError(t, err)
	bj, err := doc.Modify(paths, newVal, bytejson.JsonModifyReplace)
	require.NoError(t, err)
	require.NotEqual(t, bytejson.Null, bj)
}

// ============================================================================
// getPaths
// ============================================================================

func TestGetPaths_AllConst(t *testing.T) {
	paths := []*bytejson.Path{
		makePath(t, "$.a"),
		makePath(t, "$.b"),
	}
	op := &opBuiltInJsonExtract{
		allConst: true,
		npath:    2,
		paths:    paths,
	}

	// allConst=true returns full paths slice regardless of index
	result := op.getPaths(0)
	require.Equal(t, paths, result)

	result = op.getPaths(999)
	require.Equal(t, paths, result)
}

func TestGetPaths_NonConst(t *testing.T) {
	p0 := makePath(t, "$.a")
	p1 := makePath(t, "$.b")
	p2 := makePath(t, "$.c")
	p3 := makePath(t, "$.d")

	paths := []*bytejson.Path{p0, p1, p2, p3}
	op := &opBuiltInJsonExtract{
		allConst: false,
		npath:    2,
		paths:    paths,
	}

	// Row 0: paths[0:2]
	result := op.getPaths(0)
	require.Equal(t, []*bytejson.Path{p0, p1}, result)

	// Row 1: paths[2:4]
	result = op.getPaths(1)
	require.Equal(t, []*bytejson.Path{p2, p3}, result)
}

func TestJSONStringScalar(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	// JSON-looking bytes, embedded NUL, quotes and backslashes are data.
	values := []string{"1", "null", "[1]", "", "a\x00b", `"a\b"`,
		strings.Repeat("x", 127), strings.Repeat("y", 128), "short", ""}
	nulls := make([]bool, len(values))
	nulls[len(values)-1] = true
	encoded := make([]string, len(values))
	for i, s := range values {
		doc, err := bytejson.CreateByteJSON(s)
		require.NoError(t, err)
		data, err := doc.Marshal()
		require.NoError(t, err)
		encoded[i] = string(data)
	}
	input := NewFunctionTestInput(types.T_varchar.ToType(), values, nulls)
	want := NewFunctionTestResult(types.T_json.ToType(), false, encoded, nulls)
	tc := NewFunctionTestCase(proc, []FunctionTestInput{input}, want, jsonStringScalar)
	ok, info := tc.RunAndFree()
	require.True(t, ok, info)
}

func TestJSONStringScalarOverloads(t *testing.T) {
	for slot, oid := range []types.T{types.T_varchar, types.T_text, types.T_char} {
		resolved, err := GetFunctionByName(context.Background(), JSONStringScalarName, []types.Type{oid.ToType()})
		require.NoError(t, err)
		require.Equal(t, int32(slot), resolved.overloadId)
		_, cast := resolved.ShouldDoImplicitTypeCast()
		require.False(t, cast, "unexpected cast for %s", oid)
	}
}
