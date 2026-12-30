// Copyright 2024 Matrix Origin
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

package bytejson

import (
	"bytes"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/stretchr/testify/require"
)

func Test_Modify(t *testing.T) {
	path, _ := ParseJsonPath("$.a")
	type args struct {
		pathList    []*Path
		valList     []ByteJson
		modifyType  JsonModifyType
		expectedErr bool
	}
	tests := []args{
		// path is empty
		{
			pathList:    []*Path{},
			valList:     []ByteJson{},
			modifyType:  JsonModifyReplace,
			expectedErr: false,
		},
		// path length is not equal to val length
		{
			pathList:    []*Path{},
			valList:     []ByteJson{Null},
			modifyType:  JsonModifyReplace,
			expectedErr: true,
		},
		// modifyType is not valid
		{

			pathList:    []*Path{&path},
			valList:     []ByteJson{Null},
			modifyType:  JsonModifyType(100),
			expectedErr: true,
		},
	}

	for _, test := range tests {
		bj := Null
		_, err := bj.Modify(test.pathList, test.valList, test.modifyType)
		if test.expectedErr {
			require.Error(t, err)
		} else {
			require.NoError(t, err)
		}
	}
}

func TestModifyArrayIndex(t *testing.T) {
	value := mustParseByteJson(t, "7")
	for _, tt := range []struct {
		name, input, path   string
		wantSet, wantInsert string
	}{
		{"null root", "null", "$[1]", "[null, 7]", "[null, 7]"},
		{"wrapped parent", "null", "$[0][1]", "[null, 7]", "[null, 7]"},
		{"null member", `{"a":null}`, "$.a[1]", `{"a": [null, 7]}`, `{"a": [null, 7]}`},
		{"null element", "[null,null]", "$[1][last-1]", "[null, [7, null]]", "[null, [7, null]]"},
		{"missing member", "{}", "$.a[1]", "{}", "{}"},
		{"missing element", "[]", "$[1][1]", "[]", "[]"},
		{"member on null", "null", "$.a", "null", "null"},
		{"existing null", "null", "$[0]", "7", "null"},
		{"before first", "[1,2]", "$[last-2]", "[7, 1, 2]", "[7, 1, 2]"},
		{"before scalar", "4", "$[last-2]", "[7, 4]", "[7, 4]"},
		{"before object", "{}", "$[last-1]", "[7, {}]", "[7, {}]"},
		{"empty array", "[]", "$[last]", "[7]", "[7]"},
		{"first", "[1,2]", "$[last-1]", "[7, 2]", "[1, 2]"},
		{"past end", "[1,2]", "$[2]", "[1, 2, 7]", "[1, 2, 7]"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			doc := mustParseByteJson(t, tt.input)
			path, err := ParseJsonPath(tt.path)
			require.NoError(t, err)
			for op, want := range map[JsonModifyType]string{JsonModifySet: tt.wantSet, JsonModifyInsert: tt.wantInsert} {
				got, err := doc.Modify([]*Path{&path}, []ByteJson{value}, op)
				require.NoError(t, err)
				require.Equal(t, want, mustMarshalByteJson(t, got), "modify type %v", op)
			}
		})
	}
}

func TestModifyArrayIndexLegacyBinding(t *testing.T) {
	values := []ByteJson{mustParseByteJson(t, "7")}
	for _, tt := range []struct{ input, path, pre30806, laterSet, laterInsert string }{
		{"null", "$[1]", "null", "null", "null"},
		{"4", "$[0]", "[4, 7]", "7", "4"},
		{"4", "$[0][1]", "4", "4", "4"},
		{"[1,2]", "$[last-2]", "[1, 2, 7]", "[1, 2, 7]", "[1, 2, 7]"},
	} {
		doc := mustParseByteJson(t, tt.input)
		path, err := ParseJsonPath(tt.path)
		require.NoError(t, err)
		for op, want := range map[JsonModifyType]string{JsonModifySet: tt.laterSet, JsonModifyInsert: tt.laterInsert} {
			got, err := doc.ModifyForLegacyBinding([]*Path{&path}, values, op)
			require.NoError(t, err)
			require.Equal(t, tt.pre30806, mustMarshalByteJson(t, got))
			got, err = doc.ModifyForLegacyInsertion([]*Path{&path}, values, op)
			require.NoError(t, err)
			require.Equal(t, want, mustMarshalByteJson(t, got))
		}
	}
}

func TestRemove(t *testing.T) {
	tests := []struct {
		name  string
		input string
		paths []string
		want  string
	}{
		{
			name:  "object key",
			input: `{"a":1,"b":2}`,
			paths: []string{"$.a"},
			want:  `{"b": 2}`,
		},
		{
			name:  "array element compacts",
			input: `["a",["b","c"],"d"]`,
			paths: []string{"$[1]"},
			want:  `["a", "d"]`,
		},
		{
			name:  "nested object key",
			input: `{"a":{"b":1,"c":2},"d":3}`,
			paths: []string{"$.a.b"},
			want:  `{"a": {"c": 2}, "d": 3}`,
		},
		{
			name:  "quoted star is object key",
			input: `{"*":1,"a":2}`,
			paths: []string{`$."*"`},
			want:  `{"a": 2}`,
		},
		{
			name:  "missing path is noop",
			input: `{"a":1}`,
			paths: []string{"$.b", "$.a.b", "$[1]"},
			want:  `{"a": 1}`,
		},
		{
			name:  "paths are applied left to right",
			input: `["a","b","c","d"]`,
			paths: []string{"$[1]", "$[1]"},
			want:  `["a", "d"]`,
		},
		{
			name:  "scalar array index zero autowrap removes target",
			input: `{"a":1,"b":2}`,
			paths: []string{"$.a[0]"},
			want:  `{"b": 2}`,
		},
		{
			name:  "root object array index zero autowrap removes member",
			input: `{"a":1,"b":2}`,
			paths: []string{"$[0].a"},
			want:  `{"b": 2}`,
		},
		{
			name:  "root scalar array index zero autowrap is noop",
			input: `1`,
			paths: []string{"$[0]"},
			want:  `1`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bj := mustParseByteJson(t, tt.input)
			paths := make([]*Path, 0, len(tt.paths))
			for _, pathStr := range tt.paths {
				path, err := ParseJsonPath(pathStr)
				require.NoError(t, err)
				paths = append(paths, &path)
			}

			got, err := bj.Remove(paths)
			require.NoError(t, err)
			require.Equal(t, tt.want, mustMarshalByteJson(t, got))
		})
	}
}

func TestRemoveRejectsNonSimplePath(t *testing.T) {
	bj := mustParseByteJson(t, `{"a":1}`)
	path, err := ParseJsonPath("$.*")
	require.NoError(t, err)

	_, err = bj.Remove([]*Path{&path})
	require.Error(t, err)
}

func TestArrayAppend(t *testing.T) {
	tests := []struct {
		name   string
		input  string
		paths  []string
		values []string
		want   string
	}{
		{
			name:   "append to nested array",
			input:  `{"arr":[1,2]}`,
			paths:  []string{"$.arr"},
			values: []string{"3"},
			want:   `{"arr": [1, 2, 3]}`,
		},
		{
			name:   "autowrap scalar",
			input:  `{"value":1}`,
			paths:  []string{"$.value"},
			values: []string{"2"},
			want:   `{"value": [1, 2]}`,
		},
		{
			name:   "autowrap object at root",
			input:  `{"a":1}`,
			paths:  []string{"$"},
			values: []string{`"z"`},
			want:   `[{"a": 1}, "z"]`,
		},
		{
			name:   "scalar index zero uses path autowrap",
			input:  `1`,
			paths:  []string{"$[0]"},
			values: []string{"2"},
			want:   `[1, 2]`,
		},
		{
			name:   "json null is a scalar value",
			input:  `null`,
			paths:  []string{"$"},
			values: []string{"1"},
			want:   `[null, 1]`,
		},
		{
			name:   "missing path is noop",
			input:  `{"a":[1]}`,
			paths:  []string{"$.missing"},
			values: []string{"2"},
			want:   `{"a": [1]}`,
		},
		{
			name:   "paths are applied left to right",
			input:  `{"a":[]}`,
			paths:  []string{"$.a", "$.a"},
			values: []string{"1", "2"},
			want:   `{"a": [1, 2]}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bj := mustParseByteJson(t, tt.input)
			paths := make([]*Path, 0, len(tt.paths))
			values := make([]ByteJson, 0, len(tt.values))
			for _, pathStr := range tt.paths {
				path, err := ParseJsonPath(pathStr)
				require.NoError(t, err)
				paths = append(paths, &path)
			}
			for _, value := range tt.values {
				values = append(values, mustParseByteJson(t, value))
			}

			got, err := bj.Modify(paths, values, JsonModifyArrayAppend)
			require.NoError(t, err)
			require.Equal(t, tt.want, mustMarshalByteJson(t, got))
		})
	}
}

func TestArrayAppendRejectsInvalidInputs(t *testing.T) {
	bj := mustParseByteJson(t, `{"a":[1]}`)
	path, err := ParseJsonPath("$.*")
	require.NoError(t, err)

	_, err = bj.Modify([]*Path{&path}, []ByteJson{mustParseByteJson(t, "2")}, JsonModifyArrayAppend)
	require.Error(t, err)

	path, err = ParseJsonPath("$.a")
	require.NoError(t, err)
	_, err = bj.Modify([]*Path{&path}, nil, JsonModifyArrayAppend)
	require.Error(t, err)
}

func TestArrayInsert(t *testing.T) {
	tests := []struct {
		name   string
		input  string
		paths  []string
		values []string
		want   string
	}{
		{
			name:   "insert before middle element",
			input:  `[1,2,3]`,
			paths:  []string{"$[1]"},
			values: []string{"9"},
			want:   `[1, 9, 2, 3]`,
		},
		{
			name:   "forward out of range appends",
			input:  `[1,2]`,
			paths:  []string{"$[99]"},
			values: []string{"9"},
			want:   `[1, 2, 9]`,
		},
		{
			name:   "last inserts before last",
			input:  `[1,2,3]`,
			paths:  []string{"$[last]"},
			values: []string{"9"},
			want:   `[1, 2, 9, 3]`,
		},
		{
			name:   "reverse underflow clamps to head",
			input:  `[1,2]`,
			paths:  []string{"$[last-5]"},
			values: []string{"9"},
			want:   `[9, 1, 2]`,
		},
		{
			name:   "empty array inserts at head",
			input:  `[]`,
			paths:  []string{"$[last]"},
			values: []string{"9"},
			want:   `[9]`,
		},
		{
			name:   "nested array",
			input:  `{"a":[1,2]}`,
			paths:  []string{"$.a[1]"},
			values: []string{"9"},
			want:   `{"a": [1, 9, 2]}`,
		},
		{
			name:   "pairs see prior insertion",
			input:  `{"a":[1,2]}`,
			paths:  []string{"$.a[1]", "$.a[2]"},
			values: []string{"9", "8"},
			want:   `{"a": [1, 9, 8, 2]}`,
		},
		{
			name:   "missing parent is noop",
			input:  `{"a":[1]}`,
			paths:  []string{"$.missing[0]"},
			values: []string{"9"},
			want:   `{"a": [1]}`,
		},
		{
			name:   "non array parent is noop",
			input:  `{"a":1}`,
			paths:  []string{"$.a[0]"},
			values: []string{"9"},
			want:   `{"a": 1}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bj := mustParseByteJson(t, tt.input)
			paths := make([]*Path, 0, len(tt.paths))
			values := make([]ByteJson, 0, len(tt.values))
			for _, pathStr := range tt.paths {
				path, err := ParseJsonPath(pathStr)
				require.NoError(t, err)
				paths = append(paths, &path)
			}
			for _, value := range tt.values {
				values = append(values, mustParseByteJson(t, value))
			}

			got, err := bj.Modify(paths, values, JsonModifyArrayInsert)
			require.NoError(t, err)
			require.Equal(t, tt.want, mustMarshalByteJson(t, got))
		})
	}
}

func TestArrayInsertStrictParent(t *testing.T) {
	for _, tc := range []struct {
		name, doc, path, want string
	}{
		{"object zero", `{"a":[1,2]}`, "$[0].a[1]", `{"a": [1, 2]}`},
		{"object last", `{"a":[1,2]}`, "$[last].a[1]", `{"a": [1, 2]}`},
		{"object one", `{"a":[1,2]}`, "$[1].a[1]", `{"a": [1, 2]}`},
		{"nested object zero", `{"o":{"a":[1,2]}}`, "$.o[0].a[1]", `{"o": {"a": [1, 2]}}`},
		{"nested object last", `{"o":{"a":[1,2]}}`, "$.o[last].a[1]", `{"o": {"a": [1, 2]}}`},
		{"real array zero", `[{"a":[1,2]}]`, "$[0].a[1]", `[{"a": [1, 9, 2]}]`},
		{"real array last", `[{"a":[1,2]}]`, "$[last].a[1]", `[{"a": [1, 9, 2]}]`},
		{"real array out of range", `[{"a":[1,2]}]`, "$[1].a[1]", `[{"a": [1, 2]}]`},
		{"direct member", `{"a":[1,2]}`, "$.a[1]", `{"a": [1, 9, 2]}`},
		{"scalar zero", `1`, "$[0][1]", `1`},
		{"null last", `null`, "$[last][1]", `null`},
		{"empty array", `[]`, "$[0].a[1]", `[]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bj := mustParseByteJson(t, tc.doc)
			path, err := ParseJsonPath(tc.path)
			require.NoError(t, err)
			got, err := bj.Modify([]*Path{&path}, []ByteJson{mustParseByteJson(t, "9")}, JsonModifyArrayInsert)
			require.NoError(t, err)
			require.Equal(t, tc.want, mustMarshalByteJson(t, got))
		})
	}
}

func TestArrayInsertRejectsInvalidPaths(t *testing.T) {
	bj := mustParseByteJson(t, `{"a":[1]}`)
	value := mustParseByteJson(t, `2`)
	for _, pathStr := range []string{"$", "$.a", "$.a.*", "$.a[0 to 1]"} {
		path, err := ParseJsonPath(pathStr)
		require.NoError(t, err)
		_, err = bj.Modify([]*Path{&path}, []ByteJson{value}, JsonModifyArrayInsert)
		require.Error(t, err, pathStr)
	}
}

func TestArrayInsertRejectsTooDeepResult(t *testing.T) {
	input := nestedJSONArrayForLimit(JSONDocumentMaxNestingDepth, "1")
	bj := mustParseByteJson(t, input)
	pathString := "$" + strings.Repeat("[0]", JSONDocumentMaxNestingDepth)
	path, err := ParseJsonPath(pathString)
	require.NoError(t, err)

	_, err = bj.Modify(
		[]*Path{&path},
		[]ByteJson{mustParseByteJson(t, "[1]")},
		JsonModifyArrayInsert,
	)
	require.ErrorContains(t, err, "json document nesting depth exceeds 100")
}

func TestArrayAppendSizeMatchesEncoding(t *testing.T) {
	tests := []struct {
		input string
		path  string
		value string
	}{
		{input: `[1,2]`, path: "$", value: `3`},
		{input: `1`, path: "$", value: `"x"`},
		{input: `{"a":1}`, path: "$.a", value: `2`},
		{input: `{"a":"x"}`, path: "$.a", value: `{"b":1}`},
	}

	for _, tt := range tests {
		bj := mustParseByteJson(t, tt.input)
		path, err := ParseJsonPath(tt.path)
		require.NoError(t, err)
		selected, exists := bj.querySimpleExist(&path, true)
		require.True(t, exists)
		value := mustParseByteJson(t, tt.value)
		arraySize := arrayAppendSize(selected, value)
		documentSize := arrayAppendDocumentSize(bj, selected, arraySize)

		got, err := bj.Modify([]*Path{&path}, []ByteJson{value}, JsonModifyArrayAppend)
		require.NoError(t, err)
		require.Equal(t, arraySize, uint64(len(got.QuerySimple([]*Path{&path}).Data)))
		require.Equal(t, documentSize, uint64(len(got.Data)))
	}
}

func TestArrayAppendRejectsTooDeepResult(t *testing.T) {
	input := nestedJSONArrayForLimit(JSONDocumentMaxNestingDepth, "1")
	bj := mustParseByteJson(t, input)
	pathString := "$" + strings.Repeat("[0]", JSONDocumentMaxNestingDepth)
	path, err := ParseJsonPath(pathString)
	require.NoError(t, err)

	_, err = bj.Modify(
		[]*Path{&path},
		[]ByteJson{mustParseByteJson(t, "2")},
		JsonModifyArrayAppend,
	)
	require.ErrorContains(t, err, "json document nesting depth exceeds 100")
}

func TestAppendBinaryJSON(t *testing.T) {
	tests := []struct {
		name     string
		input    any
		wantType TpCode
		wantErr  bool
	}{
		{
			name:     "nil value",
			input:    nil,
			wantType: TpCodeLiteral,
			wantErr:  false,
		},
		{
			name:     "bool true",
			input:    true,
			wantType: TpCodeLiteral,
			wantErr:  false,
		},
		{
			name:     "bool false",
			input:    false,
			wantType: TpCodeLiteral,
			wantErr:  false,
		},
		{
			name:     "int64",
			input:    int64(123),
			wantType: TpCodeInt64,
			wantErr:  false,
		},
		{
			name:     "uint64",
			input:    uint64(123),
			wantType: TpCodeUint64,
			wantErr:  false,
		},
		{
			name:     "float64",
			input:    float64(123.45),
			wantType: TpCodeFloat64,
			wantErr:  false,
		},
		{
			name:     "string",
			input:    "test",
			wantType: TpCodeString,
			wantErr:  false,
		},
		{
			name:     "array",
			input:    []any{int64(1), int64(2), true},
			wantType: TpCodeArray,
			wantErr:  false,
		},
		{
			name:     "object",
			input:    map[string]any{"key": "value"},
			wantType: TpCodeObject,
			wantErr:  false,
		},
		{
			name:     "invalid type",
			input:    struct{}{},
			wantType: 0,
			wantErr:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotType, gotBuf, err := appendBinaryJSON(nil, tt.input)

			if tt.wantErr {
				require.Error(t, err)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tt.wantType, gotType)

			require.NotEmpty(t, gotBuf)

			switch tt.input.(type) {
			case nil:
				require.Equal(t, []byte{LiteralNull}, gotBuf)
			case bool:
				if tt.input.(bool) {
					require.Equal(t, []byte{LiteralTrue}, gotBuf)
				} else {
					require.Equal(t, []byte{LiteralFalse}, gotBuf)
				}
			}
		})
	}
}

func mustParseByteJson(t *testing.T, input string) ByteJson {
	t.Helper()
	var v any
	decoder := json.NewDecoder(bytes.NewBufferString(input))
	decoder.UseNumber()
	require.NoError(t, decoder.Decode(&v))
	bj, err := CreateByteJSON(v)
	require.NoError(t, err)
	return bj
}

func mustMarshalByteJson(t *testing.T, bj ByteJson) string {
	t.Helper()
	out, err := bj.MarshalJSON()
	require.NoError(t, err)
	return string(out)
}

func TestAppendBinaryNumber(t *testing.T) {
	tests := []struct {
		name     string
		input    json.Number
		wantType TpCode
		wantErr  bool
	}{
		{
			name:     "int64",
			input:    json.Number("123"),
			wantType: TpCodeInt64,
			wantErr:  false,
		},
		{
			name:     "uint64",
			input:    json.Number("18446744073709551615"),
			wantType: TpCodeUint64,
			wantErr:  false,
		},
		{
			name:     "float64",
			input:    json.Number("123.45"),
			wantType: TpCodeFloat64,
			wantErr:  false,
		},
		{
			name:     "invalid number",
			input:    json.Number("invalid"),
			wantType: 0,
			wantErr:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotType, gotBuf, err := appendBinaryNumber(nil, tt.input)
			exportedType, exportedBuf, exportedErr := AppendBinaryNumber(nil, tt.input)

			if tt.wantErr {
				require.Error(t, err)
				require.Error(t, exportedErr)
				return
			}

			require.NoError(t, err)
			require.NoError(t, exportedErr)
			require.Equal(t, tt.wantType, gotType)
			require.NotEmpty(t, gotBuf)
			require.Equal(t, gotType, exportedType)
			require.Equal(t, gotBuf, exportedBuf)
		})
	}
}

func TestAppendBinaryString(t *testing.T) {
	tests := []struct {
		name  string
		input string
	}{
		{
			name:  "empty string",
			input: "",
		},
		{
			name:  "simple string",
			input: "test",
		},
		{
			name:  "unicode string",
			input: "测试",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := appendBinaryString(nil, tt.input)
			require.NotEmpty(t, got)

			strLen, lenLen := calStrLen(got)
			require.Equal(t, len(tt.input), strLen)
			require.True(t, lenLen > 0)

			require.Equal(t, tt.input, string(got[lenLen:]))
		})
	}
}

func Test_appendBinaryValElem(t *testing.T) {
	tests := []struct {
		name     string
		input    any
		wantType TpCode
		wantErr  bool
	}{
		{
			name:     "invalid type",
			input:    struct{}{},
			wantType: 0,
			wantErr:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotBuf, err := appendBinaryValElem(make([]byte, 0), 0, 0, tt.input)

			if tt.wantErr {
				require.Error(t, err)
				return
			}

			require.NoError(t, err)
			require.NotEmpty(t, gotBuf)
		})
	}
}
