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

package function

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function/internal/jsonschema"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func initJsonValidTestCase() []scalarCase {
	return []scalarCase{
		namedCase("json_valid with varchar input",
			NewFunctionTestResult(types.T_bool.ToType(), false,
				[]bool{true, true, true, false, true, true, true, false}, []bool{false, false, false, false, false, false, false, true}),
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{`{"a":1}`, `[1,2,3]`, `"hello"`, `hello`, `true`, `null`, `42`, ``}, []bool{false, false, false, false, false, false, false, true}),
		),
	}
}

func TestJsonLength(t *testing.T) {
	proc := testutil.NewProcess(t)

	// Test 1 arg: array, object, scalar
	t.Run("root level", func(t *testing.T) {
		tc := namedCase("json_length with varchar input",
			NewFunctionTestResult(types.T_int64.ToType(), false, []int64{3, 2, 1, 0, 0}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{`[1,2,3]`, `{"a":1,"b":2}`, `"hello"`, `{}`, `[]`}, nil),
		)
		checkFunction(t, proc, JsonLength, tc.expect, tc.inputs...)
	})

	// Test 2 args: with path (missing path returns NULL)
	t.Run("with path", func(t *testing.T) {
		tc := scalarCase{
			info: "json_length with path",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{`{"a":[1,2,3]}`, `{"a":[1,2,3]}`, `{"a":1}`, `[1,2,3]`},
					[]bool{false, false, false, false}),
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{`$.a`, `$.b`, `$.b`, `$[0]`},
					[]bool{false, false, false, false}),
			},
			expect: NewFunctionTestResult(types.T_int64.ToType(), false,
				[]int64{3, 0, 0, 1},
				[]bool{false, true, true, false}), // missing path → NULL
		}
		checkFunction(t, proc, JsonLength, tc.expect, tc.inputs...)
	})

	// Test null input
	t.Run("null input", func(t *testing.T) {
		tc := namedCase("json_length with null",
			NewFunctionTestResult(types.T_int64.ToType(), false, []int64{1, 1, 0}, []bool{false, false, true}),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{`[1]`, `[1]`, ``}, []bool{false, false, true}),
		)
		checkFunction(t, proc, JsonLength, tc.expect, tc.inputs...)
	})

	// The SQL evaluator validates a non-NULL document before reading the path.
	checkNamedFunction(t, proc, JsonLength, "invalid document with a NULL path",
		wantFunctionError(types.T_int64.ToType()),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"{"}, nil),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{""}, []bool{true}),
	)
}

func TestJsonKeys(t *testing.T) {
	proc := testutil.NewProcess(t)

	t.Run("object root", func(t *testing.T) {
		tc := namedCase("json_keys with object",
			NewFunctionTestResult(types.T_json.ToType(), false,
				[]string{mustJsonBinaryString(t, `["a","b"]`), mustJsonBinaryString(t, `[]`)}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"a":1,"b":2}`, `{}`}, nil),
		)
		checkFunction(t, proc, JsonKeys, tc.expect, tc.inputs...)
	})

	t.Run("not an object", func(t *testing.T) {
		tc := scalarCase{
			info: "json_keys with array/scalar",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{`[1,2]`, `"hello"`, `42`},
					[]bool{false, false, false}),
			},
			expect: NewFunctionTestResult(types.T_json.ToType(), false,
				[]string{``, ``, ``},
				[]bool{true, true, true}), // all NULL
		}
		checkFunction(t, proc, JsonKeys, tc.expect, tc.inputs...)
	})

	t.Run("nested composition returns json", func(t *testing.T) {
		vec := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{`{"a":1,"b":2}`},
					[]bool{false}),
			},
			types.T_json.ToType(), JsonKeys)
		require.Equal(t, `["a", "b"]`, jsonVectorRowString(t, vec, 0))

		composed := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{`{"a":1,"b":2}`},
					[]bool{false}),
			},
			types.T_json.ToType(), func(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
				keysVec := runJsonFunctionForTest(t, proc,
					[]FunctionTestInput{
						NewFunctionTestInput(types.T_varchar.ToType(),
							[]string{`{"a":1,"b":2}`},
							[]bool{false}),
					},
					types.T_json.ToType(), JsonKeys)
				return newOpBuiltInJsonArray().jsonArray([]*vector.Vector{keysVec}, result, proc, length)
			})
		require.Equal(t, `[["a", "b"]]`, jsonVectorRowString(t, composed, 0))
	})

	t.Run("simple path returns object keys", func(t *testing.T) {
		vec := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{`{"a":{"x":1}}`}, []bool{false}),
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{`$.a`}, []bool{false}),
			},
			types.T_json.ToType(), JsonKeys)
		require.Equal(t, `["x"]`, jsonVectorRowString(t, vec, 0))
	})

	t.Run("literal wildcard key remains simple", func(t *testing.T) {
		vec := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{`{"*":{"x":1}}`}, []bool{false}),
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{"$.\"*\""}, []bool{false}),
			},
			types.T_json.ToType(), JsonKeys)
		require.Equal(t, `["x"]`, jsonVectorRowString(t, vec, 0))
	})

	t.Run("path controls preserve existing semantics", func(t *testing.T) {
		allocatedBefore := proc.Mp().CurrNB()
		fcTC := NewFunctionTestCase(proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{
						`{"a":{"x":1}}`,
						`{"a":{"x":1}}`,
						`{"a":{}}`,
						`{"a":1}`,
						`{"a":[1]}`,
						``,
						`{"a":{"x":1}}`,
						``,
					},
					[]bool{false, false, false, false, false, true, false, true}),
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{`$`, `$.a`, `$.a`, `$.b`, `$.a`, `$.a`, ``, `$.*`},
					[]bool{false, false, false, false, false, false, true, false}),
			},
			NewFunctionTestResult(types.T_json.ToType(), false,
				[]string{
					mustJsonBinaryString(t, `["a"]`),
					mustJsonBinaryString(t, `["x"]`),
					mustJsonBinaryString(t, `[]`),
					``, ``, ``, ``, ``,
				},
				[]bool{false, false, false, true, true, true, true, true}),
			JsonKeys)
		t.Cleanup(func() {
			fcTC.Free()
			require.Equal(t, allocatedBefore, proc.Mp().CurrNB())
		})
		s, info := fcTC.Run()
		require.True(t, s, info)
	})

	t.Run("rejects non-simple paths", func(t *testing.T) {
		paths := []struct {
			name string
			path string
		}{
			{name: "key wildcard", path: `$.*`},
			{name: "array wildcard", path: `$[*]`},
			{name: "double wildcard", path: `$**.x`},
			{name: "array range", path: `$[0 to 1]`},
			{name: "whitespace range", path: "$[0\tto\n1]"},
		}

		for _, path := range paths {
			t.Run(path.name, func(t *testing.T) {
				for _, doc := range []struct {
					name  string
					typ   types.Type
					value string
				}{
					{name: "varchar", typ: types.T_varchar.ToType(), value: `{"a":{"x":1}}`},
					{name: "json", typ: types.T_json.ToType(), value: mustJsonBinaryString(t, `{"a":{"x":1}}`)},
				} {
					t.Run(doc.name, func(t *testing.T) {
						for _, pathInput := range []struct {
							name    string
							newPath func(types.Type, any, []bool) FunctionTestInput
						}{
							{name: "row path", newPath: NewFunctionTestInput},
							{name: "const path", newPath: NewFunctionTestConstInput},
						} {
							t.Run(pathInput.name, func(t *testing.T) {
								allocatedBefore := proc.Mp().CurrNB()
								fcTC := NewFunctionTestCase(proc,
									[]FunctionTestInput{
										NewFunctionTestInput(doc.typ, []string{doc.value}, []bool{false}),
										pathInput.newPath(types.T_varchar.ToType(), []string{path.path}, []bool{false}),
									},
									NewFunctionTestResult(types.T_json.ToType(), false, nil, nil),
									JsonKeys)
								t.Cleanup(func() {
									fcTC.Free()
									require.Equal(t, allocatedBefore, proc.Mp().CurrNB())
								})
								require.NoError(t, fcTC.result.PreExtendAndReset(fcTC.fnLength))
								_, err := fcTC.DebugRun()
								require.Error(t, err)
								var moErr *moerr.Error
								require.ErrorAs(t, err, &moErr)
								require.Equal(t, moerr.ErrInvalidJSONPathWildcard, moErr.ErrorCode())
								require.Equal(t, uint16(moerr.ER_INVALID_JSON_PATH_WILDCARD), moErr.MySQLCode())
								require.Equal(t, "42000", moErr.SqlState())
							})
						}
					})
				}
			})
		}
	})

	t.Run("unmasked row error after valid row", func(t *testing.T) {
		paths := []struct {
			name string
			path string
		}{
			{name: "key wildcard", path: `$.*`},
			{name: "array wildcard", path: `$[*]`},
			{name: "double wildcard", path: `$**.x`},
			{name: "array range", path: `$[0 to 1]`},
			{name: "whitespace range", path: "$[0\tto\n1]"},
		}

		for _, path := range paths {
			t.Run(path.name, func(t *testing.T) {
				for _, doc := range []struct {
					name  string
					typ   types.Type
					value string
				}{
					{name: "varchar", typ: types.T_varchar.ToType(), value: `{"a":{"x":1}}`},
					{name: "json", typ: types.T_json.ToType(), value: mustJsonBinaryString(t, `{"a":{"x":1}}`)},
				} {
					t.Run(doc.name, func(t *testing.T) {
						allocatedBefore := proc.Mp().CurrNB()
						fcTC := NewFunctionTestCase(proc,
							[]FunctionTestInput{
								NewFunctionTestInput(doc.typ, []string{doc.value, doc.value}, []bool{false, false}),
								NewFunctionTestInput(types.T_varchar.ToType(), []string{`$`, path.path}, []bool{false, false}),
							},
							NewFunctionTestResult(types.T_json.ToType(), false, nil, nil),
							JsonKeys)
						t.Cleanup(func() {
							fcTC.Free()
							require.Equal(t, allocatedBefore, proc.Mp().CurrNB())
						})
						require.NoError(t, fcTC.result.PreExtendAndReset(fcTC.fnLength))
						_, err := fcTC.DebugRun()
						require.Error(t, err)
						var moErr *moerr.Error
						require.ErrorAs(t, err, &moErr)
						require.Equal(t, moerr.ErrInvalidJSONPathWildcard, moErr.ErrorCode())
						require.Equal(t, uint16(moerr.ER_INVALID_JSON_PATH_WILDCARD), moErr.MySQLCode())
						require.Equal(t, "42000", moErr.SqlState())
					})
				}
			})
		}
	})

	t.Run("invalid JSON takes precedence over wildcard path", func(t *testing.T) {
		allocatedBefore := proc.Mp().CurrNB()
		fcTC := NewFunctionTestCase(proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{`not json`}, []bool{false}),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{`$.*`}, []bool{false}),
			},
			NewFunctionTestResult(types.T_json.ToType(), false, nil, nil), JsonKeys)
		t.Cleanup(func() {
			fcTC.Free()
			require.Equal(t, allocatedBefore, proc.Mp().CurrNB())
		})
		require.NoError(t, fcTC.result.PreExtendAndReset(fcTC.fnLength))
		_, err := fcTC.DebugRun()
		require.Error(t, err)
		var moErr *moerr.Error
		require.ErrorAs(t, err, &moErr)
		require.Equal(t, moerr.ErrInvalidArg, moErr.ErrorCode())
	})
	t.Run("invalid JSON takes precedence over NULL path", func(t *testing.T) {
		allocatedBefore := proc.Mp().CurrNB()
		fcTC := NewFunctionTestCase(proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{`not json`}, []bool{false}),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{``}, []bool{true}),
			},
			NewFunctionTestResult(types.T_json.ToType(), false, nil, nil), JsonKeys)
		t.Cleanup(func() {
			fcTC.Free()
			require.Equal(t, allocatedBefore, proc.Mp().CurrNB())
		})
		require.NoError(t, fcTC.result.PreExtendAndReset(fcTC.fnLength))
		_, err := fcTC.DebugRun()
		require.Error(t, err)
		var moErr *moerr.Error
		require.ErrorAs(t, err, &moErr)
		require.Equal(t, moerr.ErrInvalidArg, moErr.ErrorCode())
	})
	t.Run("NULL path validates active document", func(t *testing.T) {
		for _, constPath := range []bool{false, true} {
			{
				t.Run(fmt.Sprintf("const=%v", constPath), func(t *testing.T) {
					newPath := NewFunctionTestInput
					if constPath {
						newPath = NewFunctionTestConstInput
					}
					allocatedBefore := proc.Mp().CurrNB()
					fcTC := NewFunctionTestCase(proc, []FunctionTestInput{
						NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"ok":1}`, `not json`}, []bool{false, false}),
						newPath(types.T_varchar.ToType(), []string{``, ``}, []bool{true, true}),
					}, NewFunctionTestResult(types.T_json.ToType(), false, nil, nil), JsonKeys)
					t.Cleanup(func() { fcTC.Free(); require.Equal(t, allocatedBefore, proc.Mp().CurrNB()) })
					require.NoError(t, fcTC.result.PreExtendAndReset(fcTC.fnLength))
					_, err := fcTC.DebugRun()
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidArg))
					require.Contains(t, err.Error(), "invalid JSON document")
				})
			}
		}
	})

	t.Run("simple path does not wrap objects as arrays", func(t *testing.T) {
		checkFunction(t, proc, JsonKeys,
			NewFunctionTestResult(types.T_json.ToType(), false,
				[]string{``, ``, ``, mustJsonBinaryString(t, `["x"]`), mustJsonBinaryString(t, `["x"]`)}, []bool{true, true, true, false, false}),
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{`{"a":1}`, `{"a":1}`, `{"a":{"x":1}}`, `[{"x":1}]`, `{"a":[{"x":1}]}`}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{`$[0]`, `$[last]`, `$.a[0]`, `$[0]`, `$.a[0]`}, nil),
		)
	})

	t.Run("malformed range precedes wildcard validation", func(t *testing.T) {
		for _, path := range []string{`$[1 to 0]`, `$[2 to 1]`, `$[last to last-1]`} {
			t.Run(path, func(t *testing.T) {
				allocatedBefore := proc.Mp().CurrNB()
				fcTC := NewFunctionTestCase(proc,
					[]FunctionTestInput{
						NewFunctionTestInput(types.T_varchar.ToType(), []string{`[{},{}]`}, []bool{false}),
						NewFunctionTestInput(types.T_varchar.ToType(), []string{path}, []bool{false}),
					},
					NewFunctionTestResult(types.T_json.ToType(), false, nil, nil), JsonKeys)
				t.Cleanup(func() {
					fcTC.Free()
					require.Equal(t, allocatedBefore, proc.Mp().CurrNB())
				})
				require.NoError(t, fcTC.result.PreExtendAndReset(fcTC.fnLength))
				_, err := fcTC.DebugRun()
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidArg))
				require.Contains(t, err.Error(), "invalid path expression")
			})
		}
	})

}

func TestJsonPretty(t *testing.T) {
	proc := testutil.NewProcess(t)

	t.Run("scalar", func(t *testing.T) {
		tc := namedCase("json_pretty scalar",
			NewFunctionTestResult(types.T_varchar.ToType(), false, []string{"123", `"hello"`, "true", "null"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"123", `"hello"`, "true", "null"}, nil),
		)
		checkFunction(t, proc, JsonPretty, tc.expect, tc.inputs...)
	})

	t.Run("empty_array", func(t *testing.T) {
		tc := namedCase("json_pretty empty array",
			NewFunctionTestResult(types.T_varchar.ToType(), false, []string{"[]"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"[]"}, nil),
		)
		checkFunction(t, proc, JsonPretty, tc.expect, tc.inputs...)
	})

	t.Run("empty_object", func(t *testing.T) {
		tc := namedCase("json_pretty empty object",
			NewFunctionTestResult(types.T_varchar.ToType(), false, []string{"{}"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"{}"}, nil),
		)
		checkFunction(t, proc, JsonPretty, tc.expect, tc.inputs...)
	})

	t.Run("null_input", func(t *testing.T) {
		tc := scalarCase{
			info: "json_pretty null",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{`{"a":1}`, ""},
					[]bool{false, true}),
			},
			expect: NewFunctionTestResult(types.T_varchar.ToType(), false,
				[]string{"{\n  \"a\": 1\n}", ""},
				[]bool{false, true}), // null → NULL
		}
		checkFunction(t, proc, JsonPretty, tc.expect, tc.inputs...)
	})
}

func TestJsonSchemaValid(t *testing.T) {
	proc := testutil.NewProcess(t)

	t.Run("valid document", func(t *testing.T) {
		tc := namedCase("json_schema_valid valid",
			NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true, true}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{`{"type":"object","properties":{"lat":{"type":"number","minimum":-90,"maximum":90}},"required":["lat"]}`, `{"type":"object","properties":{"lat":{"type":"number","minimum":-90,"maximum":90}},"required":["lat"]}`}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"lat":60}`, `{"lat":60}`}, nil),
		)
		checkFunction(t, proc, JsonSchemaValid, tc.expect, tc.inputs...)
	})

	t.Run("invalid document", func(t *testing.T) {
		tc := scalarCase{
			info: "json_schema_valid invalid",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{`{"type":"object","properties":{"lat":{"type":"number","minimum":-90,"maximum":90}},"required":["lat"]}`, `{"type":"object","properties":{"lat":{"type":"number","minimum":-90,"maximum":90}},"required":["lat"]}`},
					[]bool{false, false}),
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{`{}`, `{"lat":100}`},
					[]bool{false, false}),
			},
			expect: NewFunctionTestResult(types.T_bool.ToType(), false,
				[]bool{false, false}, // missing required lat; lat > max
				[]bool{false, false}),
		}
		checkFunction(t, proc, JsonSchemaValid, tc.expect, tc.inputs...)
	})

	t.Run("null inputs", func(t *testing.T) {
		tc := scalarCase{
			info: "json_schema_valid null",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{`{"type":"object"}`, ``, `{"type":"object"}`},
					[]bool{false, true, false}),
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{`{}`, `{}`, ``},
					[]bool{false, false, true}),
			},
			expect: NewFunctionTestResult(types.T_bool.ToType(), false,
				[]bool{true, false, false},
				[]bool{false, true, true}), // null → null
		}
		checkFunction(t, proc, JsonSchemaValid, tc.expect, tc.inputs...)
	})

	t.Run("constant schema must be object", func(t *testing.T) {
		tc := namedCase("json_schema_valid constant boolean schema",
			wantFunctionError(types.T_bool.ToType()),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{`true`}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{`42`}, nil),
		)
		checkFunction(t, proc, JsonSchemaValid, tc.expect, tc.inputs...)
	})

	t.Run("syntax invalid pattern ignored per MySQL 8.0.45", func(t *testing.T) {
		tc := namedCase("json_schema_valid invalid pattern ignored",
			NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true}, nil),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{`{"type":"string","pattern":"["}`}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{`"abc"`}, nil),
		)
		checkFunction(t, proc, JsonSchemaValid, tc.expect, tc.inputs...)
	})

	t.Run("invalid schema compile error", func(t *testing.T) {
		tc := namedCase("json_schema_valid invalid json schema",
			wantFunctionError(types.T_bool.ToType()),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{`{invalid`}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{`"abc"`}, nil),
		)
		checkFunction(t, proc, JsonSchemaValid, tc.expect, tc.inputs...)
	})

	t.Run("constant invalid schema with null document", func(t *testing.T) {
		tc := namedCase("json_schema_valid invalid const schema null document",
			NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false}, []bool{true}),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{`true`}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{``}, []bool{true}),
		)
		checkFunction(t, proc, JsonSchemaValid, tc.expect, tc.inputs...)
	})

	t.Run("constant invalid schema report with null document", func(t *testing.T) {
		tc := namedCase("json_schema_validation_report invalid const schema null document",
			NewFunctionTestResult(types.T_json.ToType(), false, []string{``}, []bool{true}),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{`true`}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{``}, []bool{true}),
		)
		checkFunction(t, proc, JsonSchemaValidationReport, tc.expect, tc.inputs...)
	})
}

func TestJsonSchemaMySQLDraft4Dialect(t *testing.T) {
	proc := testutil.NewProcess(t)

	schemas := []string{
		`{"const":1}`,
		`{"if":{"type":"integer"},"then":{"minimum":5},"else":{"pattern":"^x$"}}`,
		`{"format":"email"}`,
		`{"minimum":5,"exclusiveMinimum":true}`,
		`{"minimum":5,"exclusiveMinimum":true}`,
		`{"exclusiveMinimum":5}`,
		`{"exclusiveMinimum":5}`,
		`{"maximum":5,"exclusiveMaximum":true}`,
		`{"exclusiveMaximum":5}`,
		`{"$schema":"http://json-schema.org/draft-07/schema#","const":1}`,
		`{"type":"integer","minimum":5}`,
		`{"type":"integer","minimum":5}`,
		`{"type":"object","properties":{"format":{"type":"string"}}}`,
		`{"enum":[{"format":"email","exclusiveMinimum":5}]}`,
	}
	documents := []string{
		`2`,
		`2`,
		`"not-an-email"`,
		`5`,
		`6`,
		`5`,
		`6`,
		`5`,
		`5`,
		`2`,
		`2`,
		`5`,
		`{"format":1}`,
		`{"format":"email","exclusiveMinimum":5}`,
	}
	want := []bool{
		true,
		true,
		true,
		false,
		true,
		true,
		true,
		false,
		true,
		true,
		false,
		true,
		false,
		true,
	}

	t.Run("row schemas", func(t *testing.T) {
		tc := namedCase("json_schema_valid MySQL Draft 4 row schemas",
			NewFunctionTestResult(types.T_bool.ToType(), false, want, make([]bool, len(want))),
			NewFunctionTestInput(types.T_varchar.ToType(), schemas, make([]bool, len(schemas))),
			NewFunctionTestInput(types.T_varchar.ToType(), documents, make([]bool, len(documents))),
		)
		checkFunction(t, proc, JsonSchemaValid, tc.expect, tc.inputs...)
	})

	t.Run("constant schema", func(t *testing.T) {
		tc := scalarCase{
			info: "json_schema_valid MySQL Draft 4 constant schema",
			inputs: []FunctionTestInput{
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{`{"$schema":"http://json-schema.org/draft-07/schema#","const":1,"format":"email"}`}, []bool{false}),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{`2`, `"not-an-email"`}, []bool{false, false}),
			},
			expect: NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true, true}, []bool{false, false}),
		}
		checkFunction(t, proc, JsonSchemaValid, tc.expect, tc.inputs...)
	})

	t.Run("validation report", func(t *testing.T) {
		validReport := mustJsonBinaryString(t, `{"valid":true}`)
		tc := namedCase("json_schema_validation_report MySQL Draft 4",
			NewFunctionTestResult(types.T_json.ToType(), false,
				[]string{validReport, validReport, validReport, validReport}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{schemas[0], schemas[1], schemas[2], schemas[5]}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{documents[0], documents[1], documents[2], documents[5]}, nil),
		)
		checkFunction(t, proc, JsonSchemaValidationReport, tc.expect, tc.inputs...)
	})

	t.Run("json inputs", func(t *testing.T) {
		tc := namedCase("json_schema_valid MySQL Draft 4 JSON inputs",
			NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true, true}, nil),
			NewFunctionTestInput(types.T_json.ToType(),
				[]string{mustJsonBinaryString(t, `{"format":"email"}`), mustJsonBinaryString(t, `{"minimum":5,"exclusiveMinimum":"5"}`)}, nil),
			NewFunctionTestInput(types.T_json.ToType(),
				[]string{mustJsonBinaryString(t, `"not-an-email"`), mustJsonBinaryString(t, `5`)}, nil),
		)
		checkFunction(t, proc, JsonSchemaValid, tc.expect, tc.inputs...)
	})
}

func mustValidateCompiledByteJson(t *testing.T, compiled *jsonschema.CompiledSchema, doc string) jsonschema.ValidationResult {
	t.Helper()
	bj, err := types.ParseStringToByteJson(doc)
	require.NoError(t, err)
	dv, err := makeByteJsonValue(bj)
	require.NoError(t, err)
	evalCtx := newJsonSchemaRegexEvalCtx()
	defer evalCtx.Close()
	res, err := compiled.Validate(context.Background(), dv, true, evalCtx)
	require.NoError(t, err)
	return res
}

func TestNormalizeMySQLDraft4SchemaPositions(t *testing.T) {
	// Verify every Draft 4 keyword position directly through native compilation
	// and validation: ignored Draft-07 keywords / non-string $ref / non-boolean
	// exclusive bounds do not break valid schemas, while property names matching
	// keywords ("format", "id", "$id") and literal enum values stay intact.
	schemaText := `{
		"format":"email",
		"$ref":1,
		"exclusiveMinimum":5,
		"properties":{
			"id":{"type":"integer"},
			"format":{"type":"string"},
			"ref":{"$ref":false,"type":"integer"},
			"defref":{"$ref":"#/definitions/id"},
			"defsref":{"$ref":"#/$defs/$id"}
		},
		"additionalProperties":{"minimum":5,"exclusiveMinimum":"5"},
		"not":{"type":"null","exclusiveMaximum":true},
		"dependencies":{"a":{"type":"object","properties":{"v":{"maximum":5,"exclusiveMaximum":false}}}},
		"definitions":{"id":{"type":"integer"},"$id":{"type":"string"}},
		"$defs":{"id":{"type":"integer"},"$id":{"type":"string"}},
		"default":{"id":"#/definitions/default","format":"email","exclusiveMinimum":5},
		"const":{"id":"literal","$id":"literal","format":"email","exclusiveMinimum":5},
		"unknown":{"id":"#/definitions/alias","$id":"#/definitions/alias","format":"email","exclusiveMinimum":5}
	}`
	schemaBJ, err := types.ParseStringToByteJson(schemaText)
	require.NoError(t, err)
	compiled, err := compileByteJsonDraft4Schema(context.Background(), "json_schema_valid", schemaBJ)
	require.NoError(t, err)

	require.True(t, mustValidateCompiledByteJson(t, compiled, `{"id":1,"format":"not-email","ref":2,"defref":3,"defsref":"ok","extra":5}`).Valid)
	require.False(t, mustValidateCompiledByteJson(t, compiled, `{"format":123}`).Valid)
	require.False(t, mustValidateCompiledByteJson(t, compiled, `{"ref":"bad"}`).Valid)
	require.False(t, mustValidateCompiledByteJson(t, compiled, `{"defref":"bad"}`).Valid)
	require.False(t, mustValidateCompiledByteJson(t, compiled, `{"defsref":123}`).Valid)
	require.False(t, mustValidateCompiledByteJson(t, compiled, `{"extra":4}`).Valid)
	require.True(t, mustValidateCompiledByteJson(t, compiled, `{"a":1,"v":5}`).Valid)
	require.False(t, mustValidateCompiledByteJson(t, compiled, `{"a":1,"v":6}`).Valid)
	require.False(t, mustValidateCompiledByteJson(t, compiled, `null`).Valid)

	enumSchemaBJ, err := types.ParseStringToByteJson(`{"enum":[{"id":"literal","$id":"literal","$ref":1,"format":"email","exclusiveMinimum":5}]}`)
	require.NoError(t, err)
	enumCompiled, err := compileByteJsonDraft4Schema(context.Background(), "json_schema_valid", enumSchemaBJ)
	require.NoError(t, err)
	require.True(t, mustValidateCompiledByteJson(t, enumCompiled, `{"id":"literal","$id":"literal","$ref":1,"format":"email","exclusiveMinimum":5}`).Valid)
	require.False(t, mustValidateCompiledByteJson(t, enumCompiled, `{"id":"other"}`).Valid)
}

func TestJsonSchemaMixedOverloads(t *testing.T) {
	ctx := context.Background()
	for _, fn := range []string{"json_schema_valid", "json_schema_validation_report"} {
		for _, args := range [][]types.Type{
			{types.T_varchar.ToType(), types.T_json.ToType()},
			{types.T_json.ToType(), types.T_varchar.ToType()},
		} {
			res := mustResolveFunction(t, ctx, fn, args)
			_, shouldCast := res.ShouldDoImplicitTypeCast()
			require.False(t, shouldCast)
		}
	}

	proc := testutil.NewProcess(t)
	t.Run("valid varchar schema json document", func(t *testing.T) {
		tc := namedCase("json_schema_valid varchar json",
			NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"type":"number"}`}, nil),
			NewFunctionTestInput(types.T_json.ToType(), []string{mustJsonBinaryString(t, `42`)}, nil),
		)
		checkFunction(t, proc, JsonSchemaValid, tc.expect, tc.inputs...)
	})

	t.Run("valid json schema varchar document", func(t *testing.T) {
		tc := namedCase("json_schema_valid json varchar",
			NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false}, nil),
			NewFunctionTestInput(types.T_json.ToType(),
				[]string{mustJsonBinaryString(t, `{"type":"object","required":["a"]}`)}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{`{}`}, nil),
		)
		checkFunction(t, proc, JsonSchemaValid, tc.expect, tc.inputs...)
	})

	t.Run("report varchar schema json document", func(t *testing.T) {
		tc := namedCase("json_schema_validation_report varchar json",
			NewFunctionTestResult(types.T_json.ToType(), false, []string{mustJsonBinaryString(t, `{"valid": true}`)}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"type":"number"}`}, nil),
			NewFunctionTestInput(types.T_json.ToType(), []string{mustJsonBinaryString(t, `42`)}, nil),
		)
		checkFunction(t, proc, JsonSchemaValidationReport, tc.expect, tc.inputs...)
	})

	t.Run("report json schema varchar document", func(t *testing.T) {
		tc := namedCase("json_schema_validation_report json varchar",
			NewFunctionTestResult(types.T_json.ToType(), false, []string{mustJsonBinaryString(t, `{"valid": true}`)}, nil),
			NewFunctionTestInput(types.T_json.ToType(),
				[]string{mustJsonBinaryString(t, `{"type":"object","required":["a"]}`)}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"a":1}`}, nil),
		)
		checkFunction(t, proc, JsonSchemaValidationReport, tc.expect, tc.inputs...)
	})
}

func TestJsonSchemaValidationReportReturnTypeAndContract(t *testing.T) {
	ctx := context.Background()
	for _, args := range [][]types.Type{
		{types.T_varchar.ToType(), types.T_varchar.ToType()},
		{types.T_json.ToType(), types.T_json.ToType()},
		{types.T_varchar.ToType(), types.T_json.ToType()},
		{types.T_json.ToType(), types.T_varchar.ToType()},
	} {
		res := mustResolveFunction(t, ctx, "json_schema_validation_report", args)
		require.Equal(t, types.T_json, res.GetReturnType().Oid)
	}

	proc := testutil.NewProcess(t)
	vec := runJsonFunctionForTest(t, proc,
		[]FunctionTestInput{
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{`{"type":"object","required":["name"]}`},
				[]bool{false}),
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{`{}`},
				[]bool{false}),
		},
		types.T_json.ToType(), JsonSchemaValidationReport)
	require.Equal(t, `{"document-location": "#", "reason": "The JSON document location '#' failed requirement 'required' at JSON Schema location '#'", "schema-failed-keyword": "required", "schema-location": "#", "valid": false}`, jsonVectorRowString(t, vec, 0))
}

func TestJsonKeysReturnType(t *testing.T) {
	ctx := context.Background()
	for _, args := range [][]types.Type{
		{types.T_json.ToType()},
		{types.T_varchar.ToType()},
		{types.T_json.ToType(), types.T_varchar.ToType()},
		{types.T_varchar.ToType(), types.T_varchar.ToType()},
	} {
		res := mustResolveFunction(t, ctx, "json_keys", args)
		require.Equal(t, types.T_json, res.GetReturnType().Oid)
	}
}

func TestJsonSchemaRefKeywordDetection(t *testing.T) {
	proc := testutil.NewProcess(t)

	t.Run("property named ref is allowed", func(t *testing.T) {
		tc := namedCase("json_schema_valid property named ref",
			NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{`{"type":"object","properties":{"$ref":{"type":"string"}},"required":["$ref"]}`}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"$ref":"ok"}`}, nil),
		)
		checkFunction(t, proc, JsonSchemaValid, tc.expect, tc.inputs...)
	})

	t.Run("non-string ref values in literals are allowed", func(t *testing.T) {
		tc := namedCase("json_schema_valid non-string literal ref values",
			NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true, true}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{`{"enum":[{"$ref":1}]}`, `{"unknown":{"$ref":false}}`}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"$ref":1}`, `1`}, nil),
		)
		checkFunction(t, proc, JsonSchemaValid, tc.expect, tc.inputs...)
	})

	t.Run("local schema ref keyword is supported", func(t *testing.T) {
		tc := namedCase("json_schema_valid ref keyword",
			NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{`{"properties":{"a":{"$ref":"#/$defs/a"}},"$defs":{"a":{"type":"string"}}}`}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"a":"ok"}`}, nil),
		)
		checkFunction(t, proc, JsonSchemaValid, tc.expect, tc.inputs...)
	})

}

func TestJsonSchemaNonStringRefsAtSchemaPositions(t *testing.T) {
	proc := testutil.NewProcess(t)
	functions := []struct {
		name    string
		retType types.Type
		fn      executeLogicOfOverload
	}{
		{name: "json_schema_valid", retType: types.T_bool.ToType(), fn: JsonSchemaValid},
		{name: "json_schema_validation_report", retType: types.T_json.ToType(), fn: JsonSchemaValidationReport},
	}
	cases := []struct {
		name     string
		schema   string
		document string
	}{
		{name: "root numeric", schema: `{"$ref":1}`, document: `1`},
		{name: "items boolean", schema: `{"items":{"$ref":false}}`, document: `[1]`},
		{name: "allOf null", schema: `{"allOf":[{"$ref":null}]}`, document: `1`},
		{name: "anyOf numeric", schema: `{"anyOf":[{"type":"number","$ref":1}]}`, document: `1`},
		{name: "oneOf boolean", schema: `{"oneOf":[{"type":"number","$ref":false}]}`, document: `1`},
		{name: "definitions numeric", schema: `{"definitions":{"a":{"$ref":1}}}`, document: `1`},
		{name: "pattern properties null", schema: `{"patternProperties":{".*":{"type":"number","$ref":null}}}`, document: `{"a":1}`},
		{name: "properties boolean", schema: `{"properties":{"a":{"$ref":false}}}`, document: `{"a":1}`},
		{name: "dependencies null", schema: `{"dependencies":{"a":{"$ref":null}}}`, document: `{"a":1}`},
		{name: "additional properties numeric", schema: `{"additionalProperties":{"$ref":1}}`, document: `{"a":1}`},
		{name: "additional items null", schema: `{"items":[{"type":"number"}],"additionalItems":{"$ref":null}}`, document: `[1,"extra"]`},
		{name: "not boolean", schema: `{"not":{"type":"string","$ref":false}}`, document: `1`},
	}

	for _, function := range functions {
		for _, schemaCase := range cases {
			for _, constant := range []bool{false, true} {
				name := fmt.Sprintf("%s/%s/constant=%t", function.name, schemaCase.name, constant)
				t.Run(name, func(t *testing.T) {
					schemaInput := NewFunctionTestInput(types.T_varchar.ToType(), []string{schemaCase.schema}, []bool{false})
					if constant {
						schemaInput = NewFunctionTestConstInput(types.T_varchar.ToType(), []string{schemaCase.schema}, []bool{false})
					}
					documentInput := NewFunctionTestInput(types.T_varchar.ToType(), []string{schemaCase.document}, []bool{false})
					var expect FunctionTestResult
					if function.name == "json_schema_valid" {
						expect = NewFunctionTestResult(function.retType, false, []bool{true}, []bool{false})
					} else {
						expect = NewFunctionTestResult(function.retType, false, []string{mustJsonBinaryString(t, `{"valid":true}`)}, []bool{false})
					}
					checkFunction(t, proc, function.fn, expect, schemaInput, documentInput)
				})
			}
		}
	}
}

func TestJsonSchemaMySQLIgnoredInvalidExclusiveBounds(t *testing.T) {
	proc := testutil.NewProcess(t)
	functions := []struct {
		name    string
		retType types.Type
		fn      executeLogicOfOverload
	}{
		{name: "json_schema_valid", retType: types.T_bool.ToType(), fn: JsonSchemaValid},
		{name: "json_schema_validation_report", retType: types.T_json.ToType(), fn: JsonSchemaValidationReport},
	}
	cases := []struct {
		name     string
		schema   string
		document string
		valid    bool
		report   string
	}{
		{name: "minimum string is ignored", schema: `{"minimum":5,"exclusiveMinimum":"5"}`, document: `5`, valid: true},
		{name: "minimum null is ignored", schema: `{"minimum":5,"exclusiveMinimum":null}`, document: `5`, valid: true},
		{name: "minimum boolean without pair is ignored", schema: `{"exclusiveMinimum":true}`, document: `5`, valid: true},
		{name: "maximum string is ignored", schema: `{"maximum":5,"exclusiveMaximum":"5"}`, document: `5`, valid: true},
		{name: "maximum null is ignored", schema: `{"maximum":5,"exclusiveMaximum":null}`, document: `5`, valid: true},
		{name: "maximum boolean without pair is ignored", schema: `{"exclusiveMaximum":true}`, document: `5`, valid: true},
		{name: "minimum boolean with pair remains exclusive", schema: `{"minimum":5,"exclusiveMinimum":true}`, document: `5`, valid: false, report: `{"document-location":"#","reason":"The JSON document location '#' failed requirement 'minimum' at JSON Schema location '#'","schema-failed-keyword":"minimum","schema-location":"#","valid":false}`},
		{name: "maximum boolean with pair remains exclusive", schema: `{"maximum":5,"exclusiveMaximum":true}`, document: `5`, valid: false, report: `{"document-location":"#","reason":"The JSON document location '#' failed requirement 'maximum' at JSON Schema location '#'","schema-failed-keyword":"maximum","schema-location":"#","valid":false}`},
	}

	for _, function := range functions {
		for _, schemaCase := range cases {
			for _, constant := range []bool{false, true} {
				name := fmt.Sprintf("%s/%s/constant=%t", function.name, schemaCase.name, constant)
				t.Run(name, func(t *testing.T) {
					schemaInput := NewFunctionTestInput(types.T_varchar.ToType(), []string{schemaCase.schema}, []bool{false})
					if constant {
						schemaInput = NewFunctionTestConstInput(types.T_varchar.ToType(), []string{schemaCase.schema}, []bool{false})
					}
					documentInput := NewFunctionTestInput(types.T_varchar.ToType(), []string{schemaCase.document}, []bool{false})
					var expect FunctionTestResult
					if function.name == "json_schema_valid" {
						expect = NewFunctionTestResult(function.retType, false, []bool{schemaCase.valid}, []bool{false})
					} else {
						report := schemaCase.report
						if report == "" {
							report = `{"valid":true}`
						}
						expect = NewFunctionTestResult(function.retType, false, []string{mustJsonBinaryString(t, report)}, []bool{false})
					}
					checkFunction(t, proc, function.fn, expect, schemaInput, documentInput)
				})
			}
		}
	}
}

func TestJsonSchemaStringRefDetection(t *testing.T) {
	proc := testutil.NewProcess(t)
	functions := []struct {
		name    string
		retType types.Type
		fn      executeLogicOfOverload
	}{
		{name: "json_schema_valid", retType: types.T_bool.ToType(), fn: JsonSchemaValid},
		{name: "json_schema_validation_report", retType: types.T_json.ToType(), fn: JsonSchemaValidationReport},
	}
	schemas := []struct {
		name   string
		schema string
	}{
		{name: "allOf invalid object", schema: `{"allOf":{"$ref":"https://example.invalid/schema"}}`},
		{name: "anyOf invalid object", schema: `{"anyOf":{"$ref":"https://example.invalid/schema"}}`},
		{name: "oneOf invalid object", schema: `{"oneOf":{"$ref":"https://example.invalid/schema"}}`},
		{name: "properties invalid container", schema: `{"properties":{"$ref":"https://example.invalid/schema"}}`},
		{name: "if ignored keyword", schema: `{"if":{"$ref":"https://example.invalid/schema"}}`},
		{name: "$defs ignored keyword", schema: `{"$defs":{"ignored":{"$ref":"file:///tmp/schema.json"}}}`},
		{name: "enum literal", schema: `{"enum":[{"$ref":"literal"}]}`},
		{name: "const literal", schema: `{"const":{"$ref":"literal"}}`},
		{name: "default literal", schema: `{"default":{"$ref":"literal"}}`},
		{name: "unknown keyword", schema: `{"unknown":{"$ref":"literal"}}`},
	}

	for _, function := range functions {
		for _, schemaCase := range schemas {
			for _, constant := range []bool{false, true} {
				name := fmt.Sprintf("%s/%s/constant=%t", function.name, schemaCase.name, constant)
				t.Run(name, func(t *testing.T) {
					schemaInput := NewFunctionTestInput(types.T_varchar.ToType(), []string{schemaCase.schema}, []bool{false})
					if constant {
						schemaInput = NewFunctionTestConstInput(types.T_varchar.ToType(), []string{schemaCase.schema}, []bool{false})
					}
					tc := NewFunctionTestCase(proc,
						[]FunctionTestInput{
							schemaInput,
							NewFunctionTestInput(types.T_varchar.ToType(), []string{`1`}, []bool{false}),
						},
						NewFunctionTestResult(function.retType, false, nil, nil), function.fn)
					defer tc.Free()
					require.NoError(t, tc.result.PreExtendAndReset(tc.fnLength))
					err := tc.fn(tc.parameters, tc.result, tc.proc, tc.fnLength)
					require.Error(t, err)
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), err)
					require.Contains(t, err.Error(), jsonschema.ErrReasonExternalRef)
				})
			}
		}
	}
}

func TestJsonSchemaLocalReferences(t *testing.T) {
	tests := []struct {
		name   string
		schema string
		doc    string
		valid  bool
	}{
		{
			name:   "definitions",
			schema: `{"$ref":"#/definitions/value","definitions":{"value":{"type":"integer"}}}`,
			doc:    `1`,
			valid:  true,
		},
		{
			name:   "defs",
			schema: `{"properties":{"value":{"$ref":"#/$defs/integer"}},"$defs":{"integer":{"type":"integer"}}}`,
			doc:    `{"value":"no"}`,
			valid:  false,
		},
		{
			name:   "defs target uses Draft 4 normalization",
			schema: `{"$ref":"#/$defs/value","$defs":{"value":{"type":"string","format":"email"}}}`,
			doc:    `"not-an-email"`,
			valid:  true,
		},
		{
			name:   "non-string reference in target preserves constraints",
			schema: `{"$ref":"#/$defs/value","$defs":{"value":{"$ref":false,"type":"integer"}}}`,
			doc:    `"not an integer"`,
			valid:  false,
		},
		{
			name:   "non-string reference retains nested local reference",
			schema: `{"$ref":1,"properties":{"value":{"$ref":"#/$defs/value"}},"$defs":{"value":{"$ref":null,"type":"integer"}}}`,
			doc:    `{"value":1}`,
			valid:  true,
		},
		{
			name:   "nested constraint below non-string reference rejects invalid value",
			schema: `{"$ref":1,"properties":{"value":{"$ref":"#/$defs/value"}},"$defs":{"value":{"$ref":null,"type":"integer"}}}`,
			doc:    `{"value":"not an integer"}`,
			valid:  false,
		},
		{
			name:   "escaped pointer token",
			schema: `{"$ref":"#/definitions/a~1b~0c","definitions":{"a/b~c":{"type":"string"}}}`,
			doc:    `"ok"`,
			valid:  true,
		},
		{
			name:   "percent encoded pointer token",
			schema: `{"$ref":"#/definitions/a%20b","definitions":{"a b":{"type":"string"}}}`,
			doc:    `"ok"`,
			valid:  true,
		},
		{
			name:   "array target",
			schema: `{"$ref":"#/$defs/choices/0","$defs":{"choices":[{"type":"string"}]}}`,
			doc:    `"ok"`,
			valid:  true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			schema, err := types.ParseStringToByteJson(test.schema)
			require.NoError(t, err)
			compiled, err := compileByteJsonDraft4Schema(context.Background(), "json_schema_valid", schema)
			require.NoError(t, err)
			result := mustValidateCompiledByteJson(t, compiled, test.doc)
			require.Equal(t, test.valid, result.Valid)
		})
	}
}

func TestJsonSchemaLocalReferenceURIFragmentsThroughSQLFunctions(t *testing.T) {
	proc := testutil.NewProcess(t)
	tests := []struct {
		name   string
		ref    string
		key    string
		doc    string
		target map[string]any
	}{
		{
			name:   "literal percent",
			ref:    "#/definitions/a%25b",
			key:    "a%b",
			doc:    `{"value":1}`,
			target: map[string]any{"type": "integer"},
		},
		{
			name:   "percent-looking token",
			ref:    "#/definitions/a%252Fb",
			key:    "a%2Fb",
			doc:    `{"value":1}`,
			target: map[string]any{"type": "integer"},
		},
		{
			name:   "encoded slash and tilde",
			ref:    "#/definitions/a~1b~0c",
			key:    "a/b~c",
			doc:    `{"value":"ok"}`,
			target: map[string]any{"type": "string"},
		},
		{
			name:   "control character",
			ref:    "#/definitions/a%00b",
			key:    "a\x00b",
			doc:    `{"value":"ok"}`,
			target: map[string]any{"type": "string"},
		},
	}
	for _, schemaCase := range tests {
		t.Run(schemaCase.name, func(t *testing.T) {
			schemaValue := map[string]any{
				"properties":  map[string]any{"value": map[string]any{"$ref": schemaCase.ref}},
				"definitions": map[string]any{schemaCase.key: schemaCase.target},
			}
			schemaBytes, err := json.Marshal(schemaValue)
			require.NoError(t, err)
			schemaText := string(schemaBytes)
			for _, function := range []struct {
				name string
				ret  types.Type
				fn   executeLogicOfOverload
			}{
				{name: "json_schema_valid", ret: types.T_bool.ToType(), fn: JsonSchemaValid},
				{name: "json_schema_validation_report", ret: types.T_json.ToType(), fn: JsonSchemaValidationReport},
			} {
				t.Run(function.name, func(t *testing.T) {
					tc := scalarCase{
						info: "json schema URI-fragment local refs through SQL function",
						inputs: []FunctionTestInput{
							NewFunctionTestInput(types.T_varchar.ToType(), []string{schemaText}, []bool{false}),
							NewFunctionTestInput(types.T_varchar.ToType(), []string{schemaCase.doc}, []bool{false}),
						},
					}
					if function.name == "json_schema_valid" {
						tc.expect = NewFunctionTestResult(function.ret, false, []bool{true}, []bool{false})
					} else {
						tc.expect = NewFunctionTestResult(function.ret, false,
							[]string{mustJsonBinaryString(t, `{"valid":true}`)}, []bool{false})
					}
					checkFunction(t, proc, function.fn, tc.expect, tc.inputs...)
				})
			}
		})
	}
}

func repeatedJSONSchema(t *testing.T, depth int) string {
	definitions := make(map[string]any, depth)
	definitions["d0"] = map[string]any{"type": "integer"}
	for i := 1; i < depth; i++ {
		previous := fmt.Sprintf("#/definitions/d%d", i-1)
		definitions[fmt.Sprintf("d%d", i)] = map[string]any{
			"allOf": []any{
				map[string]any{"$ref": previous},
				map[string]any{"$ref": previous},
			},
		}
	}
	schemaBytes, err := json.Marshal(map[string]any{
		"$ref":        fmt.Sprintf("#/definitions/d%d", depth-1),
		"definitions": definitions,
	})
	require.NoError(t, err)
	return string(schemaBytes)
}

func TestJsonSchemaRepeatedReferenceExpansionBudgetAndCancellation(t *testing.T) {
	safeSchema, err := types.ParseStringToByteJson(repeatedJSONSchema(t, 4))
	require.NoError(t, err)
	compiled, err := compileByteJsonDraft4Schema(context.Background(), "json_schema_valid", safeSchema)
	require.NoError(t, err)
	require.True(t, mustValidateCompiledByteJson(t, compiled, `1`).Valid)

	overBudgetSchema, err := types.ParseStringToByteJson(repeatedJSONSchema(t, 18))
	require.NoError(t, err)
	_, err = compileByteJsonDraft4Schema(context.Background(), "json_schema_valid", overBudgetSchema)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidArg), err)
	require.Contains(t, err.Error(), jsonschema.ErrReasonExpansionWork)

	cancelDuringPreflight := &cancelAfterErrContext{Context: context.Background(), cancelAfter: 12}
	_, err = compileByteJsonDraft4Schema(cancelDuringPreflight, "json_schema_valid", overBudgetSchema)
	require.ErrorIs(t, err, context.Canceled)
	require.Greater(t, cancelDuringPreflight.calls, cancelDuringPreflight.cancelAfter)
}

func TestJsonSchemaUnusedDefinitionsDoNotConsumeExpansionBudget(t *testing.T) {
	definitions := make(map[string]any, 18)
	definitions["d0"] = map[string]any{"type": "integer"}
	for i := 1; i < 18; i++ {
		previous := fmt.Sprintf("#/definitions/d%d", i-1)
		definitions[fmt.Sprintf("d%d", i)] = map[string]any{
			"allOf": []any{
				map[string]any{"$ref": previous},
				map[string]any{"$ref": previous},
			},
		}
	}
	schemaBytes, err := json.Marshal(map[string]any{
		"type":        "integer",
		"definitions": definitions,
	})
	require.NoError(t, err)
	schema, err := types.ParseSliceToByteJson(schemaBytes)
	require.NoError(t, err)
	compiled, err := compileByteJsonDraft4Schema(context.Background(), "json_schema_valid", schema)
	require.NoError(t, err)
	require.True(t, mustValidateCompiledByteJson(t, compiled, `1`).Valid)
}

func TestJsonSchemaReachableReferenceBudgetIgnoresDefinitionContainment(t *testing.T) {
	for _, depth := range []int{15, 16} {
		t.Run(fmt.Sprintf("depth-%d-within-budget", depth), func(t *testing.T) {
			schema, err := types.ParseStringToByteJson(repeatedJSONSchema(t, depth))
			require.NoError(t, err)
			compiled, err := compileByteJsonDraft4Schema(context.Background(), "json_schema_valid", schema)
			require.NoError(t, err)
			require.True(t, mustValidateCompiledByteJson(t, compiled, `1`).Valid)
		})
	}

	schema, err := types.ParseStringToByteJson(repeatedJSONSchema(t, 17))
	require.NoError(t, err)
	_, err = compileByteJsonDraft4Schema(context.Background(), "json_schema_valid", schema)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidArg), err)
	require.Contains(t, err.Error(), jsonschema.ErrReasonExpansionWork)
}

func TestJsonSchemaScalarPropertyValuesCompileAsTypeless(t *testing.T) {
	// Per MySQL 8.0.45 (Decision D1), non-object subschemas compile as typeless
	// schemas (matching any value), so {"properties":{"x":<scalar>}} accepts
	// both {} and {"x":1}, whereas {"not":123} rejects every document.
	proc := testutil.NewProcess(t)
	functions := []struct {
		name string
		ret  types.Type
		fn   executeLogicOfOverload
	}{
		{name: "json_schema_valid", ret: types.T_bool.ToType(), fn: JsonSchemaValid},
		{name: "json_schema_validation_report", ret: types.T_json.ToType(), fn: JsonSchemaValidationReport},
	}
	values := []string{`null`, `false`, `1`, `"text"`}
	for _, function := range functions {
		for _, value := range values {
			t.Run(function.name+"/"+value, func(t *testing.T) {
				schema := fmt.Sprintf(`{"properties":{"x":%s}}`, value)
				var expect FunctionTestResult
				if function.name == "json_schema_valid" {
					expect = NewFunctionTestResult(function.ret, false, []bool{true, true}, nil)
				} else {
					okReport := mustJsonBinaryString(t, `{"valid":true}`)
					expect = NewFunctionTestResult(function.ret, false, []string{okReport, okReport}, nil)
				}
				checkFunction(t, proc, function.fn, expect,
					NewFunctionTestInput(types.T_varchar.ToType(), []string{schema, schema}, nil),
					NewFunctionTestInput(types.T_varchar.ToType(), []string{`{}`, `{"x":1}`}, nil),
				)
			})
		}
	}
}

func TestJsonSchemaIDAliasesCannotRebindLocalReferences(t *testing.T) {
	proc := testutil.NewProcess(t)
	functions := []struct {
		name string
		ret  types.Type
		fn   executeLogicOfOverload
	}{
		{name: "json_schema_valid", ret: types.T_bool.ToType(), fn: JsonSchemaValid},
		{name: "json_schema_validation_report", ret: types.T_json.ToType(), fn: JsonSchemaValidationReport},
	}
	for _, idKey := range []string{"id", "$id"} {
		t.Run(idKey, func(t *testing.T) {
			schemaValue := map[string]any{
				"$ref": "#/$defs/safe",
				"$defs": map[string]any{
					"safe":     map[string]any{"type": "integer"},
					"redirect": map[string]any{idKey: "#/$defs/safe", "$ref": "#/$defs/safe"},
				},
			}
			schemaBytes, err := json.Marshal(schemaValue)
			require.NoError(t, err)
			schema, err := types.ParseSliceToByteJson(schemaBytes)
			require.NoError(t, err)
			compiled, err := compileByteJsonDraft4Schema(context.Background(), "json_schema_valid", schema)
			require.NoError(t, err)
			require.True(t, mustValidateCompiledByteJson(t, compiled, `1`).Valid)

			schemaText := string(schemaBytes)
			for _, function := range functions {
				t.Run(function.name, func(t *testing.T) {
					var wanted any
					if function.name == "json_schema_valid" {
						wanted = []bool{true}
					} else {
						wanted = []string{mustJsonBinaryString(t, `{"valid":true}`)}
					}
					checkFunction(t, proc, function.fn,
						NewFunctionTestResult(function.ret, false, wanted, nil),
						NewFunctionTestInput(types.T_varchar.ToType(), []string{schemaText}, nil),
						NewFunctionTestInput(types.T_varchar.ToType(), []string{`1`}, nil),
					)
				})
			}
		})
	}
}

func TestJsonSchemaIDAliasesInUnknownValuesCannotRebindLocalReferences(t *testing.T) {
	proc := testutil.NewProcess(t)
	functions := []struct {
		name string
		ret  types.Type
		fn   executeLogicOfOverload
	}{
		{name: "json_schema_valid", ret: types.T_bool.ToType(), fn: JsonSchemaValid},
		{name: "json_schema_validation_report", ret: types.T_json.ToType(), fn: JsonSchemaValidationReport},
	}
	cases := []struct {
		name      string
		schema    string
		schemaLoc string
	}{
		{
			name:      "unknown object id",
			schema:    `{"$ref":"#/definitions/safe","definitions":{"safe":{"type":"integer"}},"x-annotation":{"id":"#/definitions/safe","type":"string"}}`,
			schemaLoc: "#/definitions/safe",
		},
		{
			name:      "unknown object dollar id",
			schema:    `{"$ref":"#/definitions/safe","definitions":{"safe":{"type":"integer"}},"x-annotation":{"$id":"#/definitions/safe","type":"string"}}`,
			schemaLoc: "#/definitions/safe",
		},
		{
			name:      "nested array id",
			schema:    `{"$ref":"#/definitions/safe","definitions":{"safe":{"type":"integer"}},"x-annotation":[{"nested":[{"id":"#/definitions/safe","type":"string"}]}]}`,
			schemaLoc: "#/definitions/safe",
		},
		{
			name:      "nested array dollar id",
			schema:    `{"$ref":"#/definitions/safe","definitions":{"safe":{"type":"integer"}},"x-annotation":[{"nested":[{"$id":"#/definitions/safe","type":"string"}]}]}`,
			schemaLoc: "#/definitions/safe",
		},
		{
			name:      "named defs container id",
			schema:    `{"$ref":"#/$defs/safe","$defs":{"id":"#/$defs/safe","safe":{"type":"integer"},"type":"string"}}`,
			schemaLoc: "#/%24defs/safe",
		},
		{
			name:      "named defs container dollar id",
			schema:    `{"$ref":"#/$defs/safe","$defs":{"$id":"#/$defs/safe","safe":{"type":"integer"},"type":"string"}}`,
			schemaLoc: "#/%24defs/safe",
		},
		{
			name:      "defs array id",
			schema:    `{"$ref":"#/definitions/safe","definitions":{"safe":{"type":"integer"}},"$defs":[{"id":"#/definitions/safe","type":"string"}]}`,
			schemaLoc: "#/definitions/safe",
		},
		{
			name:      "defs array dollar id",
			schema:    `{"$ref":"#/definitions/safe","definitions":{"safe":{"type":"integer"}},"$defs":[{"$id":"#/definitions/safe","type":"string"}]}`,
			schemaLoc: "#/definitions/safe",
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			schema, err := types.ParseStringToByteJson(test.schema)
			require.NoError(t, err)
			compiled, err := compileByteJsonDraft4Schema(context.Background(), "json_schema_valid", schema)
			require.NoError(t, err)
			require.True(t, mustValidateCompiledByteJson(t, compiled, `1`).Valid)
			require.False(t, mustValidateCompiledByteJson(t, compiled, `"wrong-target"`).Valid)

			for _, function := range functions {
				t.Run(function.name, func(t *testing.T) {
					var wanted any
					if function.name == "json_schema_valid" {
						wanted = []bool{true, false}
					} else {
						report := fmt.Sprintf(`{"document-location":"#","reason":"The JSON document location '#' failed requirement 'type' at JSON Schema location '%s'","schema-failed-keyword":"type","schema-location":"%s","valid":false}`, test.schemaLoc, test.schemaLoc)
						wanted = []string{
							mustJsonBinaryString(t, `{"valid":true}`),
							mustJsonBinaryString(t, report),
						}
					}
					checkFunction(t, proc, function.fn,
						NewFunctionTestResult(function.ret, false, wanted, nil),
						NewFunctionTestInput(types.T_varchar.ToType(), []string{test.schema, test.schema}, nil),
						NewFunctionTestInput(types.T_varchar.ToType(), []string{`1`, `"wrong-target"`}, nil),
					)
				})
			}
		})
	}
}

func TestJsonSchemaLocalReferenceErrors(t *testing.T) {
	tests := []struct {
		name   string
		schema string
		code   uint16
		reason string
	}{
		{name: "external http", schema: `{"$ref":"https://example.invalid/schema"}`, code: moerr.ErrNotSupported, reason: jsonschema.ErrReasonExternalRef},
		{name: "external file", schema: `{"$ref":"file:///tmp/schema.json"}`, code: moerr.ErrNotSupported, reason: jsonschema.ErrReasonExternalRef},
		{name: "external relative path", schema: `{"$ref":"schema.json"}`, code: moerr.ErrNotSupported, reason: jsonschema.ErrReasonExternalRef},
		{name: "external absolute path", schema: `{"$ref":"/tmp/schema.json"}`, code: moerr.ErrNotSupported, reason: jsonschema.ErrReasonExternalRef},
		{name: "external scheme relative", schema: `{"$ref":"//example.invalid/schema"}`, code: moerr.ErrNotSupported, reason: jsonschema.ErrReasonExternalRef},
		{name: "external urn", schema: `{"$ref":"urn:example:schema"}`, code: moerr.ErrNotSupported, reason: jsonschema.ErrReasonExternalRef},
		{name: "external query", schema: `{"$ref":"https://example.invalid/schema?x=1"}`, code: moerr.ErrNotSupported, reason: jsonschema.ErrReasonExternalRef},
		{name: "anchor", schema: `{"$ref":"#anchor"}`, code: moerr.ErrNotSupported, reason: jsonschema.ErrReasonExternalRef},
		{name: "empty", schema: `{"$ref":""}`, code: moerr.ErrNotSupported, reason: jsonschema.ErrReasonExternalRef},
		{name: "bad percent", schema: `{"$ref":"#/%ZZ"}`, code: moerr.ErrInvalidArg, reason: jsonschema.ErrReasonRefSyntax},
		{name: "bad escape", schema: `{"$ref":"#/bad~2escape"}`, code: moerr.ErrInvalidArg, reason: jsonschema.ErrReasonRefSyntax},
		{name: "missing target", schema: `{"$ref":"#/definitions/missing","definitions":{}}`, code: moerr.ErrInvalidArg, reason: jsonschema.ErrReasonRefTarget},
		{name: "non-string keeps nested cycle detection", schema: `{"$ref":1,"properties":{"a":{"$ref":"#"}}}`, code: moerr.ErrInvalidArg, reason: jsonschema.ErrReasonRefCycle},
		{name: "non-string keeps external reference rejection", schema: `{"$ref":null,"properties":{"a":{"$ref":"https://example.invalid/schema"}}}`, code: moerr.ErrNotSupported, reason: jsonschema.ErrReasonExternalRef},
		{name: "array leading zero", schema: `{"$ref":"#/definitions/choices/01","definitions":{"choices":[{}]}}`, code: moerr.ErrInvalidArg, reason: jsonschema.ErrReasonRefSyntax},
		{name: "array negative index", schema: `{"$ref":"#/$defs/choices/-1","$defs":{"choices":[{}]}}`, code: moerr.ErrInvalidArg, reason: jsonschema.ErrReasonRefSyntax},
		{name: "array plus index", schema: `{"$ref":"#/$defs/choices/+1","$defs":{"choices":[{},{}]}}`, code: moerr.ErrInvalidArg, reason: jsonschema.ErrReasonRefSyntax},
		{name: "array out of bounds", schema: `{"$ref":"#/$defs/choices/2","$defs":{"choices":[{}]}}`, code: moerr.ErrInvalidArg, reason: jsonschema.ErrReasonRefTarget},
		{name: "external base", schema: `{"id":"https://example.invalid/root.json","$ref":"#/definitions/value","definitions":{"value":{"type":"integer"}}}`, code: moerr.ErrNotSupported, reason: jsonschema.ErrReasonExternalRef},
		{name: "external base in target", schema: `{"properties":{"value":{"$ref":"#/$defs/value"}},"$defs":{"value":{"id":"https://example.invalid/value.json","$ref":"#/definitions/integer"}},"definitions":{"integer":{"type":"integer"}}}`, code: moerr.ErrNotSupported, reason: jsonschema.ErrReasonExternalRef},
		{name: "external base in literal", schema: `{"enum":[{"id":"https://example.invalid/value.json","$ref":"#/definitions/value"}],"definitions":{"value":{"type":"integer"}}}`, code: moerr.ErrNotSupported, reason: jsonschema.ErrReasonExternalRef},
		{name: "direct cycle", schema: `{"$ref":"#/definitions/node","definitions":{"node":{"$ref":"#/definitions/node"}}}`, code: moerr.ErrInvalidArg, reason: jsonschema.ErrReasonRefCycle},
		{name: "indirect cycle", schema: `{"$ref":"#/$defs/a","$defs":{"a":{"$ref":"#/$defs/b"},"b":{"$ref":"#/$defs/a"}}}`, code: moerr.ErrInvalidArg, reason: jsonschema.ErrReasonRefCycle},
		{name: "instance recursive cycle", schema: `{"properties":{"child":{"$ref":"#/$defs/node"}},"$defs":{"node":{"type":"object","properties":{"child":{"$ref":"#/$defs/node"}}}}}`, code: moerr.ErrInvalidArg, reason: jsonschema.ErrReasonRefCycle},
		{name: "invalid combinator external precedence", schema: `{"allOf":{"$ref":"https://example.invalid/schema"}}`, code: moerr.ErrNotSupported, reason: jsonschema.ErrReasonExternalRef},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			schema, err := types.ParseStringToByteJson(test.schema)
			require.NoError(t, err)
			_, err = compileByteJsonDraft4Schema(context.Background(), "json_schema_valid", schema)
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, test.code), err)
			require.Contains(t, err.Error(), test.reason)
		})
	}
}

func TestJsonSchemaLocalReferenceLiteralAndSibling(t *testing.T) {
	for _, schemaText := range []string{
		`{"enum":[{"$ref":"#/definitions/value"}],"definitions":{"value":{"type":"integer"}}}`,
		`{"$ref":"#/definitions/value","type":"string","definitions":{"value":{"type":"integer"}}}`,
	} {
		schema, err := types.ParseStringToByteJson(schemaText)
		require.NoError(t, err)
		compiled, err := compileByteJsonDraft4Schema(context.Background(), "json_schema_valid", schema)
		require.NoError(t, err)
		result := mustValidateCompiledByteJson(t, compiled, `{"$ref":"#/definitions/value"}`)
		if strings.Contains(schemaText, `"enum"`) {
			require.True(t, result.Valid)
		} else {
			require.False(t, result.Valid)
		}
	}
}

func TestJsonSchemaDraft4CombinatorCardinality(t *testing.T) {
	// Per MySQL 8.0.45 (Decision D2), empty and non-array combinator keywords
	// are silently ignored rather than raising compile errors.
	for _, tc := range []struct {
		schema string
		doc    string
		valid  bool
	}{
		{schema: `{"allOf":[]}`, doc: `1`, valid: true},
		{schema: `{"anyOf":[]}`, doc: `1`, valid: true},
		{schema: `{"oneOf":[]}`, doc: `1`, valid: true},
		{schema: `{"allOf":{"$ref":"#/definitions/value"},"definitions":{"value":{"type":"integer"}}}`, doc: `"str"`, valid: true},
		{schema: `{"enum":[{"allOf":[]}]}`, doc: `1`, valid: false},
		{schema: `{"$ref":"#/definitions/value","allOf":[],"definitions":{"value":{"type":"integer"}}}`, doc: `1`, valid: true},
	} {
		schema, err := types.ParseStringToByteJson(tc.schema)
		require.NoError(t, err)
		compiled, err := compileByteJsonDraft4Schema(context.Background(), "json_schema_valid", schema)
		require.NoError(t, err)
		require.Equal(t, tc.valid, mustValidateCompiledByteJson(t, compiled, tc.doc).Valid, tc.schema)
	}
}

func TestJsonSchemaLocalReferencesThroughSQLFunctions(t *testing.T) {
	proc := testutil.NewProcess(t)
	schemaText := `{"properties":{"id":{"$ref":"#/definitions/id"}},"definitions":{"id":{"type":"integer"}}}`
	validDoc := `{"id":3}`
	invalidDoc := `{"id":"bad"}`
	for _, args := range [][]types.Type{
		{types.T_varchar.ToType(), types.T_varchar.ToType()},
		{types.T_json.ToType(), types.T_json.ToType()},
		{types.T_varchar.ToType(), types.T_json.ToType()},
		{types.T_json.ToType(), types.T_varchar.ToType()},
	} {
		t.Run(fmt.Sprintf("schema=%s/document=%s", args[0].Oid, args[1].Oid), func(t *testing.T) {
			schemaValue := schemaText
			validValue, invalidValue := validDoc, invalidDoc
			if args[0].Oid == types.T_json {
				schemaValue = mustJsonBinaryString(t, schemaText)
			}
			if args[1].Oid == types.T_json {
				validValue = mustJsonBinaryString(t, validDoc)
				invalidValue = mustJsonBinaryString(t, invalidDoc)
			}
			for _, function := range []struct {
				name string
				ret  types.Type
				fn   executeLogicOfOverload
			}{
				{name: "valid", ret: types.T_bool.ToType(), fn: JsonSchemaValid},
				{name: "report", ret: types.T_json.ToType(), fn: JsonSchemaValidationReport},
			} {
				t.Run(function.name, func(t *testing.T) {
					tc := scalarCase{
						info: "json schema local refs through SQL function",
						inputs: []FunctionTestInput{
							NewFunctionTestInput(args[0], []string{schemaValue, schemaValue}, []bool{false, false}),
							NewFunctionTestInput(args[1], []string{validValue, invalidValue}, []bool{false, false}),
						},
					}
					if function.name == "valid" {
						tc.expect = NewFunctionTestResult(function.ret, false, []bool{true, false}, []bool{false, false})
					} else {
						tc.expect = NewFunctionTestResult(function.ret, false, []string{
							mustJsonBinaryString(t, `{"valid":true}`),
							mustJsonBinaryString(t, `{"document-location":"#/id","reason":"The JSON document location '#/id' failed requirement 'type' at JSON Schema location '#/definitions/id'","schema-failed-keyword":"type","schema-location":"#/definitions/id","valid":false}`),
						}, []bool{false, false})
					}
					checkFunction(t, proc, function.fn, tc.expect, tc.inputs...)
				})
			}
		})
	}
}

func TestJsonSchemaExternalReferenceDoesNotPerformNetworkIO(t *testing.T) {
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests++
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()
	schema, err := types.ParseStringToByteJson(fmt.Sprintf(`{"$ref":%q}`, server.URL+"/schema.json"))
	require.NoError(t, err)
	_, err = compileByteJsonDraft4Schema(context.Background(), "json_schema_valid", schema)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), err)
	require.Equal(t, 0, requests)
}

type cancelAfterErrContext struct {
	context.Context
	calls       int
	cancelAfter int
}

func (c *cancelAfterErrContext) Err() error {
	c.calls++
	if c.calls > c.cancelAfter {
		return context.Canceled
	}
	return nil
}

func TestJsonSchemaReferenceDepthAndCancellation(t *testing.T) {
	deep := `{"type":"object"}`
	for i := 0; i < jsonschema.MaxNestingDepth-1; i++ {
		deep = `{"x":` + deep + `}`
	}
	schema, err := types.ParseStringToByteJson(deep)
	require.NoError(t, err)
	_, err = compileByteJsonDraft4Schema(context.Background(), "json_schema_valid", schema)
	require.NoError(t, err)
	deep = `{"x":` + deep + `}`
	schema, err = types.ParseStringToByteJson(deep)
	require.NoError(t, err)
	_, err = compileByteJsonDraft4Schema(context.Background(), "json_schema_valid", schema)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidArg), err)
	require.Contains(t, err.Error(), jsonschema.ErrReasonDepth)

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	schema, err = types.ParseStringToByteJson(`{"type":"integer"}`)
	require.NoError(t, err)
	_, err = compileByteJsonDraft4Schema(cancelled, "json_schema_valid", schema)
	require.ErrorIs(t, err, context.Canceled)

	manyProperties := make(map[string]any, 128)
	for i := 0; i < 128; i++ {
		manyProperties[fmt.Sprintf("p%d", i)] = map[string]any{"type": "integer"}
	}
	cancelDuringPreflight := &cancelAfterErrContext{Context: context.Background(), cancelAfter: 3}
	manySchemaBytes, marshalErr := json.Marshal(map[string]any{"properties": manyProperties})
	require.NoError(t, marshalErr)
	manySchema, parseErr := types.ParseSliceToByteJson(manySchemaBytes)
	require.NoError(t, parseErr)
	_, err = compileByteJsonDraft4Schema(cancelDuringPreflight, "json_schema_valid", manySchema)
	require.ErrorIs(t, err, context.Canceled)
}

func TestJsonSchemaExpansionDepthBoundaries(t *testing.T) {
	// Build a linear $ref chain directly at top-level keys ("n1" -> ... -> "nK")
	// so both containment+ref and ref-only paths from "#" have exact length
	// edgeCount, exercising MaxNestingDepth-2, MaxNestingDepth-1, MaxNestingDepth.
	for _, edgeCount := range []int{jsonschema.MaxNestingDepth - 2, jsonschema.MaxNestingDepth - 1, jsonschema.MaxNestingDepth} {
		t.Run(fmt.Sprintf("edges=%d", edgeCount), func(t *testing.T) {
			root := make(map[string]any, edgeCount+1)
			root["$ref"] = "#/n1"
			for i := 1; i < edgeCount; i++ {
				root[fmt.Sprintf("n%d", i)] = map[string]any{"$ref": fmt.Sprintf("#/n%d", i+1)}
			}
			root[fmt.Sprintf("n%d", edgeCount)] = map[string]any{}
			schemaBytes, err := json.Marshal(root)
			require.NoError(t, err)
			schemaBJ, err := types.ParseSliceToByteJson(schemaBytes)
			require.NoError(t, err)
			_, err = compileByteJsonDraft4Schema(context.Background(), "json_schema_valid", schemaBJ)
			if edgeCount <= jsonschema.MaxNestingDepth-1 {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidArg), err)
				require.Contains(t, err.Error(), jsonschema.ErrReasonExpansion)
			}
		})
	}
}

func TestJsonSchemaPreflightVisitCounts(t *testing.T) {
	schemaText := `{"type":"object","properties":{"a":{"$ref":"#/definitions/value"},"b":{"$ref":"#/definitions/value"}},"definitions":{"value":{"type":"integer"}},"unknown":{"$ref":"#/definitions/value"}}`
	schemaBJ, err := types.ParseStringToByteJson(schemaText)
	require.NoError(t, err)
	sv, err := makeByteJsonValue(schemaBJ)
	require.NoError(t, err)
	_, stats, err := jsonschema.CompileWithStats(context.Background(), "json_schema_valid", sv, jsonSchemaRegexCompiler{})
	require.NoError(t, err)
	require.Greater(t, stats.NodeVisits, 0)
	require.Equal(t, 3, stats.RefOccurrences)
	require.Equal(t, 2, stats.RefEdges)
	require.GreaterOrEqual(t, stats.EdgeVisits, stats.RefEdges)
}

func BenchmarkJsonSchemaLocalReferencePreflight(b *testing.B) {
	for _, count := range []int{1, 100, 1000} {
		b.Run(fmt.Sprintf("refs=%d", count), func(b *testing.B) {
			properties := make(map[string]any, count)
			for i := 0; i < count; i++ {
				properties[fmt.Sprintf("value%d", i)] = map[string]any{"$ref": "#/definitions/value"}
			}
			schemaBytes, err := json.Marshal(map[string]any{
				"type":        "object",
				"properties":  properties,
				"definitions": map[string]any{"value": map[string]any{"type": "integer"}},
			})
			require.NoError(b, err)
			schemaBJ, err := types.ParseSliceToByteJson(schemaBytes)
			require.NoError(b, err)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := compileByteJsonDraft4Schema(context.Background(), "json_schema_valid", schemaBJ); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestJsonConstructorTypeChecking(t *testing.T) {
	ctx := context.Background()
	_, err := GetFunctionByName(ctx, "json_array", []types.Type{types.T_datalink.ToType()})
	require.Error(t, err)

	_, err = GetFunctionByName(ctx, "json_object", []types.Type{types.T_varchar.ToType(), types.T_datalink.ToType()})
	require.Error(t, err)

	mustResolveFunction(t, ctx, "json_array", []types.Type{types.T_timestamp.ToType()})

	mustResolveFunction(t, ctx, "json_object", []types.Type{types.T_varchar.ToType(), types.T_timestamp.ToType()})
}

func TestJsonConstructorsTimestampUseSessionTimeZone(t *testing.T) {
	proc := testutil.NewProcess(t)
	loc := time.FixedZone("UTC+8", 8*60*60)
	proc.GetSessionInfo().TimeZone = loc

	ts, err := types.ParseTimestamp(loc, "2022-01-01 01:02:03.123456", 6)
	require.NoError(t, err)
	tsType := types.T_timestamp.ToType()
	tsType.Scale = 6

	t.Run("json_array", func(t *testing.T) {
		vec := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(tsType, []types.Timestamp{ts}, []bool{false}),
			},
			types.T_json.ToType(), newOpBuiltInJsonArray().jsonArray)
		require.Equal(t, `["2022-01-01 01:02:03.123456"]`, jsonVectorRowString(t, vec, 0))
	})

	t.Run("json_object", func(t *testing.T) {
		vec := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"ts"}, []bool{false}),
				NewFunctionTestInput(tsType, []types.Timestamp{ts}, []bool{false}),
			},
			types.T_json.ToType(), newOpBuiltInJsonObject().jsonObject)
		require.Equal(t, `{"ts": "2022-01-01 01:02:03.123456"}`, jsonVectorRowString(t, vec, 0))
	})
}

func TestJsonValue(t *testing.T) {
	proc := testutil.NewProcess(t)

	t.Run("string value", func(t *testing.T) {
		tc := namedCase("json_value string",
			NewFunctionTestResult(types.T_varchar.ToType(), false, []string{"Joe"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"fname":"Joe","lname":"Palmer"}`}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{`$.fname`}, nil),
		)
		checkFunction(t, proc, JsonValue, tc.expect, tc.inputs...)
	})

	t.Run("number value", func(t *testing.T) {
		tc := namedCase("json_value number",
			NewFunctionTestResult(types.T_varchar.ToType(), false, []string{"49.95"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"item":"shoes","price":"49.95"}`}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{`$.price`}, nil),
		)
		checkFunction(t, proc, JsonValue, tc.expect, tc.inputs...)
	})

	t.Run("missing path", func(t *testing.T) {
		tc := scalarCase{
			info: "json_value missing",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{`{"a":1}`},
					[]bool{false}),
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{`$.missing`},
					[]bool{false}),
			},
			expect: NewFunctionTestResult(types.T_varchar.ToType(), false,
				[]string{""},
				[]bool{true}), // NULL
		}
		checkFunction(t, proc, JsonValue, tc.expect, tc.inputs...)
	})

	t.Run("object and array matches return json text", func(t *testing.T) {
		tc := namedCase("json_value non scalar",
			NewFunctionTestResult(types.T_varchar.ToType(), false,
				[]string{`[1]`, `{"b": 1}`, `[1, 2]`, `{}`, `[]`, `{}`, "true"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{`{"a":[1]}`, `{"a":{"b":1}}`, `[1,2]`, `{}`, `[]`, `[{}]`, `{"a":true}`}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{`$.a`, `$.a`, `$`, `$`, `$`, `$[*]`, `$.a`}, nil),
		)
		checkFunction(t, proc, JsonValue, tc.expect, tc.inputs...)
	})

	t.Run("json typed object and array matches return json text", func(t *testing.T) {
		documents := []string{`{"a":[12]}`, `{"a":{"k":1}}`}
		encoded := make([]string, len(documents))
		for i, document := range documents {
			bj, err := types.ParseStringToByteJson(document)
			require.NoError(t, err)
			data, err := bj.Marshal()
			require.NoError(t, err)
			encoded[i] = string(data)
		}
		tc := namedCase("json_value typed non scalar",
			NewFunctionTestResult(types.T_varchar.ToType(), false, []string{`[12]`, `{"k": 1}`}, nil),
			NewFunctionTestInput(types.T_json.ToType(), encoded, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{`$.a`, `$.a`}, nil),
		)
		checkFunction(t, proc, JsonValue, tc.expect, tc.inputs...)
	})

	t.Run("non simple paths follow scalar match semantics", func(t *testing.T) {
		tc := namedCase("json_value non simple paths",
			NewFunctionTestResult(types.T_varchar.ToType(), false, []string{"", "", "1"}, []bool{true, true, false}),
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{
					`{"a":1,"b":2}`,
					`{"a":1,"b":2}`,
					`{"a":1,"b":2}`,
				}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{`$.*`, `$[*]`, `$**.a`}, nil),
		)
		checkFunction(t, proc, JsonValue, tc.expect, tc.inputs...)
	})

	t.Run("null input", func(t *testing.T) {
		tc := scalarCase{
			info: "json_value null",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{`{"a":1}`, ``},
					[]bool{false, true}),
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{`$.a`, `$.a`},
					[]bool{false, false}),
			},
			expect: NewFunctionTestResult(types.T_varchar.ToType(), false,
				[]string{"1", ""},
				[]bool{false, true}), // null → NULL
		}
		checkFunction(t, proc, JsonValue, tc.expect, tc.inputs...)
	})

	t.Run("invalid document and path return errors", func(t *testing.T) {
		for _, inputs := range [][]FunctionTestInput{
			{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{`not json`}, []bool{false}),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{`$.a`}, []bool{false}),
			},
			{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"a":1}`}, []bool{false}),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{`$[`}, []bool{false}),
			},
		} {
			tc := NewFunctionTestCase(proc, inputs,
				NewFunctionTestResult(types.T_varchar.ToType(), false, []string{""}, []bool{false}),
				JsonValue)
			s, _ := tc.RunAndFree()
			require.False(t, s)
		}
	})
}

func TestJsonExtractFloat64UnsignedInteger(t *testing.T) {
	proc := testutil.NewProcess(t)
	decimalArray, err := bytejson.CreateByteJSON([]any{newTypedByteJson(bytejson.TpCodeDecimal, "123.45")})
	require.NoError(t, err)
	decimalArrayData, err := decimalArray.Marshal()
	require.NoError(t, err)

	vec := runJsonFunctionForTest(t, proc,
		[]FunctionTestInput{
			NewFunctionTestInput(types.T_json.ToType(),
				[]string{
					mustJsonBinaryString(t, `[18446744073709551615]`),
					mustJsonBinaryString(t, `[9223372036854775808]`),
					string(decimalArrayData),
				},
				[]bool{false, false, false}),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{`$[0]`}, []bool{false}),
		},
		types.T_float64.ToType(), newOpBuiltInJsonExtract().jsonExtractFloat64)

	p := vector.GenerateFunctionFixedTypeParameter[float64](vec)
	v, null := p.GetValue(0)
	require.False(t, null)
	require.Equal(t, float64(^uint64(0)), v)
	v, null = p.GetValue(1)
	require.False(t, null)
	require.Equal(t, float64(uint64(1)<<63), v)
	v, null = p.GetValue(2)
	require.False(t, null)
	require.Equal(t, 123.45, v)
}

func TestJsonExtractConstNullPath(t *testing.T) {
	proc := testutil.NewProcess(t)

	t.Run("json_extract", func(t *testing.T) {
		vec := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"a":1}`}, []bool{false}),
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{""}, []bool{true}),
			},
			types.T_json.ToType(), newOpBuiltInJsonExtract().jsonExtract)
		require.True(t, vec.IsNull(0))
	})

	t.Run("json_extract_string", func(t *testing.T) {
		vec := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"a":"x"}`}, []bool{false}),
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{""}, []bool{true}),
			},
			types.T_varchar.ToType(), newOpBuiltInJsonExtract().jsonExtractString)
		require.True(t, vec.IsNull(0))
	})

	t.Run("json_extract_float64", func(t *testing.T) {
		vec := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"a":1}`}, []bool{false}),
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{""}, []bool{true}),
			},
			types.T_float64.ToType(), newOpBuiltInJsonExtract().jsonExtractFloat64)
		require.True(t, vec.IsNull(0))
	})
}

func TestJsonExtractPreservesJSONNull(t *testing.T) {
	proc := testutil.NewProcess(t)

	tests := []struct {
		name string
		typ  types.Type
		docs []string
	}{
		{
			name: "varchar input",
			typ:  types.T_varchar.ToType(),
			docs: []string{`{"a":null}`, `{}`, ``},
		},
		{
			name: "json input",
			typ:  types.T_json.ToType(),
			docs: []string{
				mustJsonBinaryString(t, `{"a":null}`),
				mustJsonBinaryString(t, `{}`),
				``,
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			vec := runJsonFunctionForTest(t, proc,
				[]FunctionTestInput{
					NewFunctionTestInput(test.typ, test.docs, []bool{false, false, true}),
					NewFunctionTestInput(types.T_varchar.ToType(),
						[]string{"$.a", "$.a", "$.a"}, []bool{false, false, false}),
				},
				types.T_json.ToType(), newOpBuiltInJsonExtract().jsonExtract)

			require.False(t, vec.IsNull(0))
			require.Equal(t, "null", jsonVectorRowString(t, vec, 0))
			require.True(t, vec.IsNull(1))
			require.True(t, vec.IsNull(2))
		})
	}
}

type cancelDuringExtractRows struct {
	context.Context
	cancel context.CancelFunc
	checks int
}

func (ctx *cancelDuringExtractRows) Err() error {
	ctx.checks++
	if ctx.checks == 3 {
		ctx.cancel()
	}
	return ctx.Context.Err()
}

func TestJsonExtractChecksCancellationInUnvisitedRows(t *testing.T) {
	proc := testutil.NewProcess(t)
	baseline := proc.Mp().CurrNB()
	func() {
		const rows = 129
		docs := make([]string, rows)
		nulls := make([]bool, rows)
		for i := range docs {
			docs[i] = "invalid JSON"
			nulls[i] = true
		}
		test := NewFunctionTestCase(proc, []FunctionTestInput{
			NewFunctionTestInput(types.T_text.ToType(), docs, nulls),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"$.a"}, []bool{false}),
		}, NewFunctionTestResult(types.T_json.ToType(), true, nil, nil), newOpBuiltInJsonExtract().jsonExtract)
		defer test.Free()
		require.NoError(t, test.result.PreExtendAndReset(test.fnLength))

		parent, cancel := context.WithCancel(proc.Ctx)
		defer cancel()
		proc.Ctx = &cancelDuringExtractRows{Context: parent, cancel: cancel}
		err := test.fn(test.parameters, test.result, proc, test.fnLength)
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, 64, test.result.GetResultVector().Length())
	}()
	require.Equal(t, baseline, proc.Mp().CurrNB())
}

type cancelDuringJSONQuery struct {
	context.Context
	cancel context.CancelFunc
	at     int
	checks int
}

func (ctx *cancelDuringJSONQuery) Err() error {
	ctx.checks++
	if ctx.checks == ctx.at {
		ctx.cancel()
	}
	return ctx.Context.Err()
}

func TestJsonExtractChecksCancellationInsideFinalRow(t *testing.T) {
	doc := "[" + strings.Repeat("1,", 4096) + "null]"
	for _, typ := range []types.T{types.T_text, types.T_json} {
		t.Run(typ.String(), func(t *testing.T) {
			proc := testutil.NewProcess(t)
			parent, cancel := context.WithCancel(proc.Ctx)
			defer cancel()
			ctx := &cancelDuringJSONQuery{Context: parent, cancel: cancel}
			input := doc
			if typ == types.T_text {
				// Measure this document's parser checkpoints independently.
				// Cancellation must fall after all of them, inside the query.
				_, err := bytejson.ParseFromByteSliceWithCancellation(ctx, []byte(doc))
				require.NoError(t, err)
			} else {
				input = mustJsonBinaryString(t, doc)
			}
			ctx.at, ctx.checks = ctx.checks+2+4, 0 // initial and final row checks, then query checks
			proc.Ctx = ctx
			test := NewFunctionTestCase(proc, []FunctionTestInput{
				NewFunctionTestInput(typ.ToType(), []string{input}, []bool{false}),
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"$[*]"}, []bool{false}),
			}, NewFunctionTestResult(types.T_json.ToType(), true, nil, nil), newOpBuiltInJsonExtract().jsonExtract)
			defer test.Free()
			require.NoError(t, test.result.PreExtendAndReset(test.fnLength))
			err := test.fn(test.parameters, test.result, proc, test.fnLength)
			require.ErrorIs(t, err, context.Canceled)
			require.Zero(t, test.result.GetResultVector().Length())
		})
	}
}

func TestJsonExtractMultiplePathsPreserveJSONNull(t *testing.T) {
	proc := testutil.NewProcess(t)
	vec := runJsonFunctionForTest(t, proc,
		[]FunctionTestInput{
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{`{"a":null,"b":1}`, `{"a":null}`}, []bool{false, false}),
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{"$.a", "$.a"}, []bool{false, false}),
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{"$.b", "$.missing"}, []bool{false, false}),
		},
		types.T_json.ToType(), newOpBuiltInJsonExtract().jsonExtract)

	require.False(t, vec.IsNull(0))
	require.Equal(t, "[null, 1]", jsonVectorRowString(t, vec, 0))
	require.False(t, vec.IsNull(1))
	require.Equal(t, "[null]", jsonVectorRowString(t, vec, 1))
}

func TestJsonExtractWildcardPreservesJSONNull(t *testing.T) {
	proc := testutil.NewProcess(t)
	tests := []struct {
		name string
		typ  types.Type
		doc  string
	}{
		{name: "varchar input", typ: types.T_varchar.ToType(), doc: `{"items":[null,1]}`},
		{name: "json input", typ: types.T_json.ToType(), doc: mustJsonBinaryString(t, `{"items":[null,1]}`)},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			vec := runJsonFunctionForTest(t, proc,
				[]FunctionTestInput{
					NewFunctionTestInput(test.typ, []string{test.doc}, []bool{false}),
					NewFunctionTestInput(types.T_varchar.ToType(), []string{"$.items[*]"}, []bool{false}),
				},
				types.T_json.ToType(), newOpBuiltInJsonExtract().jsonExtract)

			require.False(t, vec.IsNull(0))
			require.Equal(t, "[null, 1]", jsonVectorRowString(t, vec, 0))
		})
	}
}

func TestJsonExtractAutowrapsJSONNullIndexZero(t *testing.T) {
	proc := testutil.NewProcess(t)
	tests := []struct {
		name string
		doc  string
		path string
	}{
		{name: "root null", doc: `null`, path: `$[0]`},
		{name: "nested null", doc: `{"a":null}`, path: `$.a[0]`},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			vec := runJsonFunctionForTest(t, proc,
				[]FunctionTestInput{
					NewFunctionTestInput(types.T_varchar.ToType(), []string{test.doc}, []bool{false}),
					NewFunctionTestInput(types.T_varchar.ToType(), []string{test.path}, []bool{false}),
				},
				types.T_json.ToType(), newOpBuiltInJsonExtract().jsonExtract)

			require.False(t, vec.IsNull(0))
			require.Equal(t, "null", jsonVectorRowString(t, vec, 0))
		})
	}
}

func TestJsonExtractPreservesSingleMatchMultiValuePathArray(t *testing.T) {
	proc := testutil.NewProcess(t)
	tests := []struct {
		name     string
		doc      string
		path     string
		expected string
	}{
		{name: "scalar range", doc: `1`, path: `$[0 to 0]`, expected: `[1]`},
		{name: "index wildcard", doc: `[null]`, path: `$[*]`, expected: `[null]`},
		{name: "range", doc: `[null]`, path: `$[0 to 0]`, expected: `[null]`},
		{name: "key wildcard", doc: `{"a":null}`, path: `$.*`, expected: `[null]`},
		{name: "recursive descent", doc: `{"a":null}`, path: `$**.a`, expected: `[null]`},
		{name: "empty object range", doc: `{}`, path: `$[0 to 0]`, expected: `[{}]`},
		{name: "object last range", doc: `{"a":1,"b":2}`, path: `$[last to last]`, expected: `[{"a":1,"b":2}]`},
		{name: "object last range then key", doc: `{"a":null,"b":2}`, path: `$[last to last].a`, expected: `[null]`},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			vec := runJsonFunctionForTest(t, proc,
				[]FunctionTestInput{
					NewFunctionTestInput(types.T_varchar.ToType(), []string{test.doc}, []bool{false}),
					NewFunctionTestInput(types.T_varchar.ToType(), []string{test.path}, []bool{false}),
				},
				types.T_json.ToType(), newOpBuiltInJsonExtract().jsonExtract)

			require.False(t, vec.IsNull(0))
			require.JSONEq(t, test.expected, jsonVectorRowString(t, vec, 0))
		})
	}
}

func TestJsonExtractEmptyArrayRangeReturnsSQLNull(t *testing.T) {
	proc := testutil.NewProcess(t)
	tests := []struct {
		name string
		doc  string
		path string
	}{
		{name: "root numeric range", doc: `[]`, path: `$[0 to 0]`},
		{name: "root last range", doc: `[]`, path: `$[last to last]`},
		{name: "nested numeric range", doc: `{"a":[]}`, path: `$.a[0 to 0]`},
		{name: "nested last range", doc: `{"a":[]}`, path: `$.a[last to last]`},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			vec := runJsonFunctionForTest(t, proc,
				[]FunctionTestInput{
					NewFunctionTestInput(types.T_varchar.ToType(), []string{test.doc}, []bool{false}),
					NewFunctionTestInput(types.T_varchar.ToType(), []string{test.path}, []bool{false}),
				},
				types.T_json.ToType(), newOpBuiltInJsonExtract().jsonExtract)

			require.True(t, vec.IsNull(0))
		})
	}
}

func TestJsonExtractArrayRangeOverlap(t *testing.T) {
	proc := testutil.NewProcess(t)
	tests := []struct {
		name     string
		doc      string
		path     string
		expected string
		sqlNull  bool
	}{
		{name: "json null right of array", doc: `[null]`, path: `$[1 to 1]`, sqlNull: true},
		{name: "right of array", doc: `[0,1,2]`, path: `$[5 to 6]`, sqlNull: true},
		{name: "left of array", doc: `[0,1,2]`, path: `$[last-8 to last-7]`, sqlNull: true},
		{name: "overlap right edge", doc: `[0,1,2]`, path: `$[2 to 6]`, expected: `[2]`},
		{name: "overlap left edge", doc: `[0,1,2]`, path: `$[last-8 to last-2]`, expected: `[0]`},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			vec := runJsonFunctionForTest(t, proc,
				[]FunctionTestInput{
					NewFunctionTestInput(types.T_varchar.ToType(), []string{test.doc}, []bool{false}),
					NewFunctionTestInput(types.T_varchar.ToType(), []string{test.path}, []bool{false}),
				},
				types.T_json.ToType(), newOpBuiltInJsonExtract().jsonExtract)

			require.Equal(t, test.sqlNull, vec.IsNull(0))
			if !test.sqlNull {
				require.JSONEq(t, test.expected, jsonVectorRowString(t, vec, 0))
			}
		})
	}
}

func TestJsonExtractConstNullPathAfterNonSimplePath(t *testing.T) {
	proc := testutil.NewProcess(t)
	op := newOpBuiltInJsonExtract()

	checkFunction(t, proc, op.jsonExtractString,
		wantFunctionError(types.T_varchar.ToType()),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{`[1,2]`}, nil),
		NewFunctionTestConstInput(types.T_varchar.ToType(), []string{`$[*]`}, nil),
	)

	vec := runJsonFunctionForTest(t, proc,
		[]FunctionTestInput{
			NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"a":"x"}`}, []bool{false}),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{""}, []bool{true}),
		},
		types.T_varchar.ToType(), op.jsonExtractString)
	require.True(t, vec.IsNull(0))
}

func TestJsonExtractStringTypedScalars(t *testing.T) {
	proc := testutil.NewProcess(t)

	tests := []struct {
		name string
		tp   bytejson.TpCode
		val  string
	}{
		{"date", bytejson.TpCodeDate, "2024-01-02"},
		{"time", bytejson.TpCodeTime, "03:04:05.123"},
		{"datetime", bytejson.TpCodeDatetime, "2024-01-02 03:04:05"},
		{"blob", bytejson.TpCodeBlob, "aGVsbG8="},
	}

	jsonInputs := make([]string, len(tests))
	paths := make([]string, len(tests))
	want := make([]string, len(tests))
	nulls := make([]bool, len(tests))
	for i, tt := range tests {
		bj, err := bytejson.CreateByteJSON([]any{newTypedByteJson(tt.tp, tt.val)})
		require.NoError(t, err, tt.name)
		data, err := bj.Marshal()
		require.NoError(t, err, tt.name)
		jsonInputs[i] = string(data)
		paths[i] = "$[0]"
		want[i] = tt.val
	}

	tc := namedCase("json_extract_string typed JSON scalars",
		NewFunctionTestResult(types.T_varchar.ToType(), false, want, nulls),
		NewFunctionTestInput(types.T_json.ToType(), jsonInputs, nulls),
		NewFunctionTestInput(types.T_varchar.ToType(), paths, nulls),
	)
	checkFunction(t, proc, newOpBuiltInJsonExtract().jsonExtractString, tc.expect, tc.inputs...)
}

func TestJsonExtractStringPreservesPayloadBoundaryQuotes(t *testing.T) {
	values := []string{"\"leading", "trailing\"", "\"both\"", "\"\"", "\"你好\""}
	docs := make([]string, len(values))
	paths := make([]string, len(values))
	nulls := make([]bool, len(values))
	for i, value := range values {
		encoded, err := json.Marshal(value)
		require.NoError(t, err)
		docs[i] = fmt.Sprintf(`{"v":%s}`, encoded)
		paths[i] = "$.v"
	}

	proc := testutil.NewProcess(t)
	checkFunction(t, proc, newOpBuiltInJsonExtract().jsonExtractString,
		NewFunctionTestResult(types.T_varchar.ToType(), false, values, nulls),
		NewFunctionTestInput(types.T_varchar.ToType(), docs, nulls),
		NewFunctionTestInput(types.T_varchar.ToType(), paths, nulls),
	)
}

func TestJsonModifyContinuesAfterNullRows(t *testing.T) {
	proc := testutil.NewProcess(t)

	t.Run("null document", func(t *testing.T) {
		vec := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{"", `{"a":1}`},
					[]bool{true, false}),
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"$.a"}, []bool{false}),
				NewFunctionTestConstInput(types.T_int64.ToType(), []int64{2}, []bool{false}),
			},
			types.T_json.ToType(), newOpBuiltInJsonSet().buildJsonSet)
		require.True(t, vec.IsNull(0))
		require.Equal(t, `{"a": 2}`, jsonVectorRowString(t, vec, 1))
	})

	t.Run("null path", func(t *testing.T) {
		vec := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{`{"a":1}`, `{"a":1}`},
					[]bool{false, false}),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"", "$.a"}, []bool{true, false}),
				NewFunctionTestConstInput(types.T_int64.ToType(), []int64{2}, []bool{false}),
			},
			types.T_json.ToType(), newOpBuiltInJsonSet().buildJsonSet)
		require.True(t, vec.IsNull(0))
		require.Equal(t, `{"a": 2}`, jsonVectorRowString(t, vec, 1))
	})
}

func TestJsonRemove(t *testing.T) {
	proc := testutil.NewProcess(t)

	t.Run("removes object array and nested values", func(t *testing.T) {
		vec := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{`{"a":1,"b":2}`, `["a",["b","c"],"d"]`, `{"a":{"b":1,"c":2},"d":3}`},
					[]bool{false, false, false}),
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{"$.a", "$[1]", "$.a.b"},
					[]bool{false, false, false}),
			},
			types.T_json.ToType(), newOpBuiltInJsonRemove().buildJsonRemove)

		require.Equal(t, `{"b": 2}`, jsonVectorRowString(t, vec, 0))
		require.Equal(t, `["a", "d"]`, jsonVectorRowString(t, vec, 1))
		require.Equal(t, `{"a": {"c": 2}, "d": 3}`, jsonVectorRowString(t, vec, 2))
	})

	t.Run("missing path is noop and paths are applied left to right", func(t *testing.T) {
		vec := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{`{"a":1}`, `["a","b","c","d"]`},
					[]bool{false, false}),
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{"$.b", "$[1]"},
					[]bool{false, false}),
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{"$.a.b", "$[1]"},
					[]bool{false, false}),
			},
			types.T_json.ToType(), newOpBuiltInJsonRemove().buildJsonRemove)

		require.Equal(t, `{"a": 1}`, jsonVectorRowString(t, vec, 0))
		require.Equal(t, `["a", "d"]`, jsonVectorRowString(t, vec, 1))
	})

	t.Run("mysql array index boundaries", func(t *testing.T) {
		vec := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{`[1,2,3]`, `[1,2,3]`, `[1,2,3]`, `[1,2,3]`},
					[]bool{false, false, false, false}),
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{"$[0]", "$[1]", "$[2]", "$[3]"},
					[]bool{false, false, false, false}),
			},
			types.T_json.ToType(), newOpBuiltInJsonRemove().buildJsonRemove)

		require.Equal(t, `[2, 3]`, jsonVectorRowString(t, vec, 0))
		require.Equal(t, `[1, 3]`, jsonVectorRowString(t, vec, 1))
		require.Equal(t, `[1, 2]`, jsonVectorRowString(t, vec, 2))
		require.Equal(t, `[1, 2, 3]`, jsonVectorRowString(t, vec, 3))
	})

	t.Run("json typed input", func(t *testing.T) {
		vec := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_json.ToType(),
					[]string{mustJsonBinaryString(t, `{"a":1,"b":[2,3]}`)},
					[]bool{false}),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"$.b[0]"}, []bool{false}),
			},
			types.T_json.ToType(), newOpBuiltInJsonRemove().buildJsonRemove)

		require.Equal(t, `{"a": 1, "b": [3]}`, jsonVectorRowString(t, vec, 0))
	})

	t.Run("array index zero autowrap", func(t *testing.T) {
		vec := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{`{"a":1,"b":2}`, `{"a":1,"b":2}`, `1`},
					[]bool{false, false, false}),
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{"$.a[0]", "$[0].a", "$[0]"},
					[]bool{false, false, false}),
			},
			types.T_json.ToType(), newOpBuiltInJsonRemove().buildJsonRemove)

		require.Equal(t, `{"b": 2}`, jsonVectorRowString(t, vec, 0))
		require.Equal(t, `{"b": 2}`, jsonVectorRowString(t, vec, 1))
		require.Equal(t, `1`, jsonVectorRowString(t, vec, 2))
	})

	t.Run("mysql nested and multi path examples", func(t *testing.T) {
		vec := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{
						`[ { "a": true }, { "b": false }, { "c": null }, { "a": null } ]`,
						`{"a":"foo","b":[true,{"c":123}]}`,
						`{"a":"foo","b":[true,{"c":123,"d":456}]}`,
						`{"a":"foo","b":[true,{"c":123,"d":456}]}`,
						`123`,
					},
					[]bool{false, false, false, false, false}),
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{"$[0].a", "$.b[1]", "$.b[1].c", "$.b[1].e", "$.a"},
					[]bool{false, false, false, false, false}),
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{"$[2].c", "$.missing", "$.missing", "$.missing", "$.missing"},
					[]bool{false, false, false, false, false}),
			},
			types.T_json.ToType(), newOpBuiltInJsonRemove().buildJsonRemove)

		require.Equal(t, `[{}, {"b": false}, {}, {"a": null}]`, jsonVectorRowString(t, vec, 0))
		require.Equal(t, `{"a": "foo", "b": [true]}`, jsonVectorRowString(t, vec, 1))
		require.Equal(t, `{"a": "foo", "b": [true, {"d": 456}]}`, jsonVectorRowString(t, vec, 2))
		require.Equal(t, `{"a": "foo", "b": [true, {"c": 123, "d": 456}]}`, jsonVectorRowString(t, vec, 3))
		require.Equal(t, `123`, jsonVectorRowString(t, vec, 4))
	})

	t.Run("mysql deep autowrap", func(t *testing.T) {
		vec := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{
						`{}`,
						`[]`,
						`{"a":{"b":1,"c":2}}`,
						`[{"a":[{"b":1,"c":2},123]},456]`,
					},
					[]bool{false, false, false, false}),
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"$[0][0].a[0][0].b"}, []bool{false}),
			},
			types.T_json.ToType(), newOpBuiltInJsonRemove().buildJsonRemove)

		require.Equal(t, `{}`, jsonVectorRowString(t, vec, 0))
		require.Equal(t, `[]`, jsonVectorRowString(t, vec, 1))
		require.Equal(t, `{"a": {"c": 2}}`, jsonVectorRowString(t, vec, 2))
		require.Equal(t, `[{"a": [{"c": 2}, 123]}, 456]`, jsonVectorRowString(t, vec, 3))
	})

	t.Run("quoted star is object key", func(t *testing.T) {
		vec := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{`{"*":1,"a":2}`},
					[]bool{false}),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{`$."*"`}, []bool{false}),
			},
			types.T_json.ToType(), newOpBuiltInJsonRemove().buildJsonRemove)

		require.Equal(t, `{"a": 2}`, jsonVectorRowString(t, vec, 0))
	})
}

func TestJsonRemoveNullAndInvalidPaths(t *testing.T) {
	proc := testutil.NewProcess(t)

	t.Run("null document and null path return null", func(t *testing.T) {
		vec := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{"", `{"a":1}`, `{"a":1}`},
					[]bool{true, false, false}),
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{"$.a", "", "$.a"},
					[]bool{false, true, false}),
			},
			types.T_json.ToType(), newOpBuiltInJsonRemove().buildJsonRemove)

		require.True(t, vec.IsNull(0))
		require.True(t, vec.IsNull(1))
		require.Equal(t, `{}`, jsonVectorRowString(t, vec, 2))
	})

	t.Run("null path after prior path returns null", func(t *testing.T) {
		vec := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{`[1,{"a":true,"b":false,"c":null},5]`, `[1,{"a":true,"b":false,"c":null},5]`},
					[]bool{false, false}),
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"$[1]"}, []bool{false}),
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{"$[2]", ""},
					[]bool{false, true}),
			},
			types.T_json.ToType(), newOpBuiltInJsonRemove().buildJsonRemove)

		require.Equal(t, `[1, 5]`, jsonVectorRowString(t, vec, 0))
		require.True(t, vec.IsNull(1))
	})

	t.Run("json null document remains json null", func(t *testing.T) {
		vec := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{`null`, `null`},
					[]bool{false, false}),
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{"$[0]", "$.missing"},
					[]bool{false, false}),
			},
			types.T_json.ToType(), newOpBuiltInJsonRemove().buildJsonRemove)

		require.False(t, vec.IsNull(0))
		require.Equal(t, `null`, jsonVectorRowString(t, vec, 0))
		require.False(t, vec.IsNull(1))
		require.Equal(t, `null`, jsonVectorRowString(t, vec, 1))
	})

	for _, pathStr := range []string{"$", "$.*", "$**.a"} {
		t.Run(fmt.Sprintf("rejects path %s", pathStr), func(t *testing.T) {
			tc := namedCase("json_remove rejects invalid modify path",
				wantFunctionError(types.T_json.ToType()),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"a":1}`}, nil),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{pathStr}, nil),
			)
			checkFunction(t, proc, newOpBuiltInJsonRemove().buildJsonRemove, tc.expect, tc.inputs...)
		})
	}
}

func TestJsonRemoveCheckFn(t *testing.T) {
	ctx := context.Background()
	_, err := GetFunctionByName(ctx, "json_remove", []types.Type{
		types.T_json.ToType(),
		types.T_varchar.ToType(),
	})
	require.NoError(t, err)

	_, err = GetFunctionByName(ctx, "json_remove", []types.Type{
		types.T_json.ToType(),
	})
	require.Error(t, err)

	_, err = GetFunctionByName(ctx, "json_remove", []types.Type{
		types.T_json.ToType(),
		types.T_json.ToType(),
	})
	require.Error(t, err)

	_, err = GetFunctionByName(ctx, "json_remove", []types.Type{
		types.T_int64.ToType(),
		types.T_varchar.ToType(),
	})
	require.Error(t, err)

	_, err = GetFunctionByName(ctx, "json_remove", []types.Type{
		types.T_varchar.ToType(),
		types.T_int64.ToType(),
	})
	require.Error(t, err)

	mustResolveFunction(t, ctx, "json_remove", []types.Type{
		types.T_any.ToType(),
		types.T_varchar.ToType(),
	})

	mustResolveFunction(t, ctx, "json_remove", []types.Type{
		types.T_varchar.ToType(),
		types.T_any.ToType(),
	})
}

func TestJsonMergeCheckFn(t *testing.T) {
	ctx := context.Background()
	for _, fn := range []string{"json_merge", "json_merge_patch", "json_merge_preserve"} {
		_, err := GetFunctionByName(ctx, fn, []types.Type{
			types.T_json.ToType(),
			types.T_varchar.ToType(),
		})
		require.NoError(t, err, fn)

		_, err = GetFunctionByName(ctx, fn, []types.Type{types.T_json.ToType()})
		require.Error(t, err, fn)

		_, err = GetFunctionByName(ctx, fn, []types.Type{
			types.T_int64.ToType(),
			types.T_varchar.ToType(),
		})
		require.Error(t, err, fn)

		mustResolveFunction(t, ctx, fn, []types.Type{
			types.T_any.ToType(),
			types.T_varchar.ToType(),
		})
	}

	alias := mustResolveFunction(t, ctx, "json_merge", []types.Type{
		types.T_json.ToType(),
		types.T_varchar.ToType(),
	})
	preserve := mustResolveFunction(t, ctx, "json_merge_preserve", []types.Type{
		types.T_json.ToType(),
		types.T_varchar.ToType(),
	})
	require.Equal(t, preserve.GetEncodedOverloadID(), alias.GetEncodedOverloadID())
}

func TestJsonMerge(t *testing.T) {
	proc := testutil.NewProcess(t)

	t.Run("patch follows RFC 7396 and preserves MySQL null state", func(t *testing.T) {
		vec := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{`{"a":1,"nested":{"keep":1,"remove":2}}`, ``, `{"a":1}`, `{"a":1}`},
					[]bool{false, true, false, false}),
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{`{"b":2,"nested":{"remove":null,"add":3}}`, `[1,2]`, ``, ``},
					[]bool{false, false, true, true}),
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{`{}`, `[1,2]`, `{"b":2}`, `2`},
					[]bool{false, false, false, false}),
			},
			types.T_json.ToType(), newOpBuiltInJsonMerge().buildJsonMergePatch)

		require.Equal(t, `{"a": 1, "b": 2, "nested": {"add": 3, "keep": 1}}`, jsonVectorRowString(t, vec, 0))
		require.Equal(t, `[1, 2]`, jsonVectorRowString(t, vec, 1))
		require.True(t, vec.IsNull(2))
		require.Equal(t, `2`, jsonVectorRowString(t, vec, 3))
	})

	t.Run("preserve merges recursively and SQL null remains null", func(t *testing.T) {
		vec := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_json.ToType(),
					[]string{mustJsonBinaryString(t, `{"a":{"x":1},"array":[1]}`), mustJsonBinaryString(t, `{"a":1}`)},
					[]bool{false, false}),
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{`{"a":{"y":2},"array":[2],"value":null}`, ``},
					[]bool{false, true}),
			},
			types.T_json.ToType(), newOpBuiltInJsonMerge().buildJsonMergePreserve)

		require.Equal(t, `{"a": {"x": 1, "y": 2}, "array": [1, 2], "value": null}`, jsonVectorRowString(t, vec, 0))
		require.True(t, vec.IsNull(1))
	})

	t.Run("json literal null is a non-null JSON result", func(t *testing.T) {
		vec := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"a":"foo"}`}, []bool{false}),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{`null`}, []bool{false}),
			},
			types.T_json.ToType(), newOpBuiltInJsonMerge().buildJsonMergePatch)

		require.False(t, vec.IsNull(0))
		require.Equal(t, `null`, jsonVectorRowString(t, vec, 0))
	})
}

func TestJsonMergeDepthValidation(t *testing.T) {
	proc := testutil.NewProcess(t)
	overDepthArray := `[` + nestedJSONMergeObject(100, `1`) + `]`
	overDepthObject := nestedJSONMergeObject(101, `1`)

	t.Run("final non-object replacement is rejected", func(t *testing.T) {
		testCase := NewFunctionTestCase(
			proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{`{}`}, nil),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{overDepthArray}, nil),
			},
			NewFunctionTestResult(types.T_json.ToType(), true, nil, nil),
			newOpBuiltInJsonMerge().buildJsonMergePatch,
		)
		defer testCase.Free()
		require.NoError(t, testCase.result.PreExtendAndReset(testCase.fnLength))
		err := testCase.fn(
			testCase.parameters,
			testCase.result,
			testCase.proc,
			testCase.fnLength,
		)
		require.ErrorContains(t, err, "json document nesting depth exceeds 100")
	})

	tests := []struct {
		name   string
		fn     executeLogicOfOverload
		inputs []FunctionTestInput
	}{
		{
			name: "patch rejects over-depth target before scalar replacement",
			fn:   newOpBuiltInJsonMerge().buildJsonMergePatch,
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{overDepthObject}, nil),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{`1`}, nil),
			},
		},
		{
			name: "patch validates object while target is unknown",
			fn:   newOpBuiltInJsonMerge().buildJsonMergePatch,
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{``}, []bool{true}),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{overDepthObject}, nil),
			},
		},
		{
			name: "preserve validates argument before following SQL null",
			fn:   newOpBuiltInJsonMerge().buildJsonMergePreserve,
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{overDepthObject}, nil),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{``}, []bool{true}),
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			testCase := NewFunctionTestCase(
				proc,
				tt.inputs,
				NewFunctionTestResult(types.T_json.ToType(), true, nil, nil),
				tt.fn,
			)
			defer testCase.Free()
			require.NoError(t, testCase.result.PreExtendAndReset(testCase.fnLength))
			err := testCase.fn(
				testCase.parameters,
				testCase.result,
				testCase.proc,
				testCase.fnLength,
			)
			require.ErrorContains(t, err, "json document nesting depth exceeds 100")
		})
	}
}

func TestJsonSetCheckFn(t *testing.T) {
	ctx := context.Background()
	_, err := GetFunctionByName(ctx, "json_set", []types.Type{
		types.T_json.ToType(),
		types.T_varchar.ToType(),
		types.T_json.ToType(),
	})
	require.NoError(t, err)

	_, err = GetFunctionByName(ctx, "json_set", []types.Type{
		types.T_json.ToType(),
		types.T_varchar.ToType(),
		types.T_int64.ToType(),
		types.T_varchar.ToType(),
	})
	require.Error(t, err)

	_, err = GetFunctionByName(ctx, "json_set", []types.Type{
		types.T_json.ToType(),
		types.T_json.ToType(),
		types.T_int64.ToType(),
	})
	require.Error(t, err)
}

func TestJsonArrayAppend(t *testing.T) {
	proc := testutil.NewProcess(t)

	t.Run("string document", func(t *testing.T) {
		vec := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{
					`{"arr":[1,2]}`,
					`{"value":1}`,
					`{"arr":[1]}`,
					`{"a":1}`,
				}, nil),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{
					"$.arr", "$.value", "$.missing", "$",
				}, nil),
				NewFunctionTestConstInput(types.T_int64.ToType(), []int64{3}, nil),
			},
			types.T_json.ToType(), newOpBuiltInJsonSet().buildJsonArrayAppend)

		require.Equal(t, `{"arr": [1, 2, 3]}`, jsonVectorRowString(t, vec, 0))
		require.Equal(t, `{"value": [1, 3]}`, jsonVectorRowString(t, vec, 1))
		require.Equal(t, `{"arr": [1]}`, jsonVectorRowString(t, vec, 2))
		require.Equal(t, `[{"a": 1}, 3]`, jsonVectorRowString(t, vec, 3))
	})

	t.Run("json document and left to right pairs", func(t *testing.T) {
		vec := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_json.ToType(),
					[]string{mustJsonBinaryString(t, `{"arr":[]}`)}, nil),
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"$.arr"}, nil),
				NewFunctionTestConstInput(types.T_int64.ToType(), []int64{1}, nil),
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"$.arr"}, nil),
				NewFunctionTestConstInput(types.T_int64.ToType(), []int64{2}, nil),
			},
			types.T_json.ToType(), newOpBuiltInJsonSet().buildJsonArrayAppend)

		require.Equal(t, `{"arr": [1, 2]}`, jsonVectorRowString(t, vec, 0))
	})

	t.Run("sql null value and json null document", func(t *testing.T) {
		vec := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{
					`{"arr":[]}`,
					`null`,
				}, nil),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{
					"$.arr",
					"$.missing",
				}, nil),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{0, 2}, []bool{true, false}),
			},
			types.T_json.ToType(), newOpBuiltInJsonSet().buildJsonArrayAppend)

		require.True(t, vec.IsNull(0))
		require.False(t, vec.IsNull(1))
		require.Equal(t, `null`, jsonVectorRowString(t, vec, 1))
	})

	t.Run("rejects wildcard paths", func(t *testing.T) {
		tc := namedCase("json_array_append rejects wildcard path",
			wantFunctionError(types.T_json.ToType()),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"arr":[1]}`}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"$.*"}, nil),
			NewFunctionTestInput(types.T_int64.ToType(), []int64{2}, nil),
		)
		checkFunction(t, proc, newOpBuiltInJsonSet().buildJsonArrayAppend, tc.expect, tc.inputs...)
	})
}

func TestJsonArrayAppendCheckFn(t *testing.T) {
	ctx := context.Background()
	resolved, err := GetFunctionByName(ctx, "json_array_append", []types.Type{
		types.T_json.ToType(),
		types.T_varchar.ToType(),
		types.T_int64.ToType(),
	})
	require.NoError(t, err)
	require.Equal(t, int32(JSON_ARRAY_APPEND), resolved.fid)
	require.Equal(t, types.T_json, resolved.retType.Oid)

	mustResolveFunction(t, ctx, "json_array_append", []types.Type{
		types.T_varchar.ToType(),
		types.T_varchar.ToType(),
		types.T_any.ToType(),
	})

	_, err = GetFunctionByName(ctx, "json_array_append", []types.Type{
		types.T_json.ToType(),
		types.T_varchar.ToType(),
	})
	require.Error(t, err)

	_, err = GetFunctionByName(ctx, "json_array_append", []types.Type{
		types.T_json.ToType(),
		types.T_json.ToType(),
		types.T_int64.ToType(),
	})
	require.Error(t, err)
}

func TestJsonArrayInsert(t *testing.T) {
	proc := testutil.NewProcess(t)

	t.Run("strict parent lookup text and binary JSON", func(t *testing.T) {
		for _, tc := range []struct {
			doc, path, want string
		}{
			{`{"a":[1,2]}`, "$[0].a[1]", `{"a": [1, 2]}`},
			{`{"a":[1,2]}`, "$[last].a[1]", `{"a": [1, 2]}`},
			{`{"o":{"a":[1,2]}}`, "$.o[0].a[1]", `{"o": {"a": [1, 2]}}`},
			{`[{"a":[1,2]}]`, "$[0].a[1]", `[{"a": [1, 9, 2]}]`},
			{`{"a":[1,2]}`, "$.a[1]", `{"a": [1, 9, 2]}`},
		} {
			for _, typ := range []types.Type{types.T_varchar.ToType(), types.T_json.ToType()} {
				doc := tc.doc
				if typ.Oid == types.T_json {
					doc = mustJsonBinaryString(t, doc)
				}
				vec := runJsonFunctionForTest(t, proc, []FunctionTestInput{
					NewFunctionTestInput(typ, []string{doc}, nil),
					NewFunctionTestConstInput(types.T_varchar.ToType(), []string{tc.path}, nil),
					NewFunctionTestConstInput(types.T_int64.ToType(), []int64{9}, nil),
				}, types.T_json.ToType(), newOpBuiltInJsonSet().buildJsonArrayInsert)
				require.Equal(t, tc.want, jsonVectorRowString(t, vec, 0), tc.path)
			}
		}
	})

	t.Run("insert paths and left to right pairs", func(t *testing.T) {
		vec := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{
					`{"arr":[1,2,3]}`,
					`{"arr":[1,2]}`,
					`{"arr":[1,2]}`,
					`{"value":1}`,
				}, nil),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{
					"$.arr[1]",
					"$.arr[last]",
					"$.arr[last-5]",
					"$.value[0]",
				}, nil),
				NewFunctionTestConstInput(types.T_int64.ToType(), []int64{9}, nil),
			},
			types.T_json.ToType(), newOpBuiltInJsonSet().buildJsonArrayInsert)

		require.Equal(t, `{"arr": [1, 9, 2, 3]}`, jsonVectorRowString(t, vec, 0))
		require.Equal(t, `{"arr": [1, 9, 2]}`, jsonVectorRowString(t, vec, 1))
		require.Equal(t, `{"arr": [9, 1, 2]}`, jsonVectorRowString(t, vec, 2))
		require.Equal(t, `{"value": 1}`, jsonVectorRowString(t, vec, 3))
	})

	t.Run("missing parents and SQL NULL value", func(t *testing.T) {
		vec := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{
					`{"arr":[1]}`,
					`{"arr":[1]}`,
					`null`,
				}, nil),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{
					"$.missing[0]",
					"$.arr[0]",
					"$.arr[0]",
				}, []bool{false, false, true}),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{9, 9, 9}, []bool{false, false, true}),
			},
			types.T_json.ToType(), newOpBuiltInJsonSet().buildJsonArrayInsert)

		require.Equal(t, `{"arr": [1]}`, jsonVectorRowString(t, vec, 0))
		require.Equal(t, `{"arr": [9, 1]}`, jsonVectorRowString(t, vec, 1))
		require.True(t, vec.IsNull(2))
	})

	t.Run("SQL NULL value becomes JSON null", func(t *testing.T) {
		vec := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"arr":[1]}`}, nil),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"$.arr[0]"}, nil),
				NewFunctionTestConstInput(types.T_int64.ToType(), []int64{0}, []bool{true}),
			},
			types.T_json.ToType(), newOpBuiltInJsonSet().buildJsonArrayInsert)

		require.False(t, vec.IsNull(0))
		require.Equal(t, `{"arr": [null, 1]}`, jsonVectorRowString(t, vec, 0))
	})

	t.Run("later SQL NULL value preserves earlier insertion", func(t *testing.T) {
		vec := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"arr":[1]}`}, nil),
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"$.arr[0]"}, nil),
				NewFunctionTestConstInput(types.T_int64.ToType(), []int64{9}, nil),
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"$.arr[0]"}, nil),
				NewFunctionTestConstInput(types.T_int64.ToType(), []int64{0}, []bool{true}),
			},
			types.T_json.ToType(), newOpBuiltInJsonSet().buildJsonArrayInsert)

		require.False(t, vec.IsNull(0))
		require.Equal(t, `{"arr": [null, 9, 1]}`, jsonVectorRowString(t, vec, 0))
	})

	t.Run("JSON null value remains a JSON value", func(t *testing.T) {
		vec := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"arr":[1]}`}, nil),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"$.arr[0]"}, nil),
				NewFunctionTestInput(types.T_json.ToType(), []string{mustJsonBinaryString(t, `null`)}, nil),
			},
			types.T_json.ToType(), newOpBuiltInJsonSet().buildJsonArrayInsert)

		require.False(t, vec.IsNull(0))
		require.Equal(t, `{"arr": [null, 1]}`, jsonVectorRowString(t, vec, 0))
	})

	t.Run("nullable column values do not contaminate adjacent rows", func(t *testing.T) {
		vec := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"arr":[1]}`, `{"arr":[1]}`, `{"arr":[1]}`}, nil),
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"$.arr[0]"}, nil),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{9, 0, 8}, []bool{false, true, false}),
			},
			types.T_json.ToType(), newOpBuiltInJsonSet().buildJsonArrayInsert)

		for row, want := range []string{`{"arr": [9, 1]}`, `{"arr": [null, 1]}`, `{"arr": [8, 1]}`} {
			require.False(t, vec.IsNull(uint64(row)))
			require.Equal(t, want, jsonVectorRowString(t, vec, uint64(row)))
		}
	})

	t.Run("SQL NULL value keeps no-op documents", func(t *testing.T) {
		for _, typ := range []types.Type{types.T_varchar.ToType(), types.T_json.ToType()} {
			for _, tc := range []struct{ doc, path, want string }{
				{`{"arr":[1]}`, "$.missing[0]", `{"arr": [1]}`},
				{`{"value":1}`, "$.value[0]", `{"value": 1}`},
				{`null`, "$[0]", `null`},
			} {
				doc := tc.doc
				if typ.Oid == types.T_json {
					doc = mustJsonBinaryString(t, doc)
				}
				vec := runJsonFunctionForTest(t, proc, []FunctionTestInput{
					NewFunctionTestInput(typ, []string{doc}, nil),
					NewFunctionTestConstInput(types.T_varchar.ToType(), []string{tc.path}, nil),
					NewFunctionTestConstInput(types.T_int64.ToType(), []int64{0}, []bool{true}),
				}, types.T_json.ToType(), newOpBuiltInJsonSet().buildJsonArrayInsert)
				require.False(t, vec.IsNull(0))
				require.Equal(t, tc.want, jsonVectorRowString(t, vec, 0), tc.path)
			}
		}
	})

	t.Run("SQL NULL value does not suppress invalid inputs", func(t *testing.T) {
		for _, tc := range []struct{ name, doc, path string }{
			{"invalid document", "not json", "$[0]"},
			{"root path", `[1]`, "$"},
			{"member terminal", `{"arr":[1]}`, "$.arr"},
			{"wildcard", `{"arr":[1]}`, "$.arr[*]"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				fcTC := NewFunctionTestCase(proc, []FunctionTestInput{
					NewFunctionTestInput(types.T_varchar.ToType(), []string{tc.doc}, nil),
					NewFunctionTestConstInput(types.T_varchar.ToType(), []string{tc.path}, nil),
					NewFunctionTestConstInput(types.T_int64.ToType(), []int64{0}, []bool{true}),
				}, NewFunctionTestResult(types.T_json.ToType(), true, nil, nil), newOpBuiltInJsonSet().buildJsonArrayInsert)
				t.Cleanup(fcTC.Free)
				s, info := fcTC.Run()
				require.True(t, s, info)
			})
		}
	})

	t.Run("JSON null document remains JSON null on no-op", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			typ  types.Type
			doc  string
		}{
			{name: "text document", typ: types.T_varchar.ToType(), doc: `null`},
			{name: "typed JSON document", typ: types.T_json.ToType(), doc: mustJsonBinaryString(t, `null`)},
		} {
			t.Run(tc.name, func(t *testing.T) {
				vec := runJsonFunctionForTest(t, proc,
					[]FunctionTestInput{
						NewFunctionTestInput(tc.typ, []string{tc.doc}, nil),
						NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"$[0]"}, nil),
						NewFunctionTestConstInput(types.T_int64.ToType(), []int64{9}, nil),
					},
					types.T_json.ToType(), newOpBuiltInJsonSet().buildJsonArrayInsert)

				require.False(t, vec.IsNull(0))
				require.Equal(t, `null`, jsonVectorRowString(t, vec, 0))
			})
		}
	})

	t.Run("invalid terminal path", func(t *testing.T) {
		tc := namedCase("json_array_insert requires an array index terminal",
			wantFunctionError(types.T_json.ToType()),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"arr":[1]}`}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"$.arr"}, nil),
			NewFunctionTestInput(types.T_int64.ToType(), []int64{2}, nil),
		)
		fcTC := NewFunctionTestCase(proc, tc.inputs, tc.expect, newOpBuiltInJsonSet().buildJsonArrayInsert)
		t.Cleanup(fcTC.Free)
		s, info := fcTC.Run()
		require.True(t, s, info)
	})
}

func TestJsonArrayInsertCheckFn(t *testing.T) {
	ctx := context.Background()
	resolved, err := GetFunctionByName(ctx, "json_array_insert", []types.Type{
		types.T_json.ToType(),
		types.T_varchar.ToType(),
		types.T_int64.ToType(),
	})
	require.NoError(t, err)
	require.Equal(t, int32(JSON_ARRAY_INSERT), resolved.fid)
	require.Equal(t, types.T_json, resolved.retType.Oid)

	_, err = GetFunctionByName(ctx, "json_array_insert", []types.Type{
		types.T_json.ToType(),
		types.T_varchar.ToType(),
	})
	require.Error(t, err)
}

func TestJsonContainsCheckFn(t *testing.T) {
	ctx := context.Background()

	_, err := GetFunctionByName(ctx, "json_contains", []types.Type{
		types.T_json.ToType(),
		types.T_json.ToType(),
	})
	require.NoError(t, err)

	mustResolveFunction(t, ctx, "json_contains", []types.Type{
		types.T_varchar.ToType(),
		types.T_varchar.ToType(),
		types.T_varchar.ToType(),
	})

	_, err = GetFunctionByName(ctx, "json_contains", []types.Type{
		types.T_json.ToType(),
	})
	require.Error(t, err)

	_, err = GetFunctionByName(ctx, "json_contains", []types.Type{
		types.T_json.ToType(),
		types.T_json.ToType(),
		types.T_json.ToType(),
	})
	require.Error(t, err)
}

func TestJsonContainsPathCheckFn(t *testing.T) {
	ctx := context.Background()

	_, err := GetFunctionByName(ctx, "json_contains_path", []types.Type{
		types.T_json.ToType(),
		types.T_varchar.ToType(),
		types.T_varchar.ToType(),
	})
	require.NoError(t, err)

	mustResolveFunction(t, ctx, "json_contains_path", []types.Type{
		types.T_varchar.ToType(),
		types.T_varchar.ToType(),
		types.T_varchar.ToType(),
		types.T_varchar.ToType(),
	})

	_, err = GetFunctionByName(ctx, "json_contains_path", []types.Type{
		types.T_json.ToType(),
		types.T_varchar.ToType(),
	})
	require.Error(t, err)

	_, err = GetFunctionByName(ctx, "json_contains_path", []types.Type{
		types.T_json.ToType(),
		types.T_json.ToType(),
		types.T_varchar.ToType(),
	})
	require.Error(t, err)
}

func TestJsonContains(t *testing.T) {
	proc := testutil.NewProcess(t)

	t.Run("with path", func(t *testing.T) {
		tc := namedCase("json_contains with path",
			NewFunctionTestResult(types.T_int64.ToType(), false,
				[]int64{1, 1, 0, 1, 0, 0, 1, 0, 1}, []bool{false, false, false, false, false, true, false, true, false}),
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{
					`{"tags":["x","y"]}`,
					`{"a":1,"b":2,"c":{"d":4}}`,
					`{"a":1,"b":2,"c":{"d":4}}`,
					`{"a":1,"b":2,"c":{"d":4}}`,
					`{"a":1,"b":2,"c":{"d":4}}`,
					`{"a":1}`,
					`{"a":null}`,
					`{"a":1}`,
					`{"a":1}`,
				}, []bool{false, false, false, false, false, false, false, true, false}),
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{`"x"`, `1`, `1`, `{"d":4}`, `{"d":4}`, `1`, `null`, `1`, `1`}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{`$.tags`, `$.a`, `$.b`, `$.c`, `$.a`, `$.missing`, `$.a`, `$.a`, `$.a[0]`}, nil),
		)
		checkFunction(t, proc, newOpBuiltInJsonContains().jsonContains, tc.expect, tc.inputs...)
	})

	t.Run("without path", func(t *testing.T) {
		tc := namedCase("json_contains without path",
			NewFunctionTestResult(types.T_int64.ToType(), false, []int64{1, 1, 0, 1, 1}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{`[1,2,3]`, `{"a":1,"b":{"c":2}}`, `["a","b"]`, `[{"a":1},{"b":2}]`, `true`}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{`[1,3]`, `{"b":{"c":2}}`, `"c"`, `{"b":2}`, `true`}, nil),
		)
		checkFunction(t, proc, newOpBuiltInJsonContains().jsonContains, tc.expect, tc.inputs...)
	})

	t.Run("mysql json_no_table containment regressions", func(t *testing.T) {
		notNulls := make([]bool, 21)
		tc := namedCase("json_contains mysql json_no_table containment regressions",
			NewFunctionTestResult(types.T_int64.ToType(), false,
				[]int64{1, 1, 1, 1, 1, 1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 0, 0}, notNulls),
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{
					`[1,[2.0,3.0]]`,
					`[1,2,[3,[4,5]],6,7]`,
					`[1,3,5]`,
					`[{"b":4,"a":7}]`,
					`[{"b":4,"a":7},5]`,
					`[{"b":4,"a":7},5.0]`,
					`[null,1,[2,3],true,false]`,
					`[null,1,[2,3],true,false]`,
					`[true,false]`,
					`[1,2]`,
					`[1,2,[4]]`,
					`[1,2,[4,5]]`,
					`[1,2,[4,5]]`,
					`[]`,
					`[]`,
					`[]`,
					`[]`,
					`[]`,
					`{}`,
					`{}`,
					`{"a":1}`,
				}, notNulls),
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{
					`[2.0]`,
					`5`,
					`[5,3,1,5]`,
					`[{"a":7},{"b":4}]`,
					`[5,{"a":7,"b":4}]`,
					`[5,{"a":7.0E0,"b":4}]`,
					`[null,1,[3],false]`,
					`[null,1,[4],false]`,
					`[[true]]`,
					`[[1]]`,
					`{"b":2}`,
					`[1,2,3,4,5,6,7,8,9]`,
					`[111111111111111111]`,
					`{"a":1}`,
					`[1,2,3,4,5]`,
					`[1,2,3,4,{"a":1}]`,
					`{"a":[1,2,3,4,5]}`,
					`[]`,
					`{}`,
					`{"a":1}`,
					`{"a":1,"b":2}`,
				}, notNulls),
		)
		checkFunction(t, proc, newOpBuiltInJsonContains().jsonContains, tc.expect, tc.inputs...)
	})

	t.Run("numeric cross type", func(t *testing.T) {
		tc := namedCase("json_contains numeric cross type",
			NewFunctionTestResult(types.T_int64.ToType(), false, []int64{1, 1, 1, 1, 1}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{`1`, `{"a":1}`, `[1,2,3]`, `-1`, `[1,2.0,3]`}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{`1.0`, `{"a":1.0}`, `[1.0,3.0]`, `-1.0`, `[1.0,2,3.0]`}, nil),
		)
		checkFunction(t, proc, newOpBuiltInJsonContains().jsonContains, tc.expect, tc.inputs...)
	})

	t.Run("numeric exact equality", func(t *testing.T) {
		tc := namedCase("json_contains numeric exact equality",
			NewFunctionTestResult(types.T_int64.ToType(), false, []int64{0, 0, 0, 0, 1, 0, 0}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{
					`1`,
					`9007199254740993`,
					`[1]`,
					`{"a":1}`,
					`0`,
					`18446744073709551615`,
					`18446744073709551615`,
				}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{
					`1.000000009`,
					`9007199254740992.0`,
					`[1.000000009]`,
					`{"a":1.000000009}`,
					`-0.0`,
					`18446744073709551615.0`,
					`18446744073709551614.0`,
				}, nil),
		)
		checkFunction(t, proc, newOpBuiltInJsonContains().jsonContains, tc.expect, tc.inputs...)
	})

	t.Run("typed json input", func(t *testing.T) {
		tc := namedCase("json_contains typed json input",
			NewFunctionTestResult(types.T_int64.ToType(), false, []int64{1, 1, 1}, nil),
			NewFunctionTestInput(types.T_json.ToType(),
				[]string{
					mustJsonBinaryString(t, `{"a":1,"b":[1,2,3]}`),
					mustJsonBinaryString(t, `[1,2,3]`),
					mustJsonBinaryString(t, `{"a":false}`),
				}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{`1`, `[1.0,3.0]`, `false`}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{`$.a[0]`, `$`, `$.a[0]`}, nil),
		)
		checkFunction(t, proc, newOpBuiltInJsonContains().jsonContains, tc.expect, tc.inputs...)
	})

	t.Run("strict scalar type matching", func(t *testing.T) {
		tc := namedCase("json_contains strict scalar type matching",
			NewFunctionTestResult(types.T_int64.ToType(), false, []int64{0, 0, 0, 0, 0, 1, 0}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{`"1"`, `1`, `true`, `{"a":"1"}`, `{"a":1}`, `{"a":false}`, `{"a":false}`}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{`1`, `"1"`, `1`, `1`, `"1"`, `false`, `true`}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{`$`, `$`, `$`, `$.a`, `$.a`, `$.a`, `$.a`}, nil),
		)
		checkFunction(t, proc, newOpBuiltInJsonContains().jsonContains, tc.expect, tc.inputs...)
	})

	t.Run("scalar autowrap path variants", func(t *testing.T) {
		tc := namedCase("json_contains scalar autowrap path variants",
			NewFunctionTestResult(types.T_int64.ToType(), false,
				[]int64{1, 0, 1, 1, 1}, []bool{false, true, false, false, false}),
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{`1`, `1`, `{"a":true}`, `{"a":"x"}`, `{"a":[{"b":1}]}`}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{`1`, `1`, `true`, `"x"`, `1`}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{`$[0]`, `$[1]`, `$.a[0]`, `$.a[0]`, `$.a[0].b[0]`}, nil),
		)
		checkFunction(t, proc, newOpBuiltInJsonContains().jsonContains, tc.expect, tc.inputs...)
	})
}

func TestJsonContainsErrors(t *testing.T) {
	proc := testutil.NewProcess(t)

	t.Run("invalid candidate json", func(t *testing.T) {
		tc := namedCase("json_contains invalid candidate",
			wantFunctionError(types.T_int64.ToType()),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"a":"x"}`}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{`x`}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{`$.a`}, nil),
		)
		checkFunction(t, proc, newOpBuiltInJsonContains().jsonContains, tc.expect, tc.inputs...)
	})

	t.Run("wildcard path", func(t *testing.T) {
		tc := namedCase("json_contains wildcard path",
			wantFunctionError(types.T_int64.ToType()),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{`[1,2]`}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{`1`}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{`$[*]`}, nil),
		)
		checkFunction(t, proc, newOpBuiltInJsonContains().jsonContains, tc.expect, tc.inputs...)
	})
}

func TestJsonContainsPath(t *testing.T) {
	proc := testutil.NewProcess(t)
	tc := namedCase("json_contains_path matches json null and short circuits later null paths",
		NewFunctionTestResult(types.T_int64.ToType(), false,
			[]int64{1, 0, 1, 0, 0, 0}, []bool{false, false, false, false, true, true}),
		NewFunctionTestInput(types.T_varchar.ToType(),
			[]string{`{"a":null}`, `{}`, `{"a":1}`, `{"a":1}`, `{"a":1}`, `{"a":1}`}, nil),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{`all`, `all`, `one`, `all`, `one`, `all`}, nil),
		NewFunctionTestInput(types.T_varchar.ToType(),
			[]string{`$.a`, `$.a`, `$.a`, `$.missing`, `$.missing`, `$.a`}, nil),
		NewFunctionTestInput(types.T_varchar.ToType(),
			[]string{`$`, `$.missing`, ``, ``, ``, ``}, []bool{false, false, true, true, true, true}),
	)
	checkFunction(t, proc, newOpBuiltInJsonContainsPath().jsonContainsPath, tc.expect, tc.inputs...)
}

func TestJsonContainsPathMySQLRegressionSemantics(t *testing.T) {
	proc := testutil.NewProcess(t)
	complexDoc := `{"a":true,"b":[1,2,{"c":[4,5,{"d":[6,7,8,9,10]}]}]}`
	tc := namedCase("json_contains_path supports MySQL all one wildcard and recursive path cases",
		NewFunctionTestResult(types.T_int64.ToType(), false, []int64{0, 1, 1, 1}, nil),
		NewFunctionTestInput(types.T_varchar.ToType(),
			[]string{complexDoc, complexDoc, `{"a":true,"b":[1,2]}`, `{"a":1,"b":2}`}, nil),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{`all`, `one`, `ALL`, `oNe`}, nil),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{`$**[1]`, `$.c`, `$.b[0]`, `$.*`}, nil),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{`$.b[0]`, `$**[1]`, `$.b[1]`, `$.missing`}, nil),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{`$.c`, `$.b[0]`, `$`, `$.b`}, nil),
	)
	fcTC := NewFunctionTestCase(proc, tc.inputs, tc.expect, newOpBuiltInJsonContainsPath().jsonContainsPath)
	s, info := fcTC.RunAndFree()
	require.True(t, s, info)

	typedJSON := namedCase("json_contains_path accepts typed json documents",
		NewFunctionTestResult(types.T_int64.ToType(), false, []int64{1}, nil),
		NewFunctionTestInput(types.T_json.ToType(), []string{mustJsonBinaryString(t, `{"a":null,"b":[1,2]}`)}, nil),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{`all`}, nil),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{`$.a`}, nil),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{`$.b[1]`}, nil),
	)
	fcTC = NewFunctionTestCase(proc, typedJSON.inputs, typedJSON.expect, newOpBuiltInJsonContainsPath().jsonContainsPath)
	s, info = fcTC.RunAndFree()
	require.True(t, s, info)
}

func TestJsonContainsPathEvaluationOrder(t *testing.T) {
	proc := testutil.NewProcess(t)
	tests := []struct {
		name   string
		inputs []FunctionTestInput
		expect FunctionTestResult
	}{
		{
			name: "one skips a later invalid path after a hit",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"a":1}`}, []bool{false}),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{`one`}, []bool{false}),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{`$.a`}, []bool{false}),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{`$[`}, []bool{false}),
			},
			expect: NewFunctionTestResult(types.T_int64.ToType(), false, []int64{1}, []bool{false}),
		},
		{
			name: "all skips a later invalid path after a miss",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"a":1}`}, []bool{false}),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{`all`}, []bool{false}),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{`$.missing`}, []bool{false}),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{`$[`}, []bool{false}),
			},
			expect: NewFunctionTestResult(types.T_int64.ToType(), false, []int64{0}, []bool{false}),
		},
		{
			name: "invalid document is evaluated before a later null path",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"a":`}, []bool{false}),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{`one`}, []bool{false}),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{``}, []bool{true}),
			},
			expect: NewFunctionTestResult(types.T_int64.ToType(), true, nil, nil),
		},
		{
			name: "invalid mode is evaluated before a later null path",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"a":1}`}, []bool{false}),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{`invalid`}, []bool{false}),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{``}, []bool{true}),
			},
			expect: NewFunctionTestResult(types.T_int64.ToType(), true, nil, nil),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			checkFunction(t, proc, newOpBuiltInJsonContainsPath().jsonContainsPath, tt.expect, tt.inputs...)
		})
	}
}

func TestJsonContainsPathConstantCacheInvalidation(t *testing.T) {
	proc := testutil.NewProcess(t)
	op := newOpBuiltInJsonContainsPath()

	modeOne, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte("one"), 1, proc.Mp())
	require.NoError(t, err)
	mode, isNull, err := op.getMode(modeOne, vector.GenerateFunctionStrParameter(modeOne), 0, proc)
	require.NoError(t, err)
	require.False(t, isNull)
	require.Equal(t, jsonContainsPathOne, mode)

	modeAll, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte("all"), 1, proc.Mp())
	require.NoError(t, err)
	mode, isNull, err = op.getMode(modeAll, vector.GenerateFunctionStrParameter(modeAll), 0, proc)
	require.NoError(t, err)
	require.False(t, isNull)
	require.Equal(t, jsonContainsPathAll, mode)

	op.pathCache = make([]jsonContainsPathPathCache, 1)
	pathA, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte("$.a"), 1, proc.Mp())
	require.NoError(t, err)
	parsedA, isNull, err := op.getPath(pathA, vector.GenerateFunctionStrParameter(pathA), 0, 0, proc)
	require.NoError(t, err)
	require.False(t, isNull)

	pathB, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte("$.b"), 1, proc.Mp())
	require.NoError(t, err)
	parsedB, isNull, err := op.getPath(pathB, vector.GenerateFunctionStrParameter(pathB), 0, 0, proc)
	require.NoError(t, err)
	require.False(t, isNull)
	require.NotSame(t, parsedA, parsedB)
	require.Equal(t, `$.b`, op.pathCache[0].text)
}

func TestJsonContainsNullPath(t *testing.T) {
	proc := testutil.NewProcess(t)

	t.Run("null path row continues", func(t *testing.T) {
		vec := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{`{"a":1}`, `{"a":1}`},
					[]bool{false, false}),
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{`1`, `1`},
					[]bool{false, false}),
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{"", `$.a`},
					[]bool{true, false}),
			},
			types.T_int64.ToType(), newOpBuiltInJsonContains().jsonContains)

		require.True(t, vec.IsNull(0))
		v, null := vector.GenerateFunctionFixedTypeParameter[int64](vec).GetValue(1)
		require.False(t, null)
		require.Equal(t, int64(1), v)
	})
}

func TestJsonSetValueTypes(t *testing.T) {
	proc := testutil.NewProcess(t)

	t.Run("json value is embedded", func(t *testing.T) {
		vec := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"a":0}`}, []bool{false}),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"$.a"}, []bool{false}),
				NewFunctionTestInput(types.T_json.ToType(), []string{mustJsonBinaryString(t, `{"b":[true,2]}`)}, []bool{false}),
			},
			types.T_json.ToType(), newOpBuiltInJsonSet().buildJsonSet)
		require.Equal(t, `{"a": {"b": [true, 2]}}`, jsonVectorRowString(t, vec, 0))
	})

	t.Run("json-looking varchar remains string", func(t *testing.T) {
		vec := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"a":0}`}, []bool{false}),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"$.a"}, []bool{false}),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"b":1}`}, []bool{false}),
			},
			types.T_json.ToType(), newOpBuiltInJsonSet().buildJsonSet)
		require.Equal(t, `{"a": "{\"b\":1}"}`, jsonVectorRowString(t, vec, 0))
	})

	t.Run("typed scalar values", func(t *testing.T) {
		vec := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{`{"a":0}`, `{"a":0}`, `{"a":0}`},
					[]bool{false, false, false}),
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{"$.a", "$.a", "$.a"},
					[]bool{false, false, false}),
				NewFunctionTestInput(types.T_bool.ToType(),
					[]bool{true, false, true},
					[]bool{false, false, true}),
			},
			types.T_json.ToType(), newOpBuiltInJsonSet().buildJsonSet)
		require.Equal(t, `{"a": true}`, jsonVectorRowString(t, vec, 0))
		require.Equal(t, `{"a": false}`, jsonVectorRowString(t, vec, 1))
		require.Equal(t, `{"a": null}`, jsonVectorRowString(t, vec, 2))
	})

	t.Run("typed numeric values", func(t *testing.T) {
		vec := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{`{"a":0}`, `{"a":0}`},
					[]bool{false, false}),
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{"$.a", "$.a"},
					[]bool{false, false}),
				NewFunctionTestInput(types.T_uint64.ToType(),
					[]uint64{^uint64(0), 1},
					[]bool{false, false}),
			},
			types.T_json.ToType(), newOpBuiltInJsonSet().buildJsonSet)
		require.Equal(t, `{"a": 18446744073709551615}`, jsonVectorRowString(t, vec, 0))
		require.Equal(t, `{"a": 1}`, jsonVectorRowString(t, vec, 1))

		vec = runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"a":0}`}, []bool{false}),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"$.a"}, []bool{false}),
				NewFunctionTestInput(types.T_float64.ToType(), []float64{1.5}, []bool{false}),
			},
			types.T_json.ToType(), newOpBuiltInJsonSet().buildJsonSet)
		require.Equal(t, `{"a": 1.5}`, jsonVectorRowString(t, vec, 0))
	})
}

func TestJsonInsertCheckFn(t *testing.T) {
	ctx := context.Background()
	_, err := GetFunctionByName(ctx, "json_insert", []types.Type{
		types.T_json.ToType(),
		types.T_varchar.ToType(),
		types.T_json.ToType(),
	})
	require.NoError(t, err)

	_, err = GetFunctionByName(ctx, "json_insert", []types.Type{
		types.T_json.ToType(),
		types.T_varchar.ToType(),
		types.T_int64.ToType(),
		types.T_varchar.ToType(),
	})
	require.Error(t, err)

	_, err = GetFunctionByName(ctx, "json_insert", []types.Type{
		types.T_json.ToType(),
		types.T_json.ToType(),
		types.T_int64.ToType(),
	})
	require.Error(t, err)
}

func TestJsonInsertValueTypes(t *testing.T) {
	proc := testutil.NewProcess(t)

	t.Run("json value is embedded", func(t *testing.T) {
		vec := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"a":0}`}, []bool{false}),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"$.b"}, []bool{false}),
				NewFunctionTestInput(types.T_json.ToType(), []string{mustJsonBinaryString(t, `{"c":[true,2]}`)}, []bool{false}),
			},
			types.T_json.ToType(), newOpBuiltInJsonSet().buildJsonInsert)
		require.Equal(t, `{"a": 0, "b": {"c": [true, 2]}}`, jsonVectorRowString(t, vec, 0))
	})

	t.Run("json-looking varchar remains string", func(t *testing.T) {
		vec := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"a":0}`}, []bool{false}),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"$.b"}, []bool{false}),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"c":1}`}, []bool{false}),
			},
			types.T_json.ToType(), newOpBuiltInJsonSet().buildJsonInsert)
		require.Equal(t, `{"a": 0, "b": "{\"c\":1}"}`, jsonVectorRowString(t, vec, 0))
	})

	t.Run("typed scalar values", func(t *testing.T) {
		vec := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{`{"a":0}`, `{"a":0}`, `{"a":0}`},
					[]bool{false, false, false}),
				NewFunctionTestInput(types.T_varchar.ToType(),
					[]string{"$.b", "$.b", "$.b"},
					[]bool{false, false, false}),
				NewFunctionTestInput(types.T_bool.ToType(),
					[]bool{true, false, true},
					[]bool{false, false, true}),
			},
			types.T_json.ToType(), newOpBuiltInJsonSet().buildJsonInsert)
		require.Equal(t, `{"a": 0, "b": true}`, jsonVectorRowString(t, vec, 0))
		require.Equal(t, `{"a": 0, "b": false}`, jsonVectorRowString(t, vec, 1))
		require.Equal(t, `{"a": 0, "b": null}`, jsonVectorRowString(t, vec, 2))
	})
}

func TestJsonInsertExistingJsonNullNoop(t *testing.T) {
	proc := testutil.NewProcess(t)

	t.Run("object field", func(t *testing.T) {
		vec := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"a":null}`}, []bool{false}),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"$.a"}, []bool{false}),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{1}, []bool{false}),
			},
			types.T_json.ToType(), newOpBuiltInJsonSet().buildJsonInsert)
		require.Equal(t, `{"a": null}`, jsonVectorRowString(t, vec, 0))
	})

	t.Run("array element", func(t *testing.T) {
		vec := runJsonFunctionForTest(t, proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{`[null]`}, []bool{false}),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"$[0]"}, []bool{false}),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{1}, []bool{false}),
			},
			types.T_json.ToType(), newOpBuiltInJsonSet().buildJsonInsert)
		require.Equal(t, `[null]`, jsonVectorRowString(t, vec, 0))
	})
}

func TestJsonInsertRejectsNonSimplePath(t *testing.T) {
	proc := testutil.NewProcess(t)
	tc := namedCase("json_insert rejects wildcard path",
		wantFunctionError(types.T_json.ToType()),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"a":1}`}, nil),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"$.*"}, nil),
		NewFunctionTestInput(types.T_int64.ToType(), []int64{2}, nil),
	)
	checkFunction(t, proc, newOpBuiltInJsonSet().buildJsonInsert, tc.expect, tc.inputs...)
}

func TestJsonValid(t *testing.T) {
	checkFunctionCases(t, JsonValid, initJsonValidTestCase())
}

func runJsonFunctionForTest(t *testing.T, proc *process.Process, inputs []FunctionTestInput, retType types.Type, fn executeLogicOfOverload) *vector.Vector {
	t.Helper()
	fcTC := NewFunctionTestCase(proc, inputs, NewFunctionTestResult(retType, false, nil, nil), fn)
	// The returned vector is borrowed until this test scope finishes.
	t.Cleanup(fcTC.Free)
	require.NoError(t, fcTC.result.PreExtendAndReset(fcTC.fnLength))
	require.NoError(t, fcTC.fn(fcTC.parameters, fcTC.result, fcTC.proc, fcTC.fnLength))
	return fcTC.result.GetResultVector()
}

func mustJsonBinaryString(t *testing.T, raw string) string {
	t.Helper()
	bj, err := types.ParseStringToByteJson(raw)
	require.NoError(t, err)
	data, err := bj.Marshal()
	require.NoError(t, err)
	return string(data)
}

func nestedJSONMergeObject(depth int, leaf string) string {
	var builder strings.Builder
	for range depth {
		builder.WriteString(`{"a":`)
	}
	builder.WriteString(leaf)
	for range depth {
		builder.WriteByte('}')
	}
	return builder.String()
}

func jsonVectorRowString(t *testing.T, vec *vector.Vector, row uint64) string {
	t.Helper()
	data, null := vector.GenerateFunctionStrParameter(vec).GetStrValue(row)
	require.False(t, null)
	bj := types.DecodeJson(data)
	out, err := bj.MarshalJSON()
	require.NoError(t, err)
	return string(out)
}
