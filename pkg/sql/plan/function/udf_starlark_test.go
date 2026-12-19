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
	"fmt"
	"math"
	"reflect"
	"testing"

	starlarkudf "github.com/matrixorigin/matrixone/pkg/udf/starlark"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/stretchr/testify/require"
)

func mustStarlarkBody(t *testing.T, handler, source string) string {
	t.Helper()
	body, err := starlarkudf.EncodeBody(starlarkudf.NewBody(handler, source))
	require.NoError(t, err)
	return body
}

func TestStarlarkRoutineBody(t *testing.T) {
	raw := mustStarlarkBody(t, "", "def main(a): return a")
	body, err := starlarkudf.DecodeBody(raw)
	require.NoError(t, err)
	require.Equal(t, starlarkudf.Body{
		DefinitionSchemaVersion: udf.StarlarkDefinitionSchemaVersion,
		Handler:                 starlarkudf.DefaultHandler,
		Source:                  "def main(a): return a",
	}, body)

	for name, raw := range map[string]string{
		"unknown field":  `{"definition_schema_version":1,"handler":"main","source":"x = 1","extra":1}`,
		"trailing value": `{"definition_schema_version":1,"handler":"main","source":"x = 1"} {}`,
		"schema":         `{"definition_schema_version":2,"handler":"main","source":"x = 1"}`,
		"handler":        `{"definition_schema_version":1,"handler":"1main","source":"x = 1"}`,
		"empty source":   `{"definition_schema_version":1,"handler":"main","source":"  "}`,
		"not json":       `def main(a): return a`,
	} {
		_, err := starlarkudf.DecodeBody(raw)
		require.Error(t, err, name)
	}
	_, err = starlarkudf.EncodeBody(starlarkudf.NewBody("a.b", "x = 1"))
	require.Error(t, err)
}

func TestStarlarkRoutineFingerprint(t *testing.T) {
	raw := mustStarlarkBody(t, "main", "def main(a): return a")
	fp, err := InProcessRoutineFingerprint(udf.LanguageStarlark, raw, `["int"]`, "int")
	require.NoError(t, err)
	require.True(t, udf.IsSHA256Digest(fp))
	again, err := starlarkudf.Fingerprint(raw, `["int"]`, "int")
	require.NoError(t, err)
	require.Equal(t, fp, again)

	// Every part of the definition, and the language, changes the key.
	other := mustStarlarkBody(t, "f", "def f(a): return a")
	for _, c := range []struct{ body, args, ret string }{
		{other, `["int"]`, "int"},
		{raw, `["bigint"]`, "int"},
		{raw, `["int"]`, "bigint"},
	} {
		changed, err := starlarkudf.Fingerprint(c.body, c.args, c.ret)
		require.NoError(t, err)
		require.NotEqual(t, fp, changed)
	}
	sqlFP, err := InProcessRoutineFingerprint(udf.LanguageSQL, raw, `["int"]`, "int")
	require.NoError(t, err)
	require.NotEqual(t, fp, sqlFP)

	_, err = starlarkudf.Fingerprint("not a body", `["int"]`, "int")
	require.Error(t, err)
	_, err = InProcessRoutineFingerprint(udf.LanguagePython, raw, `["int"]`, "int")
	require.Error(t, err)
}

func TestCheckStarlarkSignature(t *testing.T) {
	require.NoError(t, CheckScriptSignature(udf.LanguageStarlark,
		[]types.Type{types.T_bool.ToType(), types.T_uint64.ToType(), types.T_varchar.ToType()},
		types.T_float32.ToType()))
	require.Error(t, CheckScriptSignature(udf.LanguageStarlark, []types.Type{types.T_decimal64.ToType()}, types.T_int64.ToType()))
	require.Error(t, CheckScriptSignature(udf.LanguageStarlark, nil, types.T_date.ToType()))

	require.True(t, scriptUdfTypeCheck(starlarkudf.TypeSupported)(nil, []types.Type{types.T_varchar.ToType(), types.T_int32.ToType()}).status == succeedMatched)
	require.False(t, scriptUdfTypeCheck(starlarkudf.TypeSupported)(nil, []types.Type{types.T_varchar.ToType()}).status == succeedMatched)
	require.False(t, scriptUdfTypeCheck(starlarkudf.TypeSupported)(nil, []types.Type{types.T_int32.ToType(), types.T_int32.ToType()}).status == succeedMatched)
	require.False(t, scriptUdfTypeCheck(starlarkudf.TypeSupported)(nil, []types.Type{
		types.T_varchar.ToType(), types.T_int32.ToType(), types.T_json.ToType()}).status == succeedMatched)
}

func runStarlarkUdfCase(t *testing.T, info, source string, args []FunctionTestInput, want FunctionTestResult) {
	t.Helper()
	proc := testutil.NewProcess(t)
	n := 1
	if len(args) > 0 {
		n = reflect.ValueOf(args[0].values).Len()
	}
	bodies := make([]string, n)
	for i := range bodies {
		bodies[i] = mustStarlarkBody(t, "", source)
	}
	inputs := append([]FunctionTestInput{
		NewFunctionTestConstInput(types.T_varchar.ToType(), bodies, nil),
		// The operator takes the result type from the result vector; the
		// carrier only has to be present.
		NewFunctionTestConstInput(types.T_int64.ToType(), make([]int64, n), allNull(n)),
	}, args...)
	tc := NewFunctionTestCase(proc, inputs, want, newOpScriptUdfAlias(udf.LanguageStarlark).eval)
	ok, msg := tc.RunAndFree()
	require.True(t, ok, fmt.Sprintf("case %s: %s", info, msg))
}

func allNull(n int) []bool {
	nulls := make([]bool, n)
	for i := range nulls {
		nulls[i] = true
	}
	return nulls
}

func TestStarlarkUdfEval(t *testing.T) {
	i64 := types.T_int64.ToType()
	vc := types.T_varchar.ToType()
	runStarlarkUdfCase(t, "int add, NULL as None", `
def main(a, b):
    if a == None or b == None:
        return None
    return a + b`,
		[]FunctionTestInput{
			NewFunctionTestInput(i64, []int64{1, 2, 0}, []bool{false, false, true}),
			NewFunctionTestInput(i64, []int64{10, 20, 30}, nil),
		},
		NewFunctionTestResult(i64, false, []int64{11, 22, 0}, []bool{false, false, true}))

	runStarlarkUdfCase(t, "string repeat with constant count", `def main(s, n): return s * n`,
		[]FunctionTestInput{
			NewFunctionTestInput(vc, []string{"ab", "c"}, nil),
			NewFunctionTestConstInput(types.T_int32.ToType(), []int32{3, 3}, nil),
		},
		NewFunctionTestResult(types.T_text.ToType(), false, []string{"ababab", "ccc"}, nil))

	runStarlarkUdfCase(t, "bool and uint64", `def main(b, u): return b and u > 18446744073709551614`,
		[]FunctionTestInput{
			NewFunctionTestInput(types.T_bool.ToType(), []bool{true, true, false}, nil),
			NewFunctionTestInput(types.T_uint64.ToType(), []uint64{18446744073709551615, 1, 18446744073709551615}, nil),
		},
		NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true, false, false}, nil))

	runStarlarkUdfCase(t, "int argument to float result", `def main(a): return a`,
		[]FunctionTestInput{NewFunctionTestInput(types.T_int8.ToType(), []int8{-3, 7}, nil)},
		NewFunctionTestResult(types.T_float64.ToType(), false, []float64{-3, 7}, nil))

	runStarlarkUdfCase(t, "float32", `def main(a): return a * 2`,
		[]FunctionTestInput{NewFunctionTestInput(types.T_float32.ToType(), []float32{1.25}, nil)},
		NewFunctionTestResult(types.T_float32.ToType(), false, []float32{2.5}, nil))

	// FLOAT and DOUBLE results are finite and in range; the finite
	// boundaries themselves are accepted.
	f32, f64 := types.T_float32.ToType(), types.T_float64.ToType()
	for _, c := range []struct {
		info, source string
		typ          types.Type
		want         any
	}{
		{"max float32", `def main(): return 3.4028234663852886e38`, f32, []float32{math.MaxFloat32}},
		{"max float64", `def main(): return 1.7976931348623157e308`, f64, []float64{math.MaxFloat64}},
		{"lowest float64", `def main(): return -1.7976931348623157e308`, f64, []float64{-math.MaxFloat64}},
		{"integer as float64", `def main(): return 9007199254740993`, f64, []float64{9007199254740992}},
	} {
		runStarlarkUdfCase(t, c.info, c.source, nil, NewFunctionTestResult(c.typ, false, c.want, nil))
	}
	for _, c := range []struct {
		info, source string
		typ          types.Type
	}{
		{"float32 overflow", `def main(): return 3.5e38`, f32},
		{"integer beyond float32", `def main(): return 1000000000000000000000000000000000000000`, f32},
		{"integer beyond float64", `def main(): return int("1" + "0" * 400)`, f64},
		{"integer beyond float64 into float32", `def main(): return int("1" + "0" * 400)`, f32},
		{"infinity", `def main(): return float("inf")`, f64},
		{"negative infinity", `def main(): return float("-inf")`, f32},
		{"NaN", `def main(): return float("nan")`, f64},
	} {
		runStarlarkUdfCase(t, c.info, c.source, nil, NewFunctionTestResult(c.typ, true, nil, nil))
	}

	runStarlarkUdfCase(t, "int8 out of range", `def main(a): return a * 100`,
		[]FunctionTestInput{NewFunctionTestInput(types.T_int8.ToType(), []int8{1, 2}, nil)},
		NewFunctionTestResult(types.T_int8.ToType(), true, nil, nil))

	runStarlarkUdfCase(t, "negative into unsigned", `def main(a): return -a`,
		[]FunctionTestInput{NewFunctionTestInput(types.T_uint8.ToType(), []uint8{1}, nil)},
		NewFunctionTestResult(types.T_uint8.ToType(), true, nil, nil))

	runStarlarkUdfCase(t, "string where int expected", `def main(a): return str(a)`,
		[]FunctionTestInput{NewFunctionTestInput(i64, []int64{1}, nil)},
		NewFunctionTestResult(i64, true, nil, nil))

	runStarlarkUdfCase(t, "varchar width", `def main(s): return s + s`,
		[]FunctionTestInput{NewFunctionTestInput(vc, []string{"abc"}, nil)},
		NewFunctionTestResult(types.New(types.T_varchar, 5, 0), true, nil, nil))

	runStarlarkUdfCase(t, "handler error", `def main(a): return a // 0`,
		[]FunctionTestInput{NewFunctionTestInput(i64, []int64{1}, nil)},
		NewFunctionTestResult(i64, true, nil, nil))

	runStarlarkUdfCase(t, "json module", `def main(s): return json.decode(s)["a"] + len(json.encode({"k": [1, 2]}))`,
		[]FunctionTestInput{NewFunctionTestInput(vc, []string{`{"a": 1}`, `{"a": 40}`}, nil)},
		NewFunctionTestResult(i64, false, []int64{12, 51}, nil))

	runStarlarkUdfCase(t, "jq one value", `def main(s): return json.decode(jq(".a | . + 1", s))`,
		[]FunctionTestInput{NewFunctionTestInput(vc, []string{`{"a": 1}`, `{"a": 18446744073709551616}`}, nil)},
		NewFunctionTestResult(types.T_float64.ToType(), false, []float64{2, 18446744073709551617}, nil))

	runStarlarkUdfCase(t, "jq none, one or many values as JSON text", `def main(q, s): return jq(q, s)`,
		[]FunctionTestInput{
			NewFunctionTestInput(vc, []string{".[]", ".[]", ".[]", ".", "."}, nil),
			NewFunctionTestInput(vc, []string{`[]`, `["x"]`, `[1, {"b": 2}]`, ``, `  `}, nil),
		},
		NewFunctionTestResult(types.T_text.ToType(), false, []string{"null", `"x"`, `[1,{"b":2}]`, "null", "null"}, nil))

	runStarlarkUdfCase(t, "jq program error", `def main(s): return jq("error(.)", s)`,
		[]FunctionTestInput{NewFunctionTestInput(vc, []string{`"boom"`}, nil)},
		NewFunctionTestResult(types.T_text.ToType(), true, nil, nil))

	runStarlarkUdfCase(t, "jq syntax error", `def main(s): return jq(".a +", s)`,
		[]FunctionTestInput{NewFunctionTestInput(vc, []string{`{}`}, nil)},
		NewFunctionTestResult(types.T_text.ToType(), true, nil, nil))

	runStarlarkUdfCase(t, "jq data is one JSON value", `def main(s): return jq(".", s)`,
		[]FunctionTestInput{NewFunctionTestInput(vc, []string{`1 2`}, nil)},
		NewFunctionTestResult(types.T_text.ToType(), true, nil, nil))

	runStarlarkUdfCase(t, "frozen globals", `
seen = []
def main(a):
    seen.append(a)
    return len(seen)`,
		[]FunctionTestInput{NewFunctionTestInput(i64, []int64{1}, nil)},
		NewFunctionTestResult(i64, true, nil, nil))
}
