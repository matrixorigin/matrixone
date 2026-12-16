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
	"context"
	"fmt"
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/stretchr/testify/require"
)

func mustJqBody(t *testing.T, source string, argNames ...string) string {
	t.Helper()
	body, err := EncodeJqRoutineBody(NewJqRoutineBody(source, argNames))
	require.NoError(t, err)
	return body
}

func TestJqRoutineBody(t *testing.T) {
	raw := mustJqBody(t, ". + $b", "a", "b")
	body, err := DecodeJqRoutineBody(raw)
	require.NoError(t, err)
	require.Equal(t, ". + $b", body.Source)
	require.Equal(t, []string{"a", "b"}, body.ArgNames)

	// No arguments still records an empty name list.
	body, err = DecodeJqRoutineBody(mustJqBody(t, "1"))
	require.NoError(t, err)
	require.Equal(t, []string{}, body.ArgNames)

	for _, bad := range []string{
		``,
		`{"definition_schema_version":2,"source":".","arg_names":[]}`,
		`{"definition_schema_version":1,"source":" ","arg_names":[]}`,
		`{"definition_schema_version":1,"source":"."}`,
		`{"definition_schema_version":1,"source":".","arg_names":[],"x":1}`,
		`{"definition_schema_version":1,"source":".","arg_names":[]} {}`,
		// A Starlark body is not a jq body.
		mustStarlarkBody(t, "", "def main(): return 1"),
	} {
		_, err := DecodeJqRoutineBody(bad)
		require.Error(t, err, bad)
	}
	require.Error(t, DecodeScriptRoutineBody(udf.LanguageJq, mustStarlarkBody(t, "", "def main(): return 1")))
	require.NoError(t, DecodeScriptRoutineBody(udf.LanguageJq, raw))
}

func TestJqRoutineFingerprint(t *testing.T) {
	body := mustJqBody(t, ".", "a")
	fp, err := JqRoutineFingerprint(body, `["int64"]`, "int64")
	require.NoError(t, err)
	require.True(t, udf.IsSHA256Digest(fp))

	same, err := InProcessRoutineFingerprint(udf.LanguageJq, body, `["int64"]`, "int64")
	require.NoError(t, err)
	require.Equal(t, fp, same)

	// Every input and the language domain change the key.
	for _, other := range [][3]string{
		{mustJqBody(t, ". + 1", "a"), `["int64"]`, "int64"},
		{mustJqBody(t, ".", "b"), `["int64"]`, "int64"},
		{body, `["int32"]`, "int64"},
		{body, `["int64"]`, "int32"},
	} {
		key, err := JqRoutineFingerprint(other[0], other[1], other[2])
		require.NoError(t, err)
		require.NotEqual(t, fp, key, other)
	}
	_, err = StarlarkRoutineFingerprint(body, `["int64"]`, "int64")
	require.Error(t, err)
	_, err = InProcessRoutineFingerprint("lua", body, `["int64"]`, "int64")
	require.Error(t, err)
}

func TestCheckJqSignature(t *testing.T) {
	ok := []types.Type{types.T_json.ToType(), types.T_int32.ToType(), types.T_varchar.ToType(), types.T_bool.ToType()}
	require.NoError(t, CheckScriptSignature(udf.LanguageJq, ok, types.T_json.ToType()))
	require.Error(t, CheckScriptSignature(udf.LanguageJq, []types.Type{types.T_date.ToType()}, types.T_json.ToType()))
	require.Error(t, CheckScriptSignature(udf.LanguageJq, ok, types.T_decimal64.ToType()))
	// JSON is jq's, not Starlark's.
	require.Error(t, CheckScriptSignature(udf.LanguageStarlark, ok, types.T_int64.ToType()))
}

func TestNewJqScriptBody(t *testing.T) {
	ctx := context.Background()
	i64 := types.T_int64.ToType()
	_, err := NewScriptRoutineBody(ctx, udf.LanguageJq, "", "$a + $b + .[0]", []string{"a", "b"}, []types.Type{i64, i64}, nil)
	require.NoError(t, err)
	// $c is not declared.
	_, err = NewScriptRoutineBody(ctx, udf.LanguageJq, "", ". + $c", []string{"a", "b"}, []types.Type{i64, i64}, nil)
	require.Error(t, err)
	_, err = NewScriptRoutineBody(ctx, udf.LanguageJq, "", ". +", []string{"a"}, []types.Type{i64}, nil)
	require.Error(t, err)
	_, err = NewScriptRoutineBody(ctx, udf.LanguageJq, "main", ".", []string{"a"}, []types.Type{i64}, nil)
	require.Error(t, err)
	// With no arguments the input is the empty array.
	routine, err := compileJqRoutine(ctx, NewJqRoutineBody(". == []", nil))
	require.NoError(t, err)
	v, err := routine.run(ctx, nil)
	require.NoError(t, err)
	require.Equal(t, true, v)
	// $ENV is empty: the program cannot see the server's environment.
	routine, err = compileJqRoutine(ctx, NewJqRoutineBody("$ENV | length", nil))
	require.NoError(t, err)
	v, err = routine.run(ctx, nil)
	require.NoError(t, err)
	require.Equal(t, 0, v)
}

func TestJqRoutineCancel(t *testing.T) {
	routine, err := compileJqRoutine(context.Background(), NewJqRoutineBody("last(range(1e18))", nil))
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err = routine.run(ctx, nil)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Less(t, time.Since(start), 10*time.Second)
}

func runJqUdfCase(t *testing.T, info, source string, argNames []string, args []FunctionTestInput, want FunctionTestResult) {
	t.Helper()
	proc := testutil.NewProcess(t)
	n := 1
	if len(args) > 0 {
		n = reflect.ValueOf(args[0].values).Len()
	}
	bodies := make([]string, n)
	for i := range bodies {
		bodies[i] = mustJqBody(t, source, argNames...)
	}
	inputs := append([]FunctionTestInput{
		NewFunctionTestConstInput(types.T_varchar.ToType(), bodies, nil),
		NewFunctionTestConstInput(types.T_int64.ToType(), make([]int64, n), allNull(n)),
	}, args...)
	tc := NewFunctionTestCase(proc, inputs, want, newOpJqUdf().eval)
	ok, msg := tc.RunAndFree()
	require.True(t, ok, fmt.Sprintf("case %s: %s", info, msg))
}

func TestJqUdfEval(t *testing.T) {
	i64 := types.T_int64.ToType()
	vc := types.T_varchar.ToType()
	js := types.T_json.ToType()
	jsonValues := func(texts ...string) []string {
		out := make([]string, len(texts))
		for i, text := range texts {
			out[i] = mustJsonBinaryString(t, text)
		}
		return out
	}

	runJqUdfCase(t, "input array and variables, NULL as null", `if $a == null or .[1] == null then null else .[0] + $b end`,
		[]string{"a", "b"},
		[]FunctionTestInput{
			NewFunctionTestInput(i64, []int64{1, 2, 0}, []bool{false, false, true}),
			NewFunctionTestInput(i64, []int64{10, 20, 30}, nil),
		},
		NewFunctionTestResult(i64, false, []int64{11, 22, 0}, []bool{false, false, true}))

	runJqUdfCase(t, "input is every argument", `(.[0] | length) * 10 + $ARGS[1] + (. | length) * 100 + (if $ARGS == . then 0 else 1000 end)`, []string{"s", "n"},
		[]FunctionTestInput{
			NewFunctionTestInput(vc, []string{"x", "yy"}, nil),
			NewFunctionTestInput(types.T_int32.ToType(), []int32{2, 3}, nil),
		},
		NewFunctionTestResult(types.T_int32.ToType(), false, []int32{212, 223}, nil))

	runJqUdfCase(t, "repeated string", `$s * $n`, []string{"s", "n"},
		[]FunctionTestInput{
			NewFunctionTestInput(vc, []string{"ab", "c"}, nil),
			NewFunctionTestConstInput(types.T_int32.ToType(), []int32{3, 3}, nil),
		},
		NewFunctionTestResult(types.T_text.ToType(), false, []string{"ababab", "ccc"}, nil))

	runJqUdfCase(t, "json in, scalar out", `$doc.items | map(.price) | add`, []string{"doc"},
		[]FunctionTestInput{NewFunctionTestInput(js, jsonValues(`{"items":[{"price":2},{"price":3.5}]}`, `{"items":[]}`), nil)},
		NewFunctionTestResult(types.T_float64.ToType(), false, []float64{5.5, 0}, []bool{false, true}))

	runJqUdfCase(t, "json out", `{name: $n, tags: [$t], all: .}`, []string{"n", "t"},
		[]FunctionTestInput{
			NewFunctionTestInput(vc, []string{"a"}, nil),
			NewFunctionTestInput(vc, []string{"b"}, []bool{true}),
		},
		NewFunctionTestResult(js, false, jsonValues(`{"name":"a","tags":[null],"all":["a",null]}`), nil))

	runJqUdfCase(t, "json null is NULL", `.[0].a`, []string{"doc"},
		[]FunctionTestInput{NewFunctionTestInput(js, jsonValues(`{"a":[1]}`, `{"a":null}`, `{}`), []bool{false, false, true})},
		NewFunctionTestResult(js, false, jsonValues(`[1]`, `null`, `null`), []bool{false, true, true}))

	runJqUdfCase(t, "no result is NULL", `empty`, []string{"a"},
		[]FunctionTestInput{NewFunctionTestInput(i64, []int64{1}, nil)},
		NewFunctionTestResult(i64, false, []int64{0}, []bool{true}))

	runJqUdfCase(t, "uint64 max", `.[0]`, []string{"a"},
		[]FunctionTestInput{NewFunctionTestInput(types.T_uint64.ToType(), []uint64{18446744073709551615}, nil)},
		NewFunctionTestResult(types.T_uint64.ToType(), false, []uint64{18446744073709551615}, nil))

	runJqUdfCase(t, "integral float into int", `$a / 2`, []string{"a"},
		[]FunctionTestInput{NewFunctionTestInput(i64, []int64{4}, nil)},
		NewFunctionTestResult(i64, false, []int64{2}, nil))

	runJqUdfCase(t, "fraction into int", `$a / 2`, []string{"a"},
		[]FunctionTestInput{NewFunctionTestInput(i64, []int64{3}, nil)},
		NewFunctionTestResult(i64, true, nil, nil))

	f32, f64 := types.T_float32.ToType(), types.T_float64.ToType()
	for _, c := range []struct {
		info, source string
		typ          types.Type
		want         any
	}{
		{"max float32", `3.4028234663852886e38`, f32, []float32{math.MaxFloat32}},
		{"max float64", `1.7976931348623157e308`, f64, []float64{math.MaxFloat64}},
		{"big integer as float64", `100000000000000000000`, f64, []float64{1e20}},
	} {
		runJqUdfCase(t, c.info, c.source, nil, nil, NewFunctionTestResult(c.typ, false, c.want, nil))
	}
	for _, c := range []struct {
		info, source string
		typ          types.Type
	}{
		{"float32 overflow", `3.5e38`, f32},
		{"float64 overflow", `1.7976931348623157e308 * 10`, f64},
		{"big integer beyond float32", `1000000000000000000000000000000000000000`, f32},
		{"infinity", `infinite`, f64},
		{"NaN", `nan`, f64},
	} {
		runJqUdfCase(t, c.info, c.source, nil, nil, NewFunctionTestResult(c.typ, true, nil, nil))
	}

	runJqUdfCase(t, "int8 out of range", `$a * 100`, []string{"a"},
		[]FunctionTestInput{NewFunctionTestInput(types.T_int8.ToType(), []int8{2}, nil)},
		NewFunctionTestResult(types.T_int8.ToType(), true, nil, nil))

	runJqUdfCase(t, "string where int expected", `$a | tostring`, []string{"a"},
		[]FunctionTestInput{NewFunctionTestInput(i64, []int64{1}, nil)},
		NewFunctionTestResult(i64, true, nil, nil))

	runJqUdfCase(t, "more than one value", `.[], .[]`, []string{"a"},
		[]FunctionTestInput{NewFunctionTestInput(i64, []int64{1}, nil)},
		NewFunctionTestResult(i64, true, nil, nil))

	runJqUdfCase(t, "jq error", `error("boom")`, []string{"a"},
		[]FunctionTestInput{NewFunctionTestInput(i64, []int64{1}, nil)},
		NewFunctionTestResult(i64, true, nil, nil))

	runJqUdfCase(t, "varchar width", `$s + $s`, []string{"s"},
		[]FunctionTestInput{NewFunctionTestInput(vc, []string{"abc"}, nil)},
		NewFunctionTestResult(types.New(types.T_varchar, 5, 0), true, nil, nil))

	runJqUdfCase(t, "names that are not jq identifiers only by position", `.[0] + .[1] + $ok + .[3]`, []string{"x y", "ok", "ok", "ARGS"},
		[]FunctionTestInput{
			NewFunctionTestInput(i64, []int64{1}, nil),
			NewFunctionTestInput(i64, []int64{2}, nil),
			NewFunctionTestInput(i64, []int64{4}, nil),
			NewFunctionTestInput(i64, []int64{8}, nil),
		},
		NewFunctionTestResult(i64, false, []int64{13}, nil))
}
