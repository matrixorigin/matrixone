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
	"reflect"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/udf"
	jqudf "github.com/matrixorigin/matrixone/pkg/udf/jq"
	starlarkudf "github.com/matrixorigin/matrixone/pkg/udf/starlark"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/stretchr/testify/require"
)

func TestMultiReturnTypeName(t *testing.T) {
	n, ok := MultiReturnCount(MultiReturnTypeName(3))
	require.True(t, ok)
	require.Equal(t, 3, n)
	for _, s := range []string{"int", "TUPLE(1)", "TUPLE(x)", "TUPLE(2", "tuple", ""} {
		_, ok := MultiReturnCount(s)
		require.False(t, ok, s)
	}
}

func TestSelectReturnValue(t *testing.T) {
	i64 := types.T_int64.ToType()
	named := []ReturnValue{NewReturnValue("sum", i64), NewReturnValue("cnt", i64)}
	unnamed := []ReturnValue{NewReturnValue("", i64), NewReturnValue("", i64)}
	k, err := SelectReturnValue("f", named, 2, "")
	require.NoError(t, err)
	require.Equal(t, 1, k)
	k, err = SelectReturnValue("f", named, 0, "SUM")
	require.NoError(t, err)
	require.Equal(t, 0, k)
	for _, index := range []int64{0, 3, -1} {
		_, err = SelectReturnValue("f", named, index, "")
		require.ErrorContains(t, err, "f returns 2 values")
	}
	_, err = SelectReturnValue("f", named, 0, "avg")
	require.ErrorContains(t, err, "its values are sum, cnt")
	_, err = SelectReturnValue("f", unnamed, 0, "sum")
	require.ErrorContains(t, err, "does not name its values")
}

func TestScriptBodyReturnValues(t *testing.T) {
	i64, vc := types.T_int64.ToType(), types.T_varchar.ToType()
	ok := starlarkudf.NewBody("", "def main(a): return (a, a)")
	ok.Returns = []ReturnValue{NewReturnValue("a", i64), NewReturnValue("b", vc)}
	raw, err := starlarkudf.EncodeBody(ok)
	require.NoError(t, err)
	u := &Udf{Language: udf.LanguageStarlark, RetType: MultiReturnTypeName(2), Body: raw}
	values, err := u.ReturnValues()
	require.NoError(t, err)
	require.Equal(t, ok.Returns, values)
	require.True(t, u.GetRetType().Oid == types.T_tuple)
	// the catalog count must agree with the body
	u.RetType = MultiReturnTypeName(3)
	_, err = u.ReturnValues()
	require.Error(t, err)
	// a single-value body does not change: its catalog form has no returns
	single, err := starlarkudf.EncodeBody(starlarkudf.NewBody("", "def main(a): return a"))
	require.NoError(t, err)
	require.NotContains(t, single, "returns")

	for _, returns := range [][]ReturnValue{
		{NewReturnValue("", i64)},
		{NewReturnValue("a", i64), NewReturnValue("", i64)},
		{NewReturnValue("a", i64), NewReturnValue("A", i64)},
		{NewReturnValue("", i64), NewReturnValue("", types.T_date.ToType())},
	} {
		bad := starlarkudf.NewBody("", "def main(a): return a")
		bad.Returns = returns
		_, err := starlarkudf.EncodeBody(bad)
		require.Error(t, err, "%v", returns)
	}
	jq := jqudf.NewBody(".", []string{"a"})
	jq.Returns = []ReturnValue{NewReturnValue("", types.T_json.ToType()), NewReturnValue("", i64)}
	_, err = jqudf.EncodeBody(jq)
	require.NoError(t, err)
}

// runMultiValueCase checks every value of a multi-value script call through
// the f(x).k execution logic.
func runMultiValueCase(t *testing.T, info string, ov overload, body string, args []FunctionTestInput, want []FunctionTestResult) {
	t.Helper()
	n := 1
	if len(args) > 0 {
		n = reflect.ValueOf(args[0].values).Len()
	}
	bodies := make([]string, n)
	for i := range bodies {
		bodies[i] = body
	}
	returnTypes := make([]types.Type, len(want))
	for i, w := range want {
		returnTypes[i] = w.typ
	}
	for k := range want {
		proc := testutil.NewProcess(t)
		inputs := append([]FunctionTestInput{
			NewFunctionTestConstInput(types.T_varchar.ToType(), bodies, nil),
			// The operator takes the result types from the results.
			NewFunctionTestConstInput(types.T_int64.ToType(), make([]int64, n), allNull(n)),
		}, args...)
		call, err := ov.newValueCall(returnTypes, k+1, nil)
		require.NoError(t, err)
		tc := NewFunctionTestCase(proc, inputs, want[k], call.Eval)
		ok, msg := tc.RunAndFree()
		require.NoError(t, call.Free())
		require.True(t, ok, fmt.Sprintf("case %s value %d: %s", info, k+1, msg))
	}
}

func TestMultiValueScriptEval(t *testing.T) {
	i64, f64, vc := types.T_int64.ToType(), types.T_float64.ToType(), types.T_varchar.ToType()
	starlark := overload{newMultiOp: func() executeMultiLogicOfOverload { return newOpScriptUdfAlias(udf.LanguageStarlark).evalMulti }}
	jq := overload{newMultiOp: func() executeMultiLogicOfOverload { return newOpScriptUdfAlias(udf.LanguageJq).evalMulti }}
	args := []FunctionTestInput{NewFunctionTestInput(i64, []int64{1, 2, 0}, []bool{false, false, true})}

	runMultiValueCase(t, "starlark tuple with NULL positions", starlark, mustStarlarkBody(t, "", `
def main(a):
    if a == None:
        return (None, 0.5, None)
    return [a * 10, a / 2, str(a)]`), args, []FunctionTestResult{
		NewFunctionTestResult(i64, false, []int64{10, 20, 0}, []bool{false, false, true}),
		NewFunctionTestResult(f64, false, []float64{0.5, 1, 0.5}, nil),
		NewFunctionTestResult(vc, false, []string{"1", "2", ""}, []bool{false, false, true}),
	})
	runMultiValueCase(t, "jq array", jq, mustJqBody(t, `[($a // -1), (($a // 0) | tostring)]`, "a"), args, []FunctionTestResult{
		NewFunctionTestResult(i64, false, []int64{1, 2, -1}, nil),
		NewFunctionTestResult(vc, false, []string{"1", "2", "0"}, nil),
	})

	// None (null) for the whole result is a row whose values are all NULL.
	runMultiValueCase(t, "starlark None", starlark, mustStarlarkBody(t, "", `
def main(a):
    return None if a == None else (a, str(a))`), args, []FunctionTestResult{
		NewFunctionTestResult(i64, false, []int64{1, 2, 0}, []bool{false, false, true}),
		NewFunctionTestResult(vc, false, []string{"1", "2", ""}, []bool{false, false, true}),
	})
	runMultiValueCase(t, "jq null", jq, mustJqBody(t, `if $a == null then null else [$a, ($a | tostring)] end`, "a"), args, []FunctionTestResult{
		NewFunctionTestResult(i64, false, []int64{1, 2, 0}, []bool{false, false, true}),
		NewFunctionTestResult(vc, false, []string{"1", "2", ""}, []bool{false, false, true}),
	})

	for _, c := range []struct {
		info string
		ov   overload
		body string
		want []FunctionTestResult
	}{
		{"starlark scalar", starlark, mustStarlarkBody(t, "", `def main(a): return a`), nil},
		{"starlark string", starlark, mustStarlarkBody(t, "", `def main(a): return "ab"`), nil},
		{"starlark bytes", starlark, mustStarlarkBody(t, "", `def main(a): return b"ab"`), nil},
		{"starlark range", starlark, mustStarlarkBody(t, "", `def main(a): return range(2)`), nil},
		{"starlark short tuple", starlark, mustStarlarkBody(t, "", `def main(a): return (a,)`), nil},
		{"starlark wrong type", starlark, mustStarlarkBody(t, "", `def main(a): return (a, a)`), []FunctionTestResult{
			NewFunctionTestResult(i64, true, nil, nil), NewFunctionTestResult(vc, true, nil, nil)}},
		{"jq scalar", jq, mustJqBody(t, `$a`, "a"), nil},
		{"jq long array", jq, mustJqBody(t, `[$a, $a, $a]`, "a"), nil},
	} {
		want := c.want
		if want == nil {
			want = []FunctionTestResult{NewFunctionTestResult(i64, true, nil, nil), NewFunctionTestResult(i64, true, nil, nil)}
		}
		runMultiValueCase(t, c.info, c.ov, c.body, args[:1], want)
	}

	none := overload{}
	_, err := none.newValueCall([]types.Type{i64, i64}, 1, nil)
	require.Error(t, err)
	_, err = starlark.newValueCall([]types.Type{i64, i64}, 3, nil)
	require.Error(t, err)
}

func TestSQLReturnsBody(t *testing.T) {
	i64, vc := types.T_int64.ToType(), types.T_varchar.ToType()
	values := []ReturnValue{NewReturnValue("n", i64), NewReturnValue("s\n}", vc)}
	inner := EncodeSQLJSONDecimalBody(EncodeSQLRadixBody(EncodeSQLUdfBody("select $1, concat($2, '}')"), true), true)
	raw, err := EncodeSQLReturnsBody(inner, values)
	require.NoError(t, err)
	got, err := DecodeSQLReturns(raw)
	require.NoError(t, err)
	require.Equal(t, values, got)
	// the other markers decode as before, under the values marker
	sql, nullOnNonFinite, magnitude := DecodeSQLUdfBodyWithRadix(raw)
	require.Equal(t, "select $1, concat($2, '}')", sql)
	require.True(t, nullOnNonFinite)
	require.True(t, magnitude)
	sql, nullOnNonFinite, magnitude, exactJSONDecimal := DecodeSQLUdfBodyPolicy(raw)
	require.Equal(t, "select $1, concat($2, '}')", sql)
	require.True(t, nullOnNonFinite)
	require.True(t, magnitude)
	require.True(t, exactJSONDecimal)

	// Procedure decoder tolerates either order of radix and JSON-decimal markers.
	swapped := EncodeSQLRadixBody(EncodeSQLJSONDecimalBody("begin select 1; end", true), true)
	procSQL, procRadix, procExact := DecodeSQLProcedurePolicy(swapped)
	require.Equal(t, "begin select 1; end", procSQL)
	require.True(t, procRadix)
	require.True(t, procExact)

	u := &Udf{Language: "sql", RetType: MultiReturnTypeName(2)}
	require.NoError(t, u.SetCatalogBody(raw))
	require.Equal(t, sql, u.Body)
	require.False(t, u.LegacyPower)
	require.True(t, u.RadixMagnitude)
	require.True(t, u.ExactJSONDecimal)
	rv, err := u.ReturnValues()
	require.NoError(t, err)
	require.Equal(t, values, rv)

	// a rewrite keeps the values marker
	require.Equal(t, raw, WithSQLReturnsOf(raw, inner))
	require.Equal(t, inner, WithSQLReturnsOf(inner, inner))

	none, err := DecodeSQLReturns(inner)
	require.NoError(t, err)
	require.Nil(t, none)
	for _, bad := range []string{
		sqlUdfReturnsHeader + "[{\"oid\":23}]\nselect 1",
		sqlUdfReturnsHeader + "nope}\nselect 1",
		sqlUdfReturnsHeader + "[{\"oid\":23},{\"oid\":23,\"name\":\"x\"}]}\nselect 1",
	} {
		_, err := DecodeSQLReturns(bad)
		require.Error(t, err, bad)
		require.Error(t, (&Udf{Language: "sql"}).SetCatalogBody(bad), bad)
	}
	_, err = EncodeSQLReturnsBody("select 1", values[:1])
	require.Error(t, err)
}

func multiValuePythonBody(t *testing.T, values []ReturnValue) PythonRoutineBody {
	argument, err := NewPythonTypeDescriptor(types.T_int64.ToType())
	require.NoError(t, err)
	body := pythonTestBody(PythonRoutineBody{
		DefinitionSchemaVersion: udf.PythonDefinitionSchemaVersion,
		Handler:                 "h",
		Source:                  "def h(ctx, x): return (x, str(x))",
		Mode:                    "SCALAR",
		NullPolicy:              udf.NullCallHandler,
		ABIContract:             udf.PythonABIContract,
		AdapterVersion:          udf.PythonAdapterVersion,
		SDKVersion:              udf.PythonSDKVersion,
		ArgTypes:                []PythonTypeDescriptor{argument},
	})
	require.NoError(t, body.SetReturnValues(values))
	return body
}

func TestPythonMultiValueBody(t *testing.T) {
	i64, vc := types.T_int64.ToType(), types.New(types.T_varchar, 20, 0)
	named := []ReturnValue{NewReturnValue("n", i64), NewReturnValue("s", vc)}
	body := multiValuePythonBody(t, named)
	require.Nil(t, body.ReturnType)
	require.Len(t, body.ReturnTypes, 2)
	require.Equal(t, []string{"n", "s"}, body.ReturnNames)
	require.NoError(t, body.Validate())
	require.Equal(t, named, body.ReturnValues())

	raw, err := json.Marshal(body)
	require.NoError(t, err)
	u := &Udf{Language: udf.LanguagePython, RetType: MultiReturnTypeName(2), Body: string(raw),
		Args: []*Arg{{Name: "x", Type: "bigint"}}}
	require.NoError(t, u.LoadPythonTypeContract())
	require.NoError(t, u.ValidatePythonTypeContract())
	require.NoError(t, u.ValidatePythonCatalogSignature())
	require.Equal(t, types.T_tuple, u.GetRetType().Oid)
	values, err := u.ReturnValues()
	require.NoError(t, err)
	require.Equal(t, named, values)
	u.RetType = MultiReturnTypeName(3)
	require.ErrorContains(t, u.ValidatePythonCatalogSignature(), "does not match its 2 values")

	// the signature and the fingerprint cover every value
	input, output, signature, err := PythonSignatureMetadata(body.ArgTypes, body.ReturnDescriptors())
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(output, "["))
	single := multiValuePythonBody(t, []ReturnValue{NewReturnValue("", i64)})
	singleInput, singleOutput, singleSignature, err := PythonSignatureMetadata(single.ArgTypes, single.ReturnDescriptors())
	require.NoError(t, err)
	require.Equal(t, singleInput, input)
	require.NotEqual(t, singleOutput, output)
	require.NotEqual(t, singleSignature, signature)
	fingerprint, err := PythonRoutineBodyFingerprint(body)
	require.NoError(t, err)
	singleFingerprint, err := PythonRoutineBodyFingerprint(single)
	require.NoError(t, err)
	require.NotEqual(t, singleFingerprint, fingerprint)
	_, _, _, err = PythonSignatureMetadata(body.ArgTypes, nil)
	require.Error(t, err)

	unnamed := multiValuePythonBody(t, []ReturnValue{NewReturnValue("", i64), NewReturnValue("", vc)})
	require.Nil(t, unnamed.ReturnNames)
	require.NoError(t, unnamed.Validate())

	for name, mutate := range map[string]func(*PythonRoutineBody){
		"both shapes":      func(b *PythonRoutineBody) { b.ReturnType = &b.ReturnTypes[0] },
		"no return":        func(b *PythonRoutineBody) { b.ReturnTypes = nil; b.ReturnNames = nil },
		"one value":        func(b *PythonRoutineBody) { b.ReturnTypes = b.ReturnTypes[:1]; b.ReturnNames = b.ReturnNames[:1] },
		"empty list":       func(b *PythonRoutineBody) { b.ReturnTypes = b.ReturnTypes[:0]; b.ReturnNames = nil },
		"names count":      func(b *PythonRoutineBody) { b.ReturnNames = b.ReturnNames[:1] },
		"duplicate names":  func(b *PythonRoutineBody) { b.ReturnNames = []string{"n", "N"} },
		"empty name":       func(b *PythonRoutineBody) { b.ReturnNames = []string{"", ""} },
		"single and names": func(b *PythonRoutineBody) { b.ReturnType = &b.ReturnTypes[0]; b.ReturnTypes = nil },
	} {
		broken := multiValuePythonBody(t, named)
		mutate(&broken)
		require.Error(t, broken.Validate(), name)
	}
	require.Error(t, (&PythonRoutineBody{}).SetReturnValues([]ReturnValue{{Oid: types.T_decimal256, Width: 60}}))
}

// A value keeps its charset through the body: its Python descriptor, and the
// type a call yields, are those of the declaration.
func TestReturnValueKeepsCharset(t *testing.T) {
	for _, charset := range []uint8{types.CharsetLegacy, types.CharsetUTF8MB4Bin, types.CharsetUTF8} {
		declared := types.NewWithCharset(types.T_varchar, 10, 0, charset)
		descriptor, err := NewPythonTypeDescriptor(declared)
		require.NoError(t, err)
		body := multiValuePythonBody(t, []ReturnValue{NewReturnValue("", declared), NewReturnValue("", types.T_int64.ToType())})
		require.Equal(t, descriptor, body.ReturnTypes[0])
		raw, err := json.Marshal(body)
		require.NoError(t, err)
		decoded, err := DecodePythonRoutineBody(string(raw))
		require.NoError(t, err)
		require.Equal(t, declared.Charset, decoded.ReturnValues()[0].Type().Charset)
		again, err := NewPythonTypeDescriptor(decoded.ReturnValues()[0].Type())
		require.NoError(t, err)
		require.Equal(t, descriptor, again)
	}
}
