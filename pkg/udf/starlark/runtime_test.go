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

package starlark

import (
	"context"
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/matrixorigin/matrixone/pkg/xcall/registry"
	"github.com/stretchr/testify/require"
)

// scalarFingerprint is the fingerprint the code before MODE gave the body
// of main(a) with an argument and a return value of BIGINT.
const scalarFingerprint = "fa50801a287e8166de2088dc843721daa060f854bc404c8afb1ac63ecd7c3844"

var (
	i64 = types.T_int64.ToType()
	vc  = types.T_varchar.ToType()
)

// bind binds source, as a function of args that returns rets in mode.
func bind(t *testing.T, mode, source string, args []types.Type, rets ...types.Type) registry.Callable {
	t.Helper()
	body := NewBody("", source)
	body.Mode = mode
	if len(rets) > 1 {
		for _, ret := range rets {
			body.Returns = append(body.Returns, udf.NewReturnValue("", ret))
		}
	}
	raw, err := EncodeBody(body)
	require.NoError(t, err)
	runtime, ok := registry.Lookup(udf.LanguageStarlark)
	require.True(t, ok)
	def := registry.Definition{Language: udf.LanguageStarlark, Body: raw, ArgTypes: args, ReturnTypes: rets}
	require.NoError(t, runtime.Validate(context.Background(), def))
	callable, err := runtime.Bind(context.Background(), def)
	require.NoError(t, err)
	t.Cleanup(callable.Free)
	return callable
}

func int64Vector(t *testing.T, mp *mpool.MPool, values []int64, nulls []bool) *vector.Vector {
	t.Helper()
	v := vector.NewVec(i64, mp)
	require.NoError(t, vector.AppendFixedList(v, values, nulls, mp))
	return v
}

// call calls c on rows rows of in, with one result of each of rets, and
// returns the results as text ("NULL" for NULL).
func call(t *testing.T, mp *mpool.MPool, c registry.Callable, in []*vector.Vector, rows int, rets ...types.Type) ([][]string, error) {
	t.Helper()
	out := make([]vector.FunctionResultWrapper, len(rets))
	for i, ret := range rets {
		out[i] = vector.NewFunctionResultWrapper(ret, mp)
		require.NoError(t, out[i].PreExtendAndReset(rows))
	}
	defer func() {
		for _, r := range out {
			r.Free()
		}
	}()
	if err := c.Call(context.Background(), in, rows, out); err != nil {
		return nil, err
	}
	texts := make([][]string, len(out))
	for i, r := range out {
		v := r.GetResultVector()
		require.Equal(t, rows, v.Length())
		for row := range rows {
			if v.IsNull(uint64(row)) {
				texts[i] = append(texts[i], "NULL")
			} else {
				texts[i] = append(texts[i], v.RowToString(row))
			}
		}
	}
	return texts, nil
}

// A VECTOR handler is called once per batch: main(n, a, b) with a frozen
// list of n values per argument, NULL as None; a CONST or DICT argument is
// a list too. The instance is reused across batches.
func TestVectorArguments(t *testing.T) {
	mp := mpool.MustNewZero()
	c := bind(t, udf.ModeVector, `
def main(n, a, b):
    return ["%d:%s:%s" % (n, a[i], b[i]) for i in range(n)]`, []types.Type{i64, vc}, vc)

	a := int64Vector(t, mp, []int64{1, 0, 3}, []bool{false, true, false})
	b, err := vector.NewConstBytes(vc, []byte("x"), 3, mp)
	require.NoError(t, err)
	got, err := call(t, mp, c, []*vector.Vector{a, b}, 3, vc)
	require.NoError(t, err)
	require.Equal(t, [][]string{{"3:1:x", "3:None:x", "3:3:x"}}, got)

	// A second batch: a constant NULL and a DICT argument.
	values := make([]int64, 120)
	for i := range values {
		values[i] = int64(i % 2)
	}
	flat := int64Vector(t, mp, values, nil)
	dict := vector.NewVec(i64, mp)
	encoded, err := vector.EncodeDict(dict, flat, mp)
	require.NoError(t, err)
	require.True(t, encoded)
	null := vector.NewConstNull(vc, 120, mp)
	got, err = call(t, mp, c, []*vector.Vector{dict, null}, 120, vc)
	require.NoError(t, err)
	for i, text := range got[0] {
		require.Equal(t, fmt.Sprintf("120:%d:None", i%2), text)
	}
	// Statement end drops the VECTOR buffers and keeps the compiled body.
	require.NotZero(t, c.RetainedBytes())
	c.Reset()
	require.Zero(t, c.RetainedBytes())
	again, err := call(t, mp, c, []*vector.Vector{a, b}, 3, vc)
	require.NoError(t, err)
	require.Len(t, again[0], 3)
	c.Free()
	c.Free()
	require.Zero(t, c.RetainedBytes())
	for _, v := range []*vector.Vector{a, b, flat, dict, null} {
		v.Free(mp)
	}
	require.Zero(t, mp.CurrNB())
}

// The argument lists are frozen: a handler cannot change them, nor what a
// later batch sees.
func TestVectorFrozenInput(t *testing.T) {
	mp := mpool.MustNewZero()
	c := bind(t, udf.ModeVector, `
def main(n, a):
    a.append(1)
    return a`, []types.Type{i64}, i64)
	a := int64Vector(t, mp, []int64{1, 2}, nil)
	_, err := call(t, mp, c, []*vector.Vector{a}, 2, i64)
	require.ErrorContains(t, err, "frozen")
	a.Free(mp)
}

// A VECTOR handler returns a list or tuple of n values of the return type; a
// multi-value one, a tuple of N such sequences.
func TestVectorResults(t *testing.T) {
	mp := mpool.MustNewZero()
	a := int64Vector(t, mp, []int64{1, 2, 3}, nil)
	defer a.Free(mp)
	in := []*vector.Vector{a}
	for source, msg := range map[string]string{
		"def main(n, a): return a[:2]":          "returned 2 values for 3 rows",
		"def main(n, a): return n":              "returned int, expected a list or tuple of 3 values",
		"def main(n, a): return ['x'] * n":      "returned string, expected BIGINT",
		"def main(n, a): return [None] + a[1:]": "",
		"def main(n, a): return tuple(a)":       "",
	} {
		c := bind(t, udf.ModeVector, source, []types.Type{i64}, i64)
		_, err := call(t, mp, c, in, 3, i64)
		if msg == "" {
			require.NoError(t, err, source)
		} else {
			require.ErrorContains(t, err, msg, source)
		}
	}

	c := bind(t, udf.ModeVector, "def main(n, a): return ([x * 10 for x in a], [str(x) for x in a])", []types.Type{i64}, i64, vc)
	got, err := call(t, mp, c, in, 3, i64, vc)
	require.NoError(t, err)
	require.Equal(t, [][]string{{"10", "20", "30"}, {"1", "2", "3"}}, got)
	// A value the call site does not use is not written.
	out := []vector.FunctionResultWrapper{nil, vector.NewFunctionResultWrapper(vc, mp)}
	require.NoError(t, out[1].PreExtendAndReset(3))
	require.NoError(t, c.Call(context.Background(), in, 3, out))
	require.Equal(t, []string{"1", "2", "3"}, vector.InefficientMustStrCol(out[1].GetResultVector()))
	out[1].Free()

	for source, msg := range map[string]string{
		"def main(n, a): return [a, a]":       "expected a tuple of 2 sequences",
		"def main(n, a): return (a,)":         "expected a tuple of 2 sequences",
		"def main(n, a): return (a, a[:1])":   "returned 1 values for 3 rows",
		"def main(n, a): return (a, ['x']*n)": "",
	} {
		c := bind(t, udf.ModeVector, source, []types.Type{i64}, i64, vc)
		_, err := call(t, mp, c, in, 3, i64, vc)
		if msg == "" {
			require.NoError(t, err, source)
		} else {
			require.ErrorContains(t, err, msg, source)
		}
	}
}

// A SCALAR handler is called once per row, on NULL too; a multi-value one
// returns a tuple or list of N values, or None.
func TestScalarCall(t *testing.T) {
	mp := mpool.MustNewZero()
	a := int64Vector(t, mp, []int64{1, 0, 3}, []bool{false, true, false})
	defer a.Free(mp)
	c := bind(t, "", "def main(a): return -1 if a == None else a * 2", []types.Type{i64}, i64)
	got, err := call(t, mp, c, []*vector.Vector{a}, 3, i64)
	require.NoError(t, err)
	require.Equal(t, [][]string{{"2", "-1", "6"}}, got)

	c = bind(t, "", "def main(a): return None if a == None else [a, str(a)]", []types.Type{i64}, i64, vc)
	got, err = call(t, mp, c, []*vector.Vector{a}, 3, i64, vc)
	require.NoError(t, err)
	require.Equal(t, [][]string{{"1", "NULL", "3"}, {"1", "NULL", "3"}}, got)

	// The argument tuple is reused across rows: *args is the handler's own.
	c = bind(t, "", "def main(*args): return str(args)", []types.Type{i64}, vc)
	got, err = call(t, mp, c, []*vector.Vector{a}, 3, vc)
	require.NoError(t, err)
	require.Equal(t, [][]string{{"(1,)", "(None,)", "(3,)"}}, got)

	c = bind(t, "", "def main(a): return (a,)", []types.Type{i64}, i64, vc)
	_, err = call(t, mp, c, []*vector.Vector{a}, 3, i64, vc)
	require.ErrorContains(t, err, "returned 1 values, expected 2")
}

// MODE VECTOR is recorded in the body only for VECTOR: the body and the
// fingerprint of a SCALAR function are those it had before MODE existed.
func TestModeKeepsScalarBodies(t *testing.T) {
	raw, err := EncodeBody(NewBody("", "def main(a): return a"))
	require.NoError(t, err)
	require.Equal(t, `{"definition_schema_version":1,"handler":"main","source":"def main(a): return a"}`, raw)
	fp, err := Fingerprint(raw, `["BIGINT"]`, "BIGINT")
	require.NoError(t, err)
	// The fingerprint of this revision before MODE existed.
	require.Equal(t, scalarFingerprint, fp)

	body := NewBody("", "def main(n, a): return a")
	body.Mode = udf.ModeVector
	raw, err = EncodeBody(body)
	require.NoError(t, err)
	decoded, err := DecodeBody(raw)
	require.NoError(t, err)
	require.Equal(t, udf.ModeVector, decoded.Mode)
	_, err = DecodeBody(`{"definition_schema_version":1,"handler":"main","source":"x = 1","mode":"ROW"}`)
	require.Error(t, err)
	// A VECTOR handler takes the row count first.
	runtime := Runtime{}
	err = runtime.Validate(context.Background(), registry.Definition{Language: udf.LanguageStarlark, Body: raw, ArgTypes: []types.Type{i64, i64}})
	require.Error(t, err)
}
