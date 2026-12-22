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

package jq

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

// scalarFingerprint is the fingerprint the code before MODE gave the body of
// $a + 1 with an argument a and a return value of BIGINT.
const scalarFingerprint = "7f45917b1a67ac71cbea4aa34dbf82e5199e1800caa90652252893d50b567562"

var (
	i64 = types.T_int64.ToType()
	vc  = types.T_varchar.ToType()
)

// bind binds source, a program of the arguments names of types args that
// returns rets, in mode.
func bind(t *testing.T, mode, source string, names []string, args []types.Type, rets ...types.Type) registry.Callable {
	t.Helper()
	body := NewBody(source, names)
	body.Mode = mode
	if len(rets) > 1 {
		for _, ret := range rets {
			body.Returns = append(body.Returns, udf.NewReturnValue("", ret))
		}
	}
	raw, err := EncodeBody(body)
	require.NoError(t, err)
	runtime, ok := registry.Lookup(udf.LanguageJq)
	require.True(t, ok)
	def := registry.Definition{Language: udf.LanguageJq, Body: raw, ArgTypes: args, ReturnTypes: rets}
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

// A VECTOR program runs once per batch: . and $ARGS are the array of the
// rows, each the array of its arguments, and $name is an argument's column;
// NULL is null, and a CONST or DICT argument is a column too. The instance
// is reused across batches.
func TestVectorArguments(t *testing.T) {
	mp := mpool.MustNewZero()
	c := bind(t, udf.ModeVector,
		`. as $rows | [range(length) as $i | "\(length):\($rows[$i]):\($ARGS[$i][0]):\($a[$i]):\($b[$i])"]`,
		[]string{"a", "b"}, []types.Type{i64, vc}, vc)

	a := int64Vector(t, mp, []int64{1, 0, 3}, []bool{false, true, false})
	b, err := vector.NewConstBytes(vc, []byte("x"), 3, mp)
	require.NoError(t, err)
	got, err := call(t, mp, c, []*vector.Vector{a, b}, 3, vc)
	require.NoError(t, err)
	require.Equal(t, [][]string{{`3:[1,"x"]:1:1:x`, `3:[null,"x"]:null:null:x`, `3:[3,"x"]:3:3:x`}}, got)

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
		require.Equal(t, fmt.Sprintf("120:[%d,null]:%d:%d:null", i%2, i%2, i%2), text)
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

// A VECTOR program emits one array of n results; a multi-value one, of n
// arrays of N values.
func TestVectorResults(t *testing.T) {
	mp := mpool.MustNewZero()
	a := int64Vector(t, mp, []int64{1, 2, 3}, nil)
	defer a.Free(mp)
	in := []*vector.Vector{a}
	for source, msg := range map[string]string{
		`$a[:2]`:             "returned 2 results for 3 rows",
		`length`:             "returned number, expected an array of 3 results",
		`$a | map(tostring)`: "returned a string, expected BIGINT",
		`$a[]`:               "returned more than one value",
		`empty`:              "returned null, expected an array of 3 results",
		`[null] + $a[1:]`:    "",
		`map(.[0] * 2)`:      "",
	} {
		c := bind(t, udf.ModeVector, source, []string{"a"}, []types.Type{i64}, i64)
		_, err := call(t, mp, c, in, 3, i64)
		if msg == "" {
			require.NoError(t, err, source)
		} else {
			require.ErrorContains(t, err, msg, source)
		}
	}

	c := bind(t, udf.ModeVector, `$a | map([. * 10, tostring])`, []string{"a"}, []types.Type{i64}, i64, vc)
	got, err := call(t, mp, c, in, 3, i64, vc)
	require.NoError(t, err)
	require.Equal(t, [][]string{{"10", "20", "30"}, {"1", "2", "3"}}, got)
	// A value the call site does not use is not written.
	out := []vector.FunctionResultWrapper{vector.NewFunctionResultWrapper(i64, mp), nil}
	require.NoError(t, out[0].PreExtendAndReset(3))
	require.NoError(t, c.Call(context.Background(), in, 3, out))
	require.Equal(t, []int64{10, 20, 30}, vector.MustFixedColWithTypeCheck[int64](out[0].GetResultVector()))
	out[0].Free()

	for source, msg := range map[string]string{
		`$a | map([.])`:      "returned 1 values, expected 2",
		`$a | map(.)`:        "returned number, expected an array of 2 values",
		`$a | map(null)`:     "",
		`$a | map([., "x"])`: "",
	} {
		c := bind(t, udf.ModeVector, source, []string{"a"}, []types.Type{i64}, i64, vc)
		_, err := call(t, mp, c, in, 3, i64, vc)
		if msg == "" {
			require.NoError(t, err, source)
		} else {
			require.ErrorContains(t, err, msg, source)
		}
	}
}

// A SCALAR program runs once per row, on NULL too; a multi-value one
// returns an array of N values, or null.
func TestScalarCall(t *testing.T) {
	mp := mpool.MustNewZero()
	a := int64Vector(t, mp, []int64{1, 0, 3}, []bool{false, true, false})
	defer a.Free(mp)
	c := bind(t, "", `($a // -1) * 2`, []string{"a"}, []types.Type{i64}, i64)
	got, err := call(t, mp, c, []*vector.Vector{a}, 3, i64)
	require.NoError(t, err)
	require.Equal(t, [][]string{{"2", "-2", "6"}}, got)

	c = bind(t, "", `if $a == null then null else [$a, ($a | tostring)] end`, []string{"a"}, []types.Type{i64}, i64, vc)
	got, err = call(t, mp, c, []*vector.Vector{a}, 3, i64, vc)
	require.NoError(t, err)
	require.Equal(t, [][]string{{"1", "NULL", "3"}, {"1", "NULL", "3"}}, got)
}

// MODE VECTOR is recorded in the body only for VECTOR: the body and the
// fingerprint of a SCALAR function are those it had before MODE existed.
func TestModeKeepsScalarBodies(t *testing.T) {
	raw, err := EncodeBody(NewBody("$a + 1", []string{"a"}))
	require.NoError(t, err)
	require.Equal(t, `{"definition_schema_version":1,"source":"$a + 1","arg_names":["a"]}`, raw)
	fp, err := Fingerprint(raw, `["BIGINT"]`, "BIGINT")
	require.NoError(t, err)
	require.Equal(t, scalarFingerprint, fp)

	body := NewBody("$a", []string{"a"})
	body.Mode = udf.ModeVector
	raw, err = EncodeBody(body)
	require.NoError(t, err)
	decoded, err := DecodeBody(raw)
	require.NoError(t, err)
	require.Equal(t, udf.ModeVector, decoded.Mode)
	_, err = DecodeBody(`{"definition_schema_version":1,"source":".","arg_names":[],"mode":"ROW"}`)
	require.Error(t, err)
}
