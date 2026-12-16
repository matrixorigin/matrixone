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

package types

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// sparseEqualsDense checks that the sparse text parses to the same vector as
// the dense text, for one element type.
func sparseEqualsDense[T ArrayElement](t *testing.T, sparse, dense string) {
	t.Helper()
	want, err := StringToArray[T](dense)
	require.NoError(t, err)
	got, err := StringToArray[T](sparse)
	require.NoError(t, err, sparse)
	require.Equal(t, want, got, sparse)
}

func TestSparseTextToArray(t *testing.T) {
	for _, c := range []struct{ sparse, dense string }{
		{"{0:1.5,2:3.5}/5", "[1.5,0,3.5,0,0]"},
		{"{2:3.5,0:1.5}/5", "[1.5,0,3.5,0,0]"},
		{" { 4 : -2 , 0 : 1 } / 5 ", "[1,0,0,0,-2]"},
		{"{}/3", "[0,0,0]"},
		{"{0:0}/1", "[0]"},
		{"{006:1}/007", "[0,0,0,0,0,0,1]"},
	} {
		sparseEqualsDense[float32](t, c.sparse, c.dense)
		sparseEqualsDense[float64](t, c.sparse, c.dense)
		sparseEqualsDense[BF16](t, c.sparse, c.dense)
		sparseEqualsDense[Float16](t, c.sparse, c.dense)
	}
	sparseEqualsDense[int8](t, "{2:-128,0:127}/4", "[127,0,-128,0]")
	sparseEqualsDense[int8](t, "{}/2", "[0,0]")
	sparseEqualsDense[uint8](t, "{1:255,0:7}/3", "[7,255,0]")

	// the full dimension range
	got, err := StringToArray[float32](fmt.Sprintf("{%d:1}/%d", MaxArrayDimension-1, MaxArrayDimension))
	require.NoError(t, err)
	require.Len(t, got, MaxArrayDimension)
	require.Equal(t, float32(1), got[MaxArrayDimension-1])
}

func TestSparseTextToArrayErrors(t *testing.T) {
	for _, c := range []struct{ input, err string }{
		{"{0:1}", "malformed sparse vector input: {0:1}"},
		{"{0:1}/", "malformed sparse vector input"},
		{"{0:1}/0", "malformed sparse vector input"},
		{"{0:1}/+5", "malformed sparse vector input"},
		{"{0:1}/-5", "malformed sparse vector input"},
		{"{0:1}/5x", "malformed sparse vector input"},
		{"{0:1}/99999999999", "malformed sparse vector input"},
		{"{0:1/5", "malformed sparse vector input"},
		{"{0:1,}/5", "malformed sparse vector input"},
		{"{,}/5", "malformed sparse vector input"},
		{"{0}/5", "malformed sparse vector input"},
		{"{-1:1}/5", "malformed sparse vector input"},
		{"{1.0:1}/5", "malformed sparse vector input"},
		{"{:1}/5", "malformed sparse vector input"},
		{"{0:1}/65536", "typeLen is over the MaxVectorLen: 65535"},
		{"{5:1}/5", "sparse vector index 5 is out of range for dimension 5"},
		{"{1:1,0:2,1:3}/5", "sparse vector index 1 appears twice"},
		{"{0:a}/5", "error while casting a to FLOAT"},
		{"{0:NaN}/5", "vector element cannot be NaN or Inf"},
		{"{0:}/5", "error while casting"},
	} {
		_, err := StringToArray[float32](c.input)
		require.ErrorContains(t, err, c.err, c.input)
	}
	// each element is checked as in the "[...]" form
	_, err := StringToArray[int8]("{0:1.5}/2")
	require.ErrorContains(t, err, "error while casting 1.5")
	_, err = StringToArray[uint8]("{0:300}/2")
	require.ErrorContains(t, err, "error while casting 300")
	_, err = StringToArray[Float16]("{0:70000}/2")
	require.ErrorContains(t, err, "out of range")
}

// The column parser (LOAD, external tables, value parsing) checks the sparse
// form's dimension against the declared one, as for "[...]".
func TestSparseTextColumnParser(t *testing.T) {
	for _, oid := range []T{T_array_float32, T_array_float64, T_array_bf16, T_array_float16,
		T_array_int8, T_array_uint8, T_array_float8, T_array_float4} {
		parse, err := ParseFunc[[]byte](New(oid, 4, 0), TextParseOptions{})
		require.NoError(t, err)
		sparse, err := parse("{1:2,3:4}/4")
		require.NoError(t, err, oid.String())
		dense, err := parse("[0,2,0,4]")
		require.NoError(t, err)
		require.Equal(t, dense, sparse, oid.String())
		_, err = parse("{1:2}/5")
		require.ErrorContains(t, err, "expected vector dimension 4 != actual dimension 5", oid.String())
	}
	// an unsized column takes the dimension as written
	parse, err := ParseFunc[[]byte](New(T_array_float32, MaxArrayDimension, 0), TextParseOptions{})
	require.NoError(t, err)
	got, err := parse("{2:1}/3")
	require.NoError(t, err)
	require.Equal(t, ArrayToBytes([]float32{0, 0, 1}), got)
}

func TestIsBlockScaledJSONExcludesSparse(t *testing.T) {
	require.True(t, IsBlockScaledJSON(` {"g":1,"s":[1],"v":[1]} `))
	require.False(t, IsBlockScaledJSON("{0:1.5}/5"))
	require.False(t, IsBlockScaledJSON(" {0:1.5} / 5\n"))
	require.False(t, IsBlockScaledJSON("[1,2]"))
	// the sparse form of a vecf8 is quantized like its "[...]" form
	sparse, err := StringToBlockScaled(BlockScaledMXFP8, "{0:1.5,2:3.5}/3")
	require.NoError(t, err)
	dense, err := StringToBlockScaled(BlockScaledMXFP8, "[1.5,0,3.5]")
	require.NoError(t, err)
	require.Equal(t, dense, sparse)
}
