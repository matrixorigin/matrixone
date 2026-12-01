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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestIVFVectorStorable(t *testing.T) {
	proc := testutil.NewProcess(t)
	f64 := types.T_float64.ToType()
	quant := types.T_varchar.ToType()
	boolT := types.T_bool.ToType()
	t.Run("current value and null base", func(t *testing.T) {
		// An out-of-range embedding is no longer ignored after its source is repaired.
		fc := NewFunctionTestCase(proc, []FunctionTestInput{
			NewFunctionTestInput(types.T_array_float64.ToType(), [][]float64{{1e200, 2}, {1, 2}, {0, 0}}, []bool{false, false, true}),
			NewFunctionTestConstInput(quant, []string{"float16"}, nil),
			NewFunctionTestConstInput(f64, []float64{0}, []bool{true}),
			NewFunctionTestConstInput(f64, []float64{0}, []bool{true}),
		}, NewFunctionTestResult(boolT, false, []bool{false, true, false}, []bool{false, false, true}), ivfVectorStorable)
		ok, info := fc.RunAndFree()
		require.True(t, ok, info)
	})
	t.Run("trained bounds apply only when known", func(t *testing.T) {
		fc := NewFunctionTestCase(proc, []FunctionTestInput{
			NewFunctionTestInput(types.T_array_float32.ToType(), [][]float32{{100}, {100}, {1}}, nil),
			NewFunctionTestConstInput(quant, []string{"int8"}, nil),
			NewFunctionTestInput(f64, []float64{0, 0, 0}, []bool{false, true, false}),
			NewFunctionTestInput(f64, []float64{1e-35, 0, 1e-35}, []bool{false, true, false}),
		}, NewFunctionTestResult(boolT, false, []bool{false, true, true}, nil), ivfVectorStorable)
		ok, info := fc.RunAndFree()
		require.True(t, ok, info)
	})
	for _, oid := range []types.T{types.T_array_float32, types.T_array_float64, types.T_array_float16,
		types.T_array_bf16, types.T_array_int8, types.T_array_uint8} {
		f, ok := GetFunctionByNameWithoutError("mo_ivf_vector_storable", []types.Type{oid.ToType(), quant, f64, f64})
		require.True(t, ok, oid.String())
		require.False(t, f.needCast, oid.String())
		require.Equal(t, boolT, f.retType)
	}
}
