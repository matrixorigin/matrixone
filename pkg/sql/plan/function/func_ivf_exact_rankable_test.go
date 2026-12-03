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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
	"github.com/stretchr/testify/require"
)

func TestIVFExactRankable(t *testing.T) {
	proc := testutil.NewProcess(t)
	f64 := types.T_float64.ToType()
	m := types.T_uint16.ToType()
	quant := types.T_varchar.ToType()
	boolT := types.T_bool.ToType()
	t.Run("distinguish SQL score from storage domain", func(t *testing.T) {
		vec := types.T_array_float64.ToType()
		fc := NewFunctionTestCase(proc, []FunctionTestInput{
			NewFunctionTestInput(vec, [][]float64{{1e200, 2}, {1, 2}, {0, 0}, {100000, 0}, {1e200, 2}, {1e200, 2}},
				[]bool{false, false, true, false, false, false}),
			NewFunctionTestInput(vec, [][]float64{{0, 0}, {0, 0}, {0, 0}, {0, 0}, {0, 0}, {1e200, 2}},
				[]bool{false, false, false, false, true, false}),
			NewFunctionTestConstInput(m, []uint16{uint16(metric.Metric_L2Distance)}, nil),
			NewFunctionTestConstInput(quant, []string{"float16"}, nil),
			NewFunctionTestConstInput(f64, []float64{0}, []bool{true}),
			NewFunctionTestConstInput(f64, []float64{0}, []bool{true}),
		}, NewFunctionTestResult(boolT, false, []bool{false, true, true, true, true, true}, nil), ivfExactRankable)
		ok, info := fc.RunAndFree()
		require.True(t, ok, info)
	})
	t.Run("affine quantization may reject a finite score", func(t *testing.T) {
		vec := types.T_array_float32.ToType()
		fc := NewFunctionTestCase(proc, []FunctionTestInput{
			NewFunctionTestInput(vec, [][]float32{{100}, {100}, {1}}, nil),
			NewFunctionTestConstInput(vec, [][]float32{{0}}, nil),
			NewFunctionTestConstInput(m, []uint16{uint16(metric.Metric_L2Distance)}, nil),
			NewFunctionTestConstInput(quant, []string{"int8"}, nil),
			NewFunctionTestInput(f64, []float64{0, 0, 0}, []bool{false, true, false}),
			NewFunctionTestInput(f64, []float64{1e-35, 0, 1e-35}, []bool{false, true, false}),
		}, NewFunctionTestResult(boolT, false, []bool{true, true, true}, nil), ivfExactRankable)
		ok, info := fc.RunAndFree()
		require.True(t, ok, info)
	})
	for _, oid := range []types.T{types.T_array_float32, types.T_array_float64, types.T_array_float16,
		types.T_array_bf16, types.T_array_int8, types.T_array_uint8} {
		f, ok := GetFunctionByNameWithoutError("mo_ivf_exact_rankable", []types.Type{oid.ToType(), oid.ToType(), m, quant, f64, f64})
		require.True(t, ok, oid.String())
		require.False(t, f.needCast, oid.String())
		require.Equal(t, boolT, f.retType)
	}
}

func TestIVFExactSQLScoreDomain(t *testing.T) {
	x := types.ArrayToBytes([]float64{1e40, 0})
	y := types.ArrayToBytes([]float64{0, 0})
	l2, err := ivfSQLDistance(types.T_array_float64, metric.Metric_L2Distance)
	require.NoError(t, err)
	_, err = l2(x, y)
	require.True(t, metric.IsDistanceOverflow(err, metric.Metric_L2Distance))

	squared, err := ivfSQLDistance(types.T_array_float64, metric.Metric_L2sqDistance)
	require.NoError(t, err)
	score, err := squared(x, y)
	require.NoError(t, err)
	require.InDelta(t, 1e80, score, 1e64)

	_, err = l2(x, types.ArrayToBytes([]float64{0}))
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput))
	require.False(t, metric.IsDistanceOverflow(err, metric.Metric_L2Distance))
	require.False(t, metric.IsDistanceOverflow(moerr.NewInternalErrorNoCtx("unrelated"), metric.Metric_L2Distance))
}
