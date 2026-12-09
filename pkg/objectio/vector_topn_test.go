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

package objectio

import (
	"bytes"
	"context"
	"errors"
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
	"github.com/stretchr/testify/require"
)

func TestRankedVectorTopDeferredKeyAndOwnership(t *testing.T) {
	ctx := t.Context()
	mp := mpool.MustNewZero()
	t.Cleanup(func() {
		require.Zero(t, mp.CurrNB())
		mpool.DeleteMPool(mp)
	})
	keyType := types.T_varchar.ToType()
	keyType.Charset = uint8(types.EnumCollationGeneralCI)
	var bound [2]*vector.Vector
	op := &IndexReaderTopOp{
		Typ: types.T_array_float32, NumVec: types.ArrayToBytes([]float32{0}),
		MetricType: metric.Metric_L2sqDistance, Limit: 2,
		Ranked: &RankedVectorTop{
			KeyType: keyType,
			Bind:    func(i int, v *vector.Vector) { bound[i] = v },
			Compare: func(i, j int, a, b int64) int {
				return bytes.Compare(bound[i].GetBytesAt(int(a)), bound[j].GetBytesAt(int(b)))
			},
		},
	}
	t.Cleanup(op.Ranked.Reset)
	run := func(ctx context.Context, scores []float32, keys []string, nullVector int, keyErr error) ([]int64, []float64, int, error) {
		t.Helper()
		v, k := vector.NewVec(types.T_array_float32.ToType()), vector.NewVec(keyType)
		defer v.Free(mp)
		defer k.Free(mp)
		for i, d := range scores {
			require.NoError(t, vector.AppendBytes(v, types.ArrayToBytes([]float32{d}), i == nullVector, mp))
			require.NoError(t, vector.AppendBytes(k, []byte(keys[i]), false, mp))
		}
		loads := 0
		sel, dist, err := topNVectorWithKey(ctx, nil, v, op, mp, func() (*vector.Vector, error) {
			loads++
			return k, keyErr
		})
		require.Equal(t, [2]*vector.Vector{}, bound)
		// Poison the backing area before release. Retained keys must live
		// independently of both the borrowed vector header and its bytes.
		clear(k.GetArea())
		return sel, dist, loads, err
	}
	a, b, c := "a-long-physical-primary-key", "B-long-physical-primary-key", "C-long-physical-primary-key"
	rows, scores, loads, err := run(ctx, []float32{1, 1, 0}, []string{a, c, b}, 2, nil)
	require.NoError(t, err)
	require.Equal(t, []int64{0, 1}, rows)
	require.Equal(t, []float64{1, 1}, scores)
	require.Equal(t, 1, loads)

	rows, _, loads, err = run(ctx, []float32{2, float32(math.NaN())}, []string{b, c}, -1, nil)
	require.NoError(t, err)
	require.NotNil(t, rows)
	require.Empty(t, rows)
	require.Zero(t, loads, "strictly worse rows must not read the key column")
	rows, scores, loads, err = run(ctx, []float32{1, 1}, []string{a, b}, -1, nil)
	require.NoError(t, err)
	require.Equal(t, []int64{1}, rows)
	require.Equal(t, []float64{1}, scores)
	require.Equal(t, 1, loads)

	fail := errors.New("key lease read failed")
	_, _, loads, err = run(ctx, []float32{0}, []string{c}, -1, fail)
	require.ErrorIs(t, err, fail)
	require.Equal(t, 1, loads)
	require.Zero(t, mp.CurrNB(), "a failed chunk releases the previous heap")
	rows, _, _, err = run(ctx, []float32{float32(math.NaN())}, []string{a}, -1, nil)
	require.NoError(t, err)
	require.Equal(t, []int64{0}, rows, "a short heap can retain NaN")
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	_, _, loads, err = run(cancelled, []float32{0}, []string{b}, -1, nil)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, loads)
	require.Zero(t, mp.CurrNB())
}

func TestRankedVectorTopLimits(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	vec := vector.NewVec(types.T_array_float32.ToType())
	key := vector.NewVec(types.T_int64.ToType())
	defer vec.Free(mp)
	defer key.Free(mp)
	op := &IndexReaderTopOp{
		Typ: types.T_array_float32, NumVec: types.ArrayToBytes([]float32{0}),
		MetricType: metric.Metric_L2sqDistance,
		Ranked:     &RankedVectorTop{KeyType: types.T_int64.ToType()},
	}
	defer op.Ranked.Reset()
	for _, limit := range []uint64{0, math.MaxUint64} {
		op.Limit = limit
		_, _, err := TopNVectorWithKey(t.Context(), nil, vec, key, op, mp)
		require.Error(t, err)
	}
	op.Limit = 260
	rows, scores, err := TopNVectorWithKey(t.Context(), nil, vec, key, op, mp)
	require.NoError(t, err)
	require.NotNil(t, rows)
	require.Empty(t, rows)
	require.Empty(t, scores)
	require.Zero(t, mp.CurrNB())
}
