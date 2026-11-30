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

package containers

import (
	"bytes"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// TestLowPrecisionFloatBatchWALRoundTrip writes a batch with bf16, float16, float8 and
// float4 columns as an append command does and reads it back as WAL replay does.
func TestLowPrecisionFloatBatchWALRoundTrip(t *testing.T) {
	mp := mpool.MustNewZero()
	bat := batch.NewBatchWithDeletes(0)
	defer bat.Close()
	id := MakeVector(types.T_int32.ToType(), mp)
	id.MustAppendValue(int32(1), false)
	id.MustAppendValue(int32(2), false)
	bat.AddVector(id)
	cols := map[string]types.T{"a": types.T_bf16, "b": types.T_float16, "c": types.T_float8, "d": types.T_float4}
	for _, name := range []string{"a", "b", "c", "d"} {
		vec := MakeVector(cols[name].ToType(), mp)
		switch cols[name] {
		case types.T_bf16:
			vec.MustAppendValue(types.BF16FromFloat32(1.5), false)
		case types.T_float16:
			vec.MustAppendValue(types.Float16FromFloat32(1.5), false)
		case types.T_float8:
			vec.MustAppendValue(types.Float8FromFloat32(1.5), false)
		case types.T_float4:
			vec.MustAppendValue(types.Float4FromFloat32(1.5), false)
		}
		vec.MustAppendValue(nil, true)
		bat.AddVector(vec)
	}
	var buf bytes.Buffer
	attrs := []string{"id", "a", "b", "c", "d"}
	_, err := WriteBatch(bat, attrs, &buf)
	require.NoError(t, err)
	got := batch.NewBatchWithDeletes(0)
	defer got.Close()
	names, _, err := ReadBatch(got, bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)
	require.Equal(t, attrs, names)
	require.Len(t, got.Vecs, len(bat.Vecs))
	w := got.CloneWindow(1, 1, mp)
	defer w.Close()
	for i, name := range names {
		require.Equal(t, bat.Vecs[i].GetType().Oid, got.Vecs[i].GetType().Oid, name)
		require.Equal(t, 2, got.Vecs[i].Length(), name)
		require.Equal(t, bat.Vecs[i].GetValue(0), got.Vecs[i].GetValue(0), name)
		if name != "id" {
			require.True(t, w.Vecs[i].IsNull(0), name)
		}
	}
}

// TestLowPrecisionFloatVectorGetUpdate reads and updates non-null bf16, float16, float8 and
// float4 values through the vector wrapper.
func TestLowPrecisionFloatVectorGetUpdate(t *testing.T) {
	mp := mpool.MustNewZero()
	for _, tc := range []struct {
		oid      types.T
		one, two any
	}{
		{types.T_bf16, types.BF16FromFloat32(1.5), types.BF16FromFloat32(2)},
		{types.T_float16, types.Float16FromFloat32(1.5), types.Float16FromFloat32(2)},
		{types.T_float8, types.Float8FromFloat32(1.5), types.Float8FromFloat32(2)},
		{types.T_float4, types.Float4FromFloat32(1.5), types.Float4FromFloat32(2)},
	} {
		vec := MakeVector(tc.oid.ToType(), mp)
		vec.MustAppendValue(tc.one, false)
		vec.MustAppendValue(nil, true)
		require.Equal(t, tc.one, vec.GetValue(0), tc.oid.String())
		v, isNull := vector.GetAny(vec, 0, false), vec.IsNull(0)
		require.Equal(t, tc.one, v, tc.oid.String())
		require.False(t, isNull, tc.oid.String())
		UpdateValue(vec, uint32(0), tc.two, false, vec.MPool())
		require.Equal(t, tc.two, vec.GetValue(0), tc.oid.String())
		UpdateValue(vec, uint32(1), tc.one, false, vec.MPool())
		require.False(t, vec.IsNull(1), tc.oid.String())
		require.Equal(t, tc.one, vec.GetValue(1), tc.oid.String())
		UpdateValue(vec, uint32(0), nil, true, vec.MPool())
		require.True(t, vec.IsNull(0), tc.oid.String())
		ReleaseVector(vec)
	}
	require.Zero(t, mp.CurrNB())
}
