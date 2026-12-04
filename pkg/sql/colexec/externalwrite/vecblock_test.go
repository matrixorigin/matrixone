// Copyright 2021 - 2024 Matrix Origin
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

package externalwrite

import (
	"bytes"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/stretchr/testify/require"
)

func vecBlockTestVector(t *testing.T, oid types.T, mp *mpool.MPool) *vector.Vector {
	t.Helper()
	f, _ := oid.BlockScaledFormat()
	cell, err := types.AppendBlockScaled(nil, f, []float32{1, -3, 0, 6})
	require.NoError(t, err)
	vec := vector.NewVec(types.New(oid, 4, 0), mp)
	require.NoError(t, vector.AppendBytes(vec, cell, false, mp))
	require.NoError(t, vector.AppendBytes(vec, nil, true, mp))
	return vec
}

// TestExternalWriteVecBlock checks that CSV and JSON-lines output carry a vecf8/vecf4
// cell exactly: the written text builds back into the same cell bytes.
func TestExternalWriteVecBlock(t *testing.T) {
	mp := mpool.MustNewZero()
	var w externalWriter
	for _, oid := range []types.T{types.T_array_float8, types.T_array_float4} {
		f, _ := oid.BlockScaledFormat()
		vec := vecBlockTestVector(t, oid, mp)
		want, err := types.BlockScaledToJSON(vec.GetBytesAt(0))
		require.NoError(t, err)

		val, quote, err := w.csvValue(vec, 0)
		require.NoError(t, err)
		require.True(t, quote)
		require.Equal(t, want, string(val))
		cell, err := types.StringToBlockScaled(f, string(val))
		require.NoError(t, err)
		require.Equal(t, vec.GetBytesAt(0), cell)

		var buf bytes.Buffer
		require.NoError(t, w.appendJSONValue(&buf, vec, 0))
		require.Equal(t, want, buf.String())
		require.True(t, json.Valid(buf.Bytes()))
		vec.Free(mp)

		// a negative-zero element is written as -0 and builds back into the same bytes
		const nz = `{"g":1,"s":[1],"v":[-0]}`
		nzCell, err := types.BlockScaledFromJSON(f, nz)
		require.NoError(t, err)
		vec = vector.NewVec(types.New(oid, 1, 0), mp)
		require.NoError(t, vector.AppendBytes(vec, nzCell, false, mp))
		val, _, err = w.csvValue(vec, 0)
		require.NoError(t, err)
		require.Equal(t, nz, string(val))
		buf.Reset()
		require.NoError(t, w.appendJSONValue(&buf, vec, 0))
		require.Equal(t, nz, buf.String())
		cell, err = types.BlockScaledFromJSON(f, buf.String())
		require.NoError(t, err)
		require.Equal(t, nzCell, cell)
		vec.Free(mp)
	}
}
