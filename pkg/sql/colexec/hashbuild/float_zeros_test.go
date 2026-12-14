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

package hashbuild

import (
	"bytes"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/stretchr/testify/require"
)

// floatZeros returns +0 and -0 of every float key type: two values that equal zero but
// differ in bytes, and nothing for another type.
func TestFloatZeros(t *testing.T) {
	mp := mpool.MustNewZero()
	toFloat := map[types.T]func([]byte) float64{
		types.T_float32: func(b []byte) float64 { return float64(types.DecodeFloat32(b)) },
		types.T_float64: func(b []byte) float64 { return types.DecodeFloat64(b) },
		types.T_bf16:    func(b []byte) float64 { return float64(types.DecodeFixed[types.BF16](b).ToFloat32()) },
		types.T_float16: func(b []byte) float64 { return float64(types.DecodeFixed[types.Float16](b).ToFloat32()) },
		types.T_float8:  func(b []byte) float64 { return float64(types.DecodeFixed[types.Float8](b).ToFloat32()) },
		types.T_float4:  func(b []byte) float64 { return float64(types.DecodeFixed[types.Float4](b).ToFloat32()) },
	}
	for oid, decode := range toFloat {
		v, err := floatZeros(oid.ToType(), mp)
		require.NoError(t, err, oid.String())
		require.Equal(t, 2, v.Length(), oid.String())
		pos, neg := v.GetRawBytesAt(0), v.GetRawBytesAt(1)
		require.Zero(t, decode(pos), oid.String())
		require.Zero(t, decode(neg), oid.String())
		require.False(t, bytes.Equal(pos, neg), "%s: +0 and -0 differ in bytes", oid.String())
		v.Free(mp)
	}
	v, err := floatZeros(types.T_int64.ToType(), mp)
	require.NoError(t, err)
	require.Zero(t, v.Length())
	v.Free(mp)
}
