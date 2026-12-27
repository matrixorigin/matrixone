// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package hnsw

import (
	"testing"

	"github.com/stretchr/testify/require"
	usearch "github.com/unum-cloud/usearch/golang"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
)

func checkL2Order[T types.ArrayElement](t *testing.T, kind usearch.Quantization, far, near, query []T, wantNear, wantFar float32) {
	t.Helper()
	cfg := usearch.DefaultConfig(uint(len(query)))
	cfg.Metric, cfg.Quantization = usearch.L2sq, kind
	idx, err := NewHnswModelForBuild[T]("l2", vectorindex.IndexConfig{Usearch: cfg}, 1, 2, 0, t.TempDir())
	require.NoError(t, err)
	defer idx.Destroy()
	if NeedsQuantizeBounds(kind) {
		idx.Bounds = TrainQuantizeBounds([][]T{far, near})
	}
	require.NoError(t, idx.Add(1, far))
	require.NoError(t, idx.Add(2, near))
	for k := uint(1); k <= 2; k++ {
		keys, scores, err := idx.Search(query, k)
		require.NoError(t, err)
		require.Equal(t, []uint64{2, 1}[:k], keys)
		require.Equal(t, []float32{wantNear, wantFar}[:k], scores)
	}
}

func checkByteL2[T int8 | uint8 | float32 | float64](t *testing.T, kind usearch.Quantization, low int) {
	// 33025 full-range differences plus these tails give exactly 2^31-2 through 2^31+2.
	for i, tail := range [][9]int{{181, 16, 2}, {181, 16, 2, 1}, {181, 16, 2, 1, 1}, {181, 16, 2, 1, 1, 1}, {181, 16, 2, 2}} {
		far, query := make([]T, 33034), make([]T, 33034)
		for j := range query {
			query[j] = T(low + 255)
			far[j] = T(low)
		}
		for j, delta := range tail {
			far[33025+j] = T(low + 255 - delta)
		}
		checkL2Order(t, kind, far, query, query, 0, float32(int64(1)<<31+int64(i)-2))
	}

	// Check the upper bound used by the native uint32 accumulator. A larger
	// dimension limit must revisit the accumulator width.
	const maxSquared uint32 = types.MaxArrayDimension * 255 * 255
	far, query := make([]T, types.MaxArrayDimension), make([]T, types.MaxArrayDimension)
	for i := range far {
		far[i], query[i] = T(low), T(low+255)
	}
	checkL2Order(t, kind, far, query, query, 0, float32(maxSquared))
}

func TestByteL2Order(t *testing.T) {
	t.Run("int8", func(t *testing.T) { checkByteL2[int8](t, usearch.I8, -128) })
	t.Run("uint8", func(t *testing.T) { checkByteL2[uint8](t, usearch.U8, 0) })
	t.Run("float32-int8", func(t *testing.T) { checkByteL2[float32](t, usearch.I8, -128) })
	t.Run("float32-uint8", func(t *testing.T) { checkByteL2[float32](t, usearch.U8, 0) })
	t.Run("float64-int8", func(t *testing.T) { checkByteL2[float64](t, usearch.I8, -128) })
	t.Run("float64-uint8", func(t *testing.T) { checkByteL2[float64](t, usearch.U8, 0) })
}

func TestFloat16L2Order(t *testing.T) {
	far, near, query := make([]types.Float16, 512), make([]types.Float16, 512), make([]types.Float16, 512)
	for i := range far {
		far[i] = types.Float16FromFloat32(0.99609375)
		if i < 508 {
			near[i] = types.Float16FromFloat32(1)
		}
	}
	near[508] = types.Float16FromFloat32(0.078125)
	checkL2Order(t, usearch.F16, far, near, query, 508.006103515625, 508.0078125)

	// Even a parallel float32 reduction loses the small terms in each lane.
	for i := range far {
		if i < 64 {
			far[i] = types.Float16FromFloat32(4096)
		} else {
			far[i] = types.Float16FromFloat32(0.5)
		}
		near[i] = far[i]
	}
	clear(near[64:])
	checkL2Order(t, usearch.F16, far, near, query, 1<<30, 1<<30+128)
}

func TestFloat16L2OrderTails(t *testing.T) {
	// 4096 + 2^-12 rounds back to 4096 in float32. The squared
	// distance must retain the difference in both vector and tail lanes.
	for dim := 1; dim <= 9; dim++ {
		far, query := make([]types.Float16, dim), make([]types.Float16, dim)
		for _, pos := range []int{0, dim - 1} {
			far[pos] = types.Float16FromFloat32(4096)
			query[pos] = types.Float16FromFloat32(-1.0 / 4096)
			checkL2Order(t, usearch.F16, far, query, query, 0, 1<<24+2)
			far[pos], query[pos] = 0, 0
		}
	}
}
