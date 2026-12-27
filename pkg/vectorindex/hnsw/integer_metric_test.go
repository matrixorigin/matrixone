// Copyright 2022 Matrix Origin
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

package hnsw

import (
	"bytes"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/stretchr/testify/require"
	usearch "github.com/unum-cloud/usearch/golang"
)

// Check the native top-k before a shard can discard the better candidate.
// Scores here are USearch's float32 distances (1 - dot for inner product).
func checkIntegerTopK[T int8 | uint8](t *testing.T, typ types.T, m usearch.Metric, query, first, second []T, wantFirst, wantSecond float32) {
	t.Helper()
	kind, err := QuantizationToUsearch(int32(typ))
	require.NoError(t, err)
	cfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(uint(len(query)))}
	cfg.Usearch.Quantization, cfg.Usearch.Metric = kind, m
	idx, err := NewHnswModelForBuild[T]("integer", cfg, 1, 2, 0, "")
	require.NoError(t, err)
	defer func() { require.NoError(t, idx.Destroy()) }()
	idx.Bounds = BaseBounds(int32(typ))
	require.NoError(t, idx.Add(1, second))
	require.NoError(t, idx.Add(2, first))
	for _, k := range []uint{1, 2} {
		keys, scores, err := idx.Search(query, k)
		require.NoError(t, err)
		require.Equal(t, []usearch.Key{2, 1}[:k], keys)
		require.Equal(t, wantFirst, scores[0])
		if k == 2 && m == usearch.InnerProduct {
			require.Equal(t, wantSecond, scores[1])
		} else if k == 2 {
			require.InEpsilon(t, wantSecond, scores[1], 1e-6)
		}
	}
}

func TestIntegerInnerProductTopK(t *testing.T) {
	// #36316. The first row's dot product is larger by 255, but adding
	// alternating large and small terms in float32 loses that lead.
	q := bytes.Repeat([]byte{255}, 8192)
	a := bytes.Repeat([]byte{255, 1}, 4096)
	b := append(bytes.Repeat([]byte{255}, 4096), bytes.Repeat([]byte{1}, 4096)...)
	b[0]--
	checkIntegerTopK(t, types.T_array_uint8, usearch.InnerProduct, q, a, b, 1-267386880, 1-267386625)
}

func TestIntegerInnerProductMaxDimension(t *testing.T) {
	const n = types.MaxArrayDimension
	q := bytes.Repeat([]byte{255}, n)
	checkIntegerTopK(t, types.T_array_uint8, usearch.InnerProduct, q, q, make([]byte, n), 1-255*255*n, 1)
	a, b := make([]int8, n), make([]int8, n)
	for i := range a {
		a[i], b[i] = -128, 127
	}
	checkIntegerTopK(t, types.T_array_int8, usearch.InnerProduct, a, a, b, 1-128*128*n, 1+128*127*n)
}

func TestIntegerCosineTopK(t *testing.T) {
	// #36315. The almost parallel row must have positive distance.
	t.Run("unsigned", func(t *testing.T) {
		q := []uint8{255, 251}
		checkIntegerTopK(t, types.T_array_uint8, usearch.Cosine, q, q, []uint8{254, 250}, 0, 4.91964025e-10)
	})
	t.Run("signed", func(t *testing.T) {
		q := []int8{127, 3}
		checkIntegerTopK(t, types.T_array_int8, usearch.Cosine, q, q, []int8{126, 3}, 0, 1.7553979492213045e-08)
	})
}
