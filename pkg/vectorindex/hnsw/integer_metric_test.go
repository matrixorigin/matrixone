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

	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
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

// Moving one unit between the last two coordinates changes the dot product
// by exactly one, even at the first dimension that can exceed float32 precision.
func checkIntegerIPSearch[T int8 | uint8](t *testing.T, typ types.T, n int, base, probe, high T) {
	t.Helper()
	mp := mpool.MustNewZero()
	proc := sqlexec.NewSqlProcess(testutil.NewProcessWithOwnedMPool(t, "", mp))
	cfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(uint(n))}
	var err error
	cfg.Usearch.Quantization, err = QuantizationToUsearch(int32(typ))
	require.NoError(t, err)
	cfg.Usearch.Metric = usearch.InnerProduct
	search := NewHnswSearch[T](cfg, vectorindex.IndexTableConfig{ThreadsSearch: 1})
	defer search.Destroy()
	q := make([]T, n)
	row := make([]T, n)
	for i := range q {
		q[i], row[i] = probe, base
	}
	q[n-2], q[n-1] = high, high-1
	var dots [5]int64
	// Each shard's local best must survive LIMIT 1. The global best is
	// in the second shard and has the largest key, to challenge key ties.
	for _, ids := range [][]int64{{1, 3}, {2, 4}} {
		idx, err := NewHnswModelForBuild[T]("integer", cfg, 1, 2, 0, "")
		require.NoError(t, err)
		search.Indexes = append(search.Indexes, idx)
		idx.Bounds = BaseBounds(int32(typ))
		for _, id := range ids {
			row[n-2], row[n-1] = high-4+T(id), high-T(id)
			for i, x := range row {
				dots[id] += int64(x) * int64(q[i])
			}
			require.NoError(t, idx.Add(id, row))
		}
	}
	check := func(rt vectorindex.RuntimeConfig, want ...int64) {
		t.Helper()
		keys, scores, err := search.Search(proc, q, rt)
		require.NoError(t, err)
		require.Equal(t, want, keys)
		require.Len(t, scores, len(want))
		for i, id := range want {
			require.Equal(t, -float64(dots[id]), scores[i])
		}
	}
	check(vectorindex.RuntimeConfig{Limit: 1}, 4)
	check(vectorindex.RuntimeConfig{Limit: 2}, 4, 3)
	check(vectorindex.RuntimeConfig{Limit: 8}, 4, 3, 2, 1)
	// Filter out the winner and keep two colliding candidates in one shard.
	v := vector.NewVec(types.T_int64.ToType(), mp)
	defer v.Free(mp)
	for _, id := range []int64{1, 2, 3, 42} {
		require.NoError(t, vector.AppendFixed(v, id, false, mp))
	}
	f, err := docfilter.NewForC(v, nil)
	require.NoError(t, err)
	defer f.Free()
	rt := vectorindex.RuntimeConfig{Limit: 1, Membership: f, MembershipCount: 4}
	check(rt, 3)
	rt.Iterative = true
	rt.ResultLimit = 1
	check(rt, 3)
	rt.ExactThreshold = 4
	check(rt, 3)
	rt.Limit = 4
	check(rt, 3, 2, 1)
}

func TestIntegerInnerProductSearch(t *testing.T) {
	t.Run("first wide uint8", func(t *testing.T) { checkIntegerIPSearch[uint8](t, types.T_array_uint8, 259, 255, 255, 255) })
	t.Run("first wide int8", func(t *testing.T) { checkIntegerIPSearch[int8](t, types.T_array_int8, 1025, -128, -128, 127) })
	t.Run("negative int8", func(t *testing.T) {
		checkIntegerIPSearch[int8](t, types.T_array_int8, types.MaxArrayDimension, -128, 127, 127)
	})
	// At the low end of the U8 dot range, neighboring keys sit just below INT32_MAX.
	t.Run("small uint8 dots", func(t *testing.T) { checkIntegerIPSearch[uint8](t, types.T_array_uint8, 259, 0, 0, 4) })
	t.Run("maximum uint8 dots", func(t *testing.T) {
		checkIntegerIPSearch[uint8](t, types.T_array_uint8, types.MaxArrayDimension, 255, 255, 255)
	})
}

func TestIntegerIPDistanceWidth(t *testing.T) {
	cfg := usearch.DefaultConfig(0)
	cfg.Metric = usearch.InnerProduct
	cfg.Quantization = usearch.U8
	require.False(t, needsWideIPOutput(make([]uint8, 258), cfg))
	require.True(t, needsWideIPOutput(make([]uint8, 259), cfg))
	require.False(t, needsWideIPOutput(make([]float32, 2048), cfg))
	cfg.Quantization = usearch.I8
	require.False(t, needsWideIPOutput(make([]int8, 1024), cfg))
	require.True(t, needsWideIPOutput(make([]int8, 1025), cfg))
	cfg.Metric = usearch.L2sq
	require.False(t, needsWideIPOutput(make([]int8, 2048), cfg))
}
