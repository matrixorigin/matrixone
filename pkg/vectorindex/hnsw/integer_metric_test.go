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
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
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

// Make key 4 the nearest, followed by 3, 2 and 1. For IP, moving one
// unit between the last two coordinates changes the dot product by one.
// For L2, vary the final delta against a shared high squared distance.
func checkIntegerShards[T int8 | uint8](t *testing.T, typ types.T, n int, base, probe, high T, m usearch.Metric) {
	t.Helper()
	mp := mpool.MustNewZero()
	proc := sqlexec.NewSqlProcess(testutil.NewProcessWithOwnedMPool(t, "", mp))
	cfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(uint(n))}
	var err error
	cfg.Usearch.Quantization, err = QuantizationToUsearch(int32(typ))
	require.NoError(t, err)
	cfg.Usearch.Metric = m
	search := NewHnswSearch[T](cfg, vectorindex.IndexTableConfig{ThreadsSearch: 1})
	defer search.Destroy()
	q := make([]T, n)
	row := make([]T, n)
	for i := range q {
		q[i], row[i] = probe, base
	}
	if m == usearch.InnerProduct {
		q[n-2], q[n-1] = high, high-1
	}
	var scores [5]float64
	// Each shard's local best must survive LIMIT 1. The global best is
	// in the second shard and has the largest key, to challenge key ties.
	for _, ids := range [][]int64{{1, 3}, {2, 4}} {
		idx, err := NewHnswModelForBuild[T]("integer", cfg, 1, 2, 0, "")
		require.NoError(t, err)
		search.Indexes = append(search.Indexes, idx)
		idx.Bounds = BaseBounds(int32(typ))
		for _, id := range ids {
			if m == usearch.InnerProduct {
				row[n-2], row[n-1] = high-4+T(id), high-T(id)
				for i, x := range row {
					scores[id] -= float64(int64(x) * int64(q[i]))
				}
			} else {
				delta, tail := int64(base)-int64(probe), 4-id
				if n == 259 {
					// 258 full deltas leave 766 to reach 2^24.
					tail += 28
				}
				row[n-1] = T(int64(probe) + tail)
				scores[id] = float64(int64(n-1)*delta*delta + tail*tail)
			}
			require.NoError(t, idx.Add(id, row))
		}
	}
	check := func(rt vectorindex.RuntimeConfig, want ...int64) {
		t.Helper()
		checkScores := func(name string) {
			t.Helper()
			rt.OrigFuncName = name
			keys, got, err := search.Search(proc, q, rt)
			require.NoError(t, err)
			require.Equal(t, want, keys)
			require.Len(t, got, len(want))
			for i, id := range want {
				expected := scores[id]
				if name == metric.DistFn_L2Distance {
					expected = math.Sqrt(expected)
				}
				require.Equal(t, expected, got[i], "%s id %d", name, id)
			}
		}
		if m == usearch.InnerProduct {
			checkScores(metric.DistFn_InnerProduct)
		} else {
			checkScores(metric.DistFn_L2sqDistance)
			checkScores(metric.DistFn_L2Distance)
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
	t.Run("first wide uint8", func(t *testing.T) {
		checkIntegerShards[uint8](t, types.T_array_uint8, 259, 255, 255, 255, usearch.InnerProduct)
	})
	t.Run("first wide int8", func(t *testing.T) {
		checkIntegerShards[int8](t, types.T_array_int8, 1025, -128, -128, 127, usearch.InnerProduct)
	})
	t.Run("negative int8", func(t *testing.T) {
		checkIntegerShards[int8](t, types.T_array_int8, types.MaxArrayDimension, -128, 127, 127, usearch.InnerProduct)
	})
	// At the low end of the U8 dot range, neighboring keys sit just below INT32_MAX.
	t.Run("small uint8 dots", func(t *testing.T) {
		checkIntegerShards[uint8](t, types.T_array_uint8, 259, 0, 0, 4, usearch.InnerProduct)
	})
	t.Run("maximum uint8 dots", func(t *testing.T) {
		checkIntegerShards[uint8](t, types.T_array_uint8, types.MaxArrayDimension, 255, 255, 255, usearch.InnerProduct)
	})
}

func TestIntegerIPDistanceWidth(t *testing.T) {
	cfg := usearch.DefaultConfig(0)
	cfg.Metric = usearch.InnerProduct
	cfg.Quantization = usearch.U8
	u := BaseBounds(int32(types.T_array_uint8))
	require.Equal(t, byteScores, searchPrecision(make([]uint8, 258), cfg, u))
	require.Equal(t, wideByteScores, searchPrecision(make([]uint8, 259), cfg, u))
	require.Equal(t, floatScores, searchPrecision(make([]float32, 2048), cfg, u))
	cfg.Quantization = usearch.I8
	s := BaseBounds(int32(types.T_array_int8))
	require.Equal(t, byteScores, searchPrecision(make([]int8, 1024), cfg, s))
	require.Equal(t, wideByteScores, searchPrecision(make([]int8, 1025), cfg, s))
}

func TestIntegerL2DistanceWidth(t *testing.T) {
	cfg := usearch.DefaultConfig(0)
	cfg.Metric = usearch.L2sq
	cfg.Quantization = usearch.I8
	s := BaseBounds(int32(types.T_array_int8))
	require.Equal(t, byteScores, searchPrecision(make([]int8, 258), cfg, s))
	require.Equal(t, wideByteScores, searchPrecision(make([]int8, 259), cfg, s))
	require.Equal(t, floatScores, searchPrecision(make([]float32, 8192), cfg, s))
	require.Equal(t, floatScores, searchPrecision(make([]int8, 8192), cfg, QuantizeBounds{Min: -1, Max: 1, Set: true}))
	cfg.Quantization = usearch.U8
	u := BaseBounds(int32(types.T_array_uint8))
	require.Equal(t, byteScores, searchPrecision(make([]uint8, 258), cfg, u))
	require.Equal(t, wideByteScores, searchPrecision(make([]uint8, 259), cfg, u))
	require.Equal(t, floatScores, searchPrecision(make([]int8, 259), cfg, u))
	cfg.Metric = usearch.Cosine
	require.Equal(t, floatScores, searchPrecision(make([]uint8, 8192), cfg, u))
}

func TestIntegerL2Shards(t *testing.T) {
	// A zero distance maps to -INT32_MAX, whose negation both heaps can hold.
	t.Run("zero and small squares", func(t *testing.T) {
		checkIntegerShards[int8](t, types.T_array_int8, 8192, -128, -128, 0, usearch.L2sq)
	})
	t.Run("first wide uint8", func(t *testing.T) {
		checkIntegerShards[uint8](t, types.T_array_uint8, 259, 255, 0, 0, usearch.L2sq)
	})
	t.Run("first wide int8", func(t *testing.T) {
		checkIntegerShards[int8](t, types.T_array_int8, 259, 127, -128, 0, usearch.L2sq)
	})
	// A two-dimensional square fits in float32 but its square root may not.
	t.Run("short", func(t *testing.T) {
		checkIntegerShards[uint8](t, types.T_array_uint8, 2, 255, 0, 0, usearch.L2sq)
	})
	t.Run("unsigned", func(t *testing.T) {
		checkIntegerShards[uint8](t, types.T_array_uint8, 8192, 255, 0, 0, usearch.L2sq)
	})
	t.Run("signed", func(t *testing.T) {
		checkIntegerShards[int8](t, types.T_array_int8, 8192, 127, -128, 0, usearch.L2sq)
	})
	t.Run("maximum dimension", func(t *testing.T) {
		checkIntegerShards[int8](t, types.T_array_int8, types.MaxArrayDimension, 127, -128, 0, usearch.L2sq)
	})
}
