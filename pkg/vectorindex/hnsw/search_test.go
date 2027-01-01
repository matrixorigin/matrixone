// Copyright 2022 Matrix Origin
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
	"context"
	"fmt"
	"math"
	"os"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	fallocate "github.com/detailyang/go-fallocate"
	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/cache"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
	usearch "github.com/unum-cloud/usearch/golang"
)

// give metadata [index_id, checksum, timestamp]
func mock_runSql(sqlproc *sqlexec.SqlProcess, sql string) (executor.Result, error) {
	proc := sqlproc.Proc
	return executor.Result{Mp: proc.Mp(), Batches: []*batch.Batch{makeMetaBatch(proc)}}, nil
}

// give blob
func mock_runSql_streaming(
	ctx context.Context,
	sqlproc *sqlexec.SqlProcess,
	sql string,
	ch chan executor.Result,
	err_chan chan error,
) (executor.Result, error) {

	proc := sqlproc.Proc
	res := executor.Result{Mp: proc.Mp(), Batches: []*batch.Batch{makeIndexBatch(proc)}}
	ch <- res
	return executor.Result{}, nil
}

// give metadata [index_id, checksum, timestamp]
func mock_runSql_2files(sqlproc *sqlexec.SqlProcess, sql string) (executor.Result, error) {
	proc := sqlproc.Proc
	return executor.Result{Mp: proc.Mp(), Batches: []*batch.Batch{makeMetaBatch2Files(proc)}}, nil
}

// give blob
func mock_runSql_streaming_2files(
	ctx context.Context,
	sqlproc *sqlexec.SqlProcess,
	sql string,
	ch chan executor.Result,
	err_chan chan error,
) (executor.Result, error) {

	fmt.Printf("SQL %s\n", sql)
	idx := 0
	if strings.Contains(sql, "abc-1") {
		idx = 1
	}

	proc := sqlproc.Proc
	res := executor.Result{Mp: proc.Mp(), Batches: []*batch.Batch{makeIndexBatch2Files(proc, idx)}}
	ch <- res
	return executor.Result{}, nil
}

func TestHnswSearchFloat32(t *testing.T) {
	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)

	idxcfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(3)}
	idxcfg.Usearch.Metric = usearch.L2sq
	tblcfg := vectorindex.IndexTableConfig{DbName: "db", SrcTable: "src", MetadataTable: "__secondary_meta", IndexTable: "__secondary_index"}

	s := NewHnswSearch[float32](idxcfg, tblcfg)
	// mock Search call by providing a minimal environment where Search might return nil or some values
	// Since s.Indexes is empty, Search will return nil, nil, nil or error.

	rt := vectorindex.RuntimeConfig{Limit: 4}
	query := []float32{1, 2, 3}

	// 1. Test with nil results (no indexes loaded)
	outKeys := make([]int64, 4)
	outDists := make([]float32, 4)
	err := s.SearchFloat32(sqlproc, query, rt, outKeys, outDists)
	require.NoError(t, err)

	// 2. Mock some indexes to test copying logic
	idx, err := usearch.NewIndex(idxcfg.Usearch)
	require.NoError(t, err)
	defer idx.Destroy()

	err = idx.Reserve(1)
	require.NoError(t, err)
	err = idx.Add(0, []float32{1, 2, 3})
	require.NoError(t, err)

	s.Indexes = []*HnswModel[float32]{
		{
			Id:    "abc-0",
			Index: idx,
		},
	}

	keysAny, dists64, err := s.Search(sqlproc, query, rt)
	require.NoError(t, err)
	expectedKeys := keysAny.([]int64)

	err = s.SearchFloat32(sqlproc, query, rt, outKeys, outDists)
	require.NoError(t, err)

	require.Equal(t, expectedKeys, outKeys[:len(expectedKeys)])
	for i := range dists64 {
		require.InDelta(t, dists64[i], float64(outDists[i]), 1e-5)
	}
}

func TestHnswSearchFloat64Overflow(t *testing.T) {
	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)

	idxcfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(3)}
	idxcfg.Usearch.Metric = usearch.L2sq
	idxcfg.Usearch.Quantization = usearch.F64
	tblcfg := vectorindex.IndexTableConfig{}

	s := NewHnswSearch[float64](idxcfg, tblcfg)

	idx, err := usearch.NewIndex(idxcfg.Usearch)
	require.NoError(t, err)
	defer idx.Destroy()
	require.NoError(t, idx.Reserve(1))

	model := &HnswModel[float64]{Id: "abc-0", Index: idx}
	require.NoError(t, model.Add(0, []float64{0, 0, 0}))
	s.Indexes = []*HnswModel[float64]{model}

	// A finite float64 query whose squared L2 distance (1e40) overflows float32; usearch
	// returns the distance as float32 (+Inf), so Search must fail fast rather than serve the
	// saturated score (#29040 / #29050).
	rt := vectorindex.RuntimeConfig{Limit: 4, OrigFuncName: metric.DistFn_L2Distance}
	_, _, err = s.Search(sqlproc, []float64{1e20, 0, 0}, rt)
	require.Error(t, err)

	// A small-magnitude float64 query stays finite -- no false reject.
	_, dists, err := s.Search(sqlproc, []float64{1, 0, 0}, rt)
	require.NoError(t, err)
	require.NotEmpty(t, dists)
}

func TestHnswSearchFloat32_BadQueryType(t *testing.T) {
	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)

	idxcfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(3)}
	idxcfg.Usearch.Metric = usearch.L2sq
	tblcfg := vectorindex.IndexTableConfig{}

	s := NewHnswSearch[float32](idxcfg, tblcfg)
	rt := vectorindex.RuntimeConfig{Limit: 1}

	// pass non-[]float32 query — Search returns error, SearchFloat32 propagates it
	err := s.SearchFloat32(sqlproc, "wrong", rt, nil, nil)
	require.Error(t, err)
}

func TestHnswSearchCosineRejected(t *testing.T) {
	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)

	idxcfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(3)}
	idxcfg.Usearch.Metric = usearch.Cosine
	s := NewHnswSearch[float32](idxcfg, vectorindex.IndexTableConfig{})

	// A zero or subnormal (float32-squared-norm-underflowing) cosine query cannot be scored on the
	// index to the SQL contract; it is rejected fail-fast, not silently rewritten (#29082).
	_, _, err := s.Search(sqlproc, []float32{0, 0, 0}, vectorindex.RuntimeConfig{
		Limit:        1,
		OrigFuncName: "cosine_distance",
	})
	require.ErrorContains(t, err, "normalized")

	_, _, err = s.Search(sqlproc, []float32{1e-20, 1e-20, 1e-20}, vectorindex.RuntimeConfig{
		Limit:        1,
		OrigFuncName: "cosine_distance",
	})
	require.ErrorContains(t, err, "normalized")

	// A normalized cosine query is NOT rejected: it proceeds to the index; with no loaded index
	// files it simply returns an empty result.
	keys, dists, err := s.Search(sqlproc, []float32{1, 0, 0}, vectorindex.RuntimeConfig{
		Limit:        1,
		OrigFuncName: "cosine_distance",
	})
	require.NoError(t, err)
	require.Empty(t, keys)
	require.Empty(t, dists)
}

func testHnswSearchCosineExactIdentity[T types.ArrayElement](t *testing.T, query, neighbor []T) {
	t.Helper()
	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)

	idxcfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(2)}
	idxcfg.Usearch.Metric = usearch.Cosine
	idxcfg.Usearch.Quantization = usearch.F32
	if _, ok := any(query).([]float64); ok {
		idxcfg.Usearch.Quantization = usearch.F64
	}
	uidx, err := usearch.NewIndex(idxcfg.Usearch)
	require.NoError(t, err)
	defer uidx.Destroy()
	require.NoError(t, uidx.Reserve(2))
	model := &HnswModel[T]{Id: "identity", Index: uidx}
	require.NoError(t, model.Add(1, query))
	require.NoError(t, model.Add(2, neighbor))

	// The raw self score may be negative, zero, or tiny positive on different kernels.
	// Use raw results only for selection and the independent positive-neighbor oracle.
	rawKeys, rawDistances, err := model.SearchWithMembership(query, 2, nil, false)
	require.NoError(t, err)
	require.Len(t, rawDistances, 2)
	rawIDs := make([]int64, len(rawKeys))
	rawDistanceByID := make(map[int64]float32, len(rawKeys))
	for i, key := range rawKeys {
		rawIDs[i] = int64(key)
		rawDistanceByID[rawIDs[i]] = rawDistances[i]
	}
	require.ElementsMatch(t, []int64{1, 2}, rawIDs)
	require.Positive(t, rawDistanceByID[2], "distinct neighbor must have a positive raw score")

	s := NewHnswSearch[T](idxcfg, vectorindex.IndexTableConfig{})
	s.Indexes = []*HnswModel[T]{model}
	keysAny, distances, err := s.Search(sqlproc, query, vectorindex.RuntimeConfig{
		Limit: 2, OrigFuncName: metric.DistFn_CosineDistance,
	})
	require.NoError(t, err)
	require.ElementsMatch(t, rawIDs, keysAny, "identity correction must preserve raw top-k selection")
	require.Equal(t, []int64{1, 2}, keysAny, "published distances must be ascending")
	require.Len(t, distances, 2)
	require.LessOrEqual(t, distances[0], distances[1])
	require.Zero(t, distances[0], "provably identical input must have exact zero self distance")
	require.Equal(t, float64(rawDistanceByID[2]), distances[1], "distinct positive neighbor must be unchanged")
	require.Positive(t, distances[1])
}

func TestHnswSearchCosineExactIdentityFloat32(t *testing.T) {
	norm := float32(math.Sqrt(5))
	query := []float32{1 / norm, 2 / norm}
	x, y := float32(1.01), float32(2)
	neighborNorm := float32(math.Sqrt(float64(x*x + y*y)))
	neighbor := []float32{x / neighborNorm, y / neighborNorm}
	testHnswSearchCosineExactIdentity(t, query, neighbor)
}

func TestHnswSearchCosineExactIdentityFloat64(t *testing.T) {
	norm := math.Sqrt(5)
	query := []float64{1 / norm, 2 / norm}
	x, y := 1.01, 2.0
	neighborNorm := math.Sqrt(x*x + y*y)
	neighbor := []float64{x / neighborNorm, y / neighborNorm}
	testHnswSearchCosineExactIdentity(t, query, neighbor)
}

func newHnswCosineTestModel[T types.ArrayElement](t *testing.T, id string, kind usearch.Quantization, key int64, vec []T) *HnswModel[T] {
	t.Helper()
	cfg := usearch.DefaultConfig(2)
	cfg.Metric = usearch.Cosine
	cfg.Quantization = kind
	uidx, err := usearch.NewIndex(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, uidx.Destroy()) })
	require.NoError(t, uidx.Reserve(4))
	model := &HnswModel[T]{Id: id, Index: uidx}
	require.NoError(t, model.Add(key, vec))
	return model
}

func TestHnswTransformCosineIdentityControlledRaw(t *testing.T) {
	norm := float32(math.Sqrt(5))
	query := []float32{1 / norm, 2 / norm}
	model := newHnswCosineTestModel(t, "identity", usearch.F32, 1, query)
	s := NewHnswSearch[float32](vectorindex.IndexConfig{Type: "hnsw", Usearch: model.Index.GetConfig()}, vectorindex.IndexTableConfig{})
	for _, raw := range []float64{-1.1920928955078125e-07, 0, 5.960464477539063e-08, 3} {
		results := []*hnswSearchResult[float32]{{
			SearchResult: vectorindex.SearchResult{Id: 1, Distance: raw},
			model:        model,
		}}
		require.NoError(t, s.transformHnswResults(context.Background(), query, results, metric.DistFn_CosineDistance, metric.DistanceTransformHnsw), raw)
		require.Zero(t, results[0].Distance, "exact identity must be independent of the supplied raw self sign: %g", raw)
	}
}

type hnswCheckSequenceContext struct {
	context.Context
	nilErrs int
	err     error
}

func (c *hnswCheckSequenceContext) Err() error {
	if c.nilErrs > 0 {
		c.nilErrs--
		return nil
	}
	return c.err
}

func TestHnswTransformCosineRequestContext(t *testing.T) {
	norm := float32(math.Sqrt(5))
	query := []float32{1 / norm, 2 / norm}
	model := newHnswCosineTestModel(t, "request-context", usearch.F32, 1, query)
	s := NewHnswSearch[float32](vectorindex.IndexConfig{Type: "hnsw", Usearch: model.Index.GetConfig()}, vectorindex.IndexTableConfig{})
	for _, tt := range []struct {
		name    string
		nilErrs int
		wantErr error
	}{
		// Entry and per-candidate checks succeed; the next check follows the only Get.
		{name: "cancel after final Get", nilErrs: 2, wantErr: context.Canceled},
		{name: "deadline after final Get", nilErrs: 2, wantErr: context.DeadlineExceeded},
		// The after-Get check also succeeds; the final helper check rejects publication.
		{name: "cancel before return", nilErrs: 3, wantErr: context.Canceled},
	} {
		t.Run(tt.name, func(t *testing.T) {
			results := []*hnswSearchResult[float32]{{
				SearchResult: vectorindex.SearchResult{Id: 1, Distance: 0.5}, model: model,
			}}
			ctx := &hnswCheckSequenceContext{Context: context.Background(), nilErrs: tt.nilErrs, err: tt.wantErr}
			err := s.transformHnswResults(ctx, query, results, metric.DistFn_CosineDistance, metric.DistanceTransformHnsw)
			require.ErrorIs(t, err, tt.wantErr)
		})
	}

	// An active request retains the original exact-identity result.
	results := []*hnswSearchResult[float32]{{
		SearchResult: vectorindex.SearchResult{Id: 1, Distance: 0.5}, model: model,
	}}
	require.NoError(t, s.transformHnswResults(context.Background(), query, results, metric.DistFn_CosineDistance, metric.DistanceTransformHnsw))
	require.Zero(t, results[0].Distance)
}

func TestHnswSearchCosineRequestContextErrors(t *testing.T) {
	norm := float32(math.Sqrt(5))
	query := []float32{1 / norm, 2 / norm}
	model := newHnswCosineTestModel(t, "request-errors", usearch.F32, 1, query)
	s := NewHnswSearch[float32](vectorindex.IndexConfig{Type: "hnsw", Usearch: model.Index.GetConfig()}, vectorindex.IndexTableConfig{})
	s.Indexes = []*HnswModel[float32]{model}
	sqlproc := sqlexec.NewSqlProcess(testutil.NewProcess(t))

	keys, distances, err := s.searchOnce(sqlproc, query, []uint{1}, 1, nil, false, metric.DistFn_CosineDistance)
	require.NoError(t, err)
	require.Equal(t, []int64{1}, keys)
	require.Equal(t, []float64{0}, distances)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	sqlproc.Proc.Ctx = ctx
	keys, distances, err = s.searchOnce(sqlproc, query, []uint{1}, 1, nil, false, metric.DistFn_CosineDistance)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, keys)
	require.Nil(t, distances)

	deadlineCtx, deadlineCancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer deadlineCancel()
	sqlproc.Proc.Ctx = deadlineCtx
	keys, distances, err = s.searchOnce(sqlproc, query, []uint{1}, 1, nil, false, metric.DistFn_CosineDistance)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Nil(t, keys)
	require.Nil(t, distances)
}

func TestHnswTransformCosineNonfiniteRawSkipsIdentity(t *testing.T) {
	norm := float32(math.Sqrt(5))
	query := []float32{1 / norm, 2 / norm}
	cfg := usearch.DefaultConfig(2)
	cfg.Metric = usearch.Cosine
	cfg.Quantization = usearch.F32
	uidx, err := usearch.NewIndex(cfg)
	require.NoError(t, err)
	destroyed := false
	t.Cleanup(func() {
		if !destroyed {
			_ = uidx.Destroy()
		}
	})
	require.NoError(t, uidx.Reserve(1))
	model := &HnswModel[float32]{Id: "nonfinite", Index: uidx}
	require.NoError(t, model.Add(1, query))
	s := NewHnswSearch[float32](vectorindex.IndexConfig{Type: "hnsw", Usearch: cfg}, vectorindex.IndexTableConfig{})

	// A live index proves the finite identity control.
	results := []*hnswSearchResult[float32]{{
		SearchResult: vectorindex.SearchResult{Id: 1, Distance: 0.5},
		model:        model,
	}}
	require.NoError(t, s.transformHnswResults(context.Background(), query, results, metric.DistFn_CosineDistance, metric.DistanceTransformHnsw))
	require.Zero(t, results[0].Distance)

	checkRaw := func(raw float64) {
		results = []*hnswSearchResult[float32]{{
			SearchResult: vectorindex.SearchResult{Id: 1, Distance: raw},
			model:        model,
		}}
		var transformErr error
		require.NotPanics(t, func() {
			transformErr = s.transformHnswResults(context.Background(), query, results, metric.DistFn_CosineDistance, metric.DistanceTransformHnsw)
		}, raw)
		require.NoError(t, transformErr, raw)
		if math.IsNaN(raw) {
			require.True(t, math.IsNaN(results[0].Distance), "NaN must be preserved")
		} else {
			require.Equal(t, raw, results[0].Distance, "infinity must be preserved")
		}
	}

	// Exact identity on a live index must never rewrite a nonfinite score to zero.
	for _, raw := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		checkRaw(raw)
	}

	// Any Get after Destroy is invalid. Nonfinite scores must not probe identity at all.
	err = uidx.Destroy()
	destroyed = true
	require.NoError(t, err)
	for _, raw := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		checkRaw(raw)
	}
}

func TestHnswTransformCosineSingletonNativeKey(t *testing.T) {
	norm := float32(math.Sqrt(5))
	query := []float32{1 / norm, 2 / norm}
	singleton := newHnswCosineTestModel(t, "singleton"+minusOneSuffix, usearch.F32, -1, query)
	zero := newHnswCosineTestModel(t, "zero", usearch.F32, 0, query)
	distinctZero := newHnswCosineTestModel(t, "distinct-zero", usearch.F32, 0, []float32{1, 0})
	s := NewHnswSearch[float32](vectorindex.IndexConfig{Type: "hnsw", Usearch: singleton.Index.GetConfig()}, vectorindex.IndexTableConfig{})

	// The native index stores the singleton under 0 but returns logical -1. Use a controlled
	// nonzero raw score so this regression does not depend on the host kernel's self-score sign.
	native, ok := singleton.nativeKey(-1)
	require.True(t, ok)
	require.Zero(t, native)
	stored, err := singleton.Index.Get(native, 1)
	require.NoError(t, err)
	require.Equal(t, query, stored)
	rawKeys, rawDistances, err := singleton.SearchWithMembership(query, 1, nil, false)
	require.NoError(t, err)
	require.Equal(t, []usearch.Key{^usearch.Key(0)}, rawKeys)
	require.Len(t, rawDistances, 1)

	for _, tt := range []struct {
		name  string
		model *HnswModel[float32]
		key   int64
		want  float64
	}{
		{name: "singleton logical minus one", model: singleton, key: -1, want: 0},
		{name: "genuine zero", model: zero, key: 0, want: 0},
		{name: "zero is not a singleton logical key", model: singleton, key: 0, want: 0.5},
		{name: "minus one is not an ordinary logical key", model: zero, key: -1, want: 0.5},
		{name: "same native key from another owner", model: distinctZero, key: 0, want: 0.5},
	} {
		t.Run(tt.name, func(t *testing.T) {
			results := []*hnswSearchResult[float32]{{
				SearchResult: vectorindex.SearchResult{Id: tt.key, Distance: 0.5},
				model:        tt.model,
			}}
			require.NoError(t, s.transformHnswResults(context.Background(), query, results, metric.DistFn_CosineDistance, metric.DistanceTransformHnsw))
			require.Equal(t, tt.want, results[0].Distance)
		})
	}
}

func TestHnswSearchCosineSingletonMembership(t *testing.T) {
	norm := float32(math.Sqrt(5))
	query := []float32{1 / norm, 2 / norm}
	singleton := newHnswCosineTestModel(t, "singleton"+minusOneSuffix, usearch.F32, -1, query)
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	sqlproc := sqlexec.NewSqlProcess(proc)
	s := NewHnswSearch[float32](vectorindex.IndexConfig{Type: "hnsw", Usearch: singleton.Index.GetConfig()}, vectorindex.IndexTableConfig{})
	s.Indexes = []*HnswModel[float32]{singleton}

	for _, exact := range []bool{false, true} {
		t.Run(fmt.Sprintf("exact=%t", exact), func(t *testing.T) {
			mp := mpool.MustNewZero()
			keys := vector.NewVec(types.T_int64.ToType(), mp)
			require.NoError(t, vector.AppendFixed(keys, int64(-1), false, mp))
			membership, err := docfilter.NewForC(keys, nil)
			keys.Free(mp)
			require.NoError(t, err)
			defer membership.Free()
			rt := vectorindex.RuntimeConfig{
				Limit: 1, Membership: membership, MembershipCount: 1,
				OrigFuncName: metric.DistFn_CosineDistance,
			}
			if exact {
				rt.ExactThreshold = 1
			}
			keysAny, distances, err := s.Search(sqlproc, query, rt)
			require.NoError(t, err)
			require.Equal(t, []int64{-1}, keysAny)
			require.Equal(t, []float64{0}, distances)
		})
	}
}

func TestHnswTransformCosineDistinctRawControls(t *testing.T) {
	norm := float32(math.Sqrt(5))
	query := []float32{1 / norm, 2 / norm}
	model := newHnswCosineTestModel(t, "distinct", usearch.F32, 1, []float32{1, 0})
	s := NewHnswSearch[float32](vectorindex.IndexConfig{Type: "hnsw", Usearch: model.Index.GetConfig()}, vectorindex.IndexTableConfig{})
	for _, tt := range []struct {
		raw  float64
		want float64
	}{
		{raw: -0.5, want: 0},
		{raw: 0, want: 0},
		{raw: 1e-45, want: float64(float32(1e-45))},
		{raw: 0.75, want: 0.75},
		{raw: 3, want: 2},
	} {
		results := []*hnswSearchResult[float32]{{
			SearchResult: vectorindex.SearchResult{Id: 1, Distance: tt.raw},
			model:        model,
		}}
		require.NoError(t, s.transformHnswResults(context.Background(), query, results, metric.DistFn_CosineDistance, metric.DistanceTransformHnsw), tt.raw)
		require.Equal(t, tt.want, results[0].Distance, tt.raw)
	}

	// A missing key cannot prove identity and must leave the transformed score alone.
	results := []*hnswSearchResult[float32]{{
		SearchResult: vectorindex.SearchResult{Id: 42, Distance: 0.75},
		model:        model,
	}}
	require.NoError(t, s.transformHnswResults(context.Background(), query, results, metric.DistFn_CosineDistance, metric.DistanceTransformHnsw))
	require.Equal(t, 0.75, results[0].Distance)
}

func TestHnswTransformCosineIdentityOwnerRoutingAndNearTie(t *testing.T) {
	norm := float32(math.Sqrt(5))
	query := []float32{1 / norm, 2 / norm}
	identityModel := newHnswCosineTestModel(t, "identity", usearch.F32, 1, query)
	neighborModel := newHnswCosineTestModel(t, "neighbor", usearch.F32, 1, []float32{1, 0})
	s := NewHnswSearch[float32](vectorindex.IndexConfig{Type: "hnsw", Usearch: identityModel.Index.GetConfig()}, vectorindex.IndexTableConfig{})

	// Counterexample: raw order is neighbor(0.25), identity(0.5). Correcting identity to zero
	// must preserve the selected entries but publish them in nondecreasing distance order.
	// The duplicate key also proves that the producing model, not the key alone, routes identity.
	results := []*hnswSearchResult[float32]{
		{SearchResult: vectorindex.SearchResult{Id: 1, Distance: 0.25}, model: neighborModel},
		{SearchResult: vectorindex.SearchResult{Id: 1, Distance: 0.5}, model: identityModel},
	}
	require.NoError(t, s.transformHnswResults(context.Background(), query, results, metric.DistFn_CosineDistance, metric.DistanceTransformHnsw))
	require.Len(t, results, 2)
	require.Same(t, identityModel, results[0].model)
	require.Zero(t, results[0].Distance)
	require.Same(t, neighborModel, results[1].model)
	require.Equal(t, 0.25, results[1].Distance)
}

func TestHnswCosineIdentityMutationAndMissingKey(t *testing.T) {
	norm := float32(math.Sqrt(5))
	query := []float32{1 / norm, 2 / norm}
	model := newHnswCosineTestModel(t, "lifecycle", usearch.F32, 1, query)
	s := NewHnswSearch[float32](vectorindex.IndexConfig{Type: "hnsw", Usearch: model.Index.GetConfig()}, vectorindex.IndexTableConfig{})
	identical, err := s.hasExactFloat32CosineIdentity(query, model, 1)
	require.NoError(t, err)
	require.True(t, identical)
	identical, err = s.hasExactFloat32CosineIdentity(query, model, 42)
	require.NoError(t, err)
	require.False(t, identical)

	require.NoError(t, model.Remove(1))
	identical, err = s.hasExactFloat32CosineIdentity(query, model, 1)
	require.NoError(t, err)
	require.False(t, identical, "deleted values must not establish identity")
	require.NoError(t, model.Add(2, []float32{1, 0}))
	identical, err = s.hasExactFloat32CosineIdentity(query, model, 2)
	require.NoError(t, err)
	require.False(t, identical, "mutated content must not establish identity")
	require.NoError(t, model.Add(3, query))
	identical, err = s.hasExactFloat32CosineIdentity(query, model, 3)
	require.NoError(t, err)
	require.True(t, identical)
}

func TestHnswSearchCosineIdentityRejectsLossyStorage(t *testing.T) {
	idxcfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(2)}
	idxcfg.Usearch.Metric = usearch.Cosine
	idxcfg.Usearch.Quantization = usearch.F16
	uidx, err := usearch.NewIndex(idxcfg.Usearch)
	require.NoError(t, err)
	defer uidx.Destroy()
	require.NoError(t, uidx.Reserve(1))
	query := []float32{1, 0}
	model := &HnswModel[float32]{Id: "lossy", Index: uidx}
	require.NoError(t, model.Add(1, query))

	// Even though the narrowed values compare equal after Get, they cannot prove that the
	// original float32 inputs were identical, so the identity repair must remain disabled.
	stored, err := uidx.Get(1, 1)
	require.NoError(t, err)
	require.Equal(t, query, stored)
	s := NewHnswSearch[float32](idxcfg, vectorindex.IndexTableConfig{})
	identical, err := s.hasExactFloat32CosineIdentity(query, model, 1)
	require.NoError(t, err)
	require.False(t, identical)
}

func TestHnswSearchCosineIdentityRejectsNarrowedFloat64(t *testing.T) {
	query := []float64{0.1, 0.2}
	model := newHnswCosineTestModel(t, "narrowed-f64", usearch.F64, 1, query)
	stored, err := model.Index.Get(1, 1)
	require.NoError(t, err)
	require.Equal(t, []float32{0.1, 0.2}, stored)
	require.NotEqual(t, query[0], float64(stored[0]), "float64-to-float32 narrowing must not prove exact input identity")
	s := NewHnswSearch[float64](vectorindex.IndexConfig{Type: "hnsw", Usearch: model.Index.GetConfig()}, vectorindex.IndexTableConfig{})
	identical, err := s.hasExactFloat32CosineIdentity(query, model, 1)
	require.NoError(t, err)
	require.False(t, identical)
}

// A cosine query is checked in the element type the index stores: a query that is normal in
// float32 but zero once narrowed to float16 is rejected; bfloat16 keeps the float32 exponent.
func TestHnswSearchCosineNarrowedQuery(t *testing.T) {
	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)
	rt := vectorindex.RuntimeConfig{Limit: 1, OrigFuncName: "cosine_distance"}
	query := []float32{1e-9, -2e-9, 3e-9}

	for _, kind := range []usearch.Quantization{usearch.F32, usearch.BF16, usearch.F16} {
		idxcfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(3)}
		idxcfg.Usearch.Metric = usearch.Cosine
		idxcfg.Usearch.Quantization = kind
		s := NewHnswSearch[float32](idxcfg, vectorindex.IndexTableConfig{})
		_, _, err := s.Search(sqlproc, query, rt)
		if kind == usearch.F16 {
			require.ErrorContains(t, err, "normalized", kind.String())
		} else {
			require.NoError(t, err, kind.String())
		}
		negZero := float32(math.Copysign(0, -1))
		_, _, err = s.Search(sqlproc, []float32{negZero, negZero, negZero}, rt)
		require.ErrorContains(t, err, "normalized", kind.String())
	}
}

func TestBoundedHnswSearchLimits(t *testing.T) {
	// requested >= every file: each file returns its full cardinality, result = total.
	perIndex, resultLimit := boundedHnswSearchLimits([]uint{3, 7}, ^uint(0))
	require.Equal(t, []uint{3, 7}, perIndex)
	require.Equal(t, uint(10), resultLimit)

	// requested caps each per-file limit and the result; the heap bound is this resultLimit
	// (5), NOT the sum of per-file limits (8) — that was the shard_count*LIMIT bug (#25637).
	perIndex, resultLimit = boundedHnswSearchLimits([]uint{3, 7}, 5)
	require.Equal(t, []uint{3, 5}, perIndex)
	require.Equal(t, uint(5), resultLimit)

	// total overflows to saturate; resultLimit is capped by requested.
	_, resultLimit = boundedHnswSearchLimits([]uint{^uint(0), ^uint(0)}, ^uint(0))
	require.Equal(t, ^uint(0), resultLimit)
}

func TestHnswSearchUnlockSynchronizesWithWaitPredicate(t *testing.T) {
	s := NewHnswSearch[float32](vectorindex.IndexConfig{}, vectorindex.IndexTableConfig{ThreadsSearch: 1})
	s.Concurrency.Store(1)
	s.Cond.L.Lock()
	started := make(chan struct{})
	done := make(chan struct{})
	go func() {
		close(started)
		s.unlock()
		close(done)
	}()
	<-started

	select {
	case <-done:
		t.Fatal("unlock changed the predicate without acquiring the condition lock")
	case <-time.After(20 * time.Millisecond):
	}
	s.Cond.L.Unlock()
	<-done
	require.Zero(t, s.Concurrency.Load())
}

func TestHnsw(t *testing.T) {
	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)

	oldRunSQL := runSql
	oldRunSQLStreaming := runSql_streaming
	oldTTL := cache.VectorIndexCacheTTL
	oldCache := cache.Cache

	// Stub the SQL functions and isolate the process-global cache state.
	runSql = mock_runSql
	runSql_streaming = mock_runSql_streaming
	cacheTTL := 2 * time.Second
	nthread := 64
	iterations := 20000
	if testing.Short() {
		// PR CI needs the concurrent load/search/expiry transitions, not the
		// production-scale stress count.
		cacheTTL = 100 * time.Millisecond
		nthread = 16
		iterations = 1000
	}
	cache.VectorIndexCacheTTL = cacheTTL
	testCache := cache.NewVectorIndexCache()
	cache.Cache = testCache
	t.Cleanup(func() {
		testCache.Destroy()
		cache.Cache = oldCache
		cache.VectorIndexCacheTTL = oldTTL
		runSql = oldRunSQL
		runSql_streaming = oldRunSQLStreaming
	})

	idxcfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(3)}
	idxcfg.Usearch.Metric = usearch.L2sq
	tblcfg := vectorindex.IndexTableConfig{DbName: "db", SrcTable: "src", MetadataTable: "__secondary_meta", IndexTable: "__secondary_index"}
	fp32a := []float32{0, 1, 2}

	var wg sync.WaitGroup

	for i := 0; i < nthread; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				algo := NewHnswSearch[float32](idxcfg, tblcfg)
				anykeys, distances, err := testCache.Search(sqlproc, tblcfg.IndexTable, algo, fp32a, vectorindex.RuntimeConfig{Limit: 4})
				require.Nil(t, err)
				keys, ok := anykeys.([]int64)
				require.True(t, ok)

				require.Equal(t, len(keys), 4)
				require.Equal(t, keys[0], int64(0))
				require.Equal(t, distances[0], float64(0))
				//os.Stderr.WriteString(fmt.Sprintf("keys %v distance %v\n", keys, distances))
			}
		}()
	}

	wg.Wait()

	// This stress test intentionally does not start the cache ticker.  Starting
	// it would introduce a second eviction owner: the ticker can claim the
	// entry, pause before deleting it, and make the synchronous assertion below
	// observe an intermediate state.  The cache package owns wall-clock ticker
	// coverage; this test owns concurrent HNSW load/search and the explicit
	// idle-eviction invariant.
	value, loaded := testCache.IndexMap.Load(tblcfg.IndexTable)
	require.True(t, loaded, "concurrent HNSW searches must leave a resident cache entry")
	entry, ok := value.(*cache.VectorIndexSearch)
	require.True(t, ok, "HNSW cache must contain VectorIndexSearch entries")
	entry.ExpireAt.Store(time.Now().Add(-time.Second).UnixMicro())
	testCache.HouseKeeping()

	_, loaded = testCache.IndexMap.Load(tblcfg.IndexTable)
	require.False(t, loaded, "an idle expired HNSW entry must be evicted by HouseKeeping")
	require.Equal(t, int32(cache.STATUS_DESTROYED), entry.Status.Load(),
		"HouseKeeping must finish destroying the evicted HNSW entry")
}

func makeMetaBatch(proc *process.Process) *batch.Batch {
	indexfile := "resources/hnsw0.bin"

	bat := batch.NewWithSize(4)
	bat.Vecs[0] = vector.NewVec(types.New(types.T_varchar, 128, 0), proc.Mp())   // index_id
	bat.Vecs[1] = vector.NewVec(types.New(types.T_varchar, 65536, 0), proc.Mp()) // checksum
	bat.Vecs[2] = vector.NewVec(types.New(types.T_int64, 8, 0), proc.Mp())       // timestamp
	bat.Vecs[3] = vector.NewVec(types.New(types.T_int64, 8, 0), proc.Mp())       // timestamp

	vector.AppendBytes(bat.Vecs[0], []byte("abc-0"), false, proc.Mp())
	chksum, err := vectorindex.CheckSum(indexfile)
	if err != nil {
		panic("file checksum error")
	}

	finfo, err := os.Stat(indexfile)
	if err != nil {
		panic("file not found")
	}

	vector.AppendBytes(bat.Vecs[1], []byte(chksum), false, proc.Mp())
	vector.AppendFixed[int64](bat.Vecs[2], int64(0), false, proc.Mp())
	vector.AppendFixed[int64](bat.Vecs[3], finfo.Size(), false, proc.Mp())

	bat.SetRowCount(1)
	return bat
}

func makeIndexBatch(proc *process.Process) *batch.Batch {
	bat := batch.NewWithSize(2)
	bat.Vecs[0] = vector.NewVec(types.New(types.T_int64, 8, 0), proc.Mp())    // chunk_id
	bat.Vecs[1] = vector.NewVec(types.New(types.T_blob, 65536, 0), proc.Mp()) // data

	dat, err := os.ReadFile("resources/hnsw0.bin")
	if err != nil {
		panic("read file error")
	}
	vector.AppendFixed[int64](bat.Vecs[0], int64(0), false, proc.Mp())
	vector.AppendBytes(bat.Vecs[1], dat, false, proc.Mp())
	bat.SetRowCount(1)
	return bat
}

func TestFallocate(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "fallocate-")
	require.NoError(t, err)
	t.Cleanup(func() { _ = f.Close() })
	require.NoError(t, fallocate.Fallocate(f, 0, 10000))
	require.NoError(t, f.Close())
}

func makeMetaBatch2Files(proc *process.Process) *batch.Batch {
	indexfiles := []string{"resources/hnsw0.bin", "resources/hnsw1.bin"}
	ids := []string{"abc-0", "abc-1"}

	bat := batch.NewWithSize(4)
	bat.Vecs[0] = vector.NewVec(types.New(types.T_varchar, 128, 0), proc.Mp())   // index_id
	bat.Vecs[1] = vector.NewVec(types.New(types.T_varchar, 65536, 0), proc.Mp()) // checksum
	bat.Vecs[2] = vector.NewVec(types.New(types.T_int64, 8, 0), proc.Mp())       // timestamp
	bat.Vecs[3] = vector.NewVec(types.New(types.T_int64, 8, 0), proc.Mp())       // timestamp

	for i, indexfile := range indexfiles {

		vector.AppendBytes(bat.Vecs[0], []byte(ids[i]), false, proc.Mp())
		chksum, err := vectorindex.CheckSum(indexfile)
		if err != nil {
			panic("file checksum error")
		}

		finfo, err := os.Stat(indexfile)
		if err != nil {
			panic("file not found")
		}

		vector.AppendBytes(bat.Vecs[1], []byte(chksum), false, proc.Mp())
		vector.AppendFixed[int64](bat.Vecs[2], int64(0), false, proc.Mp())
		vector.AppendFixed[int64](bat.Vecs[3], finfo.Size(), false, proc.Mp())

	}

	bat.SetRowCount(len(indexfiles))
	return bat
}

func makeIndexBatch2Files(proc *process.Process, id int) *batch.Batch {
	indexfiles := []string{"resources/hnsw0.bin", "resources/hnsw1.bin"}
	indexfile := indexfiles[id]

	bat := batch.NewWithSize(2)
	bat.Vecs[0] = vector.NewVec(types.New(types.T_int64, 8, 0), proc.Mp())    // chunk_id
	bat.Vecs[1] = vector.NewVec(types.New(types.T_blob, 65536, 0), proc.Mp()) // data

	dat, err := os.ReadFile(indexfile)
	if err != nil {
		panic("read file error")
	}
	vector.AppendFixed[int64](bat.Vecs[0], int64(0), false, proc.Mp())
	vector.AppendBytes(bat.Vecs[1], dat, false, proc.Mp())
	bat.SetRowCount(1)
	return bat
}

// TestHnswSearchIsStaleUncheckableEvicts: the index model loaded fine but generation capture
// failed (genValid=false — a transient error on the tiny generation SELECT after the model itself
// loaded). IsStale must report stale, NOT a no-op: an uncheckable entry whose TTL keeps sliding
// on every search would otherwise serve pre-CDC/rebuild data forever. Reporting stale forces a
// bounded evict+reload that retries capture and self-heals once it succeeds.
func TestHnswSearchIsStaleUncheckableEvicts(t *testing.T) {
	// genValid=false: model present, generation never captured.
	s := &HnswSearch[float32]{genValid: false, cnUUID: "some-cn"}
	stale, err := s.IsStale()
	require.NoError(t, err)
	require.True(t, stale, "an entry that can't self-check freshness must be evicted, not pinned")

	// no service to re-query with (cnUUID empty) is equally uncheckable → stale.
	s2 := &HnswSearch[float32]{genValid: true, cnUUID: ""}
	stale, err = s2.IsStale()
	require.NoError(t, err)
	require.True(t, stale)
}

// TestHnswSyncNextTimestampMonotonic covers the enforced-monotonic generation: even when the
// existing max timestamp EXCEEDS the writer's wall-clock (cross-CN clock skew, or a local clock
// stepping backward), nextTimestamp still allocates strictly above it — so MAX(metadata.timestamp)
// always advances on a CDC save and HnswSearch.IsStale cannot miss the update.
func TestHnswSyncNextTimestampMonotonic(t *testing.T) {
	// existing max is 1h in the FUTURE relative to wall-clock.
	future := time.Now().UnixMicro() + int64(time.Hour/time.Microsecond)
	s := &HnswSync[float32]{indexes: []*HnswModel[float32]{{Timestamp: future - 1}, {Timestamp: future}}}
	require.Equal(t, future+1, s.nextTimestamp(), "must advance past the existing max, not use wall-clock")

	// no existing rows → falls back to wall-clock now (bounded).
	empty := &HnswSync[float32]{}
	ts := empty.nextTimestamp()
	require.Positive(t, ts)
	require.LessOrEqual(t, ts, time.Now().UnixMicro()+1)
}

// TestHnswSearchIsStaleQueryError covers the IsStale query path: with a captured generation but
// an unresolvable CN service, queryHnswGeneration errors, and IsStale treats a query error as
// stale (so a dropped/rebuilt index's dead cache entry is reclaimed) while surfacing the error.
func TestHnswSearchIsStaleQueryError(t *testing.T) {
	s := &HnswSearch[float32]{
		genValid: true,
		cnUUID:   "no-such-cn-uuid",
		Tblcfg:   vectorindex.IndexTableConfig{DbName: "db", MetadataTable: "m", IndexTable: "s"},
	}
	stale, err := s.IsStale()
	require.Error(t, err)
	require.True(t, stale)
}

// The content fingerprint must include the interpretation of native key 0.
func TestHnswGenerationSql(t *testing.T) {
	sql := hnswGenerationSql(vectorindex.IndexTableConfig{DbName: "db", MetadataTable: "__meta"})
	require.Contains(t, sql, "checksum")
	require.Contains(t, sql, "index_id")
	require.Contains(t, sql, "`db`.`__meta`")
}

func genChecksumResult(t *testing.T, mp *mpool.MPool, sums ...string) executor.Result {
	return genModelResult(t, mp, "model:0", sums...)
}

func genModelResult(t *testing.T, mp *mpool.MPool, id string, sums ...string) executor.Result {
	bat := batch.NewWithSize(2)
	bat.Vecs[1] = vector.NewVec(types.T_varchar.ToType(), mp)
	bat.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), mp)
	for _, s := range sums {
		require.NoError(t, vector.AppendBytes(bat.Vecs[1], []byte(id), false, mp))
		require.NoError(t, vector.AppendBytes(bat.Vecs[0], []byte(s), false, mp))
	}
	bat.SetRowCount(len(sums))
	return executor.Result{Mp: mp, Batches: []*batch.Batch{bat}}
}

// TestGenChecksumsFingerprint pins the multiset digest: it is order-independent, sensitive to any
// checksum change, and the empty result has a well-defined (constant) fingerprint with count 0.
func TestGenChecksumsFingerprint(t *testing.T) {
	mp := mpool.MustNewZero()
	fpAB, n := genChecksums(genChecksumResult(t, mp, "A", "B"))
	require.Equal(t, int64(2), n)
	singleton, _ := genChecksums(genModelResult(t, mp, "build"+minusOneSuffix, "A"))
	ordinary, _ := genChecksums(genChecksumResult(t, mp, "A"))
	require.NotEqual(t, ordinary, singleton, "identical native files for 0 and -1 are not interchangeable")
	fpBA, _ := genChecksums(genChecksumResult(t, mp, "B", "A"))
	require.Equal(t, fpAB, fpBA, "fingerprint is a multiset digest (order-independent)")
	fpAC, _ := genChecksums(genChecksumResult(t, mp, "A", "C"))
	require.NotEqual(t, fpAB, fpAC, "a changed checksum changes the fingerprint")

	fpEmpty, c := genChecksums(executor.Result{})
	require.Zero(t, c)
	fpNil, cNil := genChecksums(executor.Result{Batches: []*batch.Batch{nil}})
	require.Zero(t, cNil)
	require.Equal(t, fpEmpty, fpNil) // both empty → same constant fingerprint
	require.NotEqual(t, fpAB, fpEmpty)
}

// TestHnswSearchIsStaleContentChange is the regression for the empty-state ABA the checksum
// generation closes: a rebuild with DIFFERENT model content but the SAME model count — which a
// timestamp-or-count generation could re-mint after an intermediate (0,0) empty state — produces a
// different checksum fingerprint, so IsStale still reports stale. Identical content is not stale.
func TestHnswSearchIsStaleContentChange(t *testing.T) {
	mp := mpool.MustNewZero()
	old := runSqlAutoCommit
	defer func() { runSqlAutoCommit = old }()
	cfg := vectorindex.IndexTableConfig{DbName: "db", MetadataTable: "m", IndexTable: "s"}

	// current on-disk content: two models {A, C2}. The second model's content changed C1→C2.
	runSqlAutoCommit = func(_ context.Context, _ string, _ uint32, _, _ string) (executor.Result, error) {
		return genChecksumResult(t, mp, "A", "C2"), nil
	}

	// loaded from {A, C1}, count 2 — same count as current, different content.
	loadedFp, loadedN := genChecksums(genChecksumResult(t, mp, "A", "C1"))
	s := &HnswSearch[float32]{genValid: true, cnUUID: "cn", Tblcfg: cfg, loadedFp: loadedFp, loadedCount: loadedN}
	stale, err := s.IsStale()
	require.NoError(t, err)
	require.True(t, stale, "different content → different checksum fingerprint, even at the same count")

	// control: loaded at the current content {A, C2} → not stale (identical bytes are not stale).
	curFp, curN := genChecksums(genChecksumResult(t, mp, "A", "C2"))
	s2 := &HnswSearch[float32]{genValid: true, cnUUID: "cn", Tblcfg: cfg, loadedFp: curFp, loadedCount: curN}
	stale, err = s2.IsStale()
	require.NoError(t, err)
	require.False(t, stale)
}

// TestLoadHnswGenerationHappy stubs the live-txn reader to cover the checksum-fingerprint load path
// (order-independent digest + count) plus the read-error branch.
func TestLoadHnswGenerationHappy(t *testing.T) {
	mp := mpool.MustNewZero()
	cfg := vectorindex.IndexTableConfig{DbName: "db", MetadataTable: "m", IndexTable: "s"}
	old := runSql
	defer func() { runSql = old }()

	runSql = func(_ *sqlexec.SqlProcess, _ string) (executor.Result, error) {
		return genChecksumResult(t, mp, "cksA", "cksB", "cksC"), nil
	}
	fp, count, err := loadHnswGeneration(nil, cfg)
	require.NoError(t, err)
	require.Equal(t, int64(3), count)
	want, _ := genChecksums(genChecksumResult(t, mp, "cksC", "cksA", "cksB")) // same multiset, different order
	require.Equal(t, want, fp)

	// read error → propagated.
	runSql = func(_ *sqlexec.SqlProcess, _ string) (executor.Result, error) {
		return executor.Result{}, moerr.NewInternalErrorNoCtx("read failed")
	}
	_, _, err = loadHnswGeneration(nil, cfg)
	require.Error(t, err)
}

// TestQueryHnswGenerationReadError covers the background reader's read-error branch.
func TestQueryHnswGenerationReadError(t *testing.T) {
	cfg := vectorindex.IndexTableConfig{DbName: "db", MetadataTable: "m", IndexTable: "s"}
	oldAuto := runSqlAutoCommit
	defer func() { runSqlAutoCommit = oldAuto }()
	runSqlAutoCommit = func(_ context.Context, _ string, _ uint32, _, _ string) (executor.Result, error) {
		return executor.Result{}, moerr.NewInternalErrorNoCtx("read failed")
	}
	_, _, err := queryHnswGeneration(context.Background(), "cn", 0, cfg)
	require.Error(t, err)
}

// TestSearchIntoUnsupported covers the SearchInto stub.
func TestSearchIntoUnsupported(t *testing.T) {
	require.ErrorContains(t, (&HnswSearch[float32]{}).SearchInto(nil, nil, vectorindex.RuntimeConfig{}, nil), "not supported")
}

// Before Load the models carry metadata only, so GetIndexSize estimates from nrow rather than
// reporting 0 -- that estimate is what lets the cache reclaim room for an hnsw load ahead of it.
// The per-row constant is measured against usearch's own memory_usage(); see
// hnswViewedBytesPerRow.
// The pre-load estimate is BOTH terms, on the same basis the post-load charge uses: nrow
// predicts usearch's allocation (measured within 0.4% of MemoryUsage) and FileSize is the
// mapping. Estimating on the same basis is what makes the reservation match the charge.
func TestGetIndexSizeEstimatesFromNrowBeforeLoad(t *testing.T) {
	const file = int64(13 << 20)
	s := &HnswSearch[float32]{Indexes: []*HnswModel[float32]{
		{Id: "a", Nrow: 20000, FileSize: file},
		{Id: "b", Nrow: 5000},
	}}
	host, device := s.GetIndexSize()
	require.EqualValues(t, 25000*hnswViewedBytesPerRow+file, host,
		"pre-load cost is the allocation estimate PLUS the mapping it will take")
	require.EqualValues(t, 0, device, "hnsw is never device resident")
}

// A generation written before the nrow column existed reports 0, and the entry is charged after
// its load instead. It must not fall back to FileSize, which over-states the host cost ~80x.
// A generation written before the nrow column existed contributes nothing for the allocation
// term -- but its mapping is real and its size is known, so FileSize is still charged. Charging
// zero here is what let N such generations sit resident while the governor saw none of them.
func TestGetIndexSizeUnknownNrowStillChargesTheMapping(t *testing.T) {
	const file = int64(13 << 20)
	s := &HnswSearch[float32]{Indexes: []*HnswModel[float32]{
		{Id: "legacy", Nrow: 0, FileSize: file},
	}}
	host, _ := s.GetIndexSize()
	require.EqualValues(t, file, host,
		"an unknown row count drops only the allocation term, never the mapping")
}

// TestHnswEmptyGeneration: a loaded generation with no models, or only empty (0-vector) models
// (a freshly created index, or the async-build window before the first model is written), reports
// EmptyGeneration -> true, so the cache does not retain a vector-less generation. A generation
// with any populated model reports false.
func TestHnswEmptyGeneration(t *testing.T) {
	newModel := func(withVec bool) *HnswModel[float32] {
		idxcfg := usearch.DefaultConfig(3)
		idxcfg.Metric = usearch.L2sq
		uidx, err := usearch.NewIndex(idxcfg)
		require.NoError(t, err)
		if withVec {
			require.NoError(t, uidx.Reserve(1))
			require.NoError(t, uidx.Add(usearch.Key(0), []float32{1, 2, 3}))
		}
		return &HnswModel[float32]{Index: uidx}
	}

	// No models loaded -> empty generation.
	require.True(t, (&HnswSearch[float32]{}).EmptyGeneration())

	// All loaded models empty (usearch Len 0) -> empty generation.
	e1 := newModel(false)
	defer func() { require.NoError(t, e1.Index.Destroy()) }()
	require.True(t, (&HnswSearch[float32]{Indexes: []*HnswModel[float32]{e1}}).EmptyGeneration())

	// At least one populated model -> not empty.
	e2 := newModel(false)
	defer func() { require.NoError(t, e2.Index.Destroy()) }()
	full := newModel(true)
	defer func() { require.NoError(t, full.Index.Destroy()) }()
	require.False(t, (&HnswSearch[float32]{Indexes: []*HnswModel[float32]{e2, full}}).EmptyGeneration())

	// A model whose size cannot be read (nil usearch handle -> Empty errors) fails CLOSED:
	// counting it as vector-less would evict a full generation and re-stream every model file
	// on the next query.
	e3 := newModel(false)
	defer func() { require.NoError(t, e3.Index.Destroy()) }()
	unreadable := &HnswModel[float32]{Id: "no-handle"}
	_, err := unreadable.Empty()
	require.Error(t, err, "a nil usearch handle is what makes this model unreadable")
	require.False(t, (&HnswSearch[float32]{Indexes: []*HnswModel[float32]{e3, unreadable}}).EmptyGeneration())
}

// A membership of at most ExactThreshold keys is searched by scanning its vectors, which
// returns the exact nearest members even on a graph too sparse for the traversal to find
// them; a larger membership, or a zero threshold, traverses the graph.
func TestHnswSearchMembershipExactThreshold(t *testing.T) {
	const dimensions = 32
	const perModel = 1000
	const limit = 10
	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)

	idxcfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(dimensions)}
	idxcfg.Usearch.Metric = usearch.L2sq
	idxcfg.Usearch.Connectivity = 2
	idxcfg.Usearch.ExpansionAdd = 4
	s := NewHnswSearch[float32](idxcfg, vectorindex.IndexTableConfig{})

	var vectors [][]float32
	state := uint32(1)
	for model := 0; model < 2; model++ {
		idx, err := usearch.NewIndex(idxcfg.Usearch)
		require.NoError(t, err)
		defer idx.Destroy()
		require.NoError(t, idx.Reserve(perModel))
		for i := 0; i < perModel; i++ {
			v := make([]float32, dimensions)
			for d := range v {
				state = state*1664525 + 1013904223
				v[d] = float32(state>>8) / float32(1<<24)
			}
			require.NoError(t, idx.Add(usearch.Key(len(vectors)), v))
			vectors = append(vectors, v)
		}
		s.Indexes = append(s.Indexes, &HnswModel[float32]{Id: fmt.Sprintf("m%d", model), Index: idx})
	}

	members := vector.NewVec(types.T_int64.ToType(), m)
	defer members.Free(m)
	var keys []int64
	for k := int64(0); k < int64(len(vectors)); k += 7 {
		keys = append(keys, k)
		require.NoError(t, vector.AppendFixed(members, k, false, m))
	}
	membership, err := docfilter.NewForC(members, nil)
	require.NoError(t, err)
	defer membership.Free()

	search := func(query []float32, threshold uint64, iterative bool) []int64 {
		got, _, err := s.Search(sqlproc, query, vectorindex.RuntimeConfig{
			Limit:           limit,
			ResultLimit:     limit,
			OrigFuncName:    metric.DistFn_L2Distance,
			Membership:      membership,
			MembershipCount: uint64(len(keys)),
			ExactThreshold:  threshold,
			Iterative:       iterative,
		})
		require.NoError(t, err)
		return got.([]int64)
	}

	traversalMissed := false
	for q := 0; q < len(vectors); q += 97 {
		query := vectors[q]
		truth := append([]int64(nil), keys...)
		sort.Slice(truth, func(a, b int) bool {
			da, _ := usearch.Distance(query, vectors[truth[a]], dimensions, usearch.L2sq)
			db, _ := usearch.Distance(query, vectors[truth[b]], dimensions, usearch.L2sq)
			return da < db
		})
		truth = truth[:limit]

		require.Equal(t, truth, search(query, uint64(len(keys)), false))
		require.Equal(t, truth, search(query, uint64(len(keys)), true))

		graph := search(query, uint64(len(keys))-1, false)
		require.Equal(t, graph, search(query, 0, false))
		if len(graph) == limit {
			// A full page stays approximate even when the exact threshold is zero.
			got, _, err := s.Search(sqlproc, query, vectorindex.RuntimeConfig{
				Limit: limit, ResultLimit: limit, OrigFuncName: metric.DistFn_L2Distance,
				Membership: membership, MembershipCount: uint64(len(keys)),
				Iterative: true, ExactFallbackOnShortPage: true,
			})
			require.NoError(t, err)
			require.Equal(t, graph, got)
		}
		if !slices.Equal(truth, graph) {
			traversalMissed = true
		}
	}
	require.True(t, traversalMissed, "the sparse graph must make the traversal miss neighbors the scan finds")
}

// On a graph of equal-distance vectors even a search requesting every
// indexed row may miss members. Only auto retries the short page exactly.
func TestHnswAutoShortPage(t *testing.T) {
	const n = 8192
	m := mpool.MustNewZero()
	proc := sqlexec.NewSqlProcess(testutil.NewProcessWithOwnedMPool(t, "", m))
	cfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(2)}
	cfg.Usearch.Metric = usearch.L2sq
	idx, err := usearch.NewIndex(cfg.Usearch)
	require.NoError(t, err)
	defer idx.Destroy()
	require.NoError(t, idx.Reserve(n))
	query := []float32{1, 1}
	members := vector.NewVec(types.T_int64.ToType(), m)
	defer members.Free(m)
	for i := 1; i <= n; i++ {
		require.NoError(t, idx.Add(usearch.Key(i), query))
		if i <= n/2 {
			require.NoError(t, vector.AppendFixed(members, int64(i), false, m))
		}
	}
	filter, err := docfilter.NewForC(members, nil)
	require.NoError(t, err)
	defer filter.Free()
	s := NewHnswSearch[float32](cfg, vectorindex.IndexTableConfig{})
	s.Indexes = []*HnswModel[float32]{{Index: idx}}
	rt := vectorindex.RuntimeConfig{
		Limit: n / 2, ResultLimit: n / 2, MaxLimit: n / 2,
		Membership: filter, MembershipCount: n / 2, Iterative: true,
		OrigFuncName: metric.DistFn_L2Distance,
	}
	graph, _, err := s.Search(proc, query, rt)
	require.NoError(t, err)
	oneRound, _, err := s.searchOnce(proc, query, []uint{n}, rt.MaxLimit, filter, false, rt.OrigFuncName)
	require.NoError(t, err)
	require.Equal(t, oneRound, graph, "explicit iterative stops at its cap")

	rt.ExactFallbackOnShortPage = true
	for _, limit := range []uint{n / 2, n} {
		rt.Limit, rt.ResultLimit = limit, limit
		got, distances, err := s.Search(proc, query, rt)
		require.NoError(t, err)
		keys := got.([]int64)
		require.Len(t, keys, n/2)
		require.Len(t, distances, n/2)
		slices.Sort(keys)
		for i, key := range keys {
			require.Equal(t, int64(i+1), key)
			require.Zero(t, distances[i])
		}
	}
}

func scoreTestSearch[T types.ArrayElement](t *testing.T, kind usearch.Quantization, op usearch.Metric, shards ...[][]T) *HnswSearch[T] {
	t.Helper()
	cfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(uint(len(shards[0][0])))}
	cfg.Usearch.Metric, cfg.Usearch.Quantization = op, kind
	s := NewHnswSearch[T](cfg, vectorindex.IndexTableConfig{})
	var key int64
	for _, rows := range shards {
		idx, err := usearch.NewIndex(cfg.Usearch)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, idx.Destroy()) })
		require.NoError(t, idx.Reserve(uint(len(rows))))
		model := &HnswModel[T]{Index: idx}
		switch kind {
		case usearch.I8:
			model.Bounds = BaseBounds(int32(types.T_array_int8))
		case usearch.U8:
			model.Bounds = BaseBounds(int32(types.T_array_uint8))
		}
		for _, row := range rows {
			key++
			require.NoError(t, model.Add(key, row))
		}
		s.Indexes = append(s.Indexes, model)
	}
	return s
}

func TestHnswSearchNearZeroIP(t *testing.T) {
	proc := sqlexec.NewSqlProcess(testutil.NewProcess(t))
	const tiny = 0x1p-26
	s := scoreTestSearch(t, usearch.F32, usearch.InnerProduct, [][]float32{
		{tiny, 1}, {-tiny, 1}, {0, 1}, {0.125, 1}, {-0.25, 1},
	})
	keys, scores, err := s.Search(proc, []float32{1, 0}, vectorindex.RuntimeConfig{Limit: 5, OrigFuncName: metric.DistFn_InnerProduct})
	require.NoError(t, err)
	require.Equal(t, []float64{-0.125, -tiny, 0, tiny, 0.25}, scores)
	require.Equal(t, []int64{4, 1, 3, 2, 5}, keys)
}

func TestHnswSearchIntegerIP(t *testing.T) {
	m := mpool.MustNewZero()
	proc := sqlexec.NewSqlProcess(testutil.NewProcessWithOwnedMPool(t, "", m))
	// The first vector is orthogonal to [1,1,1]. Reading it as float32
	// scales each component by 1/127 and can break the exact cancellation.
	s := scoreTestSearch(t, usearch.I8, usearch.InnerProduct,
		[][]int8{{3, 11, -14}, {-1, 0, 0}}, [][]int8{{1, 0, 0}})
	members := vector.NewVec(types.T_int64.ToType(), m)
	defer members.Free(m)
	for _, key := range []int64{1, 2, 3} {
		require.NoError(t, vector.AppendFixed(members, key, false, m))
	}
	membership, err := docfilter.NewForC(members, nil)
	require.NoError(t, err)
	defer membership.Free()

	for _, rt := range []vectorindex.RuntimeConfig{
		{},
		{Membership: membership, MembershipCount: 3, ExactThreshold: 3},
		{Membership: membership, MembershipCount: 3, Iterative: true},
	} {
		rt.Limit, rt.ResultLimit, rt.OrigFuncName = 3, 3, metric.DistFn_InnerProduct
		keys, scores, err := s.Search(proc, []int8{1, 1, 1}, rt)
		require.NoError(t, err)
		require.Equal(t, []int64{3, 1, 2}, keys)
		require.Equal(t, []float64{-1, 0, 1}, scores)
	}

	u := scoreTestSearch(t, usearch.U8, usearch.InnerProduct, [][]uint8{{0, 255}, {2, 0}})
	keys, scores, err := u.Search(proc, []uint8{1, 0}, vectorindex.RuntimeConfig{Limit: 2, OrigFuncName: metric.DistFn_InnerProduct})
	require.NoError(t, err)
	require.Equal(t, []int64{2, 1}, keys)
	require.Equal(t, []float64{-2, 0}, scores)
}

func TestHnswSearchNearZeroL2(t *testing.T) {
	proc := sqlexec.NewSqlProcess(testutil.NewProcess(t))
	s := scoreTestSearch(t, usearch.F64, usearch.L2sq, [][]float64{
		{1e-24, 0}, {1e-25, 0}, {0, 0}, {1e-20, 0},
	})
	keys, scores, err := s.Search(proc, []float64{0, 0}, vectorindex.RuntimeConfig{Limit: 4, OrigFuncName: metric.DistFn_L2Distance})
	require.NoError(t, err)
	require.Equal(t, []float64{0, float64(float32(1e-25)), float64(float32(1e-24)), float64(float32(1e-20))}, scores)
	require.Equal(t, []int64{3, 2, 1, 4}, keys)

	_, squares, err := s.Search(proc, []float64{0, 0}, vectorindex.RuntimeConfig{Limit: 4, OrigFuncName: metric.DistFn_L2sqDistance})
	require.NoError(t, err)
	want := []float64{0, 1e-25, 1e-24, 1e-20}
	for i, x := range want {
		want[i] = x * x
	}
	require.Equal(t, want, squares)
}

// With one candidate per shard, recovering scores after the merge is too late.
// Both first coordinates round to 1 in float32, so narrowing the indexed
// vectors before computing the dot product also loses the distinction.
func TestHnswSearchNearZeroShardMerge(t *testing.T) {
	proc := sqlexec.NewSqlProcess(testutil.NewProcess(t))
	const step = 0x1p-40
	s := scoreTestSearch(t, usearch.F64, usearch.InnerProduct,
		[][]float64{{1 - step, -1}}, [][]float64{{1 + step, -1}})
	keys, scores, err := s.Search(proc, []float64{1, 1}, vectorindex.RuntimeConfig{Limit: 1, OrigFuncName: metric.DistFn_InnerProduct})
	require.NoError(t, err)
	require.Equal(t, []float64{-step}, scores)
	require.Equal(t, []int64{2}, keys)
}

func TestHnswSearchNearZeroQuantizedIP(t *testing.T) {
	proc := sqlexec.NewSqlProcess(testutil.NewProcess(t))
	// Both operands round to 2^-13 in both 16-bit formats.
	const x = 0x1.001p-13
	for _, kind := range []usearch.Quantization{usearch.F16, usearch.BF16} {
		s := scoreTestSearch(t, kind, usearch.InnerProduct, [][]float32{{x, 0}})
		_, scores, err := s.Search(proc, []float32{x, 0}, vectorindex.RuntimeConfig{Limit: 1, OrigFuncName: metric.DistFn_InnerProduct})
		require.NoError(t, err)
		require.Equal(t, []float64{-0x1p-26}, scores)
	}
}

func scoreMembership(t *testing.T, ids ...int64) docfilter.MembershipFilter {
	t.Helper()
	m := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(m) })
	members := vector.NewVec(types.T_int64.ToType(), m)
	t.Cleanup(func() { members.Free(m) })
	for _, id := range ids {
		require.NoError(t, vector.AppendFixed(members, id, false, m))
	}
	f, err := docfilter.NewForC(members, nil)
	require.NoError(t, err)
	t.Cleanup(func() { f.Free() })
	return f
}

func TestHnswSearchWideRanking(t *testing.T) {
	proc := sqlexec.NewSqlProcess(testutil.NewProcess(t))
	for _, shards := range []int{1, 2} {
		rows := make([][][]float64, shards)
		for i := 0; i < 64; i++ {
			rows[i%shards] = append(rows[i%shards], []float64{math.Ldexp(1, -75-i%15), 0})
		}
		s := scoreTestSearch(t, usearch.F64, usearch.L2sq, rows...)
		idx := s.Indexes[shards-1]
		require.NoError(t, idx.Index.Reserve(65))
		require.NoError(t, idx.Add(0, []float64{0, 0}))
		keys, scores, err := s.Search(proc, []float64{0, 0}, vectorindex.RuntimeConfig{Limit: 4, OrigFuncName: metric.DistFn_L2sqDistance})
		require.NoError(t, err)
		require.Equal(t, int64(0), keys.([]int64)[0])
		require.Equal(t, []float64{0, 0x1p-178, 0x1p-178, 0x1p-178}, scores)
	}
	f := scoreMembership(t, 1, 2)
	rt := vectorindex.RuntimeConfig{Limit: 1, Membership: f, MembershipCount: 2, ExactThreshold: 2, OrigFuncName: metric.DistFn_L2sqDistance}
	s := scoreTestSearch(t, usearch.F64, usearch.L2sq, [][]float64{{0x1p-80, 0}, {0, 0}})
	keys, _, err := s.Search(proc, []float64{0, 0}, rt)
	require.NoError(t, err)
	require.Equal(t, []int64{2}, keys)
	rt.OrigFuncName = metric.DistFn_InnerProduct
	for _, x := range []float64{1.00000001, 1e-7, 1e-6, 1e-5, 1e-50, math.SmallestNonzeroFloat64} {
		// Rank before rounding, even when both SQL scores become zero.
		single := scoreTestSearch(t, usearch.F64, usearch.InnerProduct, [][]float64{{0, 0}, {x, 0}})
		sharded := scoreTestSearch(t, usearch.F64, usearch.InnerProduct, [][]float64{{0, 0}}, [][]float64{{x, 0}})
		for _, ip := range []*HnswSearch[float64]{single, sharded} {
			for _, config := range []vectorindex.RuntimeConfig{
				rt,
				{Limit: 1, OrigFuncName: rt.OrigFuncName},
				{Limit: 1, ResultLimit: 1, Membership: f, MembershipCount: 2, Iterative: true, OrigFuncName: rt.OrigFuncName},
			} {
				keys, scores, err := ip.Search(proc, []float64{1, 0}, config)
				require.NoError(t, err)
				require.Equal(t, []int64{2}, keys)
				require.Equal(t, []float64{float64(float32(-x))}, scores)
			}
		}
	}
}

func TestHnswSearchF64L2FilteredRanking(t *testing.T) {
	proc := sqlexec.NewSqlProcess(testutil.NewProcess(t))
	f := scoreMembership(t, 1, 2)
	const tiny = 0x1p-80
	for _, n := range []int{768, 769} {
		q, a, b := make([]float64, n), make([]float64, n), make([]float64, n)
		// Each small square is less than half an ulp of the leading square.
		// A single running sum loses them all and discards b before rescoring.
		a[0], b[0] = tiny, tiny*(1+0x1p-47)
		for i := 1; i < 768; i++ {
			a[i] = tiny * 0x1p-27
		}
		want := int64(2)
		if n == 769 {
			b[768] = tiny // The scalar tail reverses the order.
			want = 1
		}
		s := scoreTestSearch(t, usearch.F64, usearch.L2sq, [][]float64{a, b})
		for _, rt := range []vectorindex.RuntimeConfig{
			{Membership: f, MembershipCount: 2, ExactThreshold: 2},
			{Membership: f, MembershipCount: 2, Iterative: true},
		} {
			rt.Limit, rt.ResultLimit, rt.OrigFuncName = 1, 1, metric.DistFn_L2sqDistance
			keys, _, err := s.Search(proc, q, rt)
			require.NoError(t, err)
			require.Equal(t, []int64{want}, keys, "dimension %d", n)
		}
	}
}

func TestHnswSearchF64L2Cutoff(t *testing.T) {
	proc := sqlexec.NewSqlProcess(testutil.NewProcess(t))
	f := scoreMembership(t, 1, 2)
	for _, scale := range []float64{1, 0x1p-60} {
		q, a, b := make([]float64, 32), make([]float64, 32), make([]float64, 32)
		// A different native reduction can absorb the small squares into the last two terms.
		// SQL ranks a first, including when the search budget is one.
		a[0], a[1] = scale, scale*0x1p-12
		for i := 0; i < 16; i++ {
			b[i] = scale * 0x1p-27
		}
		b[16], b[17] = scale, scale*(0x1p-12-0x1p-41)
		da, err := metric.L2DistanceSq(a, q)
		require.NoError(t, err)
		db, err := metric.L2DistanceSq(b, q)
		require.NoError(t, err)
		require.Less(t, da, db)
		s := scoreTestSearch(t, usearch.F64, usearch.L2sq, [][]float64{a, b})
		for _, rt := range []vectorindex.RuntimeConfig{
			{},
			{Membership: f, MembershipCount: 2, ExactThreshold: 2},
			{Membership: f, MembershipCount: 2, Iterative: true},
			{Membership: f, MembershipCount: 2, Iterative: true, ExactFallbackOnShortPage: true},
		} {
			for _, k := range []uint{1, 2} {
				rt.Limit, rt.ResultLimit, rt.MaxLimit = k, k, k
				for _, fn := range []string{metric.DistFn_L2sqDistance, metric.DistFn_L2Distance} {
					rt.OrigFuncName = fn
					keys, scores, err := s.Search(proc, q, rt)
					require.NoError(t, err)
					require.Equal(t, []int64{1, 2}[:k], keys)
					want := []float64{da, db}
					if fn == metric.DistFn_L2Distance {
						for j := range want {
							want[j] = metric.RoundDistanceToElemDomain(math.Sqrt(want[j]))
						}
					}
					require.Equal(t, want[:k], scores)
				}
			}
		}

		// The winner must survive a whole cluster at the cutoff.
		// Include a second shard and an ineligible closer key.
		members := scoreMembership(t, 1, 2, 3, 4, 5, 7)
		multi := scoreTestSearch(t, usearch.F64, usearch.L2sq, [][]float64{b, b, b, b, a, q}, [][]float64{b})
		rt := vectorindex.RuntimeConfig{Limit: 1, Membership: members, MembershipCount: 6, ExactThreshold: 6, OrigFuncName: metric.DistFn_L2sqDistance}
		keys, scores, err := multi.Search(proc, q, rt)
		require.NoError(t, err)
		require.Equal(t, []int64{5}, keys)
		require.Equal(t, []float64{da}, scores)
	}
}

func TestHnswSearchWideSingleton(t *testing.T) {
	proc := sqlexec.NewSqlProcess(testutil.NewProcess(t))
	f := scoreMembership(t, -1, 0)
	for _, op := range []usearch.Metric{usearch.InnerProduct, usearch.L2sq} {
		cfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(2)}
		cfg.Usearch.Metric, cfg.Usearch.Quantization = op, usearch.F64
		s := NewHnswSearch[float64](cfg, vectorindex.IndexTableConfig{})
		for _, key := range []int64{-1, 0} {
			idx, err := usearch.NewIndex(cfg.Usearch)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, idx.Destroy()) })
			require.NoError(t, idx.Reserve(1))
			model := &HnswModel[float64]{Index: idx}
			if key == -1 {
				model.Id = "test" + minusOneSuffix
			}
			require.NoError(t, model.Add(key, []float64{-float64(key + 1), 0}))
			path := t.TempDir() + "/index"
			require.NoError(t, idx.Save(path))
			require.NoError(t, idx.Load(path))
			s.Indexes = append(s.Indexes, model)
		}
		for _, rt := range []vectorindex.RuntimeConfig{{}, {Membership: f, MembershipCount: 2, ExactThreshold: 2}, {Membership: f, MembershipCount: 2, Iterative: true}} {
			rt.Limit, rt.ResultLimit = 2, 2
			query := []float64{1, 0}
			rt.OrigFuncName = metric.DistFn_InnerProduct
			if op == usearch.L2sq {
				query[0] = 0
				rt.OrigFuncName = metric.DistFn_L2Distance
			}
			keys, scores, err := s.Search(proc, query, rt)
			require.NoError(t, err)
			require.Equal(t, []int64{-1, 0}, keys)
			require.Equal(t, []float64{0, 1}, scores)
		}
	}
}

func TestHnswFloatIPRankBeforeLimit(t *testing.T) {
	proc := sqlexec.NewSqlProcess(testutil.NewProcess(t))
	const tiny = 0x1p-26
	s := scoreTestSearch(t, usearch.F32, usearch.InnerProduct, [][]float32{{0, 1}, {tiny, 1}})
	f := scoreMembership(t, 1, 2)
	for _, rt := range []vectorindex.RuntimeConfig{
		{},
		{Membership: f, MembershipCount: 2, ExactThreshold: 2},
		{Membership: f, MembershipCount: 2, Iterative: true},
	} {
		rt.Limit, rt.ResultLimit, rt.OrigFuncName = 1, 1, metric.DistFn_InnerProduct
		keys, scores, err := s.Search(proc, []float32{1, 0}, rt)
		require.NoError(t, err)
		require.Equal(t, []int64{2}, keys)
		require.Equal(t, []float64{-tiny}, scores)
	}
	// The model API still exposes USearch's float32 1-dot score.
	keys, scores, err := s.Indexes[0].Search([]float32{1, 0}, 1)
	require.NoError(t, err)
	require.Equal(t, []usearch.Key{2}, keys)
	require.Equal(t, []float32{1}, scores)
}

func TestHnswSearchF64IPBlockCancellation(t *testing.T) {
	proc := sqlexec.NewSqlProcess(testutil.NewProcess(t))
	for _, n := range []int{16, 17, 24, 31, 32, 65} {
		q, v, other := make([]float64, n), make([]float64, n), make([]float64, n)
		for i := range q {
			q[i] = 1
		}
		// Sequential summation loses the first tiny term and leaves a false negative score.
		v[0], v[8], v[9], v[10] = 1, -1e-17, -1, 1e-17
		other[0] = -1e-17
		if n%8 != 0 {
			v[n-1] = 1e-18 // Keep a real nonzero tail, even below the cancellation error.
		}
		want, err := metric.InnerProduct(v, q)
		require.NoError(t, err)
		s := scoreTestSearch(t, usearch.F64, usearch.InnerProduct, [][]float64{v}, [][]float64{other})
		f := scoreMembership(t, 1, 2)
		for _, rt := range []vectorindex.RuntimeConfig{
			{},
			{Membership: f, MembershipCount: 2, ExactThreshold: 2},
			{Membership: f, MembershipCount: 2, Iterative: true},
		} {
			rt.Limit, rt.ResultLimit, rt.OrigFuncName = 1, 1, metric.DistFn_InnerProduct
			keys, scores, err := s.Search(proc, q, rt)
			require.NoError(t, err)
			require.Equal(t, []int64{1}, keys)
			require.Equal(t, []float64{metric.RoundDistanceToElemDomain(want)}, scores, "dimension %d", n)
		}
	}
}

func TestHnswSearchIPActiveReduction(t *testing.T) {
	proc := sqlexec.NewSqlProcess(testutil.NewProcess(t))
	q, v := make([]float64, 32), make([]float64, 32)
	for i := range q {
		q[i] = 1
	}
	const e = 0x1p-56
	copy(v, []float64{1, -e, 0, 0, -1, e})
	f := scoreMembership(t, 1, 2)
	for _, tail := range []float64{0, e, -e} {
		v[31] = tail
		want, err := metric.InnerProduct(v, q)
		require.NoError(t, err)
		other := make([]float64, len(v))
		other[0] = -1
		s := scoreTestSearch(t, usearch.F64, usearch.InnerProduct, [][]float64{v, other})
		for _, rt := range []vectorindex.RuntimeConfig{
			{},
			{Membership: f, MembershipCount: 2, ExactThreshold: 2},
			{Membership: f, MembershipCount: 2, Iterative: true},
		} {
			rt.Limit, rt.ResultLimit, rt.OrigFuncName = 1, 1, metric.DistFn_InnerProduct
			keys, scores, err := s.Search(proc, q, rt)
			require.NoError(t, err)
			require.Equal(t, []int64{1}, keys)
			require.Equal(t, math.Float64bits(metric.RoundDistanceToElemDomain(want)), math.Float64bits(scores[0]))
		}
	}
}

func TestHnswSearchIPMinusOneFloat32(t *testing.T) {
	proc := sqlexec.NewSqlProcess(testutil.NewProcess(t))
	q, v := make([]float32, 64), make([]float32, 64)
	for i := range q {
		q[i] = 1
	}
	copy(v, []float32{1e15, -1, 0, 0, -1e15, 1})
	cfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(uint(len(q)))}
	cfg.Usearch.Metric, cfg.Usearch.Quantization = usearch.InnerProduct, usearch.F32
	s := NewHnswSearch[float32](cfg, vectorindex.IndexTableConfig{})
	index, err := usearch.NewIndex(cfg.Usearch)
	require.NoError(t, err)
	defer func() { require.NoError(t, index.Destroy()) }()
	idx := &HnswModel[float32]{Index: index}
	s.Indexes = append(s.Indexes, idx)
	idx.Id = "test" + minusOneSuffix
	require.NoError(t, idx.Index.Reserve(1))
	require.NoError(t, idx.Add(-1, v))
	want, err := metric.InnerProduct(v, q)
	require.NoError(t, err)
	keys, scores, err := s.Search(proc, q, vectorindex.RuntimeConfig{Limit: 1, OrigFuncName: metric.DistFn_InnerProduct})
	require.NoError(t, err)
	require.Equal(t, []int64{-1}, keys)
	require.Equal(t, math.Float64bits(float64(want)), math.Float64bits(scores[0]))
}

func TestHnswSearchF64L2OverflowAtCutoff(t *testing.T) {
	proc := sqlexec.NewSqlProcess(testutil.NewProcess(t))
	// Only the second square overflows float32. It must be checked only
	// when the shard actually returns the second candidate.
	s := scoreTestSearch(t, usearch.F64, usearch.L2sq, [][]float64{
		{0x1.ffffff7fffffep63, 0}, {0x1.ffffff7ffffffp63, 0},
	})
	f := scoreMembership(t, 1, 2)
	for _, rt := range []vectorindex.RuntimeConfig{
		{},
		{Membership: f, MembershipCount: 2, ExactThreshold: 2},
		{Membership: f, MembershipCount: 2, Iterative: true},
		{Membership: f, MembershipCount: 2, Iterative: true, ExactFallbackOnShortPage: true},
	} {
		for _, fn := range []string{metric.DistFn_L2Distance, metric.DistFn_L2sqDistance} {
			rt.OrigFuncName = fn
			rt.Limit, rt.ResultLimit, rt.MaxLimit = 1, 1, 1
			keys, _, err := s.Search(proc, []float64{0, 0}, rt)
			require.NoError(t, err)
			require.Equal(t, []int64{1}, keys)
			rt.Limit, rt.ResultLimit, rt.MaxLimit = 2, 2, 2
			_, _, err = s.Search(proc, []float64{0, 0}, rt)
			require.ErrorContains(t, err, "overflows the element domain")
		}
	}
}
