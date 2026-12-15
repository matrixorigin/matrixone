// Copyright 2021 Matrix Origin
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
	"cmp"
	"container/heap"
	"context"
	"fmt"
	"math"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
)

const maxVectorTopLimit = uint64(^uint(0) >> 1)

func vectorTopLimit(ctx context.Context, limit uint64) (int, error) {
	if limit == 0 {
		return 0, moerr.NewInternalError(ctx, "vector index top limit must be positive")
	}
	if limit > maxVectorTopLimit {
		return 0, moerr.NewInternalError(ctx, fmt.Sprintf("vector index top limit %d overflows int", limit))
	}
	return int(limit), nil
}

func vectorTopDistOf[T types.ArrayElement](numVec []byte, m metric.MetricType) (func([]byte) (float64, error), error) {
	distFunc, err := metric.ResolveDistanceFn[T, float64](m)
	if err != nil {
		return nil, err
	}
	rhs := types.BytesToArray[T](numVec)
	return func(b []byte) (float64, error) {
		return distFunc(types.BytesToArray[T](b), rhs)
	}, nil
}

func vectorTopDistance(orderByLimit *IndexReaderTopOp) (func([]byte) (float64, error), error) {
	var distOf func(colBytes []byte) (float64, error)
	var err error
	switch orderByLimit.Typ {
	case types.T_array_float32:
		distOf, err = vectorTopDistOf[float32](orderByLimit.NumVec, orderByLimit.MetricType)
	case types.T_array_float64:
		distOf, err = vectorTopDistOf[float64](orderByLimit.NumVec, orderByLimit.MetricType)
	case types.T_array_bf16:
		distOf, err = vectorTopDistOf[types.BF16](orderByLimit.NumVec, orderByLimit.MetricType)
	case types.T_array_float16:
		distOf, err = vectorTopDistOf[types.Float16](orderByLimit.NumVec, orderByLimit.MetricType)
	case types.T_array_int8:
		distOf, err = vectorTopDistOf[int8](orderByLimit.NumVec, orderByLimit.MetricType)
	case types.T_array_uint8:
		distOf, err = vectorTopDistOf[uint8](orderByLimit.NumVec, orderByLimit.MetricType)
	default:
		return nil, moerr.NewInternalErrorNoCtx(fmt.Sprintf(
			"only support float32/float64/bf16/float16/int8/uint8 type for topn: %s",
			orderByLimit.Typ,
		))
	}
	return distOf, err
}

func (op *IndexReaderTopOp) qualifies(score float64) bool {
	return !(op.SkipNaN && math.IsNaN(score) ||
		op.LowerBoundType == plan.BoundType_INCLUSIVE && score < op.LowerBound ||
		op.LowerBoundType == plan.BoundType_EXCLUSIVE && score <= op.LowerBound ||
		op.UpperBoundType == plan.BoundType_INCLUSIVE && score > op.UpperBound ||
		op.UpperBoundType == plan.BoundType_EXCLUSIVE && score >= op.UpperBound)
}

// TopNVector computes the vector-index TopN result without taking ownership of
// vecCol. Callers must keep vecCol's backing storage alive for this call.
func TopNVector(
	ctx context.Context,
	selectRows []int64,
	vecCol *vector.Vector,
	orderByLimit *IndexReaderTopOp,
) ([]int64, []float64, error) {
	if vecCol == nil || orderByLimit == nil {
		return nil, nil, moerr.NewInvalidInputNoCtx("nil vector topn input")
	}
	if selectRows == nil {
		selectRows = make([]int64, vecCol.Length())
		for i := range selectRows {
			selectRows[i] = int64(i)
		}
	}

	nullsBm := vecCol.GetNulls()
	selectRows = slices.DeleteFunc(selectRows, func(row int64) bool {
		return row < 0 || row >= int64(vecCol.Length()) || nullsBm.Contains(uint64(row))
	})

	searchResults := make([]vectorindex.SearchResult, 0, len(selectRows))
	topLimit, err := vectorTopLimit(ctx, orderByLimit.Limit)
	if err != nil {
		return nil, nil, err
	}

	distOf, err := vectorTopDistance(orderByLimit)
	if err != nil {
		return nil, nil, err
	}

	for _, row := range selectRows {
		dist64, err := distOf(vecCol.GetBytesAt(int(row)))
		if err != nil {
			return nil, nil, err
		}

		if !orderByLimit.qualifies(dist64) {
			continue
		}

		if len(orderByLimit.DistHeap) >= topLimit {
			if dist64 < orderByLimit.DistHeap[0] {
				orderByLimit.DistHeap[0] = dist64
				heap.Fix(&orderByLimit.DistHeap, 0)
			} else {
				continue
			}
		} else {
			heap.Push(&orderByLimit.DistHeap, dist64)
		}

		searchResults = append(searchResults, vectorindex.SearchResult{
			Id:       row,
			Distance: dist64,
		})
	}

	if len(orderByLimit.DistHeap) == 0 {
		return []int64{}, []float64{}, nil
	}
	searchResults = slices.DeleteFunc(searchResults, func(res vectorindex.SearchResult) bool {
		return res.Distance > orderByLimit.DistHeap[0]
	})

	sels := make([]int64, len(searchResults))
	dists := make([]float64, len(searchResults))
	for i, res := range searchResults {
		sels[i] = res.Id
		dists[i] = res.Distance
	}
	return sels, dists, nil
}

// SearchCachedVectorTopN computes TopN while the caller-held IOEntry cache
// lease is pinned. The borrowed Vector and sealed cache backing never escape.
func SearchCachedVectorTopN(
	ctx context.Context,
	entry fileservice.IOEntry,
	selectRows []int64,
	orderByLimit *IndexReaderTopOp,
) ([]int64, []float64, error) {
	var source vector.Vector
	if err := bindCachedVectorForScope(&source, entry.CachedData); err != nil {
		return nil, nil, err
	}
	defer source.Free(nil)
	return TopNVector(ctx, selectRows, &source, orderByLimit)
}

// RankedVectorTop retains the K best score/key tuples of a reader generation.
// It owns both key vectors. Bind and Compare are supplied by the reader, which
// can import the typed comparator without making ObjectIO depend on it.
type RankedVectorTop struct {
	KeyPos  int32
	KeyType types.Type
	Bind    func(int, *vector.Vector)
	Compare func(int, int, int64, int64) int

	mp      *mpool.MPool
	keys    *vector.Vector
	scratch *vector.Vector
	heap    []rankedVectorRow
	rows    []rankedVectorRow
	sels    []int64
	scores  []float64
}

type rankedVectorRow struct {
	score float64
	// Nonnegative rows refer to the current chunk. Negative rows refer
	// to the owned vector at index ^row.
	row int64
}

func (r *RankedVectorTop) Reset() {
	if r.keys != nil {
		r.keys.Free(r.mp)
		r.scratch.Free(r.mp)
		r.keys, r.scratch, r.mp = nil, nil, nil
	}
	r.heap, r.rows, r.sels, r.scores = nil, nil, nil, nil
}

func (r *RankedVectorTop) worse(a, b rankedVectorRow) bool {
	if order := types.Float64OrderAscCompare(a.score, b.score); order != 0 {
		return order > 0
	}
	return r.keyWorse(a.row, b.row)
}

func (r *RankedVectorTop) keyWorse(a, b int64) bool {
	av, bv := 1, 1
	if a < 0 {
		av, a = 0, ^a
	}
	if b < 0 {
		bv, b = 0, ^b
	}
	return r.Compare(av, bv, a, b) > 0
}

func (r *RankedVectorTop) push(row rankedVectorRow, limit, scoreOrder int) {
	h := r.heap
	if len(h) < limit {
		if len(h) == cap(h) {
			grown := make([]rankedVectorRow, len(h), min(limit, max(8, 2*cap(h))))
			copy(grown, h)
			h = grown
		}
		h = append(h, row)
		i := len(h) - 1
		for i > 0 {
			parent := (i - 1) / 2
			if !r.worse(row, h[parent]) {
				break
			}
			h[i] = h[parent]
			i = parent
		}
		h[i] = row
		r.heap = h
		return
	}
	if scoreOrder == 0 && !r.keyWorse(h[0].row, row.row) {
		return
	}
	i := 0
	for i < len(h)/2 {
		child := 2*i + 1
		if right := child + 1; right < len(h) && r.worse(h[right], h[child]) {
			child = right
		}
		if !r.worse(h[child], row) {
			break
		}
		h[i] = h[child]
		i = child
	}
	h[i] = row
}

// TopNVectorWithKey shares the reader's heap across owned and pinned chunks.
// The returned coordinates and scores are valid until the next call or Reset.
func TopNVectorWithKey(
	ctx context.Context,
	selectRows []int64,
	embeddings, keys *vector.Vector,
	op *IndexReaderTopOp,
	mp *mpool.MPool,
) ([]int64, []float64, error) {
	if op == nil || op.Ranked == nil {
		return nil, nil, moerr.NewInvalidInputNoCtx("missing ranked vector reader state")
	}
	return topNVectorWithKey(ctx, selectRows, embeddings, op, mp, func() (*vector.Vector, error) {
		return keys, nil
	})
}

func topNVectorWithKey(
	ctx context.Context,
	selectRows []int64,
	embeddings *vector.Vector,
	op *IndexReaderTopOp,
	mp *mpool.MPool,
	loadKey func() (*vector.Vector, error),
) (sels []int64, scores []float64, err error) {
	r := op.Ranked
	defer func() {
		if err != nil {
			r.Reset()
		}
	}()
	if embeddings == nil || mp == nil || r.mp != nil && r.mp != mp {
		return nil, nil, moerr.NewInternalError(ctx, "invalid ranked vector reader input")
	}
	limit, err := vectorTopLimit(ctx, op.Limit)
	if err != nil {
		return nil, nil, err
	}
	distOf, err := vectorTopDistance(op)
	if err != nil {
		return nil, nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	count := embeddings.Length()
	n := count
	if selectRows != nil {
		n = len(selectRows)
	}
	var keys *vector.Vector
	defer func() {
		if keys != nil {
			r.Bind(1, nil)
			r.Bind(0, nil)
		}
	}()
	for i := 0; i < n; i++ {
		if i%128 == 0 && ctx.Err() != nil {
			return nil, nil, ctx.Err()
		}
		row := int64(i)
		if selectRows != nil {
			row = selectRows[i]
		}
		if row < 0 || row >= int64(count) || embeddings.IsNull(uint64(row)) {
			continue
		}
		score, err := distOf(embeddings.GetBytesAt(int(row)))
		if err != nil {
			return nil, nil, err
		}
		if !op.qualifies(score) {
			continue
		}
		scoreOrder := 0
		if len(r.heap) == limit {
			scoreOrder = types.Float64OrderAscCompare(score, r.heap[0].score)
			if scoreOrder > 0 {
				continue
			}
		}
		if keys == nil {
			keys, err = r.bindChunkKeys(ctx, loadKey, count, mp)
			if err != nil {
				return nil, nil, err
			}
		}
		if keys.IsNull(uint64(row)) {
			return nil, nil, moerr.NewInternalError(ctx, "NULL source key in ranked vector reader")
		}
		r.push(rankedVectorRow{row: row, score: score}, limit, scoreOrder)
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if keys == nil {
		return []int64{}, []float64{}, nil
	}
	return r.finishChunk(keys)
}

func (r *RankedVectorTop) bindChunkKeys(ctx context.Context, loadKey func() (*vector.Vector, error), count int, mp *mpool.MPool) (*vector.Vector, error) {
	keys, err := loadKey()
	if err != nil {
		return nil, err
	}
	if keys == nil || keys.Length() != count || keys.GetType().Oid != r.KeyType.Oid {
		return nil, moerr.NewInternalError(ctx, "invalid ranked vector key column")
	}
	if r.keys == nil {
		r.mp = mp
		r.keys = vector.NewVec(r.KeyType)
		r.scratch = vector.NewVec(r.KeyType)
	}
	r.Bind(0, r.keys)
	r.Bind(1, keys)
	return keys, nil
}

func (r *RankedVectorTop) finishChunk(keys *vector.Vector) ([]int64, []float64, error) {
	r.rows = r.rows[:0]
	for _, item := range r.heap {
		if item.row >= 0 {
			r.rows = append(r.rows, item)
		}
	}
	if len(r.rows) == 0 {
		return []int64{}, []float64{}, nil
	}

	r.scratch.CleanOnlyData()
	for i := range r.heap {
		item := &r.heap[i]
		source, row := keys, item.row
		if row < 0 {
			source, row = r.keys, ^row
		}
		if err := r.scratch.UnionOne(source, row, r.mp); err != nil {
			return nil, nil, err
		}
		item.row = ^int64(i)
	}
	r.keys, r.scratch = r.scratch, r.keys
	slices.SortFunc(r.rows, func(a, b rankedVectorRow) int { return cmp.Compare(a.row, b.row) })
	r.sels, r.scores = r.sels[:0], r.scores[:0]
	for _, item := range r.rows {
		r.sels = append(r.sels, item.row)
		r.scores = append(r.scores, item.score)
	}
	return r.sels, r.scores, nil
}

// SearchCachedRankedVectorTopN borrows both cache columns inside this call.
// The caller pins the embedding and keeps the lazily acquired key lease live
// until this function returns.
func SearchCachedRankedVectorTopN(
	ctx context.Context,
	entry fileservice.IOEntry,
	selectRows []int64,
	op *IndexReaderTopOp,
	mp *mpool.MPool,
	loadKey func() (fileservice.IOEntry, error),
	destination *vector.Vector,
) ([]int64, []float64, error) {
	if op == nil || op.Ranked == nil || destination == nil {
		return nil, nil, moerr.NewInvalidInputNoCtx("missing ranked vector reader state or destination")
	}
	var embeddings, keys vector.Vector
	if err := bindCachedVectorForScope(&embeddings, entry.CachedData); err != nil {
		return nil, nil, err
	}
	defer embeddings.Free(nil)
	defer keys.Free(nil)
	sels, scores, err := topNVectorWithKey(ctx, selectRows, &embeddings, op, mp, func() (*vector.Vector, error) {
		entry, err := loadKey()
		if err != nil {
			return nil, err
		}
		if err := bindCachedVectorForScope(&keys, entry.CachedData); err != nil {
			return nil, err
		}
		return &keys, nil
	})
	if err != nil {
		return nil, nil, err
	}
	destination.CleanOnlyData()
	if len(sels) != 0 {
		reads := perfcounter.ScanReads(ctx)
		started := reads.Start()
		err = destination.Union(&keys, sels, mp)
		reads.End(perfcounter.MaterializeNS, started)
		if err != nil {
			op.Ranked.Reset()
			return nil, nil, err
		}
		destination.SetSorted(keys.GetSorted())
	}
	return sels, scores, nil
}
