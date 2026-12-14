// Copyright 2024 Matrix Origin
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

package aggexec

import (
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// MergeSplitResult turns the physical chunks returned by AggFuncExec.Flush
// into one logical result vector. The chunks are the aggregate's vectors, all
// created with the aggregate's pool; ownership passes to the caller, so the
// merge works through that pool (the first chunk's) and the strict mpool
// check rejects a chunk of any other pool. It consumes every input vector on all paths:
// on success the caller owns only the returned vector, and on failure all input
// vectors have been freed.
//
// The common single-chunk path is zero-copy. For multiple chunks, the first
// vector is reused and grown once before the remaining chunks are appended in
// order. UnionBatch's full-vector path preserves nulls and copies varlen areas
// in bulk.
func MergeSplitResult(vecs []*vector.Vector) (*vector.Vector, error) {
	if len(vecs) == 0 {
		return nil, moerr.NewInternalErrorNoCtx("aggregate returned no result vectors")
	}

	result := vecs[0]
	if len(vecs) == 1 {
		if result == nil {
			return nil, moerr.NewInternalErrorNoCtx("aggregate returned a nil result vector")
		}
		return result, nil
	}
	if result == nil {
		for _, vec := range vecs {
			if vec != nil {
				// Ownership passed with the chunk: free it with its pool.
				vec.Free(vec.MPool())
			}
		}
		return nil, moerr.NewInternalErrorNoCtx("aggregate returned a nil result vector")
	}
	// The aggregate's pool, which every chunk shares.
	mp := result.MPool()

	additionalRows, additionalArea := 0, 0
	resultType := *result.GetType()
	for i := 1; i < len(vecs); i++ {
		if vecs[i] == nil {
			freeAggResultVectors(vecs, mp)
			return nil, moerr.NewInternalErrorNoCtxf("aggregate returned a nil result vector at chunk %d", i)
		}
		if !resultType.Eq(*vecs[i].GetType()) {
			err := moerr.NewInternalErrorNoCtxf(
				"aggregate returned inconsistent result types %s and %s",
				resultType.String(), vecs[i].GetType().String())
			freeAggResultVectors(vecs, mp)
			return nil, err
		}
		additionalRows += vecs[i].Length()
		additionalArea += len(vecs[i].GetArea())
	}

	if err := result.PreExtendWithArea(additionalRows, additionalArea, mp); err != nil {
		freeAggResultVectors(vecs, mp)
		return nil, err
	}
	for i := 1; i < len(vecs); i++ {
		source := vecs[i]
		if err := result.UnionBatch(source, 0, source.Length(), nil, mp); err != nil {
			result.Free(mp)
			for j := i; j < len(vecs); j++ {
				vecs[j].Free(mp)
			}
			return nil, err
		}
		source.Free(mp)
	}
	return result, nil
}

func freeAggResultVectors(vecs []*vector.Vector, mp *mpool.MPool) {
	for _, vec := range vecs {
		if vec != nil {
			vec.Free(mp)
		}
	}
}

func FromD64ToD128(v types.Decimal64) types.Decimal128 {
	k := types.Decimal128{
		B0_63:   uint64(v),
		B64_127: 0,
	}
	if v.Sign() {
		k.B64_127 = ^k.B64_127
	}
	return k
}

func modifyChunkSizeOfAggregator(a AggFuncExec, n int) {
	r := a.GetOptResult()
	if r != nil {
		r.modifyChunkSize(n)
	}
}

func SyncAggregatorsToChunkSize[T AggFuncExec](as []T, syncLimit int) {
	for _, a := range as {
		modifyChunkSizeOfAggregator(a, syncLimit)
	}
}
