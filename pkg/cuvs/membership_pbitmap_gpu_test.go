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

//go:build gpu

package cuvs

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// pagedBitmapDataset returns n rows of dimension 2 at (i, i); rows below n/2 have ids
// 1+i, the others 2^40+(i-n/2), so the ids span more than a cbitmap holds.
func pagedBitmapDataset(n uint64) ([]float32, []int64) {
	dataset := make([]float32, n*2)
	ids := make([]int64, n)
	for i := uint64(0); i < n; i++ {
		dataset[i*2] = float32(i)
		dataset[i*2+1] = float32(i)
		if i < n/2 {
			ids[i] = int64(1 + i)
		} else {
			ids[i] = int64(1)<<40 + int64(i-n/2)
		}
	}
	return dataset, ids
}

// pagedBitmapMembership returns the ids of the rows with i % 50 != 0 as a paged bitmap
// membership, built as a hash build collects it, and its free.
func pagedBitmapMembership(t *testing.T, ids []int64) (docfilter.CMembership, map[int64]bool, func()) {
	mp := mpool.MustNewZero()
	members := make(map[int64]bool)
	var keys []int64
	for i, id := range ids {
		if i%50 != 0 {
			keys = append(keys, id)
			members[id] = true
		}
	}
	v := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixedList(v, keys, nil, mp))
	p, err := docfilter.NewPagedBitmap(nil)
	require.NoError(t, err)
	sparse, err := p.Add(v)
	v.Free(mp)
	require.NoError(t, err)
	require.False(t, sparse)
	f, count, err := p.Build(context.Background(), nil)
	p.Free()
	require.NoError(t, err)
	require.EqualValues(t, len(keys), count)
	mem, err := docfilter.CExactMembershipOf(f)
	require.NoError(t, err)
	require.Equal(t, docfilter.TagPagedBitmap, mem.Kind, "two dense key runs 2^40 apart keep the pages")
	return mem, members, f.Free
}

func requireMembers(t *testing.T, members map[int64]bool, neighbors []int64) {
	t.Helper()
	for _, id := range neighbors {
		if id != -1 {
			require.True(t, members[id], "id %d is not a member", id)
		}
	}
}

func TestGpuCagraPagedBitmapMembership(t *testing.T) {
	const n, dimension, limit = uint64(10000), uint32(2), uint32(3)
	dataset, ids := pagedBitmapDataset(n)
	index, err := NewGpuCagra[float32, float32](dataset, n, dimension, L2Expanded, DefaultCagraBuildParams(), []int{0}, 1, SingleGpu, ids)
	require.NoError(t, err)
	defer index.Destroy()
	require.NoError(t, index.Start())
	require.NoError(t, index.Build())

	mem, members, free := pagedBitmapMembership(t, ids)
	defer free()
	sp := DefaultCagraSearchParams()
	// row 0 (id 1) is not a member; the nearest member is row 1 (id 2)
	got, err := index.SearchQuantizeWithFilter([]float32{0, 0}, 1, dimension, limit, sp, "", mem)
	require.NoError(t, err)
	require.Equal(t, int64(2), got.Neighbors[0])
	requireMembers(t, members, got.Neighbors)
	// row 5000 (id 2^40) is not a member; the nearest member is row 5001 (id 2^40+1)
	got, err = index.SearchQuantizeWithFilter([]float32{5000.2, 5000.2}, 1, dimension, limit, sp, "", mem)
	require.NoError(t, err)
	require.Equal(t, int64(1)<<40+1, got.Neighbors[0])
	requireMembers(t, members, got.Neighbors)
}

func TestGpuIvfPqPagedBitmapMembership(t *testing.T) {
	const n, dimension, limit = uint64(10000), uint32(2), uint32(3)
	dataset, ids := pagedBitmapDataset(n)
	bp := DefaultIvfPqBuildParams()
	bp.NLists = 4
	index, err := NewGpuIvfPq[float32, float32](dataset, n, dimension, L2Expanded, bp, []int{0}, 1, SingleGpu, ids)
	require.NoError(t, err)
	defer index.Destroy()
	require.NoError(t, index.Start())
	require.NoError(t, index.Build())

	mem, members, free := pagedBitmapMembership(t, ids)
	defer free()
	sp := DefaultIvfPqSearchParams()
	sp.NProbes = 4
	for _, query := range [][]float32{{0, 0}, {5000, 5000}, {9999, 9999}} {
		got, err := index.SearchQuantizeWithFilter(query, 1, dimension, limit, sp, "", mem)
		require.NoError(t, err)
		require.NotEqual(t, int64(-1), got.Neighbors[0], "every list holds members")
		requireMembers(t, members, got.Neighbors)
	}
}
