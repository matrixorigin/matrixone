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

package batch

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

func TestFreeList(t *testing.T) {
	mp, other := mpool.MustNewZero(), mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	defer mpool.DeleteMPool(other)
	typs := []types.Type{types.T_int64.ToType(), types.T_varchar.ToType()}
	fl := NewFreeList()

	bat := fl.Get(typs, mp)
	require.Equal(t, typs, bat.Types())
	require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(1), false, mp))
	require.NoError(t, vector.AppendBytes(bat.Vecs[1], make([]byte, 100), false, mp))
	bat.SetRowCount(1)
	grown := bat.Allocated()
	fl.Put(bat, mp)
	fl.Put(nil, mp)
	require.Equal(t, 1, fl.Len())

	// another pool, another width, or other types get a new batch
	for _, fresh := range []*Batch{
		fl.Get(typs, other),
		fl.Get(typs[:1], mp),
		fl.Get([]types.Type{typs[1], typs[0]}, mp),
	} {
		require.NotSame(t, bat, fresh)
	}
	require.Equal(t, 1, fl.Len())

	require.Same(t, bat, fl.Get(typs, mp))
	require.Zero(t, fl.Len())
	require.Zero(t, bat.RowCount())
	require.Zero(t, bat.Vecs[0].Length())
	require.Equal(t, grown, bat.Allocated(), "capacity is kept")

	fl.Put(bat, mp)
	fl.Close(mp)
	require.Zero(t, fl.Len())
	require.Zero(t, mp.CurrNB())
}

// A reused batch has the requested types, not those it was put back with.
func TestFreeListReuseTakesRequestedTypes(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	old := []types.Type{
		types.New(types.T_decimal64, 18, 2),
		types.New(types.T_varchar, 10, 0),
		types.New(types.T_int64, 0, 0),
	}
	want := []types.Type{
		types.New(types.T_decimal64, 10, 4),
		types.New(types.T_varchar, 255, 0),
		types.New(types.T_int64, 0, 0),
	}
	require.NotEqual(t, old, want)
	fl := NewFreeList()
	bat := NewWithTypes(old, mp)
	require.NoError(t, bat.PreExtend(mp, 100))
	// a batch a caller handed over may hold a constant column
	require.NoError(t, vector.SetConstFixed(bat.Vecs[2], int64(7), 3, mp))
	bat.SetRowCount(3)
	fl.Put(bat, mp)

	got := fl.Get(want, mp)
	require.Same(t, bat, got)
	require.Equal(t, want, got.Types())
	require.Zero(t, got.RowCount())
	require.False(t, got.Vecs[2].IsConst())
	require.NoError(t, vector.AppendFixed(got.Vecs[2], int64(1), false, mp))
	require.NoError(t, vector.AppendFixed(got.Vecs[2], int64(2), false, mp))
	require.Equal(t, int64(2), got.Vecs[2].GetValue(1))
	got.Clean(mp)
	require.Zero(t, mp.CurrNB())
}

func TestFreeListLimit(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	typs := []types.Type{types.T_int64.ToType()}
	grown := func() *Batch {
		bat := NewWithTypes(typs, mp)
		require.NoError(t, bat.PreExtend(mp, 1000))
		return bat
	}
	a, b, c := grown(), grown(), grown()
	size := a.Allocated()
	require.Positive(t, size)

	require.Panics(t, func() { NewFreeListWithLimit(0) })
	fl := NewFreeListWithLimit(2 * size)
	for _, bat := range []*Batch{a, b, c} {
		fl.Put(bat, mp)
	}
	require.Equal(t, 2, fl.Len(), "the third would take the list over its limit")
	require.Equal(t, int64(2*size), mp.CurrNB(), "and is freed")

	// what is taken out no longer counts
	require.Same(t, b, fl.Get(typs, mp))
	d := grown()
	fl.Put(d, mp)
	require.Equal(t, 2, fl.Len())
	fl.Put(b, mp)
	require.Equal(t, 2, fl.Len())
	require.Same(t, d, fl.Get(typs, mp))
	fl.Put(d, mp)

	fl.Close(mp)
	require.Zero(t, mp.CurrNB())
}
