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

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

func deletesTestBatch(t *testing.T, mp *mpool.MPool, cols, rows int) *BatchWithDeletes {
	bat := NewBatchWithDeletes(cols)
	for c := range cols {
		vec := vector.NewVec(types.T_int64.ToType(), mp)
		for r := range rows {
			require.NoError(t, vector.AppendFixed(vec, int64(1000*c+r), false, mp))
		}
		bat.AddVector(vec)
	}
	return bat
}

func TestBatchWithDeletesColumns(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	bat := deletesTestBatch(t, mp, 3, 4)
	require.Equal(t, 4, bat.Length())
	require.Equal(t, 4, bat.RowCount(), "not the embedded batch's stored count")
	clone, win := bat.CloneWindow(1, 2, mp), bat.Window(1, 2)
	for c := range bat.Vecs {
		require.Equal(t, int64(1000*c+1), clone.Vecs[c].GetValue(0))
		require.Equal(t, int64(1000*c+1), win.Vecs[c].GetValue(0))
	}
	win.Close()
	require.NoError(t, bat.Append(clone))
	require.Equal(t, 6, bat.Length())
	require.Equal(t, int64(1002), bat.Vecs[1].GetValue(5))

	wider := deletesTestBatch(t, mp, 4, 1)
	require.Panics(t, func() { wider.Extend(clone) }, "different columns")
	wider.Close()
	clone.Close()

	bat.AppendPlaceholder()
	require.True(t, IsPlaceholder(bat.Vecs[3]))
	require.False(t, IsPlaceholder(bat.Vecs[0]))
	bat.Vecs[0].Free(mp)
	bat.Vecs[0] = nil
	require.Equal(t, 6, bat.Length(), "a missing column is skipped")
	bat.Close()
	require.Zero(t, mp.CurrNB())
	require.Panics(t, func() { NewBatchWithDeletes(0).Length() })
}

func TestBatchWithDeletes(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	bat := deletesTestBatch(t, mp, 2, 10)
	require.False(t, bat.HasDelete())
	require.Nil(t, bat.WindowDeletes(0, 10))
	bat.Delete(1, mp)
	bat.RangeDelete(4, 6, mp)
	require.Equal(t, 3, bat.DeleteCnt())
	require.True(t, bat.IsDeleted(5))

	clone := bat.CloneWindow(1, 4, mp) // rows 1..4, of which 1 and 4 are deleted
	require.Equal(t, 2, clone.DeleteCnt())
	clone.Compact()
	require.Equal(t, 2, clone.Length())
	require.Equal(t, int64(2), clone.Vecs[0].GetValue(0))
	win := bat.Window(1, 4)
	require.Equal(t, 2, win.DeleteCnt())
	win.Close()
	require.Panics(t, func() { bat.WindowDeletes(5, 10) })

	dst := deletesTestBatch(t, mp, 2, 1)
	dst.Extend(clone) // closes clone
	require.Equal(t, 3, dst.Length())
	require.False(t, dst.Equals(bat))
	dst.Close()

	released := 0
	bat.SetRelease(func() { released++ })
	bat.Close()
	bat.Close()
	require.Equal(t, 1, released)
	require.Zero(t, mp.CurrNB())
}

func TestNewBatchWithDeletesTyped(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	typs := []types.Type{types.T_int64.ToType(), types.T_varchar.ToType()}

	bat := NewBatchWithDeletesTypes(typs, mp)
	require.Equal(t, typs, bat.Types())
	require.Zero(t, bat.Length())
	require.Same(t, mp, bat.Vecs[1].MPool())
	bat.Close()

	pool := vector.NewVectorPool(t.Name(), 4, vector.WithMPool(mp))
	bat, err := NewBatchWithDeletesFromPool(typs, 100, pool)
	require.NoError(t, err)
	require.Equal(t, typs, bat.Types())
	require.GreaterOrEqual(t, bat.Vecs[0].Capacity(), 100)
	used, _ := pool.FixedSizeUsed(false)
	require.Equal(t, 1, used)
	bat.Close()
	used, _ = pool.FixedSizeUsed(false)
	require.Zero(t, used, "Close returns the lent vectors")
	pool.Destory()
	require.Zero(t, mp.CurrNB())

	// a pool without the memory: an error, and the vectors go back
	small, err := mpool.NewMPool(t.Name(), mpool.MB, mpool.NoFixed)
	require.NoError(t, err)
	defer mpool.DeleteMPool(small)
	pool = vector.NewVectorPool(t.Name(), 4, vector.WithMPool(small))
	bat, err = NewBatchWithDeletesFromPool(typs, 1<<20, pool)
	require.Error(t, err)
	require.Nil(t, bat)
	used, _ = pool.FixedSizeUsed(false)
	require.Zero(t, used)
	pool.Destory()
	require.Zero(t, small.CurrNB())
}
