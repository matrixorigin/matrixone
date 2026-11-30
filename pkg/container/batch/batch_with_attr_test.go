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
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

func attrTestBatch(t *testing.T, mp *mpool.MPool, cols, rows int) *BatchWithAttr {
	bat := NewBatchWithAttr(cols)
	for c := range cols {
		vec := vector.NewVec(types.T_int64.ToType(), mp)
		for r := range rows {
			require.NoError(t, vector.AppendFixed(vec, int64(1000*c+r), false, mp))
		}
		bat.AddVector(fmt.Sprintf("c%d", c), vec)
	}
	return bat
}

// Names resolve the same below and above the width that is indexed, also in
// windows and clones and after columns are removed.
func TestBatchWithAttrColumnIndex(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	for _, cols := range []int{1, maxScanAttrs, maxScanAttrs + 1, 40} {
		bat := attrTestBatch(t, mp, cols, 4)
		require.Equal(t, 4, bat.Length())
		require.Equal(t, 4, bat.RowCount(), "not the embedded batch's stored count")
		clone, win := bat.CloneWindow(1, 2, mp), bat.Window(1, 2)
		for c := range cols {
			name := fmt.Sprintf("c%d", c)
			require.Equal(t, c, bat.ColumnIndex(name))
			require.Equal(t, int64(1000*c+1), clone.GetVectorByName(name).GetValue(0))
			require.Equal(t, int64(1000*c+1), win.GetVectorByName(name).GetValue(0))
		}
		require.Equal(t, -1, bat.ColumnIndex("absent"))
		require.Equal(t, -1, bat.ColumnIndex(""))
		require.Panics(t, func() { bat.GetVectorByName("absent") })
		require.Panics(t, func() { bat.AddVector("c0", bat.Vecs[0]) }, "duplicate name")

		bat.AppendPlaceholder()
		require.True(t, IsPlaceholder(bat.Vecs[cols]))
		require.Equal(t, -1, bat.ColumnIndex(""))
		bat.Attrs, bat.Vecs = bat.Attrs[:cols], bat.Vecs[:cols]
		if cols > 2 {
			bat.Vecs[1].Free(mp)
			bat.Attrs = append(bat.Attrs[:1], bat.Attrs[2:]...)
			bat.Vecs = append(bat.Vecs[:1], bat.Vecs[2:]...)
			require.Equal(t, -1, bat.ColumnIndex("c1"))
			require.Equal(t, 1, bat.ColumnIndex("c2"))
		}
		names := make([]string, len(bat.Vecs))
		for i := range names {
			names[i] = fmt.Sprintf("n%d", i)
		}
		bat.SetAttrs(names)
		require.Equal(t, len(names)-1, bat.ColumnIndex(names[len(names)-1]))
		require.Equal(t, -1, bat.ColumnIndex("c0"))
		win.Close()
		clone.Close()
		bat.Close()
		require.Zero(t, mp.CurrNB())
	}
}

func TestBatchWithAttrDeletesAndRelease(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	bat := attrTestBatch(t, mp, 2, 10)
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

	dst := attrTestBatch(t, mp, 2, 1)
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
