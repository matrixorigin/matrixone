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

package batch_test

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

func TestCopyFrom(t *testing.T) {
	require.NoError(t, (&batch.Batch{}).CopyFrom(&batch.Batch{}, nil))

	src := batch.NewWithVectors(2)
	mp1 := mpool.MustNewZero()

	for i := 0; i < 2; i++ {
		typ := types.T_int64.ToType()
		src.Vecs[i].InitVec(typ, mp1)
		for j := 0; j < 100; j++ {
			require.NoError(t, vector.AppendFixed(src.Vecs[i], int64(j), false, mp1))
		}
	}

	src.SetRowCount(100)

	bat := batch.NewWithSize(2)
	defer bat.Clean(mp1)
	require.NoError(t, bat.CopyFrom(src, mp1))
	require.Equal(t, src.RowCount(), bat.RowCount())

	bat.CleanOnlyData()
	require.NoError(t, bat.CopyFrom(src, mp1))
	require.Equal(t, src.RowCount(), bat.RowCount())

	src.Vecs[0].ResetWithSameType()
	src.Vecs[1].ResetWithSameType()
	for i := 0; i < 70000; i++ {
		require.NoError(t, vector.AppendFixed(src.Vecs[0], int64(i), false, mp1))
		require.NoError(t, vector.AppendFixed(src.Vecs[1], int64(i), false, mp1))
	}
	src.SetRowCount(70000)
	defer src.FreeColumns(mp1)

	mp2 := mpool.MustNewZero()
	bat2 := batch.NewWithSize(2)
	defer bat2.Clean(mp2)
	require.NoError(t, bat2.CopyFrom(src, mp2))
	require.Equal(t, 70000, bat2.RowCount())
	require.Equal(t, int64(69999), vector.GetFixedAtNoTypeCheck[int64](bat2.Vecs[1], 69999))
}

// A read-only vector of the destination is replaced, not written.
func TestCopyFromReplacesReadOnly(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	src := batch.NewWithTypes([]types.Type{types.T_int64.ToType()}, mp)
	require.NoError(t, vector.AppendFixed(src.Vecs[0], int64(7), false, mp))
	src.SetRowCount(1)
	view, err := src.Vecs[0].Window(0, 1)
	require.NoError(t, err)
	dst := batch.NewWithSize(1)
	dst.Vecs[0] = view
	require.True(t, view.IsReadOnly())
	require.NoError(t, dst.CopyFrom(src, mp))
	require.False(t, dst.Vecs[0].IsReadOnly())
	src.Clean(mp)
	require.Equal(t, int64(7), dst.Vecs[0].GetValue(0))
	dst.Clean(mp)
	require.Zero(t, mp.CurrNB())
}
