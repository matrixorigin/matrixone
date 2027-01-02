// Copyright 2021 Matrix Origin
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

package gc

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/bloomfilter"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/ckputil"
	"github.com/stretchr/testify/require"
)

func TestRetainCheckpointObjects(t *testing.T) {
	mp, err := mpool.NewMPool(t.Name(), 1<<20, mpool.NoFixed)
	require.NoError(t, err)
	defer mpool.DeleteMPool(mp)
	defer func() { require.Zero(t, mp.CurrNB()) }()
	src := ckputil.MakeDataScanTableIDBatch(mp)
	defer src.Clean(mp)
	dst := ckputil.NewObjectListBatch(mp)
	defer dst.Clean(mp)
	bf, err := bloomfilter.New(100, 1e-8, mp)
	require.NoError(t, err)
	defer bf.Free()
	var matches bitmap.Bitmap
	defer matches.Free()
	ids := vector.NewVec(*src.Vecs[ckputil.TableObjectsAttr_ID_Idx].GetType(), mp)
	defer ids.Free(mp)
	for row := 0; row < 5; row++ {
		id := make([]byte, 256)
		id[0] = byte(row)
		for i, x := range []any{uint32(row), uint64(row + 2), uint64(row + 3), int8(row % 2), id, types.BuildTS(int64(row+1), 0), types.TS{}, []byte{byte(row)}} {
			require.NoError(t, vector.AppendAny(src.Vecs[i], x, row == 1 && i == ckputil.TableObjectsAttr_Accout_Idx, mp))
		}
		if row%2 == 1 {
			require.NoError(t, vector.AppendBytes(ids, id, false, mp))
		}
	}
	src.SetRowCount(5)
	bf.Add(ids)
	held, err := mp.Alloc(1<<20-int(mp.CurrNB())-16, true)
	require.NoError(t, err)
	err = retainCheckpointObjects(src, dst, &bf, &matches, mp)
	mp.Free(held)
	require.Error(t, err)
	require.Zero(t, dst.RowCount())
	require.NoError(t, retainCheckpointObjects(src, dst, &bf, &matches, mp))
	var expected []int
	for row := 0; row < src.RowCount(); row++ {
		if bf.TestRow(src.Vecs[ckputil.TableObjectsAttr_ID_Idx], row) {
			expected = append(expected, row)
		}
	}
	require.Contains(t, expected, 1)
	require.Contains(t, expected, 3)
	require.Equal(t, len(expected), dst.RowCount())
	for i, v := range dst.Vecs {
		require.Equal(t, len(expected), v.Length())
		for j, row := range expected {
			require.Equal(t, src.Vecs[i].IsNull(uint64(row)), v.IsNull(uint64(j)))
			if !v.IsNull(uint64(j)) {
				require.Equal(t, src.Vecs[i].GetRawBytesAt(row), v.GetRawBytesAt(j))
			}
		}
	}
	src.CleanOnlyData()
	require.NoError(t, retainCheckpointObjects(src, dst, &bf, &matches, mp))
	require.Zero(t, dst.RowCount())
}
