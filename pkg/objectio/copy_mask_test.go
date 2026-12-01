// Copyright 2026 Matrix Origin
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
	"fmt"
	"math/rand"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/stretchr/testify/require"
)

func cachedColumnForTest(t *testing.T, vec *vector.Vector) fscache.Data {
	payload, err := vec.MarshalBinary()
	require.NoError(t, err)
	encoded := append([]byte(nil), EncodeIOEntryHeader(&IOEntryHeader{
		Type:    IOET_ColData,
		Version: IOET_ColumnData_V2,
	})...)
	encoded = append(encoded, payload...)
	data, err := validateVectorCacheData(fileservice.NewBytes(encoded))
	require.NoError(t, err)
	return data
}

// CopyCachedVectorMask copies the rows a mask selects, in row order, exactly
// as CopyCachedVectorRows copies the same rows as a list: for the one-row
// (point lookup) path, sparse and dense masks, masks shorter than the column,
// and NULL rows; and it rejects a mask that selects rows past the column.
func TestCopyCachedVectorMaskMatchesRows(t *testing.T) {
	const rows = 1000
	srcMP := mpool.MustNewZero()
	ints := vector.NewVec(types.T_int64.ToType(), srcMP)
	strs := vector.NewVec(types.T_varchar.ToType(), srcMP)
	for i := 0; i < rows; i++ {
		require.NoError(t, vector.AppendFixed(ints, int64(i*3), i%97 == 0, srcMP))
		require.NoError(t, vector.AppendBytes(strs, []byte(fmt.Sprintf("value-%04d-padding-past-inline", i)), i%89 == 0, srcMP))
	}
	columns := []fscache.Data{cachedColumnForTest(t, ints), cachedColumnForTest(t, strs)}
	typs := []types.Type{types.T_int64.ToType(), types.T_varchar.ToType()}
	ints.Free(srcMP)
	strs.Free(srcMP)
	defer func() {
		for _, c := range columns {
			c.Release()
		}
	}()

	mp := mpool.MustNewZero()
	r := rand.New(rand.NewSource(3))
	for iter := 0; iter < 60; iter++ {
		var sels []int64
		length := rows
		switch iter % 6 {
		case 0:
			sels = []int64{int64(r.Intn(rows))}
		case 1:
			sels = []int64{}
		case 2:
			length = 1 + r.Intn(rows) // a mask shorter than the column
			for i := 0; i < length; i++ {
				if r.Intn(9) == 0 {
					sels = append(sels, int64(i))
				}
			}
		default:
			density := r.Float64()
			for i := 0; i < rows; i++ {
				if r.Float64() < density {
					sels = append(sels, int64(i))
				}
			}
		}
		var mask bitmap.Bitmap
		require.NoError(t, mask.InitWithRows(int64(length), sels, mp))
		for c, data := range columns {
			want := vector.NewVec(typs[c], mp)
			got := vector.NewVec(typs[c], mp)
			require.NoError(t, CopyCachedVectorRows(want, data, sels, mp))
			require.NoError(t, CopyCachedVectorMask(got, data, &mask, mp))
			require.Equal(t, want.Length(), got.Length(), "iter %d column %d", iter, c)
			for i := 0; i < want.Length(); i++ {
				require.Equal(t, want.IsNull(uint64(i)), got.IsNull(uint64(i)), "iter %d column %d row %d", iter, c, i)
				if !want.IsNull(uint64(i)) {
					require.Equal(t, want.GetRawBytesAt(i), got.GetRawBytesAt(i), "iter %d column %d row %d", iter, c, i)
				}
			}
			want.Free(mp)
			got.Free(mp)
		}
		mask.Free()
	}

	// A mask selecting a row past the column is rejected, not truncated.
	var past bitmap.Bitmap
	require.NoError(t, past.InitWithRows(rows+5, []int64{3, rows + 2}, mp))
	dst := vector.NewVec(typs[0], mp)
	require.Error(t, CopyCachedVectorMask(dst, columns[0], &past, mp))
	require.Zero(t, dst.Length())
	// The same past-the-end row alone takes the one-row path.
	past.Remove(3)
	require.Error(t, CopyCachedVectorMask(dst, columns[0], &past, mp))
	require.Error(t, CopyCachedVectorMask(dst, columns[0], nil, mp))
	dst.Free(mp)
	past.Free()
	require.Zero(t, mp.CurrNB())
}
