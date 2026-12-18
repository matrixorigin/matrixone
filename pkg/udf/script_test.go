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

package udf

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

func TestScriptColumnDict(t *testing.T) {
	mp := mpool.MustNewZero()
	flat := vector.NewVec(types.T_int64.ToType(), mp)
	for i := 0; i < 400; i++ {
		require.NoError(t, vector.AppendFixed(flat, int64(i%3), i == 7, mp))
	}
	dict := vector.NewVec(types.T_int64.ToType(), mp)
	encoded, err := vector.EncodeDict(dict, flat, mp)
	require.NoError(t, err)
	require.True(t, encoded)

	reads := 0
	reader := func(v *vector.Vector) (func(uint64) (*int64, error), error) {
		values := vector.MustFixedColNoTypeCheck[int64](v)
		return func(row uint64) (*int64, error) {
			reads++
			x := values[row]
			return &x, nil
		}, nil
	}
	var dst []*int64
	for batch := 0; batch < 2; batch++ {
		reads = 0
		column, err := ScriptColumn(dict, 400, nil, reader, dst)
		require.NoError(t, err)
		require.Len(t, column, 400)
		for i, x := range column {
			if i == 7 {
				require.Nil(t, x)
				continue
			}
			require.Equal(t, int64(i%3), *x)
		}
		// One conversion per dictionary entry, kept in the column's own
		// array and cleared after use.
		require.LessOrEqual(t, reads, 4)
		require.Positive(t, reads)
		for _, entry := range column[len(column):cap(column)] {
			require.Nil(t, entry)
		}
		if batch == 1 {
			require.Same(t, &dst[0], &column[0])
		}
		dst = column
	}
	flat.Free(mp)
	dict.Free(mp)
	require.Zero(t, mp.CurrNB())
}
