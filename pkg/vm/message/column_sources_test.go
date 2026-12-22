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

package message

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// All consumers of a JoinMap share one prepared set per build column, also
// when they ask at the same time, and the map gives it up with the batches.
func TestJoinMapColumnSourcesShared(t *testing.T) {
	const consumers, rows = 8, 100
	mp := mpool.MustNewZero()
	int64Type := types.T_int64.ToType()
	bats := make([]*batch.Batch, 3)
	for b := range bats {
		bat := batch.NewWithSize(2)
		bat.Vecs[0] = vector.NewVec(int64Type, mp)
		for i := range rows {
			require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(b*rows+i), i%10 == 0, mp))
		}
		// Column 1 has a constant batch, which needs the general path.
		var err error
		if b == 1 {
			bat.Vecs[1], err = vector.NewConstFixed(int64Type, int64(7), rows, mp)
		} else {
			bat.Vecs[1], err = bat.Vecs[0].Dup(mp)
		}
		require.NoError(t, err)
		bat.SetRowCount(rows)
		bats[b] = bat
	}
	jm := NewJoinMap(GroupSels{}, nil, nil, nil, bats, mp)
	jm.IncRef(consumers)

	var got [consumers]*vector.RowSources
	var values [consumers]int64
	var errs [consumers]error
	var wg sync.WaitGroup
	for c := range consumers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got[c] = jm.ColumnSources(0)
			out := vector.NewVec(int64Type, mp)
			defer out.Free(mp)
			if errs[c] = out.UnionFromSources(got[c], []int64{2, 0}, []int64{int64(c + 1), 10}, mp); errs[c] == nil && out.IsNull(1) {
				values[c] = vector.GetFixedAtNoTypeCheck[int64](out, 0)
			}
		}()
	}
	wg.Wait()
	for c := range consumers {
		require.NoError(t, errs[c])
		require.NotNil(t, got[c])
		require.Same(t, got[0], got[c])
		require.EqualValues(t, 2*rows+c+1, values[c])
	}
	require.Zero(t, testing.AllocsPerRun(100, func() { jm.ColumnSources(0) }))
	require.Nil(t, jm.ColumnSources(1))
	require.Nil(t, jm.ColumnSources(1))
	require.Nil(t, jm.ColumnSources(2))
	require.Nil(t, jm.ColumnSources(-1))
	require.Nil(t, (*JoinMap)(nil).ColumnSources(0))

	for range consumers - 1 {
		jm.Free()
	}
	require.Same(t, got[0], jm.ColumnSources(0))
	jm.Free()
	require.Nil(t, jm.ColumnSources(0))
	require.Zero(t, mp.CurrNB())

	empty := NewJoinMap(GroupSels{}, nil, nil, nil, nil, mp)
	require.Nil(t, empty.ColumnSources(0))
}
