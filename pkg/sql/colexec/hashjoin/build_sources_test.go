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

package hashjoin

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/stretchr/testify/require"
)

// standardBuildBatch makes a full build batch (DefaultBatchSize rows) whose
// int64 column holds base+row, with every seventh row NULL.
func standardBuildBatch(t *testing.T, base int64, mp *mpool.MPool) *batch.Batch {
	vals := make([]int64, colexec.DefaultBatchSize)
	nulls := make([]bool, colexec.DefaultBatchSize)
	for i := range vals {
		vals[i], nulls[i] = base+int64(i), i%7 == 0
	}
	vec := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixedList(vec, vals, nulls, mp))
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vec
	bat.SetRowCount(len(vals))
	return bat
}

// appendBuildColumn gathers the same rows whether the build column can be a
// source set or needs the per-row path (here, a constant batch), and all
// workers of a join gather from the same source set.
func TestAppendBuildColumnSources(t *testing.T) {
	mp := mpool.MustNewZero()
	flat0 := standardBuildBatch(t, 0, mp)
	flat1 := standardBuildBatch(t, 100000, mp)
	constVec, err := vector.NewConstFixed(types.T_int64.ToType(), int64(-5), colexec.DefaultBatchSize, mp)
	require.NoError(t, err)
	const1 := batch.NewWithSize(1)
	const1.Vecs[0] = constVec
	const1.SetRowCount(colexec.DefaultBatchSize)

	sels := []int32{3, 8191, 8192, 9000, 0, 7, 8199, 100, 16383, 14}
	check := func(bats []*batch.Batch, wantSources bool) {
		jm := message.NewJoinMap(message.GroupSels{}, nil, nil, nil, bats, mp)
		ctr, other := &container{mp: jm, rightBats: bats}, &container{mp: jm, rightBats: bats}
		sources := jm.ColumnSources(0)
		require.Equal(t, wantSources, sources != nil)
		got := vector.NewVec(types.T_int64.ToType(), mp)
		require.NoError(t, ctr.appendBuildColumn(got, 0, sels, mp))
		again := vector.NewVec(types.T_int64.ToType(), mp)
		require.NoError(t, other.appendBuildColumn(again, 0, sels, mp))
		require.Same(t, sources, jm.ColumnSources(0))
		want := vector.NewVec(types.T_int64.ToType(), mp)
		for _, sel := range sels {
			b, r := locateStandardBuildRow(int64(sel))
			require.NoError(t, want.UnionOne(bats[b].Vecs[0], r, mp))
		}
		require.Equal(t, want.Length(), got.Length())
		for i := range sels {
			for _, out := range []*vector.Vector{got, again} {
				require.Equal(t, want.IsNull(uint64(i)), out.IsNull(uint64(i)), "row %d", i)
				if !want.IsNull(uint64(i)) {
					require.Equal(t, vector.GetFixedAtNoTypeCheck[int64](want, i), vector.GetFixedAtNoTypeCheck[int64](out, i), "row %d", i)
				}
			}
		}
		again.Free(mp)
		got.Free(mp)
		want.Free(mp)
	}
	check([]*batch.Batch{flat0, flat1}, true)
	check([]*batch.Batch{flat0, const1}, false)

	flat0.Clean(mp)
	flat1.Clean(mp)
	const1.Clean(mp)
	require.Zero(t, mp.CurrNB())
}
