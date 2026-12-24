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
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/stretchr/testify/require"
)

func TestHashJoinDistinctProbeEquality(t *testing.T) {
	mp := mpool.MustNewZero()
	b := batch.NewWithSize(2)
	b.Vecs[0] = testutil.MakeInt32Vector([]int32{1, 1, 1, 1, 1}, nil, mp)
	b.Vecs[1] = testutil.MakeInt32Vector([]int32{7, 8, 7, 7, 8}, nil, mp)
	b.Vecs[1].SetNull(2)
	b.Vecs[1].SetNull(4)
	b.SetRowCount(5)
	defer b.Clean(mp)
	ctr := container{leftBat: b}
	require.False(t, ctr.duplicateProbeRow(1, 0))
	for _, tc := range []struct {
		name      string
		prev, row int
		group     uint64
		want      bool
	}{
		{"different group", 0, 3, 2, false},
		{"different payload", 0, 1, 1, false},
		{"null versus value", 0, 2, 1, false},
		{"value versus null", 2, 0, 1, false},
		{"both null", 2, 4, 1, true},
		{"equal", 0, 3, 1, true},
	} {
		ctr.probeRows.reset()
		require.False(t, ctr.duplicateProbeRow(1, tc.prev))
		require.Equal(t, tc.want, ctr.duplicateProbeRow(tc.group, tc.row), tc.name)
	}

	// Unsupported representations must leave multiplicity untouched.
	b.Vecs[0].GetGrouping().Add(0)
	require.False(t, ctr.duplicateProbeRow(1, 3))
	b.Vecs[0].Free(mp)
	b.Vecs[0] = testutil.MakeFloat64Vector([]float64{1, 1, 1, 1, 1}, nil, mp)
	require.False(t, ctr.duplicateProbeRow(1, 0))
	require.False(t, ctr.duplicateProbeRow(1, 3))
}

func TestHashJoinDistinctProbeInterleaved(t *testing.T) {
	mp := mpool.MustNewZero()
	b := batch.NewWithSize(3)
	b.Vecs[0] = testutil.MakeInt32Vector([]int32{1, 1, 1, 1}, nil, mp)
	b.Vecs[1] = testutil.MakeInt32Vector([]int32{1, 1, 1, 1}, nil, mp)
	b.Vecs[2] = testutil.MakeInt32Vector([]int32{1, 1, 1, 1}, nil, mp)
	for i := range 4 {
		b.Vecs[1+i%2].SetNull(uint64(i))
	}
	b.SetRowCount(4)
	defer b.Clean(mp)
	ctr := container{leftBat: b}
	for i := range 4 {
		require.Equal(t, i >= 2, ctr.duplicateProbeRow(1, i), "row %d", i)
	}
}

func TestHashJoinDistinctProbeBatches(t *testing.T) {
	// One probe row spans multiple output batches. Duplicates in a new input
	// batch can reuse the same build group. Single matches are never suppressed.
	const fanout = colexec.DefaultBatchSize + 1
	for _, tt := range []struct {
		name     string
		enabled  bool
		joinType plan.Node_JoinType
		wantRows int
	}{
		{"ordinary", false, plan.Node_INNER, 4*fanout + 2},
		{"distinct", true, plan.Node_INNER, fanout + 2},
		{"inapplicable hint", true, plan.Node_LEFT, 4*fanout + 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			typ := types.T_int32.ToType()
			tc := newTestCase(t, []bool{false}, []types.Type{typ},
				[]colexec.ResultPos{colexec.NewResultPos(0, 0)},
				[][]*plan.Expr{{newExpr(0, typ)}, {newExpr(0, typ)}})
			tc.arg.JoinType = tt.joinType
			tc.arg.NonEqCond = nil
			tc.arg.DistinctProbe = tt.enabled
			tc.arg.Children = nil
			tc.arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{
				makeInt32Batch(tc.proc, []int32{1, 1, 2, 2}),
				makeInt32Batch(tc.proc, []int32{1, 1}),
			}))
			build := make([]int32, fanout+1)
			for i := range build {
				build[i] = 1
			}
			build[fanout] = 2
			resetHashBuildChildrenWithBatch(tc.barg, makeInt32Batch(tc.proc, build))
			t.Cleanup(func() {
				tc.arg.Reset(tc.proc, false, nil)
				tc.barg.Reset(tc.proc, false, nil)
				require.Nil(t, tc.arg.ctr.probeRows)
				tc.arg.Free(tc.proc, false, nil)
				tc.barg.Free(tc.proc, false, nil)
				tc.cancel()
				tc.proc.Free()
				require.Zero(t, tc.proc.Mp().CurrNB())
			})
			require.NoError(t, tc.arg.Prepare(tc.proc))
			require.NoError(t, tc.barg.Prepare(tc.proc))
			_, err := vm.Exec(tc.barg, tc.proc)
			require.NoError(t, err)
			rows := 0
			for calls := 0; ; calls++ {
				require.Less(t, calls, 16)
				res, err := vm.Exec(tc.arg, tc.proc)
				require.NoError(t, err)
				if res.Batch == nil {
					break
				}
				rows += res.Batch.RowCount()
			}
			require.Equal(t, tt.wantRows, rows)
			require.Equal(t, tt.enabled && tt.joinType == plan.Node_INNER, tc.arg.ctr.probeRows != nil)
		})
	}
}

func TestHashJoinDistinctProbeCapacity(t *testing.T) {
	const size = colexec.DefaultBatchSize
	mp := mpool.MustNewZero()
	values := make([]int32, 2*size+3)
	for i := range values {
		values[i] = int32(i % (size / 3))
	}
	b := batch.NewWithSize(1)
	b.Vecs[0] = testutil.MakeInt32Vector(values, nil, mp)
	b.SetRowCount(len(values))
	defer b.Clean(mp)
	ctr := container{leftBat: b}
	for i := range values {
		if ctr.duplicateProbeRow(1, i) != (i >= size/3) {
			t.Fatalf("wrong duplicate decision at row %d", i)
		}
	}

	// Reuse the input storage. An earlier row must retain its old value.
	b.Vecs[0].Free(mp)
	b.Vecs[0] = testutil.MakeInt32Vector([]int32{-1, 0, -1}, nil, mp)
	b.SetRowCount(3)
	require.False(t, ctr.duplicateProbeRow(1, 0))
	require.True(t, ctr.duplicateProbeRow(1, 1))
	require.True(t, ctr.duplicateProbeRow(1, 2))
	ctr.probeRows.reset()
	require.False(t, ctr.duplicateProbeRow(1, 0))
}

func TestHashJoinDistinctProbeCollisions(t *testing.T) {
	index := distinctProbeRows{data: make([]byte, 256), width: 1}
	remember := func(hash uint64, value byte) bool {
		key := index.data[index.used : index.used+1]
		key[0] = value
		return index.remember(hash)
	}
	for i := range 200 {
		require.False(t, remember(0, byte(i)))
	}
	require.True(t, remember(0, 0))
	// Check a full index for hits before recycling it, then ensure a
	// newly inserted key survives the reset.
	index.reset()
	for i := range 255 {
		require.False(t, remember(uint64(i), byte(i)))
	}
	require.True(t, remember(254, 254))
	require.False(t, remember(255, 255))
	require.True(t, remember(255, 255))
	require.False(t, remember(0, 0))
}
