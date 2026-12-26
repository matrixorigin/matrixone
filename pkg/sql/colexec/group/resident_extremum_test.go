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

package group

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashjoin"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/stretchr/testify/require"
)

type rejectExtremumUnit struct {
	aggexec.GroupAggFuncExec
	rejected bool
}

func (a *rejectExtremumUnit) PreflightBatchFill(offset int, ids []uint64, args []*vector.Vector) error {
	if offset == hashmap.UnitLimit && !a.rejected {
		a.rejected = true
		return mpool.ErrAllocationAccountCapacity
	}
	return a.GroupAggFuncExec.PreflightBatchFill(offset, ids, args)
}

func TestResidentExtremumJoin(t *testing.T) {
	t.Run("final", func(t *testing.T) { testResidentExtremumJoin(t, true, 0, false) })
	t.Run("partial", func(t *testing.T) { testResidentExtremumJoin(t, false, 0, false) })
	t.Run("flush after third group", func(t *testing.T) { testResidentExtremumJoin(t, false, 3, false) })
	t.Run("capacity retry", func(t *testing.T) { testResidentExtremumJoin(t, true, 0, true) })
}

func testResidentExtremumJoin(t *testing.T, final bool, spillMem int64, retry bool) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	proc.SetMessageBoard(message.NewMessageBoard())
	key := colExpr(0, types.T_int32)
	key.Typ.NotNullable = true
	measure := colExpr(1, types.T_int32)
	g := newGroupOp(proc, []*plan.Expr{key}, []aggexec.AggFuncExecExpression{
		aggexec.MakeAggFunctionExpression(aggexec.AggIdOfMin, false, []*plan.Expr{measure}, nil),
	})
	g.NeedEval = final
	g.SpillMem = spillMem
	alloc := installGroupTestAllocation(t, g, proc, 64<<20)
	build := &hashbuild.HashBuild{NeedHashMap: true, Conditions: []*plan.Expr{key}, NeedBatches: true, HashOnPK: true, JoinMapTag: 1, JoinMapRefCnt: 1}
	typ := types.T_int32.ToType()
	j := &hashjoin.HashJoin{
		JoinType: plan.Node_RIGHT, IsRightJoin: true, HashOnPK: true, EqConds: [][]*plan.Expr{{key}, {key}},
		LeftTypes: []types.Type{typ, typ}, RightTypes: []types.Type{typ},
		ResultCols: []colexec.ResultPos{{Rel: 1, Pos: 0}, {Rel: 0, Pos: 1}}, JoinMapTag: 1, NumCPU: 1, IsMerger: true,
	}
	t.Cleanup(func() {
		g.Free(proc, false, nil)
		j.Reset(proc, false, nil)
		build.Reset(proc, false, nil)
		j.Free(proc, false, nil)
		build.Free(proc, false, nil)
		colexec.FreeMockChildren(j)
		colexec.FreeMockChildren(build)
		finalizeGroupTestAllocation(t, g, alloc)
	})
	require.NoError(t, build.SetAllocationAccount(alloc.account))
	require.NoError(t, j.SetAllocationAccount(alloc.account))
	input := func(keys, vals []int32) *batch.Batch {
		b := batch.NewWithSize(1)
		b.Vecs[0] = testutil.MakeInt32Vector(keys, nil, proc.Mp())
		if vals != nil {
			b.Vecs = append(b.Vecs, testutil.MakeInt32Vector(vals, nil, proc.Mp()))
		}
		b.SetRowCount(len(keys))
		return b
	}
	build.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{input([]int32{0, 1, 2, 3, 5, 6}, nil)}))
	// Seed key 1, mix in a miss, then introduce key 2 after a committed
	// prefix. Key 3 is null-extended only at finalization.
	keys, vals := make([]int32, hashmap.UnitLimit+1), make([]int32, hashmap.UnitLimit+1)
	for i := range keys {
		keys[i], vals[i] = 1, 50
	}
	keys[0], vals[0] = 4, -10
	vals[1] = 2
	keys[hashmap.UnitLimit], vals[hashmap.UnitLimit] = 2, 7
	// A NULL encoded as zero must never update the real group for 0.
	tail := input([]int32{1, 2, 0, 0}, []int32{3, 4, -99, 5})
	tail.Vecs[0].GetNulls().Add(2)
	// A whole batch of previously unseen keys matches. The next one
	// misses on its last run and must use ordinary outer-join semantics.
	runs := make([]int32, 2*hashmap.UnitLimit)
	payload := make([]int32, len(runs))
	for i := range runs {
		runs[i], payload[i] = 5, int32(len(runs)-i)
	}
	all := input(runs, payload)
	for i := range runs {
		runs[i] = 6
	}
	runs[len(runs)-1] = 4
	some := input(runs, payload)
	j.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{
		input([]int32{0, 1}, []int32{10, 9}), input(keys, vals), tail, all, some,
	}))
	g.AppendChild(j)
	require.NoError(t, j.Prepare(proc))
	require.NoError(t, build.Prepare(proc))
	require.NoError(t, g.Prepare(proc))
	var rejection *rejectExtremumUnit
	if retry {
		rejection = &rejectExtremumUnit{GroupAggFuncExec: g.ctr.aggList[0]}
		g.ctr.aggList[0] = rejection
	}
	if !final {
		// Reproduce the state between EXECUTEs, before the new first batch.
		h, err := hashmap.NewIntHashMap(false, proc.Mp())
		require.NoError(t, err)
		g.ctr.hr.Hash, g.ctr.hr.TxnItr = h, h.NewTransactionalIterator()
		g.ctr.hr.Free0()
		require.NotNil(t, g.ctr.hr.TxnItr)
	}
	_, err := vm.Exec(build, proc)
	require.NoError(t, err)
	var root vm.Operator = g
	if !final {
		merge := newMergeGroupOf(g, g.Aggs)
		merge.AppendChild(g)
		t.Cleanup(func() { merge.Free(proc, false, nil) })
		require.NoError(t, merge.Prepare(proc))
		root = merge
	}
	got := map[int32]int32{}
	count := 0
	for {
		r, err := vm.Exec(root, proc)
		require.NoError(t, err)
		if r.Batch == nil {
			break
		}
		if r.Batch.IsEmpty() {
			continue
		}
		count += r.Batch.RowCount()
		for i, k := range vector.MustFixedColWithTypeCheck[int32](r.Batch.Vecs[0]) {
			require.Equal(t, k == 3, r.Batch.Vecs[1].IsNull(uint64(i)))
			if k != 3 {
				got[k] = vector.GetFixedAtNoTypeCheck[int32](r.Batch.Vecs[1], i)
			}
		}
	}
	require.Equal(t, 6, count)
	require.Equal(t, map[int32]int32{0: 5, 1: 2, 2: 4, 5: 1, 6: 2}, got)
	// The first long input, both repeated-key batches and their late
	// misses must all flow through the same admission logic.
	expected := hashmap.UnitLimit + 2*len(runs) - 1
	if retry {
		require.True(t, rejection.rejected)
		require.Positive(t, g.OpAnalyzer.GetOpStats().ExtraStats["GroupSpillRecords"])
		// The rest of the current input is verified after spill. Further
		// batches now use the regular join while spill buckets exist.
		expected = hashmap.UnitLimit
	}
	require.EqualValues(t, expected, g.OpAnalyzer.GetOpStats().ExtraStats["GroupMatchedExtremumRows"])
	require.EqualValues(t, 2+hashmap.UnitLimit+3+2*len(runs)-1+1, g.OpAnalyzer.GetOpStats().InputRows)
	require.Equal(t, j.OpAnalyzer.GetOpStats().OutputRows, g.OpAnalyzer.GetOpStats().InputRows)
}
