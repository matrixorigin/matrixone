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
	"context"
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestBuildColumnGatherMatchesScalar(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { require.Zero(t, mp.CurrNB()) })
	typ := types.T_int64.ToType()
	batches := make([]*batch.Batch, 3)
	t.Cleanup(func() {
		for _, b := range batches {
			if b != nil {
				b.Clean(mp)
			}
		}
	})
	for i, count := range []int{270, 30, 40} {
		b := batch.NewWithSize(1)
		batches[i] = b
		if i == 2 {
			var err error
			b.Vecs[0], err = vector.NewConstFixed(typ, int64(42), count, mp)
			require.NoError(t, err)
			b.Vecs[0].GetGrouping().Add(1, 7)
		} else {
			b.Vecs[0] = vector.NewVec(typ)
			for row := range count {
				require.NoError(t, vector.AppendFixed(b.Vecs[0], int64(1000*i+row), i == 1 && row%9 == 0, mp))
			}
		}
		b.SetRowCount(count)
	}
	jm := message.NewJoinMap(message.GroupSels{}, nil, nil, nil, batches, mp)
	jm.SetBatchRowEnds([]int64{270, 300, 340})
	ctr := container{mp: jm, rightBats: batches}
	var sels []int32
	for i := int32(0); i < 340; i++ {
		sels = append(sels, i)
	}
	// Switch back and forth between batches after a run longer than the gather
	// buffer; the result must follow selections, not batch order.
	for i := int32(0); i < 40; i++ {
		sels = append(sels, i, 300+i, 270+i%30)
	}
	want, got := vector.NewVec(typ), vector.NewVec(typ)
	t.Cleanup(func() { want.Free(mp); got.Free(mp) })
	require.NoError(t, want.PreExtend(len(sels), mp))
	require.NoError(t, got.PreExtend(len(sels), mp))
	for _, sel := range sels {
		batchIndex, row := ctr.locateBuildRow(int64(sel))
		require.NoError(t, want.UnionOne(batches[batchIndex].Vecs[0], row, mp))
	}
	require.NoError(t, ctr.appendBuildColumn(got, 0, sels, mp))
	require.Equal(t, want.Length(), got.Length())
	for row := range sels {
		require.Equal(t, want.IsNull(uint64(row)), got.IsNull(uint64(row)))
		require.Equal(t, want.GetGrouping().Contains(uint64(row)), got.GetGrouping().Contains(uint64(row)))
		if !want.IsNull(uint64(row)) {
			require.Equal(t, vector.GetFixedAtNoTypeCheck[int64](want, row), vector.GetFixedAtNoTypeCheck[int64](got, row))
		}
	}

	// The bounded selection scratch must be reused: a heap allocation per
	// match group would overwhelm the copying savings at high fanout.
	fast := vector.NewVec(typ)
	t.Cleanup(func() { fast.Free(mp) })
	require.NoError(t, fast.PreExtend(128, mp))
	require.NoError(t, ctr.appendBuildColumn(fast, 0, sels[:128], mp))
	allocs := testing.AllocsPerRun(100, func() {
		fast.SetLength(0)
		if err := ctr.appendBuildColumn(fast, 0, sels[:128], mp); err != nil {
			panic(err)
		}
	})
	require.Zero(t, allocs)
}

// Run the real build/probe pipeline through multiple output batches, including
// an import-memory budget that cuts a duplicate match group across calls.
func TestBuildColumnGatherProbeBudgetAndReset(t *testing.T) {
	for _, tc := range []struct{ controlled, cancel, spill bool }{
		{false, false, false}, {true, false, false}, {true, true, false}, {false, false, true}, {true, false, true},
	} {
		t.Run(fmt.Sprintf("controlled=%t/cancel=%t/spill=%t", tc.controlled, tc.cancel, tc.spill), func(t *testing.T) {
			proc := testutil.NewProcessWithMPool(t, "", mpool.MustNewZero())
			proc.SetMessageBoard(message.NewMessageBoard())
			if tc.controlled {
				proc.Base.ImportMemory = &process.ImportMemory{UnitBytes: 160}
			}
			typ := types.T_int64.ToType()
			key := newExpr(0, typ)
			join := &HashJoin{
				JoinType: plan.Node_INNER, NumCPU: 1, IsMerger: true, JoinMapTag: 94264,
				LeftTypes: []types.Type{typ}, RightTypes: []types.Type{typ, typ},
				ResultCols: []colexec.ResultPos{{Rel: 1, Pos: 1}}, EqConds: [][]*plan.Expr{{key}, {key}},
			}
			build := &hashbuild.HashBuild{
				NeedHashMap: true, NeedBatches: true, NeedAllocateSels: true,
				Conditions: join.EqConds[1], JoinMapTag: join.JoinMapTag, JoinMapRefCnt: 1,
			}
			if tc.spill {
				// HashBuild spills only shuffle joins. Force the initial spill,
				// then let the duplicate-key bucket rebuild without re-spilling.
				proc.Base.Lim.Size, proc.Base.Lim.SpillSize = 8<<20, 64<<20
				join.IsShuffle, build.IsShuffle = true, true
				build.SpillThreshold, join.SpillThreshold = 2, 1<<30
				build.RuntimeFilterSpec = &plan.RuntimeFilterSpec{Tag: join.JoinMapTag + 1000}
			}
			account := installTestAllocation(t, join, build)
			left, right := batch.NewWithSize(1), batch.NewWithSize(2)
			resetChildrenWithBatch(join, left)
			resetHashBuildChildrenWithBatch(build, right)
			reset := false
			t.Cleanup(func() {
				if !reset {
					join.Reset(proc, true, context.Canceled)
				}
				build.Reset(proc, false, nil)
				join.Free(proc, false, nil)
				build.Free(proc, false, nil)
				join.GetChildren(0).Free(proc, false, nil)
				build.GetChildren(0).Free(proc, false, nil)
				if tc.spill {
					budget, err := proc.GetHashBuildBudget()
					if err != nil {
						t.Error(err)
					} else if budget.Used() != 0 || budget.SpillDiskUsed() != 0 || budget.SpillFDUsed() != 0 {
						t.Errorf("spill retained memory=%d disk=%d fds=%d", budget.Used(), budget.SpillDiskUsed(), budget.SpillFDUsed())
					}
				}
				proc.Free()
				require.Zero(t, account.Snapshot().Used)
				require.Zero(t, proc.Mp().CurrNB())
			})
			left.Vecs[0], right.Vecs[0], right.Vecs[1] = vector.NewVec(typ), vector.NewVec(typ), vector.NewVec(typ)
			for range 100 {
				require.NoError(t, vector.AppendFixed(left.Vecs[0], int64(7), false, proc.Mp()))
			}
			for i := range 96 {
				require.NoError(t, vector.AppendFixed(right.Vecs[0], int64(7), false, proc.Mp()))
				require.NoError(t, vector.AppendFixed(right.Vecs[1], int64(i), false, proc.Mp()))
			}
			left.SetRowCount(100)
			right.SetRowCount(96)
			require.NoError(t, join.Prepare(proc))
			require.NoError(t, build.Prepare(proc))
			_, err := build.Call(proc)
			require.NoError(t, err)
			counts := make([]int, 96)
			gatherUsed, spillUsed := false, false
			stopped := false
			for calls := 0; calls < 20000; calls++ {
				out, err := join.Call(proc)
				require.NoError(t, err)
				spillUsed = spillUsed || join.ctr.spillEngine != nil
				if out.Batch == nil {
					stopped = true
					break
				}
				if out.Batch.IsEmpty() {
					continue
				}
				if tc.controlled {
					require.LessOrEqual(t, out.Batch.RowCount(), 20)
				}
				gatherUsed = gatherUsed || len(join.ctr.gatherRows) != 0
				if tc.cancel && gatherUsed {
					require.NotEmpty(t, join.ctr.sels, "cancel during a partially emitted match group")
					ctx, cancel := context.WithCancel(proc.Ctx)
					proc.Ctx = ctx
					cancel()
					join.Reset(proc, true, ctx.Err())
					reset = true
					require.Nil(t, join.ctr.gatherRows)
					require.Nil(t, join.ctr.sels)
					return
				}
				for _, value := range vector.MustFixedColNoTypeCheck[int64](out.Batch.Vecs[0]) {
					require.GreaterOrEqual(t, value, int64(0))
					require.Less(t, value, int64(len(counts)))
					counts[value]++
				}
			}
			require.True(t, stopped)
			require.True(t, gatherUsed, "test must exercise the gather path")
			if tc.spill {
				require.True(t, spillUsed, "test must exercise the spill path")
			}
			for _, count := range counts {
				require.Equal(t, 100, count)
			}
			join.Reset(proc, false, nil)
			reset = true
			require.Nil(t, join.ctr.gatherRows)
		})
	}
}

func TestBuildColumnGatherDoesNotAdmitUnselectedNulls(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { require.Zero(t, mp.CurrNB()) })
	typ := types.T_int64.ToType()
	src := batch.NewWithSize(1)
	t.Cleanup(func() { src.Clean(mp) })
	src.Vecs[0] = vector.NewVec(typ)
	for row := range 9 {
		require.NoError(t, vector.AppendFixed(src.Vecs[0], int64(row), row == 8, mp))
	}
	src.SetRowCount(9)
	jm := message.NewJoinMap(message.GroupSels{}, nil, nil, nil, []*batch.Batch{src}, mp)
	jm.SetBatchRowEnds([]int64{9})
	ctr := container{mp: jm, rightBats: []*batch.Batch{src}}
	sels := []int32{0, 1, 2, 3, 4, 5, 6, 7}

	makeDst := func() (*vector.Vector, *mpool.AllocationAccount) {
		registry, err := mpool.NewAllocationAccountRegistry(1, 8)
		require.NoError(t, err)
		account, err := registry.Open(64)
		require.NoError(t, err)
		selection, err := vector.NewAllocationAccountSelection(account, 1, 1, 2, 3, 4)
		require.NoError(t, err)
		dst, err := vector.NewOffHeapVecWithTypeAndAllocation(typ, selection)
		require.NoError(t, err)
		t.Cleanup(func() { dst.Free(mp); require.Zero(t, account.Snapshot().Used) })
		require.NoError(t, dst.PreExtend(len(sels), mp))
		return dst, account
	}
	direct, _ := makeDst()
	// UnionInt32 considers all source NULLs when reserving its bitmap, even
	// though this selection contains none; the scalar path needs no bitmap.
	require.ErrorIs(t, direct.UnionInt32(src.Vecs[0], sels, mp), mpool.ErrAllocationAccountCapacity)
	got, account := makeDst()
	require.NoError(t, ctr.appendBuildColumn(got, 0, sels, mp))
	require.Equal(t, uint64(64), account.Snapshot().Used)
	require.Equal(t, []int64{0, 1, 2, 3, 4, 5, 6, 7}, vector.MustFixedColNoTypeCheck[int64](got))
}
