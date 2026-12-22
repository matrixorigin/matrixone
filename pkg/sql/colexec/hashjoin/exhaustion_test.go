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
	"errors"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type hashJoinCountingIterator struct {
	hashmap.Iterator
	finds int
}

func (itr *hashJoinCountingIterator) Find(start, count int, vecs []*vector.Vector) ([]uint64, []int64, error) {
	itr.finds++
	return itr.Iterator.Find(start, count, vecs)
}

type hashJoinScriptChild struct {
	*colexec.MockOperator
	calls   int
	failAt  int
	yieldAt int
	yielded bool
	err     error
}

func (child *hashJoinScriptChild) Call(proc *process.Process) (vm.CallResult, error) {
	child.calls++
	if child.failAt == child.calls {
		return vm.CancelResult, child.err
	}
	if child.yieldAt == child.calls && !child.yielded {
		child.yielded = true
		return vm.CallResult{Status: vm.ExecYield}, nil
	}
	return child.MockOperator.Call(proc)
}

func newHashJoinScriptChild(batches []*batch.Batch) *hashJoinScriptChild {
	return &hashJoinScriptChild{MockOperator: colexec.NewMockOperator().WithBatchs(batches)}
}

func newRightSemiResidual(tb testing.TB, tc joinTestCase) *plan.Expr {
	tb.Helper()
	typ := tc.arg.LeftTypes[0]
	fn, err := function.GetFunctionByName(tc.proc.Ctx, "<=", []types.Type{typ, typ})
	require.NoError(tb, err)
	left := newExpr(0, typ)
	right := newExpr(0, typ)
	right.GetCol().RelPos = 1
	return &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_bool)},
		Expr: &plan.Expr_F{F: &plan.Function{
			Args: []*plan.Expr{left, right},
			Func: &plan.ObjectRef{Obj: fn.GetEncodedOverloadID(), ObjName: "<="},
		}},
	}
}

func prepareRightExistentialExhaustion(
	tb testing.TB,
	tc joinTestCase,
	joinType plan.Node_JoinType,
	build *batch.Batch,
	probe *hashJoinScriptChild,
	residual bool,
) *hashJoinCountingIterator {
	tb.Helper()
	tc.arg.JoinType = joinType
	tc.arg.IsRightJoin = true
	tc.arg.ResultCols = []colexec.ResultPos{colexec.NewResultPos(1, 0)}
	if residual {
		tc.arg.NonEqCond = newRightSemiResidual(tb, tc)
	} else {
		tc.arg.NonEqCond = nil
	}
	tc.arg.AppendChild(probe)
	resetHashBuildChildrenWithBatch(tc.barg, build)
	require.NoError(tb, tc.arg.Prepare(tc.proc))
	require.NoError(tb, tc.barg.Prepare(tc.proc))
	result, err := vm.Exec(tc.barg, tc.proc)
	require.NoError(tb, err)
	require.Nil(tb, result.Batch)
	require.NoError(tb, tc.arg.build(tc.arg.OpAnalyzer, tc.proc))
	if tc.arg.ctr.mp == nil {
		tc.arg.ctr.state = End
		return nil
	}
	tc.arg.ctr.state = Probe
	itr := &hashJoinCountingIterator{Iterator: tc.arg.ctr.mp.NewIterator()}
	tc.arg.ctr.itr = itr
	return itr
}

func freeRightExistentialExhaustion(tc joinTestCase) {
	tc.arg.Free(tc.proc, true, nil)
	for _, child := range tc.arg.Children {
		child.Free(tc.proc, true, nil)
	}
	tc.arg.Children = nil
	tc.barg.Free(tc.proc, true, nil)
	freeTestChildren(tc.barg)
	tc.cancel()
	tc.proc.Free()
}

func closeRightExistentialExhaustion(tb testing.TB, tc joinTestCase) {
	tb.Helper()
	freeRightExistentialExhaustion(tc)
	require.Zero(tb, tc.proc.Mp().CurrNB())
}

func collectRightExistentialExhaustion(tc joinTestCase) ([]int32, []vm.ExecStatus, error) {
	var values []int32
	var statuses []vm.ExecStatus
	for {
		result, err := vm.Exec(tc.arg, tc.proc)
		if err != nil {
			return values, statuses, err
		}
		statuses = append(statuses, result.Status)
		if result.Batch != nil && result.Batch.RowCount() > 0 {
			values = append(values, vector.MustFixedColNoTypeCheck[int32](result.Batch.Vecs[0])[:result.Batch.RowCount()]...)
		}
		if result.Status == vm.ExecStop {
			return values, statuses, nil
		}
	}
}

func newRightExistentialCase(t testing.TB) joinTestCase {
	typ := types.T_int32.ToType()
	return newTestCase(t, []types.Type{typ}, nil, [][]*plan.Expr{{newExpr(0, typ)}, {newExpr(0, typ)}})
}

func rightSemiMultiChunkProbe() []int32 {
	values := make([]int32, 2*hashmap.UnitLimit+7)
	for i := range values {
		values[i] = -1
	}
	values[0], values[1] = 0, 1
	return values
}

func TestRightSemiStopsAfterEveryBuildRowMatches(t *testing.T) {
	tests := []struct {
		name       string
		build      []int32
		buildNulls []uint64
		probe      [][]int32
		probeNulls []uint64
		want       []int32
		wantCalls  int
		wantFinds  int
	}{
		{name: "first batch", build: []int32{0, 1}, probe: [][]int32{{0, 1, 0}, {1}}, want: []int32{0, 1}, wantCalls: 1, wantFinds: 1},
		{name: "multi chunk input", build: []int32{0, 1}, probe: [][]int32{rightSemiMultiChunkProbe(), {1}}, want: []int32{0, 1}, wantCalls: 1, wantFinds: 1},
		{name: "duplicate build and null probe", build: []int32{0, 0, 1}, probe: [][]int32{{9, 0, 1}, {0}}, probeNulls: []uint64{0}, want: []int32{0, 0, 1}, wantCalls: 1, wantFinds: 1},
		{name: "late exhaustion", build: []int32{0, 1}, probe: [][]int32{{9}, {0}, {1}}, want: []int32{0, 1}, wantCalls: 3, wantFinds: 3},
		{name: "null build row prevents exhaustion", build: []int32{0, 1, 7}, buildNulls: []uint64{2}, probe: [][]int32{{0, 1}, {9}}, want: []int32{0, 1}, wantCalls: 3, wantFinds: 2},
		{name: "empty build", probe: [][]int32{{0}}, wantCalls: 0, wantFinds: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tc := newRightExistentialCase(t)
			build := makeInt32Batch(tc.proc, tt.build)
			if len(tt.buildNulls) > 0 {
				build.Vecs[0].Free(tc.proc.Mp())
				build.Vecs[0] = testutil.MakeInt32Vector(tt.build, tt.buildNulls, tc.proc.Mp())
			}
			probeBatches := make([]*batch.Batch, len(tt.probe))
			for i, values := range tt.probe {
				probeBatches[i] = makeInt32Batch(tc.proc, values)
				if i == 0 && len(tt.probeNulls) > 0 {
					probeBatches[i].Vecs[0].Free(tc.proc.Mp())
					probeBatches[i].Vecs[0] = testutil.MakeInt32Vector(values, tt.probeNulls, tc.proc.Mp())
				}
			}
			probe := newHashJoinScriptChild(probeBatches)
			itr := prepareRightExistentialExhaustion(t, tc, plan.Node_SEMI, build, probe, false)
			defer closeRightExistentialExhaustion(t, tc)
			got, _, err := collectRightExistentialExhaustion(tc)
			require.NoError(t, err)
			require.Equal(t, tt.want, got)
			require.Equal(t, tt.wantCalls, probe.calls)
			if itr == nil {
				require.Zero(t, tt.wantFinds)
			} else {
				require.Equal(t, tt.wantFinds, itr.finds)
			}
			tc.arg.Reset(tc.proc, false, nil)
		})
	}
}

func TestRightSemiExhaustionDoesNotChangeAntiOrResidualControls(t *testing.T) {
	for _, tt := range []struct {
		name     string
		joinType plan.Node_JoinType
		residual bool
		want     []int32
	}{
		{name: "right anti", joinType: plan.Node_ANTI},
		{name: "right semi residual", joinType: plan.Node_SEMI, residual: true, want: []int32{0, 1}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			tc := newRightExistentialCase(t)
			probeRows := [][]int32{{0, 1}, {9}}
			probeBatches := make([]*batch.Batch, len(probeRows))
			for i, values := range probeRows {
				probeBatches[i] = makeInt32Batch(tc.proc, values)
			}
			probe := newHashJoinScriptChild(probeBatches)
			itr := prepareRightExistentialExhaustion(t, tc, tt.joinType, makeInt32Batch(tc.proc, []int32{0, 1}), probe, tt.residual)
			defer closeRightExistentialExhaustion(t, tc)
			got, _, err := collectRightExistentialExhaustion(tc)
			require.NoError(t, err)
			require.Equal(t, tt.want, got)
			require.Equal(t, 3, probe.calls)
			require.Equal(t, 2, itr.finds)
			if tt.residual {
				require.True(t, tc.arg.ctr.probeResidualMarks)
			}
		})
	}
}

func TestRightSemiExhaustionPreservesYieldErrorsAndCancellation(t *testing.T) {
	t.Run("yield before match", func(t *testing.T) {
		tc := newRightExistentialCase(t)
		probe := newHashJoinScriptChild([]*batch.Batch{makeInt32Batch(tc.proc, []int32{0, 1})})
		probe.yieldAt = 1
		itr := prepareRightExistentialExhaustion(t, tc, plan.Node_SEMI, makeInt32Batch(tc.proc, []int32{0, 1}), probe, false)
		defer closeRightExistentialExhaustion(t, tc)
		got, statuses, err := collectRightExistentialExhaustion(tc)
		require.NoError(t, err)
		require.Equal(t, []int32{0, 1}, got)
		require.Equal(t, []vm.ExecStatus{vm.ExecYield, vm.ExecNext, vm.ExecStop}, statuses)
		require.Equal(t, 2, probe.calls)
		require.Equal(t, 1, itr.finds)
	})

	t.Run("error before exhaustion", func(t *testing.T) {
		tc := newRightExistentialCase(t)
		injected := errors.New("probe failure")
		probe := newHashJoinScriptChild([]*batch.Batch{makeInt32Batch(tc.proc, []int32{9})})
		probe.failAt = 2
		probe.err = injected
		itr := prepareRightExistentialExhaustion(t, tc, plan.Node_SEMI, makeInt32Batch(tc.proc, []int32{0, 1}), probe, false)
		defer closeRightExistentialExhaustion(t, tc)
		_, _, err := collectRightExistentialExhaustion(tc)
		require.ErrorIs(t, err, injected)
		require.Equal(t, 2, probe.calls)
		require.Equal(t, 1, itr.finds)
	})

	t.Run("error after exhaustion is not pulled", func(t *testing.T) {
		tc := newRightExistentialCase(t)
		probe := newHashJoinScriptChild([]*batch.Batch{makeInt32Batch(tc.proc, []int32{0, 1})})
		probe.failAt = 2
		probe.err = errors.New("unreachable probe failure")
		itr := prepareRightExistentialExhaustion(t, tc, plan.Node_SEMI, makeInt32Batch(tc.proc, []int32{0, 1}), probe, false)
		defer closeRightExistentialExhaustion(t, tc)
		got, _, err := collectRightExistentialExhaustion(tc)
		require.NoError(t, err)
		require.Equal(t, []int32{0, 1}, got)
		require.Equal(t, 1, probe.calls)
		require.Equal(t, 1, itr.finds)
	})

	t.Run("cancellation after yield", func(t *testing.T) {
		tc := newRightExistentialCase(t)
		ctx, cancel := context.WithCancel(tc.proc.Ctx)
		tc.proc.Ctx = ctx
		probe := newHashJoinScriptChild([]*batch.Batch{makeInt32Batch(tc.proc, []int32{0, 1})})
		probe.yieldAt = 1
		prepareRightExistentialExhaustion(t, tc, plan.Node_SEMI, makeInt32Batch(tc.proc, []int32{0, 1}), probe, false)
		defer closeRightExistentialExhaustion(t, tc)
		result, err := vm.Exec(tc.arg, tc.proc)
		require.NoError(t, err)
		require.Equal(t, vm.ExecYield, result.Status)
		cancel()
		_, err = vm.Exec(tc.arg, tc.proc)
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, 1, probe.calls)
	})
}

func BenchmarkRightSemiProbeExhaustion(b *testing.B) {
	const batchCount = 64
	const rowsPerBatch = 128
	for _, early := range []bool{true, false} {
		name := "late"
		if early {
			name = "early"
		}
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			var pulls, finds int
			for iteration := 0; iteration < b.N; iteration++ {
				func() {
					b.StopTimer()
					tc := newRightExistentialCase(b)
					defer closeRightExistentialExhaustion(b, tc)
					probeBatches := make([]*batch.Batch, batchCount)
					for i := range probeBatches {
						values := make([]int32, rowsPerBatch)
						for j := range values {
							values[j] = -1
						}
						if early && i == 0 {
							copy(values, []int32{0, 1, 2, 3, 4, 5, 6, 7})
						}
						if !early && i == batchCount-1 {
							copy(values, []int32{0, 1, 2, 3, 4, 5, 6, 7})
						}
						probeBatches[i] = makeInt32Batch(tc.proc, values)
					}
					probe := newHashJoinScriptChild(probeBatches)
					itr := prepareRightExistentialExhaustion(b, tc, plan.Node_SEMI, makeInt32Batch(tc.proc, []int32{0, 1, 2, 3, 4, 5, 6, 7}), probe, false)
					b.StartTimer()
					got, _, err := collectRightExistentialExhaustion(tc)
					b.StopTimer()
					require.NoError(b, err)
					require.Equal(b, []int32{0, 1, 2, 3, 4, 5, 6, 7}, got)
					pulls += probe.calls
					finds += itr.finds
				}()
			}
			b.ReportMetric(float64(pulls)/float64(b.N), "pulls/op")
			b.ReportMetric(float64(finds)/float64(b.N), "finds/op")
		})
	}
}

// The bitmap of matched build rows counts against the statement's memory: each
// probe worker has one, as large as the build.
func TestRightJoinMatchedRowsUseAllocationAccount(t *testing.T) {
	build := make([]int32, 3*colexec.DefaultBatchSize)
	for i := range build {
		build[i] = int32(i)
	}
	newCase := func(t *testing.T) joinTestCase {
		mp := mpool.MustNewZero()
		t.Cleanup(func() { mpool.DeleteMPool(mp) })
		typ := types.T_int32.ToType()
		tc := newTestCaseWithMPool(t, mp, []types.Type{typ}, nil, [][]*plan.Expr{{newExpr(0, typ)}, {newExpr(0, typ)}})
		t.Cleanup(func() { freeRightExistentialExhaustion(tc) })
		return tc
	}
	t.Run("charged", func(t *testing.T) {
		tc := newCase(t)
		account := tc.arg.allocationAccount
		require.NotNil(t, account)
		probe := newHashJoinScriptChild([]*batch.Batch{makeInt32Batch(tc.proc, []int32{0})})
		prepareRightExistentialExhaustion(t, tc, plan.Node_SEMI, makeInt32Batch(tc.proc, build), probe, false)
		require.NotNil(t, tc.arg.ctr.rightRowsMatched)
		require.Same(t, account, tc.arg.ctr.rightRowsMatched.MPool().ViewAccount())
		withBitmap := account.Snapshot().Used
		// The join frees the bitmap when it stops, not only at Reset.
		got, _, err := collectRightExistentialExhaustion(tc)
		require.NoError(t, err)
		require.Equal(t, []int32{0}, got)
		require.Nil(t, tc.arg.ctr.rightRowsMatched)
		// The result batch takes a few bytes; the bitmap had one bit per row.
		after := account.Snapshot().Used
		require.Less(t, after, withBitmap)
		require.Greater(t, withBitmap-after, uint64(len(build)/16))
	})
	t.Run("over the limit", func(t *testing.T) {
		tc := newCase(t)
		registry, err := mpool.NewAllocationAccountRegistry(1, 16)
		require.NoError(t, err)
		account, err := registry.Open(64) // less than the bitmap
		require.NoError(t, err)
		require.NoError(t, tc.arg.ClearAllocationAccount(tc.arg.allocationAccount))
		require.NoError(t, tc.arg.SetAllocationAccount(account))
		tc.arg.JoinType = plan.Node_SEMI
		tc.arg.IsRightJoin = true
		tc.arg.ResultCols = []colexec.ResultPos{colexec.NewResultPos(1, 0)}
		tc.arg.AppendChild(newHashJoinScriptChild(nil))
		resetHashBuildChildrenWithBatch(tc.barg, makeInt32Batch(tc.proc, build))
		require.NoError(t, tc.arg.Prepare(tc.proc))
		require.NoError(t, tc.barg.Prepare(tc.proc))
		_, err = vm.Exec(tc.barg, tc.proc)
		require.NoError(t, err)
		err = tc.arg.build(tc.arg.OpAnalyzer, tc.proc)
		require.ErrorIs(t, err, mpool.ErrAllocationAccountCapacity)
		require.Nil(t, tc.arg.ctr.rightRowsMatched)
		require.Zero(t, account.Snapshot().Used)
	})
}
