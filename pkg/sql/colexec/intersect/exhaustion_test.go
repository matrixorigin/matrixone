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

package intersect

import (
	"context"
	"errors"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type intersectCountingIterator struct {
	hashmap.Iterator
	finds int
}

func (itr *intersectCountingIterator) Find(start, count int, vecs []*vector.Vector) ([]uint64, []int64, error) {
	itr.finds++
	return itr.Iterator.Find(start, count, vecs)
}

type intersectScriptChild struct {
	*colexec.MockOperator
	calls   int
	failAt  int
	yieldAt int
	yielded bool
	err     error
}

func (child *intersectScriptChild) Call(proc *process.Process) (vm.CallResult, error) {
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

func intersectExhaustionBatch(proc *process.Process, values []int64, nulls []uint64) *batch.Batch {
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = testutil.MakeInt64Vector(values, nulls, proc.Mp())
	bat.SetRowCount(len(values))
	return bat
}

func newIntersectScriptChild(batches []*batch.Batch) *intersectScriptChild {
	return &intersectScriptChild{MockOperator: colexec.NewMockOperator().WithBatchs(batches)}
}

func prepareIntersectExhaustion(
	tb testing.TB,
	proc *process.Process,
	build []*batch.Batch,
	probeChild *intersectScriptChild,
) (*Intersect, *intersectCountingIterator) {
	tb.Helper()
	arg := newIntersectTestCase(proc).arg
	arg.AppendChild(probeChild)
	arg.AppendChild(colexec.NewMockOperator().WithBatchs(build))
	require.NoError(tb, arg.Prepare(proc))
	done, err := arg.buildHashTable(proc, arg.OpAnalyzer, 1)
	require.NoError(tb, err)
	require.True(tb, done)
	arg.ctr.state = probe
	itr := &intersectCountingIterator{Iterator: arg.ctr.iterator}
	arg.ctr.iterator = itr
	return arg, itr
}

func freeIntersectExhaustion(arg *Intersect, proc *process.Process) {
	for _, child := range arg.Children {
		child.Free(proc, true, nil)
	}
	arg.Children = nil
	arg.Free(proc, true, nil)
}

func closeIntersectExhaustion(tb testing.TB, arg *Intersect, proc *process.Process) {
	tb.Helper()
	freeIntersectExhaustion(arg, proc)
	proc.Free()
	require.Zero(tb, proc.Mp().CurrNB())
}

func collectIntersectExhaustion(proc *process.Process, arg *Intersect) ([]int64, []uint64, []vm.ExecStatus, error) {
	var values []int64
	var nulls []uint64
	var statuses []vm.ExecStatus
	for {
		result, err := vm.Exec(arg, proc)
		if err != nil {
			return values, nulls, statuses, err
		}
		statuses = append(statuses, result.Status)
		if result.Batch != nil && result.Batch.RowCount() > 0 {
			rowCount := result.Batch.RowCount()
			base := len(values)
			vec := result.Batch.Vecs[0]
			values = append(values, vector.MustFixedColNoTypeCheck[int64](vec)[:rowCount]...)
			for row := 0; row < rowCount; row++ {
				if vec.GetNulls().Contains(uint64(row)) {
					nulls = append(nulls, uint64(base+row))
				}
			}
		}
		if result.Status == vm.ExecStop {
			return values, nulls, statuses, nil
		}
	}
}

func TestIntersectStopsAfterAllBuildKeysMatch(t *testing.T) {
	tests := []struct {
		name      string
		build     [][]int64
		probe     [][]int64
		want      []int64
		wantNulls []uint64
		shared    bool
		wantCalls int
		wantFinds int
	}{
		{name: "first batch", build: [][]int64{{0}}, probe: [][]int64{{0, 9}, {8}}, want: []int64{0}, wantCalls: 1, wantFinds: 1},
		{name: "partially filled final batch", build: [][]int64{{0, 1}}, probe: [][]int64{{0, 9, 1, 8}, {0}}, want: []int64{0, 1}, wantCalls: 1, wantFinds: 1},
		{name: "late exhaustion", build: [][]int64{{0}}, probe: [][]int64{{9}, {8, 0}, {7}}, want: []int64{0}, wantCalls: 2, wantFinds: 2},
		{name: "never exhausted", build: [][]int64{{0, 1}}, probe: [][]int64{{0, 9}, {8}}, want: []int64{0}, wantCalls: 3, wantFinds: 2},
		{name: "shared last match", shared: true, build: [][]int64{{0}}, probe: [][]int64{{0}, {8}}, want: []int64{0}, wantCalls: 3, wantFinds: 1},
		{name: "shared empty build", shared: true, probe: [][]int64{{0}}, wantCalls: 2, wantFinds: 0},
		{name: "empty build", probe: [][]int64{{0}}, wantCalls: 0, wantFinds: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			build := make([]*batch.Batch, len(tt.build))
			for i, values := range tt.build {
				build[i] = intersectExhaustionBatch(proc, values, nil)
			}
			probeBatches := make([]*batch.Batch, len(tt.probe))
			for i, values := range tt.probe {
				probeBatches[i] = intersectExhaustionBatch(proc, values, nil)
			}
			probe := newIntersectScriptChild(probeBatches)
			arg, itr := prepareIntersectExhaustion(t, proc, build, probe)
			arg.SharedProbe = tt.shared
			defer closeIntersectExhaustion(t, arg, proc)
			got, gotNulls, _, err := collectIntersectExhaustion(proc, arg)
			require.NoError(t, err)
			require.Equal(t, tt.want, got)
			require.Equal(t, tt.wantNulls, gotNulls)
			require.Equal(t, tt.wantCalls, probe.calls)
			require.Equal(t, tt.wantFinds, itr.finds)
			arg.Reset(proc, false, nil)
			require.Nil(t, arg.ctr.iterator)
		})
	}
}

func TestIntersectStopsWithinBatchAfterAllBuildKeysMatch(t *testing.T) {
	tests := []struct {
		name      string
		build     []int64
		matchRows []int
		wantFinds int
	}{
		{name: "first chunk", build: []int64{0}, matchRows: []int{0}, wantFinds: 1},
		{name: "third chunk with earlier output", build: []int64{0, 1}, matchRows: []int{0, 2*hashmap.UnitLimit + 5}, wantFinds: 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			values := make([]int64, 4*hashmap.UnitLimit+7)
			for i := range values {
				values[i] = 9
			}
			for i, row := range tt.matchRows {
				values[row] = tt.build[i]
			}
			probe := newIntersectScriptChild([]*batch.Batch{
				intersectExhaustionBatch(proc, values, nil),
				intersectExhaustionBatch(proc, []int64{8}, nil),
			})
			build := []*batch.Batch{intersectExhaustionBatch(proc, tt.build, nil)}
			arg, itr := prepareIntersectExhaustion(t, proc, build, probe)
			defer closeIntersectExhaustion(t, arg, proc)
			got, gotNulls, _, err := collectIntersectExhaustion(proc, arg)
			require.NoError(t, err)
			require.Equal(t, tt.build, got)
			require.Empty(t, gotNulls)
			require.Equal(t, 1, probe.calls)
			require.Equal(t, tt.wantFinds, itr.finds)
		})
	}
}

func TestIntersectExhaustionPreservesDuplicatesAndNulls(t *testing.T) {
	proc := testutil.NewProcess(t)
	build := []*batch.Batch{intersectExhaustionBatch(proc, []int64{0, 0, 1, 1, 7}, []uint64{4})}
	probe := newIntersectScriptChild([]*batch.Batch{
		intersectExhaustionBatch(proc, []int64{9, 0, 0, 9, 1, 9}, []uint64{0, 3}),
		intersectExhaustionBatch(proc, []int64{8}, nil),
	})
	arg, itr := prepareIntersectExhaustion(t, proc, build, probe)
	defer closeIntersectExhaustion(t, arg, proc)
	got, gotNulls, _, err := collectIntersectExhaustion(proc, arg)
	require.NoError(t, err)
	require.Equal(t, []int64{0, 0, 1}, got)
	require.Equal(t, []uint64{0}, gotNulls)
	require.Equal(t, 1, probe.calls)
	require.Equal(t, 1, itr.finds)
}

func TestIntersectExhaustionPreservesYieldErrorsAndCancellation(t *testing.T) {
	t.Run("yield before match", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		probe := newIntersectScriptChild([]*batch.Batch{intersectExhaustionBatch(proc, []int64{0}, nil)})
		probe.yieldAt = 1
		arg, itr := prepareIntersectExhaustion(t, proc, []*batch.Batch{intersectExhaustionBatch(proc, []int64{0}, nil)}, probe)
		defer closeIntersectExhaustion(t, arg, proc)
		got, gotNulls, statuses, err := collectIntersectExhaustion(proc, arg)
		require.NoError(t, err)
		require.Equal(t, []int64{0}, got)
		require.Empty(t, gotNulls)
		require.Equal(t, []vm.ExecStatus{vm.ExecYield, vm.ExecNext, vm.ExecStop}, statuses)
		require.Equal(t, 2, probe.calls)
		require.Equal(t, 1, itr.finds)
	})

	t.Run("error before exhaustion", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		injected := errors.New("probe failure")
		probe := newIntersectScriptChild([]*batch.Batch{intersectExhaustionBatch(proc, []int64{9}, nil)})
		probe.failAt = 2
		probe.err = injected
		arg, itr := prepareIntersectExhaustion(t, proc, []*batch.Batch{intersectExhaustionBatch(proc, []int64{0}, nil)}, probe)
		defer closeIntersectExhaustion(t, arg, proc)
		_, _, _, err := collectIntersectExhaustion(proc, arg)
		require.ErrorIs(t, err, injected)
		require.Equal(t, 2, probe.calls)
		require.Equal(t, 1, itr.finds)
	})

	t.Run("shared probe yields then fails after last match", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		probe := newIntersectScriptChild([]*batch.Batch{intersectExhaustionBatch(proc, []int64{0}, nil)})
		probe.yieldAt, probe.failAt = 2, 3
		probe.err = errors.New("shared input failure")
		arg, itr := prepareIntersectExhaustion(t, proc, []*batch.Batch{intersectExhaustionBatch(proc, []int64{0}, nil)}, probe)
		arg.SharedProbe = true
		defer closeIntersectExhaustion(t, arg, proc)
		got, _, statuses, err := collectIntersectExhaustion(proc, arg)
		require.ErrorIs(t, err, probe.err)
		require.Equal(t, []int64{0}, got)
		require.Equal(t, []vm.ExecStatus{vm.ExecNext, vm.ExecYield}, statuses)
		require.Equal(t, 1, itr.finds)
	})

	t.Run("error after exhaustion is not pulled", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		probe := newIntersectScriptChild([]*batch.Batch{intersectExhaustionBatch(proc, []int64{0}, nil)})
		probe.failAt = 2
		probe.err = errors.New("unreachable probe failure")
		arg, itr := prepareIntersectExhaustion(t, proc, []*batch.Batch{intersectExhaustionBatch(proc, []int64{0}, nil)}, probe)
		defer closeIntersectExhaustion(t, arg, proc)
		got, gotNulls, _, err := collectIntersectExhaustion(proc, arg)
		require.NoError(t, err)
		require.Equal(t, []int64{0}, got)
		require.Empty(t, gotNulls)
		require.Equal(t, 1, probe.calls)
		require.Equal(t, 1, itr.finds)
	})

	t.Run("cancellation after yield", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		ctx, cancel := context.WithCancel(proc.Ctx)
		proc.Ctx = ctx
		probe := newIntersectScriptChild([]*batch.Batch{intersectExhaustionBatch(proc, []int64{0}, nil)})
		probe.yieldAt = 1
		arg, _ := prepareIntersectExhaustion(t, proc, []*batch.Batch{intersectExhaustionBatch(proc, []int64{0}, nil)}, probe)
		defer closeIntersectExhaustion(t, arg, proc)
		result, err := vm.Exec(arg, proc)
		require.NoError(t, err)
		require.Equal(t, vm.ExecYield, result.Status)
		cancel()
		_, err = vm.Exec(arg, proc)
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, 1, probe.calls)
	})
}

func BenchmarkIntersectProbeExhaustion(b *testing.B) {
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
					proc := testutil.NewProcess(b)
					probeBatches := make([]*batch.Batch, batchCount)
					for i := range probeBatches {
						values := make([]int64, rowsPerBatch)
						for j := range values {
							values[j] = 9
						}
						if early && i == 0 || !early && i == batchCount-1 {
							values[0] = 0
						}
						probeBatches[i] = intersectExhaustionBatch(proc, values, nil)
					}
					probe := newIntersectScriptChild(probeBatches)
					arg, itr := prepareIntersectExhaustion(b, proc, []*batch.Batch{intersectExhaustionBatch(proc, []int64{0}, nil)}, probe)
					defer closeIntersectExhaustion(b, arg, proc)
					b.StartTimer()
					got, gotNulls, _, err := collectIntersectExhaustion(proc, arg)
					b.StopTimer()
					require.NoError(b, err)
					require.Equal(b, []int64{0}, got)
					require.Empty(b, gotNulls)
					pulls += probe.calls
					finds += itr.finds
				}()
			}
			b.ReportMetric(float64(pulls)/float64(b.N), "pulls/op")
			b.ReportMetric(float64(finds)/float64(b.N), "finds/op")
		})
	}
}
