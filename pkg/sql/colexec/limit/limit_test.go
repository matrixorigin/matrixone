// Copyright 2021 Matrix Origin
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

package limit

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// add unit tests for cases
type limitTestCase struct {
	arg         *Limit
	proc        *process.Process
	getRowCount int
}

func makeTestCases(t *testing.T) []limitTestCase {
	cases := make([]limitTestCase, 0, 3)
	for _, tc := range []struct {
		limit uint64
		rows  int
	}{{0, 0}, {1, 1}, {5, 2}} {
		cases = append(cases, limitTestCase{
			proc:        testutil.NewProcess(t),
			arg:         &Limit{LimitExpr: plan2.MakePlan2Uint64ConstExprWithType(tc.limit)},
			getRowCount: tc.rows,
		})
	}
	return cases
}

func TestString(t *testing.T) {
	buf := new(bytes.Buffer)
	for _, tc := range makeTestCases(t) {
		tc.arg.String(buf)
	}
}

func TestPrepare(t *testing.T) {
	for _, tc := range makeTestCases(t) {
		err := tc.arg.Prepare(tc.proc)
		require.NoError(t, err)
		tc.arg.Free(tc.proc, false, nil)
	}
}

func TestLimit(t *testing.T) {
	for _, tc := range makeTestCases(t) {
		t.Cleanup(func() {
			tc.arg.Free(tc.proc, false, nil)
			require.Zero(t, tc.proc.Mp().CurrNB())
		})
		for range 2 {
			func() {
				child := resetChildren(tc.arg, tc.proc.Mp())
				defer child.Free(tc.proc, false, nil)
				defer tc.arg.Reset(tc.proc, false, nil)
				require.NoError(t, tc.arg.Prepare(tc.proc))
				res, err := vm.Exec(tc.arg, tc.proc)
				require.NoError(t, err)
				if tc.getRowCount > 0 {
					require.NotNil(t, res.Batch)
					require.Equal(t, tc.getRowCount, res.Batch.RowCount())
				} else {
					require.Nil(t, res.Batch)
				}
			}()
		}
	}
}

func TestLimitDoesNotMutateInputBatch(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	input := colexec.MakeMockBatchs(proc.Mp())
	input.ShuffleIDX = 3
	inputRows := input.RowCount()
	inputLengths := make([]int, len(input.Vecs))
	for i := range input.Vecs {
		inputLengths[i] = input.Vecs[i].Length()
	}

	arg := NewArgument().WithLimit(plan2.MakePlan2Uint64ConstExprWithType(1)).WithFoundRows(true)
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
	arg.AppendChild(child)
	require.NoError(t, arg.Prepare(proc))

	result, err := arg.Call(proc)
	require.NoError(t, err)
	require.Equal(t, 1, result.Batch.RowCount())
	require.Equal(t, int32(3), result.Batch.ShuffleIDX)
	require.Equal(t, inputRows, input.RowCount())
	for i := range input.Vecs {
		require.Equal(t, inputLengths[i], input.Vecs[i].Length())
	}

	arg.Reset(proc, false, nil)
	secondInput := colexec.MakeMockBatchs(proc.Mp())
	secondInput.ShuffleIDX = 7
	secondChild := colexec.NewMockOperator().WithBatchs([]*batch.Batch{secondInput})
	arg.Children = nil
	arg.AppendChild(secondChild)
	require.NoError(t, arg.Prepare(proc))

	result, err = arg.Call(proc)
	require.NoError(t, err)
	require.Equal(t, 1, result.Batch.RowCount())
	require.Equal(t, int32(7), result.Batch.ShuffleIDX)
	require.Equal(t, secondInput.RowCount(), inputRows)
	for i := range secondInput.Vecs {
		require.Equal(t, inputLengths[i], secondInput.Vecs[i].Length())
	}

	arg.Free(proc, false, nil)
	child.Free(proc, false, nil)
	secondChild.Free(proc, false, nil)
	arg.Release()
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func TestLimitTerminalBatchCopyBoundary(t *testing.T) {
	for _, tc := range []struct {
		name            string
		limit           uint64
		wantRows        int
		wantStatus      vm.ExecStatus
		wantPassthrough bool
	}{
		{name: "below limit", limit: 3, wantRows: 2, wantStatus: vm.ExecNext, wantPassthrough: true},
		{name: "exact limit", limit: 2, wantRows: 2, wantStatus: vm.ExecStop, wantPassthrough: true},
		{name: "crossing limit", limit: 1, wantRows: 1, wantStatus: vm.ExecStop, wantPassthrough: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			arg := NewArgument().WithLimit(plan2.MakePlan2Uint64ConstExprWithType(tc.limit))
			t.Cleanup(func() {
				arg.Free(proc, false, nil)
				arg.Release()
				proc.Free()
				require.Zero(t, proc.Mp().CurrNB())
			})

			// Reuse the operator to cover the reset path as well as fresh execution.
			for range 2 {
				func() {
					input := colexec.MakeMockBatchs(proc.Mp())
					input.ShuffleIDX = 7
					child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
					defer child.Free(proc, false, nil)
					defer arg.Reset(proc, false, nil)
					arg.Children = nil
					arg.AppendChild(child)
					require.NoError(t, arg.Prepare(proc))

					result, err := arg.Call(proc)
					require.NoError(t, err)
					require.Equal(t, tc.wantStatus, result.Status)
					require.Equal(t, tc.wantRows, result.Batch.RowCount())
					require.Equal(t, int32(7), result.Batch.ShuffleIDX)
					require.Equal(t, 2, input.RowCount())
					if tc.wantPassthrough {
						require.Same(t, input, result.Batch)
						require.Nil(t, arg.ctr.buf)
					} else {
						require.NotSame(t, input, result.Batch)
						require.NotNil(t, arg.ctr.buf)
					}
				}()
			}
		})
	}
}

func TestLimitExactAfterCrossingReset(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	arg := NewArgument().WithLimit(plan2.MakePlan2Uint64ConstExprWithType(2))
	t.Cleanup(func() {
		arg.Free(proc, false, nil)
		arg.Release()
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})

	func() {
		input := colexec.MakeMockPartitionBatchs(1, proc.Mp())
		child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
		defer child.Free(proc, false, nil)
		defer arg.Reset(proc, false, nil)
		arg.AppendChild(child)
		require.NoError(t, arg.Prepare(proc))

		result, err := arg.Call(proc)
		require.NoError(t, err)
		require.NotSame(t, input, result.Batch)
		require.Equal(t, 2, result.Batch.RowCount())
		require.Equal(t, 3, input.RowCount())
		require.NotNil(t, arg.ctr.buf)
	}()

	func() {
		input := colexec.MakeMockBatchs(proc.Mp())
		child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
		defer child.Free(proc, false, nil)
		defer arg.Reset(proc, false, nil)
		arg.Children = nil
		arg.AppendChild(child)
		require.NoError(t, arg.Prepare(proc))

		result, err := arg.Call(proc)
		require.NoError(t, err)
		require.Same(t, input, result.Batch)
		require.Equal(t, 2, result.Batch.RowCount())
		require.NotNil(t, arg.ctr.buf)
		require.NotSame(t, arg.ctr.buf, result.Batch)
	}()
}

func TestSQLCalcFoundRowsExactLimitPassesThroughTerminalBatch(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	proc.BeginFoundRowsStatement(true)
	first := colexec.MakeMockBatchs(proc.Mp())
	second := colexec.MakeMockBatchs(proc.Mp())
	arg := NewArgument().WithLimit(plan2.MakePlan2Uint64ConstExprWithType(2)).WithFoundRows(true)
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{first, second})
	arg.AppendChild(child)
	t.Cleanup(func() {
		arg.Free(proc, false, nil)
		child.Free(proc, false, nil)
		arg.Release()
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})
	require.NoError(t, arg.Prepare(proc))

	result, err := arg.Call(proc)
	require.NoError(t, err)
	require.Same(t, first, result.Batch)
	require.Nil(t, arg.ctr.buf)
	require.Equal(t, vm.ExecNext, result.Status)

	for result.Batch != nil {
		result, err = arg.Call(proc)
		require.NoError(t, err)
	}
	require.Equal(t, vm.ExecStop, result.Status)
	require.Equal(t, uint64(first.RowCount()+second.RowCount()), proc.GetFoundRows())
	require.True(t, proc.FoundRowsRecorded())
}

func TestSQLCalcFoundRowsDrainsInput(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	proc.BeginFoundRowsStatement(true)

	first := colexec.MakeMockBatchs(proc.Mp())
	second := colexec.MakeMockBatchs(proc.Mp())
	arg := NewArgument().WithLimit(plan2.MakePlan2Uint64ConstExprWithType(1)).WithFoundRows(true)
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{first, second})
	arg.AppendChild(child)
	require.NoError(t, arg.Prepare(proc))

	result, err := arg.Call(proc)
	require.NoError(t, err)
	require.NotNil(t, result.Batch)
	require.Equal(t, 1, result.Batch.RowCount())
	require.Equal(t, vm.ExecNext, result.Status)

	for result.Batch != nil {
		result, err = arg.Call(proc)
		require.NoError(t, err)
	}
	require.Equal(t, vm.ExecStop, result.Status)
	require.Equal(t, uint64(first.RowCount()+second.RowCount()), proc.GetFoundRows())
	require.True(t, proc.FoundRowsRecorded())
	arg.Free(proc, false, nil)
	child.Free(proc, false, nil)
	arg.Release()
}

func TestNestedLimitDoesNotPublishFoundRows(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	proc.BeginFoundRowsStatement(true)

	first := colexec.MakeMockBatchs(proc.Mp())
	second := colexec.MakeMockBatchs(proc.Mp())
	arg := NewArgument().WithLimit(plan2.MakePlan2Uint64ConstExprWithType(1))
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{first, second})
	arg.AppendChild(child)
	require.NoError(t, arg.Prepare(proc))

	result, err := arg.Call(proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecStop, result.Status)
	require.False(t, proc.FoundRowsRecorded())

	arg.Free(proc, false, nil)
	child.Free(proc, false, nil)
	arg.Release()
}

func TestFoundRowsDrainOnlyConsumesInputWithoutPublishing(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	proc.BeginFoundRowsStatement(true)

	first := colexec.MakeMockBatchs(proc.Mp())
	second := colexec.MakeMockBatchs(proc.Mp())
	arg := NewArgument().
		WithLimit(plan2.MakePlan2Uint64ConstExprWithType(1)).
		WithFoundRowsDrain(true)
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{first, second})
	arg.AppendChild(child)
	require.NoError(t, arg.Prepare(proc))

	result, err := arg.Call(proc)
	require.NoError(t, err)
	require.NotNil(t, result.Batch)
	require.Equal(t, 1, result.Batch.RowCount())
	require.Equal(t, vm.ExecNext, result.Status)

	for result.Batch != nil {
		result, err = arg.Call(proc)
		require.NoError(t, err)
	}
	require.Equal(t, vm.ExecStop, result.Status)
	require.False(t, proc.FoundRowsRecorded())
	require.False(t, arg.IsFoundRowsOwner())
	require.True(t, arg.DrainsForFoundRows())

	arg.Free(proc, false, nil)
	child.Free(proc, false, nil)
	arg.Release()
}

func TestSQLCalcFoundRowsZeroLimitStillDrainsInput(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	proc.BeginFoundRowsStatement(true)

	first := colexec.MakeMockBatchs(proc.Mp())
	second := colexec.MakeMockBatchs(proc.Mp())
	arg := NewArgument().
		WithLimit(plan2.MakePlan2Uint64ConstExprWithType(0)).
		WithFoundRows(true)
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{first, second})
	arg.AppendChild(child)
	require.NoError(t, arg.Prepare(proc))

	result, err := arg.Call(proc)
	require.NoError(t, err)
	require.Nil(t, result.Batch)
	require.Equal(t, vm.ExecStop, result.Status)
	require.Equal(t, uint64(first.RowCount()+second.RowCount()), proc.GetFoundRows())
	require.True(t, proc.FoundRowsRecorded())

	arg.Free(proc, false, nil)
	child.Free(proc, false, nil)
	arg.Release()
}

func TestSQLCalcFoundRowsDrainsEmptyAndLastBatch(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	proc.BeginFoundRowsStatement(true)

	first := colexec.MakeMockBatchs(proc.Mp())
	last := batch.NewWithSize(0)
	last.SetLast()
	arg := NewArgument().WithLimit(plan2.MakePlan2Uint64ConstExprWithType(1)).WithFoundRows(true)
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{first, batch.EmptyBatch, last})
	arg.AppendChild(child)
	require.NoError(t, arg.Prepare(proc))

	result, err := arg.Call(proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecNext, result.Status)
	require.Equal(t, 1, result.Batch.RowCount())

	result, err = arg.Call(proc)
	require.NoError(t, err)
	require.True(t, result.Batch.Last())
	require.Equal(t, uint64(first.RowCount()), proc.GetFoundRows())
	require.True(t, proc.FoundRowsRecorded())
	arg.Free(proc, false, nil)
	child.Free(proc, false, nil)
	arg.Release()
}

func TestLimitCopyDoesNotRetainUpstreamAccount(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	registry, err := mpool.NewAllocationAccountRegistry(1, 64)
	require.NoError(t, err)
	account, err := registry.Open(1 << 20)
	require.NoError(t, err)
	view, err := proc.Mp().WithAccount(account, 1, 1, mpool.AllocationCapacityClassDefault)
	require.NoError(t, err)

	input := batch.NewWithSize(1)
	input.SetVector(0, vector.NewVec(types.T_int64.ToType(), view))
	for i := range 32 {
		require.NoError(t, vector.AppendFixed(input.Vecs[0], int64(i), false, view))
	}
	require.Positive(t, account.Snapshot().Used)
	input.SetRowCount(32)

	arg := NewArgument().WithLimit(plan2.MakePlan2Uint64ConstExprWithType(1))
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
	arg.AppendChild(child)
	require.NoError(t, arg.Prepare(proc))
	result, err := arg.Call(proc)
	require.NoError(t, err)
	require.Equal(t, 1, result.Batch.RowCount())

	// The copy is charged to the operator's own pool: once the producer
	// releases its accounted batch, nothing remains charged to its account
	// even though the operator still holds the copy.
	input.Clean(view)
	require.Zero(t, account.Snapshot().Used)
	require.NotNil(t, arg.ctr.buf)
	arg.Reset(proc, false, nil)

	_, _, err = registry.CompleteTerminal(account)
	require.NoError(t, err)
	arg.Free(proc, false, nil)
	child.Free(proc, false, nil)
	arg.Release()
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func BenchmarkLimit(b *testing.B) {
	mp := mpool.MustNewZero()
	b.Cleanup(func() { mpool.DeleteMPool(mp) })
	proc := testutil.NewProcessWithMPool(b, "", mp)
	arg := &Limit{LimitExpr: plan2.MakePlan2Uint64ConstExprWithType(8)}
	b.Cleanup(func() {
		arg.Free(proc, false, nil)
		require.Zero(b, proc.Mp().CurrNB())
	})
	for i := 0; i < b.N; i++ {
		func() {
			child := resetChildren(arg, proc.Mp())
			defer child.Free(proc, false, nil)
			defer arg.Reset(proc, false, nil)
			require.NoError(b, arg.Prepare(proc))
			result, err := vm.Exec(arg, proc)
			require.NoError(b, err)
			require.NotNil(b, result.Batch)
			require.Equal(b, 2, result.Batch.RowCount())
		}()
	}
}

func BenchmarkLimitTerminalBatch(b *testing.B) {
	for _, tc := range []struct {
		name       string
		limit      uint64
		wantRows   int
		wantStatus vm.ExecStatus
	}{
		{name: "below limit", limit: 3, wantRows: 2, wantStatus: vm.ExecNext},
		{name: "exact limit", limit: 2, wantRows: 2, wantStatus: vm.ExecStop},
		{name: "crossing limit", limit: 1, wantRows: 1, wantStatus: vm.ExecStop},
	} {
		b.Run(tc.name, func(b *testing.B) {
			mp := mpool.MustNewZero()
			proc := testutil.NewProcessWithMPool(b, "", mp)
			input := colexec.MakeMockBatchs(proc.Mp())
			arg := &Limit{LimitExpr: plan2.MakePlan2Uint64ConstExprWithType(tc.limit)}
			b.Cleanup(func() {
				arg.Free(proc, false, nil)
				input.Clean(proc.Mp())
				require.Zero(b, proc.Mp().CurrNB())
				mpool.DeleteMPool(mp)
			})

			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
				arg.Children = nil
				arg.AppendChild(child)
				require.NoError(b, arg.Prepare(proc))
				result, err := arg.Call(proc)
				require.NoError(b, err)
				require.Equal(b, tc.wantStatus, result.Status)
				require.Equal(b, tc.wantRows, result.Batch.RowCount())
				arg.Reset(proc, false, nil)
			}
		})
	}
}

func resetChildren(arg *Limit, m *mpool.MPool) *colexec.MockOperator {
	bat := colexec.MakeMockBatchs(m)
	op := colexec.NewMockOperator().WithBatchs([]*batch.Batch{bat})
	arg.Children = nil
	arg.AppendChild(op)
	return op
}
