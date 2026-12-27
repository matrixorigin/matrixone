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

package offset

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/internal/testbatch"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const (
	Rows          = 10      // default rows
	BenchmarkRows = 1000000 // default rows for benchmark
)

// add unit tests for cases
type offsetTestCase struct {
	arg   *Offset
	types []types.Type
	proc  *process.Process
}

func makeTestCases(t *testing.T) []offsetTestCase {
	cases := make([]offsetTestCase, 0, 3)
	for _, offset := range []uint64{8, 10, 12} {
		cases = append(cases, offsetTestCase{
			proc:  testutil.NewProcess(t),
			types: []types.Type{types.T_int8.ToType()},
			arg: &Offset{
				OffsetExpr:   plan2.MakePlan2Uint64ConstExprWithType(offset),
				OperatorBase: vm.OperatorBase{OperatorInfo: vm.OperatorInfo{Idx: 1}},
			},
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

func TestOffset(t *testing.T) {
	for _, tc := range makeTestCases(t) {
		t.Cleanup(func() {
			tc.arg.Free(tc.proc, false, nil)
			require.Zero(t, tc.proc.Mp().CurrNB())
		})
		for range 2 {
			func() {
				bats := []*batch.Batch{
					newBatch(tc.types, tc.proc, Rows),
					newBatch(tc.types, tc.proc, Rows),
					batch.EmptyBatch,
				}
				child := resetChildren(tc.arg, bats)
				defer child.Free(tc.proc, false, nil)
				defer tc.arg.Reset(tc.proc, false, nil)
				require.NoError(t, tc.arg.Prepare(tc.proc))
				_, err := vm.Exec(tc.arg, tc.proc)
				require.NoError(t, err)
			}()
		}
	}
}

func TestOffsetCopyDoesNotRetainUpstreamAccount(t *testing.T) {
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

	arg := NewArgument().WithOffset(plan2.MakePlan2Uint64ConstExprWithType(1))
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
	arg.AppendChild(child)
	require.NoError(t, arg.Prepare(proc))
	result, err := arg.Call(proc)
	require.NoError(t, err)
	require.Equal(t, 31, result.Batch.RowCount())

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

func TestSQLCalcFoundRowsRecordsInputAtEnd(t *testing.T) {
	tests := []struct {
		name    string
		batches func(proc *process.Process, input *batch.Batch) []*batch.Batch
	}{
		{
			name: "nil batch",
			batches: func(_ *process.Process, input *batch.Batch) []*batch.Batch {
				return []*batch.Batch{input}
			},
		},
		{
			name: "last batch after empty batch",
			batches: func(_ *process.Process, input *batch.Batch) []*batch.Batch {
				last := batch.NewWithSize(0)
				last.SetLast()
				return []*batch.Batch{batch.EmptyBatch, input, last}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			defer proc.Free()
			proc.BeginFoundRowsStatement(true)

			input := testbatch.Mixed(proc.Mp())
			arg := NewArgument().WithOffset(plan2.MakePlan2Uint64ConstExprWithType(0)).WithFoundRows(true)
			child := colexec.NewMockOperator().WithBatchs(tt.batches(proc, input))
			arg.AppendChild(child)
			require.NoError(t, arg.Prepare(proc))

			result, err := arg.Call(proc)
			require.NoError(t, err)
			require.NotNil(t, result.Batch)
			require.Equal(t, input.RowCount(), result.Batch.RowCount())

			result, err = arg.Call(proc)
			require.NoError(t, err)
			require.Equal(t, uint64(input.RowCount()), proc.GetFoundRows())
			require.True(t, proc.FoundRowsRecorded())
			arg.Free(proc, false, nil)
			child.Free(proc, false, nil)
			arg.Release()
		})
	}
}

func TestNestedOffsetDoesNotPublishFoundRows(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	proc.BeginFoundRowsStatement(true)

	input := testbatch.Mixed(proc.Mp())
	arg := NewArgument().WithOffset(plan2.MakePlan2Uint64ConstExprWithType(0))
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
	arg.AppendChild(child)
	require.NoError(t, arg.Prepare(proc))

	result, err := arg.Call(proc)
	require.NoError(t, err)
	require.NotNil(t, result.Batch)
	result, err = arg.Call(proc)
	require.NoError(t, err)
	require.Nil(t, result.Batch)
	require.False(t, proc.FoundRowsRecorded())

	arg.Free(proc, false, nil)
	child.Free(proc, false, nil)
	arg.Release()
}

func BenchmarkOffset(b *testing.B) {
	mp := mpool.MustNewZero()
	b.Cleanup(func() { mpool.DeleteMPool(mp) })
	proc := testutil.NewProcessWithMPool(b, "", mp)
	arg := &Offset{OffsetExpr: plan2.MakePlan2Uint64ConstExprWithType(8), OperatorBase: vm.OperatorBase{OperatorInfo: vm.OperatorInfo{Idx: 1}}}
	b.Cleanup(func() {
		arg.Free(proc, false, nil)
		require.Zero(b, proc.Mp().CurrNB())
	})
	for i := 0; i < b.N; i++ {
		func() {
			child := resetChildren(arg, []*batch.Batch{newBatch([]types.Type{types.T_int8.ToType()}, proc, BenchmarkRows), batch.EmptyBatch})
			defer child.Free(proc, false, nil)
			defer arg.Reset(proc, false, nil)
			require.NoError(b, arg.Prepare(proc))
			result, err := vm.Exec(arg, proc)
			require.NoError(b, err)
			require.NotNil(b, result.Batch)
			require.Equal(b, BenchmarkRows-8, result.Batch.RowCount())
		}()
	}
}

// create a new block based on the type information
func newBatch(ts []types.Type, proc *process.Process, rows int64) *batch.Batch {
	return testutil.NewBatch(ts, false, int(rows), proc.Mp())
}

func resetChildren(arg *Offset, bats []*batch.Batch) *colexec.MockOperator {
	op := colexec.NewMockOperator().WithBatchs(bats)
	arg.Children = nil
	arg.AppendChild(op)
	return op
}
