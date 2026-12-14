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

package partition

import (
	"bytes"
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// add unit tests for cases
type partitionTestCase struct {
	arg  *Partition
	proc *process.Process
}

func makeTestCases(t *testing.T) []partitionTestCase {
	return []partitionTestCase{
		{
			proc: testutil.NewProcessWithMPool(t, "", mpool.MustNewZero()),
			arg: &Partition{
				OrderBySpecs: []*plan.OrderBySpec{{Expr: newExpression(0, types.T_int32), Flag: 0}},
			},
		},
	}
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
	}
}

func TestPartition(t *testing.T) {
	for _, tc := range makeTestCases(t) {
		resetChildren(tc.arg, tc.proc.Mp())
		err := tc.arg.Prepare(tc.proc)
		require.NoError(t, err)
		_, err = vm.Exec(tc.arg, tc.proc)
		require.NoError(t, err)

		tc.arg.Reset(tc.proc, false, nil)

		resetChildren(tc.arg, tc.proc.Mp())
		err = tc.arg.Prepare(tc.proc)
		require.NoError(t, err)
		_, err = vm.Exec(tc.arg, tc.proc)
		require.NoError(t, err)
		tc.arg.Reset(tc.proc, false, nil)
		tc.arg.Free(tc.proc, false, nil)
		tc.proc.Free()
		require.Equal(t, int64(0), tc.proc.Mp().CurrNB())
	}
}

func TestPartitionOutputHonorsCancellation(t *testing.T) {
	proc := testutil.NewProcessWithMPool(t, "", mpool.MustNewZero())
	arg := &Partition{
		OrderBySpecs: []*plan.OrderBySpec{{Expr: newExpression(0, types.T_int32)}},
	}
	require.NoError(t, arg.Prepare(proc))

	bat := colexec.MakeMockPartitionBatchs(1, proc.Mp())
	arg.ctr.batchList = append(arg.ctr.batchList, bat)
	require.NoError(t, arg.ctr.evaluateOrderColumn(proc, 0))
	arg.ctr.indexList = []int64{0}
	arg.ctr.status = eval

	ctx, cancel := context.WithCancel(proc.Ctx)
	proc.Ctx = ctx
	cancel()

	_, err := arg.Call(proc)
	require.ErrorIs(t, err, context.Canceled)

	arg.Free(proc, true, err)
	proc.Free()
	require.Equal(t, int64(0), proc.Mp().CurrNB())
}

func newExpression(pos int32, typeID types.T) *plan.Expr {
	return &plan.Expr{
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				ColPos: pos,
			},
		},
		Typ: plan.Type{
			Id: int32(typeID),
		},
	}
}

func resetChildren(arg *Partition, m *mpool.MPool) {
	bat1 := colexec.MakeMockPartitionBatchs(1, m)
	bat2 := colexec.MakeMockPartitionBatchs(2, m)
	bat3 := colexec.MakeMockPartitionBatchs(3, m)
	op := colexec.NewMockOperator().WithBatchs([]*batch.Batch{bat1, bat2, bat3})
	arg.Children = nil
	arg.AppendChild(op)
}

func TestLiteralPartitionKeys(t *testing.T) {
	literal := &plan.OrderBySpec{Expr: &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}}}}
	column := &plan.OrderBySpec{Expr: newExpression(0, types.T_int32)}
	for _, tc := range []struct {
		name  string
		keys  []*plan.OrderBySpec
		sizes []int
	}{
		{"all peers", []*plan.OrderBySpec{literal}, []int{9}},
		{"leading literal", []*plan.OrderBySpec{literal, column}, []int{3, 3, 3}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcessWithMPool(t, "", mpool.MustNewZero())
			arg := &Partition{OrderBySpecs: tc.keys}
			defer func() {
				arg.Free(proc, false, nil)
				proc.Free()
				require.Zero(t, proc.Mp().CurrNB())
			}()
			for range 2 {
				resetChildren(arg, proc.Mp())
				require.NoError(t, arg.Prepare(proc))
				var sizes []int
				for {
					res, err := vm.Exec(arg, proc)
					require.NoError(t, err)
					if res.Batch != nil {
						sizes = append(sizes, res.Batch.RowCount())
					}
					if res.Status == vm.ExecStop {
						break
					}
				}
				arg.Reset(proc, false, nil)
				require.Equal(t, tc.sizes, sizes)
			}
		})
	}
}

func TestPrepareRetryAfterInvalidPartitionKey(t *testing.T) {
	proc := testutil.NewProcessWithMPool(t, "", mpool.MustNewZero())
	arg := &Partition{OrderBySpecs: []*plan.OrderBySpec{
		{Expr: newExpression(0, types.T_int32)},
		{Expr: newExpression(1, types.T_any)},
	}}
	defer func() {
		arg.Free(proc, false, nil)
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	}()
	for range 2 {
		err := arg.Prepare(proc)
		require.Error(t, err)
		require.Nil(t, arg.ctr.executors)
		require.Nil(t, arg.ctr.compares)
		arg.Reset(proc, true, err)
	}
	arg.OrderBySpecs[1].Expr = newExpression(1, types.T_int32)
	require.NoError(t, arg.Prepare(proc))
	require.Len(t, arg.ctr.executors, 2)
	require.Len(t, arg.ctr.compares, 2)
}
