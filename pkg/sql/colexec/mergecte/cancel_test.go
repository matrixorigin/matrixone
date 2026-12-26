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

package mergecte

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/internal/testbatch"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type cancelMidCallOp struct {
	vm.OperatorBase
	batches []*batch.Batch
	idx     int
	onEOF   func(proc *process.Process)
}

func (op *cancelMidCallOp) OpType() vm.OpType { return vm.Limit }
func (op *cancelMidCallOp) TypeName() string  { return "cancel_mid_call" }
func (op *cancelMidCallOp) Prepare(*process.Process) error {
	if op.OpAnalyzer == nil {
		op.OpAnalyzer = process.NewAnalyzer(op.GetIdx(), op.IsFirst, op.IsLast, "cancel_mid_call")
	}
	return nil
}
func (op *cancelMidCallOp) Reset(*process.Process, bool, error) {}
func (op *cancelMidCallOp) Free(*process.Process, bool, error)  {}
func (op *cancelMidCallOp) Release()                            {}
func (op *cancelMidCallOp) String(*bytes.Buffer)                {}
func (op *cancelMidCallOp) GetOperatorBase() *vm.OperatorBase   { return &op.OperatorBase }
func (op *cancelMidCallOp) Call(proc *process.Process) (vm.CallResult, error) {
	if op.idx < len(op.batches) {
		bat := op.batches[op.idx]
		op.idx++
		return vm.CallResult{Batch: bat, Status: vm.ExecHasMore}, nil
	}
	if op.onEOF != nil {
		op.onEOF(proc)
	}
	return vm.CallResult{Batch: nil, Status: vm.ExecStop}, nil
}

func TestMergeCTEAnchorCancelDoesNotForgeLastTag(t *testing.T) {
	t.Run("entry cancel check stops immediately", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		defer proc.Free()
		proc.BuildPipelineContext(proc.GetTopContext())

		arg := NewArgument().WithNodeCnt(1)
		defer arg.Release()

		anchor := colexec.NewMockOperator().WithBatchs([]*batch.Batch{})
		feedback := colexec.NewMockOperator().WithBatchs([]*batch.Batch{})
		arg.AppendChild(anchor)
		arg.AppendChild(feedback)

		require.NoError(t, arg.Prepare(proc))
		proc.Cancel(process.ErrPipelineStopped)

		res, err := arg.Call(proc)
		require.Equal(t, vm.ExecStop, res.Status)
		require.Nil(t, res.Batch)
		require.Error(t, err)
		require.True(t, errors.Is(err, context.Canceled) || errors.Is(err, process.ErrPipelineStopped))

		arg.Reset(proc, true, err)
		arg.Free(proc, true, err)
		colexec.FreeMockChildren(arg)
	})

	t.Run("mid-call anchor nil on cancel does not forge LastTag", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		defer proc.Free()
		proc.BuildPipelineContext(proc.GetTopContext())

		arg := NewArgument().WithNodeCnt(1)
		defer arg.Release()

		anchor := &cancelMidCallOp{
			onEOF: func(p *process.Process) {
				p.Cancel(process.ErrPipelineStopped)
			},
		}
		feedback := &cancelMidCallOp{}
		arg.AppendChild(anchor)
		arg.AppendChild(feedback)

		require.NoError(t, vm.Prepare(arg, proc))
		res, err := arg.Call(proc)
		require.Equal(t, vm.ExecStop, res.Status)
		require.Nil(t, res.Batch)
		require.Error(t, err)
		require.Equal(t, int32(sendInitial), arg.ctr.status, "must not advance to sendLastTag when canceled")

		arg.Reset(proc, true, err)
		arg.Free(proc, true, err)
	})

	t.Run("mid-call recursive nil on cancel returns cancel error", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		defer proc.Free()
		proc.BuildPipelineContext(proc.GetTopContext())

		arg := NewArgument().WithNodeCnt(1)
		defer arg.Release()

		seed := testbatch.Mixed(proc.Mp())
		defer seed.Clean(proc.Mp())
		anchor := &cancelMidCallOp{batches: []*batch.Batch{seed}}
		feedback := &cancelMidCallOp{
			onEOF: func(p *process.Process) {
				p.Cancel(process.ErrPipelineStopped)
			},
		}
		arg.AppendChild(anchor)
		arg.AppendChild(feedback)

		require.NoError(t, vm.Prepare(arg, proc))
		// Drain anchor row and LastTag
		res, err := arg.Call(proc)
		require.NoError(t, err)
		require.NotNil(t, res.Batch)
		res, err = arg.Call(proc)
		require.NoError(t, err)
		require.True(t, res.Batch.Last())

		// Next Call enters sendRecursive where feedback cancels mid-call and returns nil.
		res, err = arg.Call(proc)
		require.Equal(t, vm.ExecStop, res.Status)
		require.Nil(t, res.Batch)
		require.Error(t, err)
		require.True(t, errors.Is(err, context.Canceled) || errors.Is(err, process.ErrPipelineStopped))

		arg.Reset(proc, true, err)
		arg.Free(proc, true, err)
	})
}
