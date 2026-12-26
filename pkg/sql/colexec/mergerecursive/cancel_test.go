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

package mergerecursive

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type cancelMidCallRecOp struct {
	vm.OperatorBase
	onEOF func(proc *process.Process)
}

func (op *cancelMidCallRecOp) OpType() vm.OpType { return vm.Limit }
func (op *cancelMidCallRecOp) TypeName() string  { return "cancel_mid_call_rec" }
func (op *cancelMidCallRecOp) Prepare(*process.Process) error {
	if op.OpAnalyzer == nil {
		op.OpAnalyzer = process.NewAnalyzer(op.GetIdx(), op.IsFirst, op.IsLast, "cancel_mid_call_rec")
	}
	return nil
}
func (op *cancelMidCallRecOp) Reset(*process.Process, bool, error) {}
func (op *cancelMidCallRecOp) Free(*process.Process, bool, error)  {}
func (op *cancelMidCallRecOp) Release()                            {}
func (op *cancelMidCallRecOp) String(*bytes.Buffer)                {}
func (op *cancelMidCallRecOp) GetOperatorBase() *vm.OperatorBase   { return &op.OperatorBase }
func (op *cancelMidCallRecOp) Call(proc *process.Process) (vm.CallResult, error) {
	if op.onEOF != nil {
		op.onEOF(proc)
	}
	return vm.CallResult{Batch: nil, Status: vm.ExecStop}, nil
}

func TestMergeRecursiveCancelCheck(t *testing.T) {
	t.Run("entry cancel check", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		proc.BuildPipelineContext(proc.GetTopContext())

		arg := NewArgument()
		defer arg.Release()
		child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{})
		arg.AppendChild(child)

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
		proc.Free()
	})

	t.Run("mid-call child nil on cancel", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		proc.BuildPipelineContext(proc.GetTopContext())

		arg := NewArgument()
		defer arg.Release()
		child := &cancelMidCallRecOp{
			onEOF: func(p *process.Process) {
				p.Cancel(process.ErrPipelineStopped)
			},
		}
		arg.AppendChild(child)

		require.NoError(t, vm.Prepare(arg, proc))
		res, err := arg.Call(proc)
		require.Equal(t, vm.ExecStop, res.Status)
		require.Nil(t, res.Batch)
		require.Error(t, err)
		require.True(t, errors.Is(err, context.Canceled) || errors.Is(err, process.ErrPipelineStopped))

		arg.Reset(proc, true, err)
		arg.Free(proc, true, err)
		proc.Free()
	})
}
