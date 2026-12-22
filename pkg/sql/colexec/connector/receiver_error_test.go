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

package connector

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestConnectorCallReceiverOutcome(t *testing.T) {
	cause := moerr.NewInternalErrorNoCtx("receiver execution failed")
	for _, outcome := range []struct {
		name       string
		edgeErr    error
		beforeCall bool
		stop       bool
	}{
		{name: "failed before admission", edgeErr: cause, beforeCall: true},
		{name: "failed at handoff", edgeErr: cause},
		{name: "declared stop-shaped failure", edgeErr: process.ErrPipelineStopped},
		{name: "certified stop", stop: true},
		{name: "healthy"},
	} {
		t.Run(outcome.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			reg := process.NewPipelineEdge(1, 1)
			bat := mergeTestBatch(t, proc, 0, 1, false)
			child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{bat})
			defer child.Free(proc, false, nil)
			conn := NewArgument().WithReg(reg)
			defer conn.Release()
			conn.AppendChild(child)
			require.NoError(t, conn.Prepare(proc))
			defer conn.Reset(proc, true, context.Canceled)

			switch {
			case outcome.beforeCall:
				require.True(t, reg.SendError(outcome.edgeErr))
			case outcome.edgeErr != nil:
				// Call already admitted the child by the time it yields a batch.
				child.WithBatchCallback(func(int) { require.True(t, reg.SendError(outcome.edgeErr)) })
			case outcome.stop:
				ctx, stop := context.WithCancelCause(proc.Ctx)
				defer stop(nil)
				proc.Ctx = ctx
				child.WithBatchCallback(func(int) { stop(process.ErrPipelineStopped) })
			}

			result, err := conn.Call(proc)
			if outcome.edgeErr != nil {
				require.ErrorIs(t, err, reg.Err())
				return
			}
			require.NoError(t, err)
			if outcome.stop {
				if result.Status != vm.ExecStop {
					result, err = conn.Call(proc)
					require.NoError(t, err)
				}
				require.Equal(t, vm.ExecStop, result.Status)
				return
			}
			require.Equal(t, vm.ExecNext, result.Status)
			require.Len(t, reg.Ch2, 1, "healthy receiver did not get the batch")
			receiver := process.InitPipelineSignalReceiver(proc.Ctx, []*process.WaitRegister{reg})
			defer func() {
				reg.Abort(context.Canceled)
				receiver.WaitingEnd()
			}()
			received, err := receiver.GetNextBatch(nil)
			require.NoError(t, err)
			require.NotNil(t, received)
			require.Equal(t, 1, received.RowCount())
		})
	}
}
