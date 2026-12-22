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
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestConnectorCallReceiverErrorOnFullEdge(t *testing.T) {
	proc := testutil.NewProcess(t)
	reg := process.NewPipelineEdge(1, 1)
	receiver := process.InitPipelineSignalReceiver(proc.Ctx, []*process.WaitRegister{reg})
	bat := mergeTestBatch(t, proc, 0, 1, false)
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{bat})
	defer child.Free(proc, false, nil)
	child.WithEndOfDataCallback(func() { t.Error("capacity rejection pulled the child") })
	conn := NewArgument().WithReg(reg)
	defer conn.Release()
	conn.AppendChild(child)
	require.NoError(t, conn.Prepare(proc))
	cause := moerr.NewInternalErrorNoCtx("receiver failed with a full edge")
	reset := sync.OnceFunc(func() { conn.Reset(proc, true, cause) })
	defer func() {
		reset()
		receiver.WaitingEnd()
	}()
	sourceBytes := proc.Mp().CurrNB()

	result, err := vm.Exec(conn, proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecNext, result.Status)
	require.Len(t, reg.Ch2, 1)
	require.Greater(t, proc.Mp().CurrNB(), sourceBytes)
	require.False(t, reg.SendError(cause), "terminal signal must not fit behind queued data")
	require.Same(t, cause, reg.Err())

	result, err = vm.Exec(conn, proc)
	require.Equal(t, vm.CancelResult, result)
	require.Same(t, cause, err)

	reset()
	require.Equal(t, sourceBytes, proc.Mp().CurrNB())
	received, err := receiver.GetNextBatch(nil)
	require.Nil(t, received)
	require.Same(t, cause, err)
}

func TestConnectorCallReceiverOutcome(t *testing.T) {
	cause := moerr.NewInternalErrorNoCtx("receiver execution failed")
	for _, outcome := range []struct {
		name       string
		edgeErr    error
		beforeCall bool
		stop       bool
		end        bool
	}{
		{name: "failed before admission", edgeErr: cause, beforeCall: true},
		{name: "failed at handoff", edgeErr: cause},
		{name: "declared stop-shaped failure", edgeErr: process.ErrPipelineStopped},
		{name: "certified stop", stop: true},
		{name: "normal end at handoff", end: true},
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
			case outcome.end:
				child.WithBatchCallback(func(int) { require.True(t, reg.SendEnd()) })
			}

			result, err := conn.Call(proc)
			if outcome.edgeErr != nil {
				require.ErrorIs(t, err, reg.Err())
				return
			}
			require.NoError(t, err)
			if outcome.end {
				require.Equal(t, vm.ExecNext, result.Status)
				result, err = conn.Call(proc)
				require.NoError(t, err)
				require.Equal(t, vm.ExecStop, result.Status)
				return
			}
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

func TestConnectorFlushReceiverOutcome(t *testing.T) {
	cause := moerr.NewInternalErrorNoCtx("receiver failed during flush")
	for _, tc := range []struct {
		name    string
		edgeErr error
		cancel  error
		wantErr error
	}{
		{name: "normal end"},
		{name: "receiver error", edgeErr: cause, wantErr: cause},
		{name: "receiver error before certified stop", edgeErr: cause, cancel: process.ErrPipelineStopped, wantErr: cause},
		{name: "receiver error before cancellation", edgeErr: cause, cancel: context.Canceled, wantErr: cause},
		{name: "sender cancellation cause", cancel: cause, wantErr: cause},
		{name: "sender cancellation", cancel: context.Canceled, wantErr: context.Canceled},
		{name: "sender deadline", cancel: context.DeadlineExceeded, wantErr: context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			ctx, cancel := context.WithCancelCause(proc.Ctx)
			defer cancel(nil)
			proc.Ctx = ctx
			reg := process.NewPipelineEdge(1, 1)
			bat := mergeTestBatch(t, proc, 0, 1, false)
			child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{bat})
			defer child.Free(proc, false, nil)
			child.WithEndOfDataCallback(func() {
				// Publish after the capacity gate, before flushing the pending row.
				if tc.edgeErr != nil {
					require.True(t, reg.SendError(tc.edgeErr))
				}
				switch tc.cancel {
				case nil:
					if tc.edgeErr == nil {
						require.True(t, reg.SendEnd())
					}
				case context.DeadlineExceeded:
					expired, release := context.WithDeadlineCause(ctx, time.Time{}, cause)
					t.Cleanup(release)
					proc.Ctx = expired
				default:
					cancel(tc.cancel)
				}
			})
			conn := NewArgument().WithReg(reg)
			defer conn.Release()
			conn.MergeSmallBatches = true
			conn.AppendChild(child)
			require.NoError(t, conn.Prepare(proc))
			defer conn.Reset(proc, true, context.Canceled)

			result, err := conn.Call(proc)
			require.NoError(t, err)
			require.Same(t, batch.EmptyBatch, result.Batch)
			require.Empty(t, reg.Ch2, "the row should still be pending")

			result, err = conn.Call(proc)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, vm.ExecStop, result.Status)
			require.Same(t, batch.EmptyBatch, result.Batch)
		})
	}
}
