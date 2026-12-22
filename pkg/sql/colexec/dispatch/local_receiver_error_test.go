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

package dispatch

import (
	"context"
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestDispatchCallBroadcastPartialHandoff(t *testing.T) {
	proc := testutil.NewProcess(t)
	mp := proc.Mp()
	first := newDispatchSpoolTestBatch(t, mp, 1)
	second := newDispatchSpoolTestBatch(t, mp, 2)
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{first, second})
	defer child.Free(proc, false, nil)

	borrower := process.NewPipelineEdge(1, 1)
	failing := process.NewPipelineEdge(1, 1)
	later := process.NewPipelineEdge(2, 1)
	d := NewArgument()
	defer d.Release()
	d.FuncId = SendToAllLocalFunc
	d.LocalRegs = []*process.WaitRegister{borrower, failing, later}
	d.AppendChild(child)
	require.NoError(t, d.Prepare(proc))
	cause := moerr.NewInternalErrorNoCtx("broadcast receiver failed with queued data")
	reset := sync.OnceFunc(func() { d.Reset(proc, true, cause) })
	receivers := make([]*process.PipelineSignalReceiver, 0, len(d.LocalRegs))
	defer func() {
		reset()
		for _, receiver := range receivers {
			receiver.WaitingEnd()
		}
	}()
	for _, reg := range d.LocalRegs {
		receivers = append(receivers, process.InitPipelineSignalReceiver(proc.Ctx, []*process.WaitRegister{reg}))
	}
	sourceBytes := mp.CurrNB()

	result, err := vm.Exec(d, proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecNext, result.Status)
	for _, reg := range d.LocalRegs {
		require.Len(t, reg.Ch2, 1)
	}
	borrowed, err := receivers[0].GetNextBatch(nil)
	require.NoError(t, err)
	require.NotNil(t, borrowed)
	require.Equal(t, 1, borrowed.RowCount())
	borrowedBytes := mp.CurrNB()
	require.Greater(t, borrowedBytes, sourceBytes)

	// The first broadcast keeps the middle edge full, so the next handoff
	// must recover the error from the edge even though no signal fitted.
	require.False(t, failing.SendError(cause))
	require.Same(t, cause, failing.Err())
	result, err = vm.Exec(d, proc)
	require.Equal(t, vm.ExecStop, result.Status)
	require.Same(t, cause, err)
	require.Len(t, borrower.Ch2, 1, "first receiver must have the second batch queued")
	require.Len(t, later.Ch2, 1, "handoff must stop before the last receiver")
	require.Greater(t, mp.CurrNB(), borrowedBytes)

	reset()
	require.Equal(t, borrowedBytes, mp.CurrNB(), "Reset must only retain the borrowed batch")
	require.Equal(t, []int64{1}, vector.MustFixedColNoTypeCheck[int64](borrowed.Vecs[0]))
	for _, receiver := range receivers {
		got, err := receiver.GetNextBatch(nil)
		require.Nil(t, got)
		require.Same(t, cause, err)
	}
	require.Equal(t, sourceBytes, mp.CurrNB(), "the last borrower must release the retained batch")
}

func TestDispatchCallStrictLocalReceiverOutcome(t *testing.T) {
	cause := moerr.NewInternalErrorNoCtx("local receiver execution failed")
	for _, route := range []struct {
		name        string
		shuffle     bool
		shuffleType int32
	}{
		{name: "broadcast"},
		{name: "shuffle index", shuffle: true, shuffleType: plan2.ShuffleToRegIndex},
		{name: "shuffle multi matched", shuffle: true, shuffleType: plan2.ShuffleToMultiMatchedReg},
		{name: "shuffle local matched", shuffle: true, shuffleType: plan2.ShuffleToLocalMatchedReg},
	} {
		t.Run(route.name, func(t *testing.T) {
			for _, outcome := range []struct {
				name    string
				edgeErr error
				stop    bool
			}{
				{name: "execution error", edgeErr: cause},
				{name: "declared stop-shaped failure", edgeErr: process.ErrPipelineStopped},
				{name: "execution error before certified stop", edgeErr: cause, stop: true},
				{name: "certified stop", stop: true},
				{name: "healthy"},
			} {
				t.Run(outcome.name, func(t *testing.T) {
					proc := testutil.NewProcess(t)
					reg := process.NewPipelineEdge(1, 1)
					bat := newDispatchSpoolTestBatch(t, proc.Mp(), 1)
					child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{bat})
					defer child.Free(proc, false, nil)
					d := NewArgument()
					defer d.Release()
					d.FuncId = SendToAllLocalFunc
					d.LocalRegs = []*process.WaitRegister{reg}
					if route.shuffle {
						d.FuncId = ShuffleToAllFunc
						d.ShuffleType = route.shuffleType
						d.ShuffleRegIdxLocal = []int{0}
					}
					d.AppendChild(child)
					require.NoError(t, d.Prepare(proc))
					defer d.Reset(proc, true, context.Canceled)

					queryCtx := proc.Ctx
					if outcome.edgeErr != nil {
						require.True(t, reg.SendError(outcome.edgeErr))
					}
					if outcome.stop {
						ctx, stop := context.WithCancelCause(queryCtx)
						defer stop(nil)
						proc.Ctx = ctx
						child.WithBatchCallback(func(int) { stop(process.ErrPipelineStopped) })
					}

					_, err := d.Call(proc)
					switch {
					case outcome.edgeErr != nil:
						require.ErrorIs(t, err, reg.Err())
					case outcome.stop:
						err, _ = process.NormalizePipelineRunError(err, proc.Ctx, queryCtx)
						require.NoError(t, err)
					default:
						require.NoError(t, err)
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
					}
				})
			}
		})
	}
}
