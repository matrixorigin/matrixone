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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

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
