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

package dispatch_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/connector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/dispatch"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/internal/testbatch"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/value_scan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type localSender interface {
	vm.Operator
	CleanupDeferredSpool()
	FinalizeDeferredSpool()
	SetAllocationAccount(*mpool.AllocationAccount) error
	ClearAllocationAccount(*mpool.AllocationAccount) error
}

// Exercise the actual operators with the same input and a saturated data
// channel. Publication can succeed even when no terminal fits in the queue.
func newLocalSender(t *testing.T, proc *process.Process, single, prefix bool, regs ...*process.WaitRegister) localSender {
	t.Helper()
	var op localSender
	if single {
		c := connector.NewArgument().WithReg(regs[0])
		c.PreserveQueuedPrefixOnError = prefix
		op = c
	} else {
		d := dispatch.NewArgument()
		d.FuncId = dispatch.SendToAllLocalFunc
		d.LocalRegs = regs
		d.PreserveQueuedPrefixOnError = prefix
		op = d
	}
	child := value_scan.NewArgument()
	t.Cleanup(func() {
		op.Free(proc, false, nil)
		op.Release()
		child.Free(proc, false, nil)
		child.Release()
		require.Zero(t, proc.Mp().CurrNB())
	})
	child.Batchs = []*batch.Batch{testbatch.Partition(42, proc.Mp())}
	require.NoError(t, child.Prepare(proc))
	op.AppendChild(child)
	return op
}

func TestLocalSpoolTerminal(t *testing.T) {
	producer := moerr.NewCheckRecursiveLevel(context.Background())
	prior := moerr.NewDuplicateEntryNoCtx("queued", "id")
	synthetic := process.ErrPipelineEndSignalDeliveryFailed
	for _, tc := range []struct {
		name                string
		recorded, cause     error
		prefix, cancelQuery bool
		wantRow             bool
		wantErr             error
	}{
		{name: "only delivery errors", recorded: errors.Join(synthetic, synthetic), cause: producer, wantErr: producer},
		{name: "joined error on end", recorded: errors.Join(synthetic, prior), wantErr: prior},
		{name: "joined error on failure", recorded: errors.Join(prior, synthetic), cause: producer, wantErr: prior},
		{name: "end", wantRow: true},
		{name: "end after error", recorded: prior, wantErr: prior},
		{name: "producer after synthetic", recorded: synthetic, cause: producer, wantErr: producer},
		{name: "synthetic after producer", recorded: prior, cause: synthetic, wantErr: prior},
		{name: "earlier failure", recorded: prior, cause: producer, wantErr: prior},
		{name: "ordinary error", cause: producer, wantErr: producer},
		{name: "recursive prefix", cause: producer, prefix: true, wantRow: true, wantErr: producer},
		{name: "query cancelled", cause: producer, prefix: true, cancelQuery: true, wantErr: producer},
	} {
		for _, name := range []string{"connector", "dispatch"} {
			t.Run(name+"/"+tc.name, func(t *testing.T) {
				proc := testutil.NewProcess(t)
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				proc.Base.GetContextBase().BuildQueryCtx(ctx)
				proc.BuildPipelineContext(ctx)
				reg := process.NewPipelineEdge(1, 1)
				op := newLocalSender(t, proc, name == "connector", tc.prefix, reg)
				require.NoError(t, op.Prepare(proc))
				_, err := op.Call(proc)
				require.NoError(t, err)
				require.Len(t, reg.Ch2, 1)
				if tc.recorded != nil {
					require.False(t, reg.TrySendError(tc.recorded))
				}
				if tc.cancelQuery {
					cancel()
				}
				op.Reset(proc, tc.cause != nil, tc.cause)
				op.CleanupDeferredSpool()
				if tc.recorded != nil {
					// Spool abort must not rewrite the edge's first cause.
					require.ErrorIs(t, reg.Err(), tc.recorded)
				}
				readCtx, stop := context.WithTimeout(context.Background(), 5*time.Second)
				defer stop()
				reader := process.InitPipelineSignalReceiver(readCtx, []*process.WaitRegister{reg})
				got, err := reader.GetNextBatch(nil)
				if tc.wantRow {
					require.NoError(t, err)
					require.NotNil(t, got)
					require.Equal(t, []int32{42, 42, 42}, vector.MustFixedColNoTypeCheck[int32](got.Vecs[0]))
					got, err = reader.GetNextBatch(nil)
				}
				require.Nil(t, got)
				require.ErrorIs(t, err, tc.wantErr)
				require.True(t, reader.WaitingEndWithTimeout(time.Second))
				op.FinalizeDeferredSpool()
			})
		}
	}
}

// A batch already handed to the reader survives abort. A recursive reader
// may instead retire without ever asking for its queued prefix. In both
// cases the statement account must reach zero at the join, not before it.
func TestLocalSpoolAccountHandoff(t *testing.T) {
	for _, name := range []string{"connector", "dispatch"} {
		for _, path := range []string{"held across abort", "unread prefix", "unread end"} {
			t.Run(name+"/"+path, func(t *testing.T) {
				proc := testutil.NewProcess(t)
				registry, err := mpool.NewAllocationAccountRegistry(1, 16)
				require.NoError(t, err)
				account, err := registry.Open(1 << 20)
				require.NoError(t, err)
				reg := process.NewPipelineEdge(1, 1)
				held := path == "held across abort"
				op := newLocalSender(t, proc, name == "connector", !held, reg)
				require.NoError(t, op.SetAllocationAccount(account))
				require.NoError(t, op.Prepare(proc))
				_, err = op.Call(proc)
				require.NoError(t, err)
				require.Positive(t, account.Snapshot().Used)
				var current *batch.Batch
				if held {
					// This reader stops without another GetNextBatch. The
					// joined owner must also reclaim the last current slot.
					signal := <-reg.Ch2
					current, err = signal.Action()
					require.NoError(t, err)
					require.NotNil(t, current)
				}
				var cause error
				if path != "unread end" {
					cause = moerr.NewCheckRecursiveLevel(proc.Ctx)
				}
				op.Reset(proc, cause != nil, cause)
				op.CleanupDeferredSpool()
				require.Positive(t, account.Snapshot().Used)
				if held {
					require.Equal(t, []int32{42, 42, 42}, vector.MustFixedColNoTypeCheck[int32](current.Vecs[0]))
				}
				// No reader can access the queue or the current batch now.
				require.NoError(t, op.ClearAllocationAccount(account))
				require.Zero(t, account.Snapshot().Used)
				op.FinalizeDeferredSpool()
				require.Zero(t, account.Seal().Used)
				_, err = registry.Finalize(account)
				require.NoError(t, err)
			})
		}
	}
}

func TestLocalSpoolPartialBroadcast(t *testing.T) {
	proc := testutil.NewProcess(t)
	first, second := process.NewPipelineEdge(1, 1), process.NewPipelineEdge(1, 1)
	regs := []*process.WaitRegister{first, second}
	op := newLocalSender(t, proc, false, true, regs...)
	require.NoError(t, op.Prepare(proc))
	_, err := op.Call(proc)
	require.NoError(t, err)
	// The missing first edge rules out preserving the broadcast prefix.
	// The second edge must still see the terminal and the queued slot must
	// resolve to the producer cause on *both* sides.
	regs[0] = nil
	cause := moerr.NewCheckRecursiveLevel(proc.Ctx)
	op.Reset(proc, true, cause)
	op.CleanupDeferredSpool()
	require.ErrorIs(t, second.Err(), cause)
	for _, reg := range []*process.WaitRegister{first, second} {
		require.Len(t, reg.Ch2, 1)
		signal := <-reg.Ch2
		b, err := signal.Action()
		require.Nil(t, b)
		require.ErrorIs(t, err, cause)
	}
	op.FinalizeDeferredSpool()
}
