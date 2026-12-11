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

package hashbuild

import (
	"context"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

const hugePagesTestRows = 300_000 // enough for cell blocks of 4 MiB

func liveMappings() int {
	n, _ := mpool.MappedRegions()
	return n
}

func setHugePages(proc *process.Process, on bool) {
	proc.SetResolveVariableFunc(func(name string, _, _ bool) (interface{}, error) {
		if name == process.EnableHugePagesVariable && on {
			return int8(1), nil
		}
		return int8(0), nil
	})
}

// sendDistinctKeys sends rows distinct BIGINT keys, then (with end) the end
// of the input, from a goroutine: the receiver's channel holds few batches.
func sendDistinctKeys(t *testing.T, tc buildTestCase, rows int, end bool, cancel context.CancelFunc) <-chan struct{} {
	done := make(chan struct{})
	t.Cleanup(func() {
		cancel()
		<-done
	})
	go func() {
		defer close(done)
		for start := 0; start < rows; start += 8192 {
			n := min(8192, rows-start)
			vec := vector.NewVec(types.T_int64.ToType(), tc.proc.Mp())
			for i := range n {
				if err := vector.AppendFixed(vec, int64(start+i)*7919, false, tc.proc.Mp()); err != nil {
					vec.Free(tc.proc.Mp())
					t.Error(err)
					cancel()
					return
				}
			}
			bat := batch.NewWithSize(1)
			bat.Vecs[0] = vec
			bat.SetRowCount(n)
			select {
			case tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(bat, nil, tc.proc.Mp()):
			case <-tc.proc.Ctx.Done():
				bat.Clean(tc.proc.Mp())
				return
			}
		}
		if end {
			if !tc.proc.Reg.MergeReceivers[0].TrySendEnd() {
				t.Error("could not publish input end")
				cancel()
			}
		}
	}()
	return done
}

func newHugePagesTestCase(t *testing.T) (buildTestCase, context.CancelFunc) {
	tc := newTestCase(t, []types.Type{types.T_int64.ToType()},
		[]*plan.Expr{newExpr(0, types.T_int64.ToType())})
	var cancel context.CancelFunc
	tc.proc.Ctx, cancel = context.WithCancel(tc.proc.Ctx)
	t.Cleanup(cancel)
	tc.proc.Reg.MergeReceivers[0].Ch2 = make(chan process.PipelineSignal, 4)
	require.NoError(t, tc.marg.Prepare(tc.proc))
	require.NoError(t, tc.arg.Prepare(tc.proc))
	tc.arg.SetChildren([]vm.Operator{tc.marg})
	return tc, cancel
}

// cancelBeforeSecondCall cancels after one input batch has been processed, at
// the boundary between HashBuild's cancellation check and its next child call.
type cancelBeforeSecondCall struct {
	vm.Operator
	cancel context.CancelFunc
	called bool
}

func (child *cancelBeforeSecondCall) Call(proc *process.Process) (vm.CallResult, error) {
	if child.called {
		child.cancel()
	}
	child.called = true
	return child.Operator.Call(proc)
}

// A published join map holds mapped blocks until the board is reset or
// drained, including after cancellation. Cancellation before input ends is a
// separate path: the hash map has not yet been built.
func TestHashBuildHugePagesReleasedOnEveryExit(t *testing.T) {
	for _, exit := range []string{"off", "reset", "terminal-drain", "canceled-after-map"} {
		t.Run(exit, func(t *testing.T) {
			if mpool.HugePageSize() == 0 {
				t.Skip("no transparent huge pages on this host")
			}
			tc, cancel := newHugePagesTestCase(t)
			setHugePages(tc.proc, exit != "off")
			base := liveMappings()
			done := sendDistinctKeys(t, tc, hugePagesTestRows, true, cancel)
			result, err := vm.Exec(tc.arg, tc.proc)
			if err != nil {
				cancel()
			}
			<-done
			mapped := liveMappings()
			cleanupErr := err
			if exit == "canceled-after-map" && err == nil {
				cancel()
				cleanupErr = context.Canceled
			}
			if cleanupErr != nil {
				tc.proc.Reg.MergeReceivers[0].TrySendEnd()
			}

			pipelineFailed := exit == "terminal-drain" || cleanupErr != nil
			tc.arg.Free(tc.proc, pipelineFailed, cleanupErr)
			tc.marg.Reset(tc.proc, pipelineFailed, cleanupErr)
			tc.marg.Free(tc.proc, pipelineFailed, cleanupErr)
			if exit == "terminal-drain" || exit == "canceled-after-map" || err != nil {
				tc.proc.GetMessageBoard().CloseAndDrain()
			} else {
				tc.proc.GetMessageBoard().Reset()
			}
			require.NoError(t, err)
			require.Equal(t, vm.ExecStop, result.Status)
			if exit == "off" {
				require.Equal(t, base, mapped)
			} else {
				require.Greater(t, mapped, base, "the published map holds mapped blocks")
			}
			require.Equal(t, base, liveMappings())
			require.Zero(t, tc.proc.Mp().CurrNB())
		})
	}
	t.Run("canceled", func(t *testing.T) {
		tc, cancel := newHugePagesTestCase(t)
		setHugePages(tc.proc, true)
		base := liveMappings()
		done := sendDistinctKeys(t, tc, 1, false, cancel)
		<-done
		tc.arg.SetChildren([]vm.Operator{&cancelBeforeSecondCall{Operator: tc.marg, cancel: cancel}})

		// If a regression prevents cancellation from waking Merge, publish an end
		// only as a hang guard. Firing the guard is always a test failure.
		guardFired := make(chan struct{})
		guard := time.AfterFunc(time.Minute, func() {
			tc.proc.Reg.MergeReceivers[0].TrySendEnd()
			close(guardFired)
		})
		defer guard.Stop()
		_, err := vm.Exec(tc.arg, tc.proc)
		timedOut := !guard.Stop()
		if timedOut {
			<-guardFired
		}
		rows := tc.arg.ctr.hashmapBuilder.InputBatchRowCount
		// The canceled input deliberately had no end signal. Publish it only
		// after Call returns so Reset can release the receiver's current batch.
		tc.proc.Reg.MergeReceivers[0].TrySendEnd()
		tc.arg.Free(tc.proc, true, err)
		tc.marg.Reset(tc.proc, true, err)
		tc.marg.Free(tc.proc, true, err)
		tc.proc.GetMessageBoard().CloseAndDrain()
		require.False(t, timedOut, "cancellation did not wake the child receiver")
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, 1, rows)
		require.Equal(t, base, liveMappings())
		require.Zero(t, tc.proc.Mp().CurrNB())
	})
}
