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

package pipeline

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/connector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/dispatch"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/merge"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type resetOrderOperator struct {
	*colexec.MockOperator
	name       string
	order      *[]string
	resetFirst bool
}

var _ vm.Operator = (*resetOrderOperator)(nil)

func (op *resetOrderOperator) Reset(*process.Process, bool, error) {
	*op.order = append(*op.order, op.name)
}

func (op *resetOrderOperator) ResetBeforeChildren() bool {
	return op.resetFirst
}

func newResetOrderOperator(name string, order *[]string, resetFirst bool) *resetOrderOperator {
	return &resetOrderOperator{
		MockOperator: colexec.NewMockOperator(),
		name:         name,
		order:        order,
		resetFirst:   resetFirst,
	}
}

func TestResetOperatorTreeHonorsChildOwnerOrdering(t *testing.T) {
	var order []string
	root := newResetOrderOperator("root", &order, false)
	owner := newResetOrderOperator("owner", &order, true)
	leaf := newResetOrderOperator("leaf", &order, false)
	root.AppendChild(owner)
	owner.AppendChild(leaf)

	resetDone := make(map[vm.Operator]struct{})
	resetChildOwners(root, resetDone, nil, true, context.Canceled)
	resetOperatorTree(root, nil, resetDone, nil, true, context.Canceled)

	want := []string{"owner", "leaf", "root"}
	if len(order) != len(want) {
		t.Fatalf("unexpected reset order %v", order)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("unexpected reset order %v", order)
		}
	}
}

func TestCleanupInOrderReturnsWhenMergeEndSignalIsMissing(t *testing.T) {
	oldCleanupWaitTimeout := process.PipelineCleanupWaitTimeout
	oldSignalSendTimeout := process.PipelineSignalSendTimeout
	process.PipelineCleanupWaitTimeout = time.Second
	process.PipelineSignalSendTimeout = time.Second
	t.Cleanup(func() {
		process.PipelineCleanupWaitTimeout = oldCleanupWaitTimeout
		process.PipelineSignalSendTimeout = oldSignalSendTimeout
	})

	proc := process.NewTopProcess(context.Background(), mpool.MustNewZeroNoFixed(), nil, nil, nil, nil, nil, nil, nil, nil, nil)
	proc.BuildPipelineContext(context.Background())

	reg := &process.WaitRegister{Ch2: make(chan process.PipelineSignal, 1)}
	proc.Reg.MergeReceivers = []*process.WaitRegister{reg}

	mergeOp := merge.NewArgument()
	t.Cleanup(mergeOp.Release)

	connectorOp := connector.NewArgument().WithReg(reg)
	t.Cleanup(connectorOp.Release)
	connectorOp.AppendChild(mergeOp)
	if err := connectorOp.Prepare(proc); err != nil {
		t.Fatal(err)
	}

	p := New(0, nil, connectorOp)

	done := make(chan struct{})
	start := time.Now()
	go func() {
		p.Cleanup(proc, true, true, nil)
		close(done)
	}()

	select {
	case <-done:
		if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
			t.Fatalf("pipeline cleanup did not take the sender/receiver fast cleanup path, elapsed %s", elapsed)
		}
	case <-time.After(time.Second):
		t.Fatal("pipeline cleanup did not return after the merge cleanup timeout")
	}
}

// loopPipeline is a pipeline of a recursive loop: a dispatch that sends to
// the other pipelines of the loop over a merge of what they send to it. The
// RECURSIVE_CTE step's dispatch is the recursive sink; a member's is RecCTE.
func loopPipeline(t *testing.T, proc *process.Process, recCTE bool, sendTo []*process.WaitRegister) *Pipeline {
	mergeOp := merge.NewArgument()
	t.Cleanup(mergeOp.Release)
	dispatchOp := dispatch.NewArgument()
	t.Cleanup(dispatchOp.Release)
	dispatchOp.RecCTE, dispatchOp.RecSink = recCTE, !recCTE
	dispatchOp.FuncId = dispatch.SendToAllLocalFunc
	dispatchOp.LocalRegs = sendTo
	dispatchOp.AppendChild(mergeOp)
	if err := dispatchOp.Prepare(proc); err != nil {
		t.Fatal(err)
	}
	return New(0, nil, dispatchOp)
}

// A recursive member fails while another one still waits for the next round
// of the RECURSIVE_CTE step: the step must publish its end before it waits
// for its members, or it waits for the healthy one, which waits for it,
// until the cleanup timeout (#35708).
func TestLoopPipelinesPublishTheirEndBeforeTheyWait(t *testing.T) {
	oldCleanupWaitTimeout := process.PipelineCleanupWaitTimeout
	oldSignalSendTimeout := process.PipelineSignalSendTimeout
	process.PipelineCleanupWaitTimeout = 2 * time.Second
	process.PipelineSignalSendTimeout = 2 * time.Second
	t.Cleanup(func() {
		process.PipelineCleanupWaitTimeout = oldCleanupWaitTimeout
		process.PipelineSignalSendTimeout = oldSignalSendTimeout
	})

	mp := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	top := process.NewTopProcess(context.Background(), mp, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	top.BuildPipelineContext(context.Background())
	t.Cleanup(func() { top.Cancel(nil) })
	newProc := func(inputs int) *process.Process {
		proc := top.NewNoContextChildProc(inputs)
		proc.BuildPipelineContext(top.Ctx)
		return proc
	}
	step, failed, healthy := newProc(2), newProc(1), newProc(1)
	stepPipeline := loopPipeline(t, step, false, []*process.WaitRegister{failed.Reg.MergeReceivers[0], healthy.Reg.MergeReceivers[0]})
	failedPipeline := loopPipeline(t, failed, true, []*process.WaitRegister{step.Reg.MergeReceivers[0]})

	// Every worker ends before the operators are released, also when an
	// assertion fails: the blockers are released and the workers joined in a
	// cleanup that runs before those of the pipelines.
	stop := make(chan struct{})
	var workers sync.WaitGroup
	t.Cleanup(func() {
		close(stop)
		for _, reg := range []*process.WaitRegister{step.Reg.MergeReceivers[0], step.Reg.MergeReceivers[1],
			failed.Reg.MergeReceivers[0], healthy.Reg.MergeReceivers[0]} {
			reg.PublishTerminal(process.NewEndSignal())
		}
		workers.Wait()
	})
	run := func(work func()) {
		workers.Add(1)
		go func() {
			defer workers.Done()
			work()
		}()
	}

	// The healthy member sends its end only when the step has sent its own.
	run(func() {
		for {
			select {
			case signal := <-healthy.Reg.MergeReceivers[0].Ch2:
				if signal.EventType.IsTerminal() {
					step.Reg.MergeReceivers[1].PublishTerminal(process.NewEndSignal())
					return
				}
			case <-stop:
				return
			}
		}
	})

	// The failed member cleans up first; the step follows while it does.
	failure := moerr.NewInternalErrorNoCtx("member failed")
	start := time.Now()
	done := make(chan struct{}, 2)
	run(func() {
		failedPipeline.Cleanup(failed, true, false, failure)
		done <- struct{}{}
	})
	// The step cleans up once the failed member has published its end.
	select {
	case <-step.Reg.MergeReceivers[0].Done():
	case <-time.After(5 * time.Second):
		t.Fatal("the failed member did not publish its end")
	}
	run(func() {
		stepPipeline.Cleanup(step, true, false, failure)
		done <- struct{}{}
	})
	for range 2 {
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("the loop pipelines did not finish their cleanup")
		}
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("the loop pipelines waited %s for each other", elapsed)
	}
}
