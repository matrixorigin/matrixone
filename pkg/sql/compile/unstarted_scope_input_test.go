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

package compile

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/connector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/merge"
	"github.com/matrixorigin/matrixone/pkg/sql/internal/materialized"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// A scope that is canceled before it starts must still receive what another
// step sends to it: that step is not canceled with it, and one of its other
// readers may need the rest of its rows.
func TestCanceledUnstartedScopeDrainsOtherStep(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	proc := testutil.NewProcess(t)
	proc.BuildPipelineContext(ctx)

	edge := process.NewPipelineEdge(1, 0)
	edge.CrossStep = true
	readerProc := proc.NewContextChildProc(0)
	readerProc.Reg.MergeReceivers = []*process.WaitRegister{edge}
	parentProc := proc.NewContextChildProc(1)
	output := connector.NewArgument().WithReg(parentProc.Reg.MergeReceivers[0])
	defer output.Release()
	input := merge.NewArgument()
	defer input.Release()
	output.AppendChild(input)
	// The reader is below the scope that is retired, as below a join.
	branch := &Scope{Magic: Merge, Proc: proc.NewContextChildProc(0), RootOp: colexec.NewMockOperator(),
		PreScopes: []*Scope{{Magic: Merge, Proc: readerProc, RootOp: output}}}
	root := merge.NewArgument()
	defer root.Release()
	parent := &Scope{Magic: Merge, Proc: parentProc, RootOp: root, PreScopes: []*Scope{branch}, ConcurrentPreScopes: true}
	parentProc.Cancel(process.ErrPipelineStopped)

	const batches = 5
	sent := make(chan int, 1)
	go func() {
		n := 0
		for n < batches && edge.SendDataDirect(ctx, batch.NewWithSize(0), proc.Mp()) {
			n++
		}
		edge.SendEnd()
		sent <- n
	}()
	_ = parent.MergeRun(&Compile{proc: proc})

	select {
	case n := <-sent:
		require.Equal(t, batches, n)
	default:
		t.Fatal("the scope returned before the other step ended")
	}
}

// A failed step may never end its edges. The drain must not wait for it.
func TestCrossStepDrainStopsForFailedStep(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.BuildPipelineContext(context.Background())
	input := merge.NewArgument()
	defer input.Release()
	reader := &Scope{Proc: proc.NewContextChildProc(1), RootOp: input}
	reader.Proc.Reg.MergeReceivers[0].CrossStep = true

	var failed atomic.Bool
	var drains sync.WaitGroup
	reader.drainCrossStepInputs(&drains, failed.Load)
	done := make(chan struct{})
	go func() {
		drains.Wait()
		close(done)
	}()
	select {
	case <-done:
		t.Fatal("the drain ended before the step ended or failed")
	case <-time.After(50 * time.Millisecond):
	}
	failed.Store(true)
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("the drain waits for a failed step")
	}
}

func TestCrossStepInputs(t *testing.T) {
	proc := testutil.NewProcess(t)
	scope := func(crossStep bool, source *materialized.Source, pre ...*Scope) *Scope {
		p := proc.NewContextChildProc(1)
		p.Reg.MergeReceivers[0].CrossStep = crossStep
		op := merge.NewArgument()
		op.MaterializedSource = source
		t.Cleanup(op.Release)
		return &Scope{Proc: p, RootOp: op, PreScopes: pre}
	}
	step := scope(true, nil)
	// An edge inside the tree is retired with its sender, and nothing is sent
	// on the edge of a materialized reader.
	root := scope(false, nil, step, scope(true, materialized.NewSource(1)), nil)
	inputs := root.crossStepInputs(nil)
	require.Len(t, inputs, 1)
	require.Same(t, step.Proc.Reg.MergeReceivers[0], inputs[0])
}
