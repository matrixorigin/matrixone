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
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/connector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/merge"
	"github.com/matrixorigin/matrixone/pkg/sql/internal/materialized"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// A scope that is canceled before it starts must still receive what another
// step sends to it: that step is not canceled with it, and one of its other
// readers may need the rest of its rows. After a failure nothing is received:
// the query cancels the step, which must not run on and fail first.
func TestCanceledUnstartedScopeDrainsOtherStep(t *testing.T) {
	failure := moerr.NewInternalErrorNoCtx("failed sibling")
	for _, cause := range []error{process.ErrPipelineStopped, failure} {
		t.Run(cause.Error(), func(t *testing.T) {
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
			parentProc.Cancel(cause)

			// The step sends nothing before the scope has returned.
			c := &Compile{proc: proc}
			err := parent.MergeRun(c)
			if cause == failure {
				require.ErrorIs(t, err, failure)
				edge.SendEnd()
				c.crossStepDrains.Wait()
				require.Len(t, edge.Ch2, 1)
				return
			}

			const batches = 5
			for range batches {
				require.True(t, edge.SendDataDirect(ctx, batch.NewWithSize(0), proc.Mp()))
			}
			edge.SendEnd()
			c.crossStepDrains.Wait()
			require.Empty(t, edge.Ch2)
		})
	}
}

// A step that panicked never ends its edges. The drain must not wait for it
// once all steps have returned.
func TestCrossStepDrainStopsAfterAllSteps(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.BuildPipelineContext(context.Background())
	input := merge.NewArgument()
	defer input.Release()
	reader := &Scope{Proc: proc.NewContextChildProc(1), RootOp: input}
	reader.Proc.Reg.MergeReceivers[0].CrossStep = true

	c := &Compile{proc: proc}
	c.drainCrossStepInputs(reader)
	done := make(chan struct{})
	go func() {
		c.crossStepDrains.Wait()
		close(done)
	}()
	select {
	case <-done:
		t.Fatal("the drain ended before the step ended or returned")
	case <-time.After(50 * time.Millisecond):
	}
	c.stepsReturned.Store(true)
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("the drain waits for a step that returned")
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

// A branch of a lazy UNION ALL can fail after a LIMIT has stopped the union. The
// branch that never started then needs no drain: it would let the other step run
// on, and an error of that step could replace the one of the branch.
func TestLazyBranchFailureDrainsNoOtherStep(t *testing.T) {
	for _, fails := range []bool{false, true} {
		t.Run(fmt.Sprintf("fails=%t", fails), func(t *testing.T) {
			c := newLazyUnionAllTestCompile(t)
			edge := process.NewPipelineEdge(1, 0)
			edge.CrossStep = true
			reader := newLazyUnionAllLeaf(c, merge.NewArgument())
			reader.Proc.Reg.MergeReceivers = []*process.WaitRegister{edge}
			var root *Scope
			first := colexec.NewMockOperator().WithBatchs([]*batch.Batch{newLazyUnionAllInt8Batch(c, 1)}).
				WithBatchCallback(func(int) {
					root.Proc.Cancel(process.ErrPipelineStopped)
					if fails {
						panic("failed branch")
					}
				})
			root = c.compileUnionAll(&planpb.Node{}, []*Scope{newLazyUnionAllLeaf(c, first)}, []*Scope{reader}, true)[0]
			c.scopes = []*Scope{root}
			c.InitPipelineContextToExecuteQuery()

			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			require.True(t, edge.SendDataDirect(ctx, batch.NewWithSize(0), c.proc.Mp()))
			err := root.MergeRun(c)
			if fails {
				require.ErrorContains(t, err, "failed branch")
			} else {
				require.NoError(t, err)
			}
			edge.SendEnd()
			c.crossStepDrains.Wait()
			require.Equal(t, fails, len(edge.Ch2) == 1)
			freeLazyUnionAllTestScope(c, root)
		})
	}
}
