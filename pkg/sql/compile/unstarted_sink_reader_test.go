// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package compile

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/connector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/dispatch"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/merge"
	"github.com/matrixorigin/matrixone/pkg/sql/internal/materialized"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const sinkTestTimeout = 20 * time.Second

// sinkReader returns a scope that reads edge as a sink scan does.
func sinkReader(c *Compile, edge *process.WaitRegister) *Scope {
	scope := newLazyUnionAllLeaf(c, merge.NewArgument().WithSinkScan(true))
	scope.Proc.Reg.MergeReceivers = []*process.WaitRegister{edge}
	return scope
}

// runSink plays the other step: it sends every batch to all readers in turn, as
// a recursive CTE does, and then ends. The result says whether all were sent.
func runSink(c *Compile, batches int, edges ...*process.WaitRegister) <-chan bool {
	sent := make(chan bool, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), sinkTestTimeout)
		defer cancel()
		ok := true
		for i := 0; ok && i < batches; i++ {
			for _, edge := range edges {
				ok = ok && edge.SendDataDirect(ctx, newLazyUnionAllInt8Batch(c, 1), c.proc.Mp())
			}
		}
		for _, edge := range edges {
			edge.SendEnd()
		}
		sent <- ok
	}()
	return sent
}

func mergeRunInTime(t *testing.T, c *Compile, s *Scope) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- s.MergeRun(c) }()
	select {
	case err := <-done:
		return err
	case <-time.After(sinkTestTimeout):
		t.Fatal("the scope did not return")
		return nil
	}
}

// A scope that was stopped before it started still receives what another step
// sends to its sink scans, in every run of a prepared statement. After a failure
// it receives nothing: the query cancels the step, which must not run on.
func TestStoppedUnstartedScopeReceivesFromSink(t *testing.T) {
	failure := moerr.NewInternalErrorNoCtx("failed sibling")
	for _, cause := range []error{process.ErrPipelineStopped, failure} {
		t.Run(cause.Error(), func(t *testing.T) {
			c := newLazyUnionAllTestCompile(t)
			edges := []*process.WaitRegister{process.NewPipelineEdge(1, 0), process.NewPipelineEdge(1, 0)}
			root := newLazyUnionAllLeaf(c, merge.NewArgument())
			root.Magic, root.ConcurrentPreScopes = Merge, true
			root.Proc = c.proc.NewNoContextChildProc(1)
			// Two readers of one sink, both below the scope that is retired.
			branch := newLazyUnionAllLeaf(c, colexec.NewMockOperator())
			branch.setRootOperator(connector.NewArgument().WithReg(root.Proc.Reg.MergeReceivers[0]))
			branch.PreScopes = []*Scope{sinkReader(c, edges[0]), sinkReader(c, edges[1])}
			root.PreScopes = []*Scope{branch}
			c.scopes = []*Scope{root}

			for range 2 {
				for _, edge := range edges {
					edge.ResetTerminalStateForReuse()
				}
				root.Proc.Reg.MergeReceivers[0].ResetTerminalStateForReuse()
				c.InitPipelineContextToExecuteQuery()
				root.Proc.Cancel(cause)
				if cause == failure {
					require.ErrorIs(t, mergeRunInTime(t, c, root), failure)
					require.True(t, edges[0].SendDataDirect(context.Background(), batch.NewWithSize(0), c.proc.Mp()))
					require.Len(t, edges[0].Ch2, 1)
					continue
				}
				sent := runSink(c, 5, edges...)
				require.NoError(t, mergeRunInTime(t, c, root))
				require.True(t, <-sent)
				require.Empty(t, edges[0].Ch2)
				require.Empty(t, edges[1].Ch2)
			}
			edges[0].ResetTerminalStateForReuse()
			freeLazyUnionAllTestScope(c, root)
		})
	}
}

// The failure of another branch must not wait for the sink's step, which may run
// for long. It cancels the step, so that no later error of the step comes first.
func TestFailureCancelsStepOfStoppedReader(t *testing.T) {
	c := newLazyUnionAllTestCompile(t)
	edge := process.NewPipelineEdge(1, 0)
	limited := c.compileUnionAll(&planpb.Node{}, []*Scope{newLazyUnionAllLeaf(c, colexec.NewMockOperator())},
		[]*Scope{sinkReader(c, edge)}, true)[0]
	received := make(chan struct{})
	failing := newLazyUnionAllLeaf(c, colexec.NewMockOperator().
		WithBatchs([]*batch.Batch{newLazyUnionAllInt8Batch(c, 1)}).
		WithBatchCallback(func(int) {
			<-received
			panic("failed branch")
		}))
	root := c.compileUnionAll(&planpb.Node{}, []*Scope{limited}, []*Scope{failing}, false)[0]
	step := &Scope{Proc: c.proc.NewNoContextChildProc(0)}
	c.scopes = []*Scope{step, root}
	c.InitPipelineContextToExecuteQuery()
	step.Proc.BuildPipelineContext(c.proc.Ctx)
	limited.Proc.Cancel(process.ErrPipelineStopped)

	// The step shows that its reader receives, and then runs until it is canceled.
	go func() {
		for range 3 {
			edge.SendDataDirect(step.Proc.Ctx, batch.NewWithSize(0), c.proc.Mp())
		}
		close(received)
		<-step.Proc.Ctx.Done()
		edge.SendError(context.Cause(step.Proc.Ctx))
	}()
	require.ErrorContains(t, mergeRunInTime(t, c, root), "failed branch")
	require.ErrorContains(t, context.Cause(step.Proc.Ctx), "failed branch")
	c.scopes = []*Scope{root}
	freeLazyUnionAllTestScope(c, root)
}

// A step that panics still ends the edges of its readers, so the scope that was
// stopped before its reader started returns, and the query reports the panic.
func TestPanickedStepEndsStoppedReader(t *testing.T) {
	c := newLazyUnionAllTestCompile(t)
	edge := process.NewPipelineEdge(1, 0)
	root := c.compileUnionAll(&planpb.Node{}, []*Scope{newLazyUnionAllLeaf(c, colexec.NewMockOperator())},
		[]*Scope{sinkReader(c, edge)}, true)[0]
	step := newLazyUnionAllLeaf(c, colexec.NewMockOperator().
		WithBatchs([]*batch.Batch{newLazyUnionAllInt8Batch(c, 1)}).
		WithBatchCallback(func(int) { panic("failed step") }))
	send := dispatch.NewArgument()
	send.FuncId = dispatch.SendToAllLocalFunc
	send.LocalRegs = []*process.WaitRegister{edge}
	step.setRootOperator(send)
	c.scopes = []*Scope{step, root}
	c.InitPipelineContextToExecuteQuery()
	root.Proc.Cancel(process.ErrPipelineStopped)

	failed := make(chan error, 1)
	go func() { failed <- step.MergeRun(c) }()
	_ = mergeRunInTime(t, c, root)
	require.ErrorContains(t, <-failed, "failed step")
	step.FreeOperator(c)
	step.release()
	freeLazyUnionAllTestScope(c, root)
}

// After a LIMIT stopped a lazy UNION ALL, a branch that had started and reads the
// sink waits for the end of its step, which sends to the unstarted branches too.
func TestLazyUnionAllReceivesForUnstartedBranches(t *testing.T) {
	c := newLazyUnionAllTestCompile(t)
	edges := make([]*process.WaitRegister, 0, 3)
	readers := make([]*Scope, 0, 3)
	for range 3 {
		edges = append(edges, process.NewPipelineEdge(1, 0))
		readers = append(readers, sinkReader(c, edges[len(edges)-1]))
	}
	rest := c.compileUnionAll(&planpb.Node{}, readers[1:2], readers[2:], true)
	root := c.compileUnionAll(&planpb.Node{}, readers[:1], rest, true)[0]
	c.scopes = []*Scope{root}
	c.InitPipelineContextToExecuteQuery()
	// The first branch runs when the LIMIT stops the union.
	sent := make(chan bool, 1)
	go func() {
		first := edges[0]
		ok := first.SendDataDirect(context.Background(), newLazyUnionAllInt8Batch(c, 1), c.proc.Mp())
		ok = ok && first.SendDataDirect(context.Background(), newLazyUnionAllInt8Batch(c, 1), c.proc.Mp())
		root.Proc.Cancel(process.ErrPipelineStopped)
		sent <- ok && <-runSink(c, 5, edges...)
	}()
	require.NoError(t, mergeRunInTime(t, c, root))
	require.True(t, <-sent)
	freeLazyUnionAllTestScope(c, root)
}

// If no started branch reads a sink, the unstarted ones receive only after the
// started ones have ended: one of those can still fail after the LIMIT, and then
// the sink's step must not have run on.
func TestLazyBranchFailureReceivesNothingFromSink(t *testing.T) {
	for _, fails := range []bool{false, true} {
		c := newLazyUnionAllTestCompile(t)
		edge := process.NewPipelineEdge(1, 0)
		received, finished := make(chan struct{}), make(chan bool, 1)
		early := false
		var root *Scope
		first := colexec.NewMockOperator().WithBatchs([]*batch.Batch{newLazyUnionAllInt8Batch(c, 1)}).
			WithBatchCallback(func(int) {
				root.Proc.Cancel(process.ErrPipelineStopped)
				select {
				case <-received:
					early = true
				case <-time.After(200 * time.Millisecond):
				}
				if fails {
					panic("failed branch")
				}
			})
		root = c.compileUnionAll(&planpb.Node{}, []*Scope{newLazyUnionAllLeaf(c, first)}, []*Scope{sinkReader(c, edge)}, true)[0]
		c.scopes = []*Scope{root}
		c.InitPipelineContextToExecuteQuery()
		ctx, cancel := context.WithTimeout(context.Background(), sinkTestTimeout)
		go func() {
			// The edge holds one batch, so a second one shows that it was read.
			ok := edge.SendDataDirect(ctx, batch.NewWithSize(0), c.proc.Mp()) &&
				edge.SendDataDirect(ctx, batch.NewWithSize(0), c.proc.Mp())
			if ok {
				close(received)
			}
			edge.SendEnd()
			finished <- ok
		}()
		err := mergeRunInTime(t, c, root)
		if fails {
			cancel() // the query cancels the sink's step
			require.ErrorContains(t, err, "failed branch")
		} else {
			require.NoError(t, err)
		}
		require.Equal(t, !fails, <-finished)
		cancel()
		require.False(t, early)
		freeLazyUnionAllTestScope(c, root)
	}
}

func TestReadsRunningSink(t *testing.T) {
	op := merge.NewArgument()
	defer op.Release()
	require.False(t, readsRunningSink(op))
	op.WithSinkScan(true)
	require.True(t, readsRunningSink(op))
	op.MaterializedSource = materialized.NewSource(1)
	require.False(t, readsRunningSink(op))
}
