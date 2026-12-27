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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/connector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/merge"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/mergecte"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// In the outer loop of a nested CTE the initial term is a streaming
// consumer, and can fail after sending rows to the loop. Only step 0
// has an ordered, non-feedback edge to the loop.
func newRecursiveAnchorFixture(t *testing.T, withConnector bool) (*Compile, *process.WaitRegister) {
	t.Helper()
	c := NewMockCompile(t)
	t.Cleanup(c.proc.Free)
	state := newRecursiveRetirementState(&plan.Query{
		Steps: []int32{0, 2, 4},
		Nodes: []*plan.Node{
			{NodeType: plan.Node_SINK, Children: []int32{1}},
			{NodeType: plan.Node_VALUE_SCAN},
			{NodeType: plan.Node_SINK, RecursiveCte: true, Children: []int32{3}},
			{NodeType: plan.Node_RECURSIVE_SCAN, SourceStep: []int32{2}},
			{NodeType: plan.Node_SINK, RecursiveSink: true, Children: []int32{5}},
			{NodeType: plan.Node_RECURSIVE_CTE, SourceStep: []int32{0, 1}},
		},
	})
	c.recursiveRetirement = state
	edge := process.NewPipelineEdge(1, 1)
	t.Cleanup(func() { edge.ResetForReuse(1, 1) })
	for i := 0; i < 3; i++ {
		root := newScope(Merge)
		root.Proc = c.proc.NewNoContextChildProc(0)
		root.Proc.BuildPipelineContext(c.proc.GetTopContext())
		c.scopes = append(c.scopes, root)
	}
	t.Cleanup(func() { ReleaseScopes(c.scopes) })
	sender := constructDispatchLocal(true, true, false, false, []*process.WaitRegister{edge})
	sender.PreserveQueuedPrefixOnError = true
	c.scopes[0].RootOp = sender
	if withConnector {
		parent := c.scopes[0]
		reg := process.NewPipelineEdge(1, 1)
		parent.Proc.Reg.MergeReceivers = []*process.WaitRegister{reg}
		child := newScope(Normal)
		child.Proc = parent.Proc.NewContextChildProc(0)
		child.Proc.BuildPipelineContext(parent.Proc.Ctx)
		conn := connector.NewArgument().WithReg(reg)
		conn.PreserveQueuedPrefixOnError = true
		child.RootOp = conn
		parent.PreScopes = []*Scope{child}
	}
	c.scopes[2].Proc.Reg.MergeReceivers = []*process.WaitRegister{edge}
	for i := range c.scopes {
		state.recordStepScopes(int32(i), c.scopes[i:i+1])
	}
	return c, edge
}

func TestRecursiveAnchorOrderedFailure(t *testing.T) {
	c, edge := newRecursiveAnchorFixture(t, false)
	anchor, member, loop := c.scopes[0], c.scopes[1], c.scopes[2]
	retire := c.recursiveRetirement.registerConsumer(2)

	input := merge.NewArgument().WithPartial(0, 1)
	op := mergecte.NewArgument().WithNodeCnt(1)
	op.AppendChild(input)
	loop.RootOp = op
	require.NoError(t, input.Prepare(loop.Proc))
	require.NoError(t, op.Prepare(loop.Proc))
	defer func() {
		op.Reset(loop.Proc, true, nil)
		op.Free(loop.Proc, true, nil)
		input.Reset(loop.Proc, true, nil)
		input.Free(loop.Proc, true, nil)
	}()
	// Deterministically stop between receiving row 2 and forwarding it.
	// Row 3 occupies the only buffer slot, so the terminal can only be
	// recovered through the register's durable state.
	send := func(n int8) {
		t.Helper()
		require.True(t, edge.SendDataDirect(anchor.Proc.Ctx, newLazyUnionAllInt8Batch(c, n), c.proc.Mp()))
	}
	receive := func(n int8) {
		t.Helper()
		result, err := vm.Exec(op, loop.Proc)
		require.NoError(t, err)
		require.NotNil(t, result.Batch)
		require.Equal(t, []int8{n}, vector.MustFixedColWithTypeCheck[int8](result.Batch.Vecs[0]))
	}
	send(1)
	receive(1)
	send(2)
	receive(2)
	send(3)
	failure := moerr.NewCheckRecursiveLevel(anchor.Proc.Ctx)
	anchor.RootOp.Reset(anchor.Proc, true, failure)
	require.ErrorIs(t, edge.Err(), failure)
	anchor.cancelProducerOnError(failure)
	require.ErrorIs(t, context.Cause(anchor.Proc.Ctx), failure)
	require.NoError(t, loop.Proc.Ctx.Err())
	require.NoError(t, member.Proc.Ctx.Err())

	// If the reader asks for more, it must get the whole prefix followed
	// by the original failure. Reader retirement still owns the group.
	receive(3)
	_, err := vm.Exec(op, loop.Proc)
	require.ErrorIs(t, process.UnwrapPipelineFailure(err), failure)
	retire()
	require.ErrorIs(t, context.Cause(loop.Proc.Ctx), process.ErrPipelineStopped)
	require.ErrorIs(t, context.Cause(member.Proc.Ctx), process.ErrPipelineStopped)
}

func TestRecursiveAnchorSingleInputFailure(t *testing.T) {
	c, edge := newRecursiveAnchorFixture(t, true)
	anchor, loop := c.scopes[0], c.scopes[2]
	child := anchor.PreScopes[0]
	failure := moerr.NewCheckRecursiveLevel(child.Proc.Ctx)
	child.RootOp.Reset(child.Proc, true, failure)
	anchor.handlePreScopeError(c, child, true, failure)
	require.ErrorIs(t, context.Cause(child.Proc.Ctx), failure)
	require.ErrorIs(t, anchor.Proc.Reg.MergeReceivers[0].Err(), failure)
	require.NoError(t, anchor.Proc.Ctx.Err())
	require.NoError(t, loop.Proc.Ctx.Err())
	require.NoError(t, edge.Err())
}

func TestRecursiveAnchorFailureNeedsPublishedError(t *testing.T) {
	for _, tc := range []struct {
		name     string
		failStep int
		publish  func(*process.WaitRegister, error)
	}{
		{"no terminal", 0, nil},
		{"end", 0, func(e *process.WaitRegister, _ error) { e.SendEnd() }},
		{"abort", 0, func(e *process.WaitRegister, err error) { e.Abort(err) }},
		{"feedback member", 1, func(e *process.WaitRegister, err error) { e.SendError(err) }},
		{"loop", 2, func(e *process.WaitRegister, err error) { e.SendError(err) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, edge := newRecursiveAnchorFixture(t, false)
			err := moerr.NewCheckRecursiveLevel(c.proc.Ctx)
			if tc.publish != nil {
				tc.publish(edge, err)
			}
			c.scopes[tc.failStep].cancelProducerOnError(err)
			for _, s := range c.scopes {
				require.ErrorIs(t, context.Cause(s.Proc.Ctx), err)
			}
		})
	}
}

func TestRecursiveCTENestedAnchorDemand(t *testing.T) {
	const nested = `WITH RECURSIVE
c1(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c1 WHERE n < 10000),
c2(n) AS (SELECT n FROM c1 UNION ALL SELECT n + 100 FROM c2 WHERE n < 300)
SELECT n FROM c2 `
	rows, facts, err := compileAndRunRecursiveSQL(t, nested+"LIMIT 3", 2)
	require.NoError(t, err)
	require.Equal(t, []string{"1", "2", "3"}, rows)
	require.Zero(t, facts.remaining)
	_, _, err = compileAndRunRecursiveSQL(t, nested+"LIMIT 4", 2)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrCheckRecursiveLevel), "got %v", err)

	const invalid = `WITH RECURSIVE
c1(n) AS (SELECT 1 UNION ALL SELECT CAST(IF(n = 2, 'bad_anchor', n + 1) AS BIGINT) FROM c1 WHERE n < 10),
c2(n) AS (SELECT n FROM c1 UNION ALL SELECT n + 100 FROM c2 WHERE n < 300)
SELECT n FROM c2 `
	rows, _, err = compileAndRunRecursiveSQL(t, invalid+"LIMIT 2", 10)
	require.NoError(t, err)
	require.Equal(t, []string{"1", "2"}, rows)
	_, _, err = compileAndRunRecursiveSQL(t, invalid+"LIMIT 3", 10)
	require.ErrorContains(t, err, "bad_anchor")
}
