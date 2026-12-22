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
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/connector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/dispatch"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashjoin"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/intersectall"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/loopjoin"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/merge"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/mergecte"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/mergerecursive"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/mergetop"
	"github.com/matrixorigin/matrixone/pkg/sql/internal/materialized"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

const probeErrorJoinTag = 41

// failingProbeOperator stands for a partial aggregate whose input is bad. With
// probed set it first sends rows and fails only after the join took them.
type failingProbeOperator struct {
	*colexec.MockOperator
	err    error
	probed chan struct{}
	sent   bool
}

func (op *failingProbeOperator) Call(proc *process.Process) (vm.CallResult, error) {
	if op.probed != nil {
		if !op.sent {
			op.sent = true
			result := vm.NewCallResult()
			result.Batch = testutil.NewBatch([]types.Type{types.T_int64.ToType()}, false, 1, proc.Mp())
			op.WithBatchs([]*batch.Batch{result.Batch}) // freed with the operator
			return result, nil
		}
		select {
		case <-op.probed:
		case <-proc.Ctx.Done():
			return vm.CancelResult, context.Cause(proc.Ctx)
		}
	}
	return vm.CancelResult, op.err
}

// endlessProbeOperator is a sibling partial aggregate that never finishes by
// itself.
type endlessProbeOperator struct{ *colexec.MockOperator }

func (op *endlessProbeOperator) Call(proc *process.Process) (vm.CallResult, error) {
	<-proc.Ctx.Done()
	return vm.CancelResult, proc.Ctx.Err()
}

// probedOperator sits between the join and its input and reports the first read
// of rows.
type probedOperator struct {
	*colexec.MockOperator
	probed chan struct{}
	once   sync.Once
}

func (op *probedOperator) Call(proc *process.Process) (vm.CallResult, error) {
	result, err := vm.ChildrenCall(op.GetChildren(0), proc, op.OpAnalyzer)
	if err == nil && result.Batch != nil {
		op.once.Do(func() { close(op.probed) })
	}
	return result, err
}

// lateBuildOperator publishes the join map only after the probe edge failed.
type lateBuildOperator struct {
	*colexec.MockOperator
	edge     *process.WaitRegister // nil: do not wait
	nonEmpty bool
	kill     context.CancelFunc // cancels the query instead of ending the build
}

func (op *lateBuildOperator) Call(proc *process.Process) (vm.CallResult, error) {
	for op.edge != nil && op.edge.Err() == nil && proc.Ctx.Err() == nil {
		time.Sleep(time.Millisecond)
	}
	if op.kill != nil {
		op.kill()
		<-proc.Ctx.Done()
		return vm.CancelResult, proc.Ctx.Err()
	}
	// Give a cancellation by the failed sibling the time to arrive first. The
	// correct outcome does not depend on this wait.
	select {
	case <-proc.Ctx.Done():
	case <-time.After(100 * time.Millisecond):
	}
	var jm *message.JoinMap
	if op.nonEmpty {
		jm = message.NewJoinMap(message.GroupSels{}, nil, nil, nil, nil, proc.Mp())
		jm.SetRowCount(1)
		jm.IncRef(1)
	}
	message.SendJoinMapResult(message.NewJoinMapResult(jm), probeErrorJoinTag, false, 0, proc.GetMessageBoard())
	return vm.CancelResult, nil
}

func newProbeErrorJoin(hash bool) vm.Operator {
	int64Type := []types.Type{types.T_int64.ToType()}
	col := func(rel int32) *plan.Expr {
		return &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_int64)},
			Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: rel}},
		}
	}
	result := []colexec.ResultPos{{Rel: 0, Pos: 0}}
	if hash {
		join := hashjoin.NewArgument()
		join.JoinType, join.JoinMapTag = plan.Node_INNER, probeErrorJoinTag
		join.EqConds = [][]*plan.Expr{{col(0)}, {col(1)}}
		join.LeftTypes, join.RightTypes, join.ResultCols = int64Type, int64Type, result
		return join
	}
	join := loopjoin.NewArgument()
	join.JoinType, join.JoinMapTag = plan.Node_INNER, probeErrorJoinTag
	join.LeftTypes, join.RightTypes, join.ResultCols = int64Type, int64Type, result
	return join
}

type probeErrorCase struct {
	hash     bool   // hash join, or loop join
	nonEmpty bool   // the build has rows
	err      error  // of the first partial aggregate
	probing  bool   // it fails after the join started to probe
	kill     bool   // the query is canceled while the build runs
	endless  bool   // a second partial aggregate runs until it is stopped
	input    string // how the scope reads its probe: a merge, or one of these
	second   bool   // the second input fails, not the first
}

const (
	probeByMerge        = ""
	probeByMergeTop     = "ordered merge top"
	probeByIntersectAll = "intersect all" // it reads its second input first
)

func setProbeErrorInput(root *Scope, input string) {
	switch input {
	case probeByMerge:
		root.setRootOperator(merge.NewArgument())
	case probeByMergeTop:
		col := &plan.Expr{Typ: plan.Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{}}}
		root.setRootOperator(mergetop.NewArgument().
			WithLimit(plan2.MakePlan2Uint64ConstExprWithType(1)).
			WithFs([]*plan.OrderBySpec{{Expr: col}}).
			WithOrderedStreams())
	case probeByIntersectAll:
		root.setRootOperator(merge.NewArgument().WithPartial(0, 1))
		op := intersectall.NewArgument()
		root.setRootOperator(op)
		op.AppendChild(merge.NewArgument().WithPartial(1, 2))
	}
}

func runProbeErrorScope(t *testing.T, tc probeErrorCase) error {
	c := newLazyUnionAllTestCompile(t)
	defer c.proc.Free()
	c.MessageBoard = message.NewMessageBoard()
	c.proc.SetMessageBoard(c.MessageBoard)
	defer c.MessageBoard.CloseAndDrain()

	leaf := func(op vm.Operator) *Scope {
		return &Scope{Magic: Normal, NodeInfo: engine.Node{Mcpu: 1}, Proc: c.proc.NewNoContextChildProc(0), RootOp: op}
	}
	probes := []vm.Operator{&failingProbeOperator{MockOperator: colexec.NewMockOperator(), err: tc.err}}
	if tc.endless {
		probes = append(probes, &endlessProbeOperator{MockOperator: colexec.NewMockOperator()})
	}
	if tc.second {
		slices.Reverse(probes)
	}
	root := &Scope{Magic: Merge, NodeInfo: engine.Node{Mcpu: 1}, Proc: c.proc.NewNoContextChildProc(len(probes))}
	for i, op := range probes {
		probe := leaf(op)
		probe.setRootOperator(connector.NewArgument().WithReg(root.Proc.Reg.MergeReceivers[i]))
		root.PreScopes = append(root.PreScopes, probe)
	}
	ctx, cancel := context.WithTimeout(c.proc.GetTopContext(), 30*time.Second)
	defer cancel()
	build := &lateBuildOperator{MockOperator: colexec.NewMockOperator(), nonEmpty: tc.nonEmpty}
	setProbeErrorInput(root, tc.input)
	if tc.probing {
		probed := make(chan struct{})
		probes[0].(*failingProbeOperator).probed = probed
		root.setRootOperator(&probedOperator{MockOperator: colexec.NewMockOperator(), probed: probed})
	} else {
		build.edge = root.Proc.Reg.MergeReceivers[0]
		if tc.second {
			build.edge = root.Proc.Reg.MergeReceivers[1]
		}
	}
	if tc.kill {
		build.kill = cancel
	}
	root.PreScopes = append(root.PreScopes, leaf(build))
	root.setRootOperator(newProbeErrorJoin(tc.hash))
	return mergeRunProbeErrorScope(t, c, root, ctx, tc.kill)
}

func mergeRunProbeErrorScope(t *testing.T, c *Compile, root *Scope, ctx context.Context, kill bool) error {
	c.scopes = []*Scope{root}
	c.hasMergeOp = true

	c.proc.ReplaceTopCtx(ctx)
	c.InitPipelineContextToExecuteQuery()
	require.NoError(t, c.ensureAllocationAccountLifecycle(func(mpool.AllocationAccountTerminalSnapshot) {}))
	_, err := c.beginAllocationAccountAttempt()
	require.NoError(t, err)
	runErr := root.MergeRun(c)
	if !kill {
		require.NoError(t, ctx.Err(), "the run must end by itself")
	}
	c.FreeOperator()
	require.NoError(t, c.finishAllocationAccountAttempt())
	return runErr
}

// A partial aggregate below a join starts before the build is known. Its
// failure counts only if the join reads its probe, as with one worker.
func TestProbeErrorWaitsForJoinBuild(t *testing.T) {
	bad := moerr.NewInvalidArgNoCtx("cast to int", "bad")
	for name, hash := range map[string]bool{"hash join": true, "loop join": false} {
		t.Run(name, func(t *testing.T) {
			run := func(tc probeErrorCase) error {
				tc.hash = hash
				return runProbeErrorScope(t, tc)
			}
			require.NoError(t, run(probeErrorCase{err: bad}), "an empty build skips the probe")
			require.NoError(t, run(probeErrorCase{err: bad, endless: true}), "the end of the join stops the other inputs")
			require.ErrorIs(t, run(probeErrorCase{err: bad, nonEmpty: true}), bad, "a build with rows reads the probe")
			require.ErrorIs(t, run(probeErrorCase{err: bad, nonEmpty: true, endless: true}), bad)
			if !hash { // the join map has no hash table to probe
				require.ErrorIs(t, run(probeErrorCase{err: bad, nonEmpty: true, probing: true}), bad, "an error during the probe")
			}
			require.ErrorIs(t, run(probeErrorCase{err: bad, kill: true, endless: true}), context.Canceled, "KILL QUERY during the build")
			for _, input := range []string{probeByMerge, probeByMergeTop, probeByIntersectAll} {
				for _, second := range []bool{false, true} {
					tc := probeErrorCase{err: bad, endless: true, input: input, second: second}
					require.NoError(t, run(tc), "%+v", tc)
					// The endless input ends only if the failure cancels it.
					tc.nonEmpty = true
					require.ErrorIs(t, run(tc), bad, "%+v", tc)
				}
			}
			for _, err := range []error{moerr.NewOOMNoCtx(), moerr.NewInternalErrorNoCtx("broken")} {
				require.ErrorIs(t, run(probeErrorCase{err: err}), err, "only value errors wait for the build")
			}
		})
	}
}

// failingBuildOperator is a build that tells its join about its failure before
// its own scope ends, as a hash build does.
type failingBuildOperator struct {
	*colexec.MockOperator
	err error
	tag int32
}

func (op *failingBuildOperator) Call(proc *process.Process) (vm.CallResult, error) {
	message.FinalizeJoinMapBuildError(proc.GetMessageBoard(), op.tag, false, 0, op.err)
	<-proc.Ctx.Done() // the join cancels the scope first
	return vm.CancelResult, op.err
}

// The outer join of this query reads a partial aggregate over an inner join. An
// empty outer build drops a failure of the inner probe, but one of the inner
// build fails the query, whether both joins run in one scope or in two.
func TestProbeErrorKeepsInnerBuildError(t *testing.T) {
	const innerTag = probeErrorJoinTag + 1
	bad := moerr.NewInvalidArgNoCtx("cast to int", "bad")
	run := func(t *testing.T, twoScopes, buildFails, nonEmpty bool) error {
		c := newLazyUnionAllTestCompile(t)
		defer c.proc.Free()
		c.MessageBoard = message.NewMessageBoard()
		c.proc.SetMessageBoard(c.MessageBoard)
		defer c.MessageBoard.CloseAndDrain()
		ctx, cancel := context.WithTimeout(c.proc.GetTopContext(), 30*time.Second)
		defer cancel()

		leaf := func(op vm.Operator) *Scope {
			return &Scope{Magic: Normal, NodeInfo: engine.Node{Mcpu: 1}, Proc: c.proc.NewNoContextChildProc(0), RootOp: op}
		}
		mergeScope := func(pre *Scope) *Scope {
			s := &Scope{Magic: Merge, NodeInfo: engine.Node{Mcpu: 1}, Proc: c.proc.NewNoContextChildProc(1), PreScopes: []*Scope{pre}}
			pre.setRootOperator(connector.NewArgument().WithReg(s.Proc.Reg.MergeReceivers[0]))
			s.setRootOperator(merge.NewArgument())
			return s
		}

		var inner *Scope
		if buildFails {
			inner = mergeScope(leaf(&endlessProbeOperator{MockOperator: colexec.NewMockOperator()}))
			inner.PreScopes = append(inner.PreScopes,
				leaf(&failingBuildOperator{MockOperator: colexec.NewMockOperator(), err: bad, tag: innerTag}))
		} else {
			// This build ends only because the failure of the probe cancels it.
			inner = mergeScope(leaf(&failingProbeOperator{MockOperator: colexec.NewMockOperator(), err: bad}))
			inner.PreScopes = append(inner.PreScopes, leaf(&endlessProbeOperator{MockOperator: colexec.NewMockOperator()}))
		}
		join := newProbeErrorJoin(true).(*hashjoin.HashJoin)
		join.JoinMapTag = innerTag
		if !buildFails {
			join.JoinType = plan.Node_LEFT // it reads its probe in any case
		}
		inner.setRootOperator(join)

		outer := inner
		build := &lateBuildOperator{MockOperator: colexec.NewMockOperator(), nonEmpty: nonEmpty}
		if twoScopes {
			outer = mergeScope(inner)
			build.edge = outer.Proc.Reg.MergeReceivers[0]
		}
		outer.PreScopes = append(outer.PreScopes, leaf(build))
		outer.setRootOperator(newProbeErrorJoin(false))
		return mergeRunProbeErrorScope(t, c, outer, ctx, false)
	}
	for _, nonEmpty := range []bool{false, true} {
		for _, twoScopes := range []bool{false, true} {
			err := run(t, twoScopes, true, nonEmpty)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidArg), "two scopes %v, build with rows %v: %v", twoScopes, nonEmpty, err)
		}
	}
	require.NoError(t, run(t, true, false, false), "a canceled inner build is not a failed one")
	require.ErrorIs(t, run(t, true, false, true), bad)
}

func TestScopeFailedInBuild(t *testing.T) {
	c := newLazyUnionAllTestCompile(t)
	defer c.proc.Free()
	bad := moerr.NewInvalidArgNoCtx("cast to int", "bad")
	s := &Scope{Magic: Remote, NodeInfo: engine.Node{Addr: "cn1:6001"}, Proc: c.proc.NewNoContextChildProc(1)}
	s.Proc.BuildPipelineContext(context.Background())
	regs := s.Proc.Reg.MergeReceivers
	feeder := &Scope{RootOp: connector.NewArgument().WithReg(regs[0])}
	shuffle := &Scope{RootOp: &dispatch.Dispatch{LocalRegs: regs}}
	other := &Scope{RootOp: &dispatch.Dispatch{LocalRegs: []*process.WaitRegister{{}}}}
	build := &Scope{RootOp: colexec.NewMockOperator()}

	s.PreScopes = []*Scope{feeder, shuffle}
	require.False(t, s.failedInBuild("cn2:6001"), "a remote scope without a build")
	for _, pre := range []*Scope{build, other} {
		s.PreScopes = []*Scope{feeder, pre}
		require.True(t, s.failedInBuild("cn2:6001"), "a remote CN does not say what failed")
		require.False(t, s.failedInBuild("cn1:6001"))
		require.True(t, s.isBuildFailure(pre, bad, ""))
	}
	s.PreScopes = []*Scope{{RootOp: feeder.RootOp, Proc: s.Proc, PreScopes: []*Scope{build}}}
	require.True(t, s.failedInBuild("cn2:6001"), "a build below a pre-scope")

	require.False(t, s.isBuildFailure(feeder, bad, ""))
	require.False(t, s.isBuildFailure(shuffle, bad, ""))
	require.False(t, s.isBuildFailure(build, nil, ""))
	feeder.buildFailed = true
	require.True(t, s.isBuildFailure(feeder, bad, ""))
	s.Proc.Cancel(bad)
	require.False(t, s.isBuildFailure(build, bad, ""), "the build was canceled")
	require.True(t, s.isBuildFailure(build, moerr.NewInvalidArgNoCtx("cast to int", "bad"), ""))
	require.True(t, s.isBuildFailure(feeder, bad, ""))
}

func TestNewProbeErrors(t *testing.T) {
	c := newLazyUnionAllTestCompile(t)
	defer c.proc.Free()
	scope := func(ops ...vm.Operator) *Scope {
		s := &Scope{NodeInfo: engine.Node{Mcpu: 1}, Proc: c.proc.NewNoContextChildProc(3)}
		for _, op := range ops {
			s.setRootOperator(op)
		}
		return s
	}
	feeding := func(reg *process.WaitRegister) *Scope {
		return &Scope{RootOp: connector.NewArgument().WithReg(reg)}
	}
	bad := moerr.NewInvalidArgNoCtx("cast to int", "bad")

	s := scope(merge.NewArgument().WithPartial(0, 2), newProbeErrorJoin(true))
	p := newProbeErrors(s, "")
	require.NotNil(t, p)
	regs := s.Proc.Reg.MergeReceivers
	require.True(t, p.hold(feeding(regs[1]), bad))
	require.False(t, p.hold(feeding(regs[2]), bad), "the leaf does not read this receiver")
	require.False(t, p.hold(&Scope{RootOp: colexec.NewMockOperator()}, bad), "a build does not feed the probe")
	require.False(t, p.hold(feeding(regs[1]), nil))
	for _, tc := range []struct {
		source vm.Operator
		held   bool
	}{
		{merge.NewArgument(), true},
		{merge.NewArgument().WithSinkScan(true), false},
		{&merge.Merge{SinkScan: true, MaterializedSource: &materialized.Source{}}, true},
		{mergecte.NewArgument(), false},
		{mergerecursive.NewArgument(), false},
	} {
		// The scope that reads the sink is not the one that fails.
		s.PreScopes = []*Scope{feeding(regs[1]), {RootOp: tc.source}}
		require.Equal(t, tc.held, newProbeErrors(s, "") != nil, "%T", tc.source)
		s.PreScopes = []*Scope{feeding(regs[1]), {PreScopes: s.PreScopes[1:]}}
		require.Equal(t, tc.held, newProbeErrors(s, "") != nil, "%T below a pre-scope", tc.source)
	}
	s.PreScopes = nil

	require.Nil(t, newProbeErrors(scope(merge.NewArgument()), ""), "no join")
	left, mark, shuffled := newProbeErrorJoin(true).(*hashjoin.HashJoin), newProbeErrorJoin(true).(*hashjoin.HashJoin), newProbeErrorJoin(true).(*hashjoin.HashJoin)
	left.JoinType, mark.JoinType, shuffled.IsShuffle = plan.Node_LEFT, plan.Node_MARK, true
	loopLeft := newProbeErrorJoin(false).(*loopjoin.LoopJoin)
	loopLeft.JoinType = plan.Node_LEFT
	for _, join := range []vm.Operator{left, mark, shuffled, loopLeft} {
		require.Nil(t, newProbeErrors(scope(merge.NewArgument(), join), ""), "this join always reads its probe")
	}
	require.NotNil(t, newProbeErrors(scope(merge.NewArgument(), left, newProbeErrorJoin(true)), ""), "the upper join can skip")
	require.Nil(t, newProbeErrors(scope(colexec.NewMockOperator(), newProbeErrorJoin(true)), ""), "no receivers")
	asof := newProbeErrorJoin(true).(*hashjoin.HashJoin)
	asof.JoinType, asof.AsofBuildLeft = plan.Node_ASOF_LEFT, true
	require.NotNil(t, newProbeErrors(scope(merge.NewArgument(), asof), ""), "an ASOF join that builds on its left input can skip")
	s.LazyPreScopes = true
	require.Nil(t, newProbeErrors(s, ""))
	s.LazyPreScopes, s.NodeInfo.Mcpu = false, 2
	require.Nil(t, newProbeErrors(s, ""), "clones of the join run, not the join")

	for _, err := range []error{
		context.Canceled,
		moerr.NewQueryInterrupted(context.Background()),
		moerr.NewOOMNoCtx(),
		moerr.NewInternalErrorNoCtx("broken"),
		moerr.NewTxnNeedRetryNoCtx(),
		moerr.NewInvalidInputNoCtx("truncated sharding read batch"),
		errors.Join(bad, moerr.NewOOMNoCtx()),
	} {
		require.False(t, p.hold(feeding(regs[1]), err), "%v", err)
	}

	// Without a deferring scope every failure is reported.
	var none *probeErrors
	require.False(t, none.hold(feeding(regs[1]), bad))
	require.Equal(t, bad, none.resolve(scopeRunResult{err: bad}).err)
}

// Two joins above one input: one that skips its probe is enough to drop a
// failure, and the last one that reads its probe cancels the scope.
func TestProbeErrorsNestedJoins(t *testing.T) {
	bad := moerr.NewInvalidArgNoCtx("cast to int", "bad")
	for _, tc := range []struct {
		outerSkips, innerSkips, canceled, dropped bool
	}{
		{outerSkips: true, dropped: true},
		{innerSkips: true, dropped: true},
		{canceled: true},
	} {
		c := newLazyUnionAllTestCompile(t)
		s := &Scope{NodeInfo: engine.Node{Mcpu: 1}, Proc: c.proc.NewNoContextChildProc(1)}
		inner, outer := newProbeErrorJoin(true), newProbeErrorJoin(false)
		s.setRootOperator(merge.NewArgument())
		s.setRootOperator(inner)
		s.setRootOperator(outer)
		s.Proc.BuildPipelineContext(context.Background())
		p := newProbeErrors(s, "")
		require.Len(t, p.joins, 2)
		pre := &Scope{RootOp: connector.NewArgument().WithReg(s.Proc.Reg.MergeReceivers[0])}
		require.True(t, p.hold(pre, bad))

		p.decide(0, tc.outerSkips) // the outer join decides first
		require.NoError(t, s.Proc.Ctx.Err())
		if !tc.outerSkips {
			p.decide(1, tc.innerSkips)
		}
		if tc.canceled {
			require.ErrorIs(t, context.Cause(s.Proc.Ctx), bad)
			require.False(t, p.hold(pre, bad), "a later failure cancels as without a join")
		} else {
			require.NoError(t, s.Proc.Ctx.Err())
			require.True(t, p.hold(pre, bad))
		}
		result := p.resolve(scopeRunResult{err: bad, scope: pre})
		require.Equal(t, tc.dropped, result.err == nil)
		p.release()
		c.proc.Free()
	}
}
