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
	"sync/atomic"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/connector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/dispatch"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/merge"
	"github.com/matrixorigin/matrixone/pkg/sql/internal/materialized"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// A recursive loop is one cancellation unit. Each downstream publishing sink
// has its own group, so releasing it only retires its own upstream reader.
// Scopes (including parallel clones) borrow this immutable owner. Only the
// reader counters change during execution.
type recursiveGroup struct {
	scopes  []*Scope
	publish bool

	// An exclusive anchor remains in the loop's retirement group. Its
	// output, unlike feedback, is read in order before recursion begins.
	anchorStep int32
	anchor     *Scope
	anchorEdge *process.WaitRegister

	readers   []*atomic.Bool
	remaining atomic.Int32
}

type recursiveRetirementState struct {
	stepToGroup        map[int32]*recursiveGroup
	groups             []*recursiveGroup
	compiledMatReaders map[int32]map[int]bool
	prunedMatReaders   map[int32][]int
}

func (s *recursiveRetirementState) addGroup(step int32, publish bool) *recursiveGroup {
	group := &recursiveGroup{publish: publish, anchorStep: -1}
	s.groups = append(s.groups, group)
	s.stepToGroup[step] = group
	return group
}

func queryHasRecursiveCTE(qry *plan.Query) bool {
	if qry == nil {
		return false
	}
	for _, n := range qry.Nodes {
		if n != nil && n.NodeType == plan.Node_RECURSIVE_CTE {
			return true
		}
	}
	return false
}

func isDMLOrLockNodeType(t plan.Node_NodeType) bool {
	switch t {
	case plan.Node_INSERT,
		plan.Node_DELETE,
		plan.Node_MULTI_UPDATE,
		plan.Node_LOCK_OP,
		plan.Node_POSTDML,
		plan.Node_PRE_INSERT,
		plan.Node_PRE_INSERT_UK,
		plan.Node_PRE_INSERT_SK:
		return true
	default:
		return false
	}
}

func collectSubtreeNodes(qry *plan.Query, rootID int32, visit func(*plan.Node) bool) bool {
	if qry == nil || rootID < 0 || int(rootID) >= len(qry.Nodes) {
		return false
	}
	visited := make(map[int32]bool)
	stack := []int32{rootID}
	for len(stack) > 0 {
		id := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if id < 0 || int(id) >= len(qry.Nodes) || visited[id] {
			continue
		}
		visited[id] = true
		n := qry.Nodes[id]
		if n == nil {
			continue
		}
		if visit(n) {
			return true
		}
		stack = append(stack, n.Children...)
	}
	return false
}

func newRecursiveRetirementState(qry *plan.Query) *recursiveRetirementState {
	if !queryHasRecursiveCTE(qry) {
		return nil
	}
	state := &recursiveRetirementState{
		stepToGroup:        make(map[int32]*recursiveGroup),
		compiledMatReaders: make(map[int32]map[int]bool),
		prunedMatReaders:   make(map[int32][]int),
	}

	// Walk each step once. Count all uses (including feedback) when deciding
	// whether a seed belongs exclusively to a loop, but follow only ordinary
	// SINK_SCAN edges when propagating retirement downstream.
	type stepInfo struct {
		sink   *plan.Node
		loop   *plan.Node
		writes bool
	}
	steps := make([]stepInfo, len(qry.Steps))
	uses := make(map[int32]int)
	readers := make(map[int32][]int32)
	for i, root := range qry.Steps {
		if root < 0 || int(root) >= len(qry.Nodes) {
			continue
		}
		info := &steps[i]
		if n := qry.Nodes[root]; n != nil && n.NodeType == plan.Node_SINK {
			info.sink = n
		}
		collectSubtreeNodes(qry, root, func(n *plan.Node) bool {
			info.writes = info.writes || isDMLOrLockNodeType(n.NodeType)
			switch n.NodeType {
			case plan.Node_RECURSIVE_CTE:
				info.loop = n
			case plan.Node_SINK_SCAN:
				for _, src := range n.SourceStep {
					readers[src] = append(readers[src], int32(i))
				}
			case plan.Node_RECURSIVE_SCAN:
			default:
				return false
			}
			for _, src := range n.SourceStep {
				uses[src]++
			}
			return false
		})
	}

	var queue []int32
	for i, info := range steps {
		if info.sink == nil || !info.sink.RecursiveSink || info.writes || info.loop == nil || len(info.loop.SourceStep) == 0 {
			continue
		}
		group := state.addGroup(int32(i), false)
		queue = append(queue, int32(i))
		for j, src := range info.loop.SourceStep {
			if src < 0 || int(src) >= len(steps) || steps[src].writes {
				continue
			}
			sink := steps[src].sink
			if sink == nil || sink.RecursiveSink || sink.RecursiveCte != (j != 0) || uses[src] != 1 {
				continue
			}
			if j == 0 {
				group.anchorStep = src
			}
			state.stepToGroup[src] = group
			queue = append(queue, src)
		}
	}
	for len(queue) != 0 {
		src := queue[0]
		queue = queue[1:]
		for _, dst := range readers[src] {
			info := steps[dst]
			if info.sink == nil || info.sink.RecursiveSink || info.sink.RecursiveCte || info.writes || state.isRetirableStep(dst) {
				continue
			}
			state.addGroup(dst, true)
			queue = append(queue, dst)
		}
	}
	return state
}

func (s *recursiveRetirementState) isRetirableStep(step int32) bool {
	return s != nil && s.stepToGroup[step] != nil
}

// Register one handle per streaming scan or shared materialized source.
// A retry re-arms the same handles, only after the previous run has joined.
func (s *recursiveRetirementState) registerConsumer(step int32) func() {
	group := s.stepToGroup[step]
	retired := new(atomic.Bool)
	group.readers = append(group.readers, retired)
	group.remaining.Add(1)
	return func() {
		if retired.CompareAndSwap(false, true) && group.remaining.Add(-1) == 0 {
			cancelScopes(group.scopes, process.ErrPipelineStopped)
		}
	}
}

func (s *recursiveRetirementState) recordStepScopes(step int32, scopes []*Scope) {
	group := s.stepToGroup[step]
	if group == nil {
		return
	}
	group.scopes = append(group.scopes, scopes...)
	if step == group.anchorStep && len(scopes) == 1 && scopes[0] != nil {
		// Capture the actual ordered edge before the pipelines start. A
		// shared, materialized or remote source has no such guarantee.
		if d, ok := scopes[0].RootOp.(*dispatch.Dispatch); ok && d.PreserveQueuedPrefixOnError &&
			d.FuncId == dispatch.SendToAllLocalFunc && len(d.LocalRegs) == 1 {
			group.anchor, group.anchorEdge = scopes[0], d.LocalRegs[0]
		}
	}
	for _, root := range scopes {
		walkScopeTree(root, func(sc *Scope) bool {
			sc.recursiveProducer = group
			// A publishing or anchor merge with one input must see the FIFO
			// prefix before the error. Cancelling it from the child loses rows.
			if (group.publish || root == group.anchor) && len(sc.PreScopes) == 1 && sc.PreScopes[0] != nil {
				child := sc.PreScopes[0]
				if conn, ok := child.RootOp.(*connector.Connector); ok && conn.PreserveQueuedPrefixOnError {
					child.preserveParentPrefixOnError = true
				}
			}
			return false
		})
	}
}

func (s *recursiveRetirementState) recordCompiledMaterializedReader(step int32, readerID int) {
	if !s.isRetirableStep(step) {
		return
	}
	m := s.compiledMatReaders[step]
	if m == nil {
		m = make(map[int]bool)
		s.compiledMatReaders[step] = m
	}
	m[readerID] = true
}

func (s *recursiveRetirementState) finalizeMaterializedBindings(
	materializedSources map[int32]*materialized.Source,
	materializedSinkScanNodes map[int32][]int32,
) {
	if s == nil || len(materializedSources) == 0 {
		return
	}
	for step, source := range materializedSources {
		if source == nil || !s.isRetirableStep(step) {
			continue
		}
		source.SetOnAllReadersReleased(s.registerConsumer(step))
		plannedCount := len(materializedSinkScanNodes[step])
		compiled := s.compiledMatReaders[step]
		for readerID := 0; readerID < plannedCount; readerID++ {
			if !compiled[readerID] {
				s.prunedMatReaders[step] = append(s.prunedMatReaders[step], readerID)
			}
		}
	}
}

func (s *recursiveRetirementState) releasePrunedReaders(materializedSources map[int32]*materialized.Source) {
	if s == nil || len(s.prunedMatReaders) == 0 {
		return
	}
	for step, readerIDs := range s.prunedMatReaders {
		source := materializedSources[step]
		if source == nil {
			continue
		}
		for _, id := range readerIDs {
			source.ReleaseReader(id)
		}
	}
}

// The scope tree owns both static senders and execution-local clones.
// PreScopes includes parallel generations until Reset releases them.
func (s *recursiveRetirementState) finalizeDeferredSpools() {
	for _, group := range s.groups {
		for _, root := range group.scopes {
			walkScopeTree(root, func(sc *Scope) bool {
				if sender, ok := sc.RootOp.(interface{ FinalizeDeferredSpool() }); ok {
					sender.FinalizeDeferredSpool()
				}
				return false
			})
		}
	}
}

// An anchor may read another recursive CTE. Its error can arrive while
// MergeCTE is forwarding a row already taken from the anchor. Let MergeCTE
// consume the ordered terminal itself, even when it did not fit in the
// channel. Cancelling the loop here could discard that in-flight row.
// Abort and failures without a published terminal must still wake the loop.
func (g *recursiveGroup) canDrainAnchor(s *Scope) bool {
	if s != g.anchor || g.anchorEdge.Err() == nil {
		return false
	}
	select {
	case <-g.anchorEdge.Aborted():
		return false
	default:
		return true
	}
}

func (s *Scope) cancelProducerOnError(cause error) {
	if g := s.recursiveProducer; g != nil && !s.preserveParentPrefixOnError && !g.canDrainAnchor(s) {
		cancelScopes(g.scopes, cause)
	}
	if s.Proc != nil && s.Proc.Cancel != nil {
		s.Proc.Cancel(cause)
	}
}

func (s *recursiveRetirementState) cancelAll() {
	for _, group := range s.groups {
		cancelScopes(group.scopes, process.ErrPipelineStopped)
	}
}

func (s *recursiveRetirementState) resetForRun() {
	for _, group := range s.groups {
		for _, retired := range group.readers {
			retired.Store(false)
		}
		group.remaining.Store(int32(len(group.readers)))
	}
}

func cancelScopes(scopes []*Scope, cause error) {
	for _, sc := range scopes {
		if sc != nil && sc.Proc != nil {
			sc.Proc.Cancel(cause)
		}
	}
}

func (s *recursiveRetirementState) subtreeReadsRetirableStep(qry *plan.Query, root int32) bool {
	return collectSubtreeNodes(qry, root, func(n *plan.Node) bool {
		switch n.NodeType {
		case plan.Node_RECURSIVE_CTE, plan.Node_RECURSIVE_SCAN:
			return true
		case plan.Node_SINK_SCAN:
			for _, src := range n.SourceStep {
				if s.isRetirableStep(src) {
					return true
				}
			}
		}
		return false
	})
}

func isUnconditionalTrueOnList(onList []*plan.Expr) bool {
	for _, expr := range onList {
		if expr == nil {
			return false
		}
		lit, ok := expr.Expr.(*plan.Expr_Lit)
		if !ok || lit.Lit == nil || lit.Lit.Isnull {
			return false
		}
		bval, ok := lit.Lit.Value.(*plan.Literal_Bval)
		if !ok || !bval.Bval {
			return false
		}
	}
	return true
}

func exprOnlyReferencesRightCols(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	if plan2.ContainsVolatileFunction(expr) || plan2.ContainsSequenceFunction(expr) {
		return false
	}
	return safeMarkOperand(expr)
}

// The volatility and sequence checks above visit the entire tree. Check
// provenance and positive proof of purity once per operand, not once per ancestor.
func safeMarkOperand(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	switch t := expr.Expr.(type) {
	case *plan.Expr_Lit:
		return t.Lit != nil
	case *plan.Expr_T:
		return t.T != nil
	case *plan.Expr_Col:
		return t.Col != nil && t.Col.RelPos == 1
	case *plan.Expr_F:
		if !function.IsEffectFreeCall(t.F) {
			return false
		}
		for _, arg := range t.F.Args {
			if !safeMarkOperand(arg) {
				return false
			}
		}
		return true
	case *plan.Expr_List:
		if t.List == nil {
			return false
		}
		for _, item := range t.List.List {
			if !safeMarkOperand(item) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func onListOnlyReferencesRightCols(onList []*plan.Expr) bool {
	if len(onList) == 0 {
		return false
	}
	for _, expr := range onList {
		if !exprOnlyReferencesRightCols(expr) {
			return false
		}
	}
	return true
}

func (c *Compile) installBuildSideLimit1(buildScopes []*Scope) []*Scope {
	limitNode := &plan.Node{Limit: plan2.MakePlan2Uint64ConstExprWithType(1)}
	if c.IsSingleScope(buildScopes) {
		op := constructLimit(limitNode)
		op.SetAnalyzeControl(c.anal.curNodeIdx, false)
		buildScopes[0].setRootOperator(op)
		return buildScopes
	}
	for i := range buildScopes {
		op := constructLimit(limitNode)
		op.SetAnalyzeControl(c.anal.curNodeIdx, false)
		buildScopes[i].setRootOperator(op)
	}
	buildScopes = c.mergeShuffleScopesIfNeeded(buildScopes, false)
	rs := c.newMergeScope(buildScopes)
	arg := constructLimit(limitNode)
	arg.SetAnalyzeControl(c.anal.curNodeIdx, false)
	rs.setRootOperator(arg)
	return []*Scope{rs}
}

// tryInstallRecursiveJoinEarlyStop installs Limit(1) or MarkWitnessCond on a
// recursive CTE build side for existence / IN / ANY joins. Returns true when
// buildScopes were already merged/limited and should skip mergeSmallInputBatches.
func (c *Compile) tryInstallRecursiveJoinEarlyStop(
	node *plan.Node,
	rs []*Scope,
	buildScopes *[]*Scope,
	build any,
) bool {
	if c == nil || node == nil || buildScopes == nil || len(*buildScopes) == 0 || c.recursiveRetirement == nil {
		return false
	}
	if node.IsRightJoin || len(node.RuntimeFilterBuildList) != 0 || c.broadcastJoinUsesHash(node) {
		return false
	}
	if node.JoinType != plan.Node_SEMI && node.JoinType != plan.Node_ANTI && node.JoinType != plan.Node_MARK {
		return false
	}
	if c.ownsFoundRows(node) {
		return false
	}
	qry := c.pn.GetQuery()
	if qry == nil || len(node.Children) < 2 {
		return false
	}
	if !c.recursiveRetirement.subtreeReadsRetirableStep(qry, node.Children[1]) {
		return false
	}

	// Case 1: Unconditional existence join (SEMI / ANTI / MARK with empty or const TRUE OnList).
	if isUnconditionalTrueOnList(node.OnList) {
		*buildScopes = c.installBuildSideLimit1(*buildScopes)
		return true
	}

	// Case 2: Three-valued MARK join whose OnList only references right-side columns.
	if node.JoinType == plan.Node_MARK && len(rs) == 1 {
		if hb, ok := build.(*hashbuild.HashBuild); ok &&
			hb.NeedBatches && !hb.NeedHashMap && !hb.DirectInput && !hb.IsShuffle && !hb.IsDedup &&
			hb.RuntimeFilterSpec == nil && hb.JoinDiagnostic == nil &&
			onListOnlyReferencesRightCols(node.OnList) {
			rewritten := rewriteJoinExprToHashBuildExpr(node.OnList)
			hb.MarkWitnessCond = colexec.RewriteFilterExprList(rewritten)
			return true
		}
	}
	return false
}

// A local recursive reader is already a single stream. Putting an extra
// asynchronous merge in front of a lazy UNION ALL would let the scan
// observe the next recursion error before the union asks for another row.
func (c *Compile) recursiveUnionReader(s *Scope) bool {
	if c.recursiveRetirement == nil || s == nil || s.Magic != Merge || s.NodeInfo.Mcpu != 1 ||
		s.IsEnd || len(s.PreScopes) != 0 || len(s.RemoteReceivRegInfos) != 0 {
		return false
	}
	for op := s.RootOp; op != nil; {
		if m, ok := op.(*merge.Merge); ok {
			return m.SinkScan && (m.ConsumerRetire != nil || m.MaterializedSource != nil)
		}
		if op.GetOperatorBase().NumChildren() != 1 {
			return false
		}
		op = op.GetOperatorBase().GetChildren(0)
	}
	return false
}
