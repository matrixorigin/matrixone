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
	"github.com/matrixorigin/matrixone/pkg/sql/internal/materialized"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type recursiveGroup struct {
	steps  map[int32]bool
	scopes []*Scope
}

type retirableTarget struct {
	totalConsumers  int32
	activeConsumers atomic.Int32
	retired         atomic.Bool
}

type streamingConsumerHandle struct {
	retired atomic.Bool
}

// recursiveRetirementState coordinates consumer-driven cancellation of
// recursive CTE producer groups and pure-forwarding publish steps.
type recursiveRetirementState struct {
	groups         []*recursiveGroup
	stepToGroup    map[int32]*recursiveGroup
	publishSteps   map[int32]bool
	retirableSteps map[int32]bool

	stepScopes       map[int32][]*Scope
	scopeToStep      map[*Scope]int32
	scopeToGroup     map[*Scope]*recursiveGroup
	targets          map[int32]*retirableTarget
	consumerHandles  []*streamingConsumerHandle
	deferredSpoolFns []func()

	compiledMatReaders map[int32]map[int]bool
	prunedMatReaders   map[int32][]int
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

func subtreeHasDMLOrLock(qry *plan.Query, rootID int32) bool {
	return collectSubtreeNodes(qry, rootID, func(n *plan.Node) bool {
		return isDMLOrLockNodeType(n.NodeType)
	})
}

func newRecursiveRetirementState(qry *plan.Query) *recursiveRetirementState {
	if !queryHasRecursiveCTE(qry) {
		return nil
	}
	state := &recursiveRetirementState{
		stepToGroup:        make(map[int32]*recursiveGroup),
		publishSteps:       make(map[int32]bool),
		retirableSteps:     make(map[int32]bool),
		stepScopes:         make(map[int32][]*Scope),
		scopeToStep:        make(map[*Scope]int32),
		scopeToGroup:       make(map[*Scope]*recursiveGroup),
		targets:            make(map[int32]*retirableTarget),
		compiledMatReaders: make(map[int32]map[int]bool),
		prunedMatReaders:   make(map[int32][]int),
	}

	// Count all non-RecursiveCTE references to each step so shared anchors are
	// never mistakenly owned by a single recursive group.
	externalStepRefCount := make(map[int32]int)
	for stepIdx, rootID := range qry.Steps {
		_ = stepIdx
		collectSubtreeNodes(qry, rootID, func(n *plan.Node) bool {
			if n.NodeType == plan.Node_SINK_SCAN || n.NodeType == plan.Node_RECURSIVE_SCAN {
				for _, src := range n.SourceStep {
					externalStepRefCount[src]++
				}
			} else if n.NodeType == plan.Node_RECURSIVE_CTE {
				// Anchor (SourceStep[0]) and members (SourceStep[1:]) are tracked
				// separately when building each recursive group.
				for _, src := range n.SourceStep {
					externalStepRefCount[src]++
				}
			}
			return false
		})
	}

	for stepIdx, rootID := range qry.Steps {
		step := int32(stepIdx)
		if rootID < 0 || int(rootID) >= len(qry.Nodes) {
			continue
		}
		sink := qry.Nodes[rootID]
		if sink == nil || sink.NodeType != plan.Node_SINK || !sink.RecursiveSink {
			continue
		}
		var recCTENode *plan.Node
		collectSubtreeNodes(qry, rootID, func(n *plan.Node) bool {
			if n.NodeType == plan.Node_RECURSIVE_CTE {
				recCTENode = n
				return true
			}
			return false
		})
		if recCTENode == nil || len(recCTENode.SourceStep) == 0 {
			continue
		}

		group := &recursiveGroup{
			steps: map[int32]bool{step: true},
		}
		state.groups = append(state.groups, group)
		state.stepToGroup[step] = group
		state.retirableSteps[step] = true

		// Anchor step: only include if exclusively consumed by this RecursiveCTE.
		anchorStep := recCTENode.SourceStep[0]
		if anchorStep >= 0 && int(anchorStep) < len(qry.Steps) && externalStepRefCount[anchorStep] == 1 {
			anchorRootID := qry.Steps[anchorStep]
			if anchorRootID >= 0 && int(anchorRootID) < len(qry.Nodes) {
				anchorSink := qry.Nodes[anchorRootID]
				if anchorSink != nil && anchorSink.NodeType == plan.Node_SINK &&
					!anchorSink.RecursiveSink && !anchorSink.RecursiveCte &&
					!subtreeHasDMLOrLock(qry, anchorRootID) {
					group.steps[anchorStep] = true
					state.stepToGroup[anchorStep] = group
					state.retirableSteps[anchorStep] = true
				}
			}
		}

		// Member steps: RecursiveCte sink steps.
		for _, memberStep := range recCTENode.SourceStep[1:] {
			if memberStep < 0 || int(memberStep) >= len(qry.Steps) {
				continue
			}
			memberRootID := qry.Steps[memberStep]
			if memberRootID < 0 || int(memberRootID) >= len(qry.Nodes) {
				continue
			}
			memberSink := qry.Nodes[memberRootID]
			if memberSink != nil && memberSink.NodeType == plan.Node_SINK && memberSink.RecursiveCte &&
				!subtreeHasDMLOrLock(qry, memberRootID) {
				group.steps[memberStep] = true
				state.stepToGroup[memberStep] = group
				state.retirableSteps[memberStep] = true
			}
		}
	}

	// Fixed-point discovery of pure-forwarding publish steps.
	for {
		added := false
		for stepIdx, rootID := range qry.Steps {
			step := int32(stepIdx)
			if state.retirableSteps[step] {
				continue
			}
			if rootID < 0 || int(rootID) >= len(qry.Nodes) {
				continue
			}
			sink := qry.Nodes[rootID]
			if sink == nil || sink.NodeType != plan.Node_SINK || sink.RecursiveSink || sink.RecursiveCte {
				continue
			}
			if subtreeHasDMLOrLock(qry, rootID) {
				continue
			}
			readsRetirable := collectSubtreeNodes(qry, rootID, func(n *plan.Node) bool {
				if n.NodeType == plan.Node_SINK_SCAN {
					for _, src := range n.SourceStep {
						if state.retirableSteps[src] {
							return true
						}
					}
				}
				return false
			})
			if readsRetirable {
				state.publishSteps[step] = true
				state.retirableSteps[step] = true
				added = true
			}
		}
		if !added {
			break
		}
	}

	return state
}

func (s *recursiveRetirementState) isRetirableStep(step int32) bool {
	return s != nil && s.retirableSteps[step]
}

func (s *recursiveRetirementState) getOrCreateTarget(step int32) *retirableTarget {
	t, ok := s.targets[step]
	if !ok {
		t = &retirableTarget{}
		s.targets[step] = t
	}
	return t
}

func (s *recursiveRetirementState) registerStreamingConsumer(step int32) func() {
	target := s.getOrCreateTarget(step)
	target.totalConsumers++
	target.activeConsumers.Store(target.totalConsumers)

	handle := &streamingConsumerHandle{}
	s.consumerHandles = append(s.consumerHandles, handle)
	return func() {
		if handle.retired.CompareAndSwap(false, true) {
			s.retireTarget(step)
		}
	}
}

func (s *recursiveRetirementState) retireTarget(step int32) {
	if s == nil {
		return
	}
	target := s.targets[step]
	if target != nil {
		if target.activeConsumers.Add(-1) > 0 {
			return
		}
		if !target.retired.CompareAndSwap(false, true) {
			return
		}
	}

	if s.publishSteps[step] {
		cancelScopes(s.stepScopes[step], process.ErrPipelineStopped)
		return
	}
	if group := s.stepToGroup[step]; group != nil {
		cancelScopes(group.scopes, process.ErrPipelineStopped)
		return
	}
	cancelScopes(s.stepScopes[step], process.ErrPipelineStopped)
}

func isRecursiveProducerScope(c *Compile, s *Scope) bool {
	return s != nil && (s.isRecursiveProducer || (c != nil && c.recursiveProducerScopes[s]))
}

func (s *recursiveRetirementState) recordStepScopes(step int32, scopes []*Scope, producerSet *map[*Scope]bool) {
	if s == nil || !s.retirableSteps[step] || len(scopes) == 0 {
		return
	}
	s.stepScopes[step] = append(s.stepScopes[step], scopes...)
	if *producerSet == nil {
		*producerSet = make(map[*Scope]bool)
	}
	group := s.stepToGroup[step]
	isPublish := s.publishSteps[step]
	visited := make(map[*Scope]bool)
	var markSubtree func(sub *Scope, topOwner *Scope)
	markSubtree = func(sub *Scope, topOwner *Scope) {
		if sub == nil || visited[sub] {
			return
		}
		visited[sub] = true
		(*producerSet)[sub] = true
		sub.isRecursiveProducer = true
		sub.recursiveProducerOwner = topOwner
		s.scopeToStep[sub] = step
		if group != nil {
			s.scopeToGroup[sub] = group
		}
		if isPublish && len(sub.PreScopes) == 1 {
			if child := sub.PreScopes[0]; child != nil && child.RootOp != nil {
				if conn, ok := child.RootOp.(*connector.Connector); ok && conn.PreserveQueuedPrefixOnError {
					child.preserveParentPrefixOnError = true
				}
			}
		}
		for _, pre := range sub.PreScopes {
			markSubtree(pre, topOwner)
		}
	}
	for _, sc := range scopes {
		if sc == nil {
			continue
		}
		if group != nil {
			group.scopes = append(group.scopes, sc)
		}
		markSubtree(sc, sc)
	}
}

func (s *recursiveRetirementState) recordCompiledMaterializedReader(step int32, readerID int) {
	if s == nil {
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
		if source == nil || !s.retirableSteps[step] {
			continue
		}
		targetStep := step
		source.SetOnAllReadersReleased(func() {
			s.retireTarget(targetStep)
		})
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

func (s *recursiveRetirementState) recordDeferredDispatch(d *dispatch.Dispatch) {
	if s == nil || d == nil {
		return
	}
	s.deferredSpoolFns = append(s.deferredSpoolFns, d.FinalizeDeferredSpool)
}

func (s *recursiveRetirementState) recordDeferredSpoolFinalizer(fn func()) {
	if s == nil || fn == nil {
		return
	}
	s.deferredSpoolFns = append(s.deferredSpoolFns, fn)
}

func (s *recursiveRetirementState) finalizeDeferredDispatches() {
	if s == nil {
		return
	}
	for _, fn := range s.deferredSpoolFns {
		fn()
	}
	visited := make(map[*Scope]bool)
	var finalizeScopeTree func(sc *Scope)
	finalizeScopeTree = func(sc *Scope) {
		if sc == nil || visited[sc] {
			return
		}
		visited[sc] = true
		if sc.RootOp != nil {
			_ = vm.HandleAllOp(sc.RootOp, func(_ vm.Operator, op vm.Operator) error {
				switch t := op.(type) {
				case *dispatch.Dispatch:
					t.FinalizeDeferredSpool()
				case *connector.Connector:
					t.FinalizeDeferredSpool()
				}
				return nil
			})
		}
		for _, pre := range sc.PreScopes {
			finalizeScopeTree(pre)
		}
		for _, gen := range sc.parallelGenerations {
			finalizeScopeTree(gen)
		}
	}
	for _, scopes := range s.stepScopes {
		for _, sc := range scopes {
			finalizeScopeTree(sc)
		}
	}
}

func (s *recursiveRetirementState) cancelProducerOnError(sc *Scope, cause error) {
	if s == nil || sc == nil {
		return
	}
	if sc.preserveParentPrefixOnError {
		if sc.Proc != nil && sc.Proc.Cancel != nil {
			sc.Proc.Cancel(cause)
		}
		return
	}
	lookup := sc
	if sc.recursiveProducerOwner != nil {
		if _, ok := s.scopeToStep[lookup]; !ok {
			if _, okGroup := s.scopeToGroup[lookup]; !okGroup {
				lookup = sc.recursiveProducerOwner
			}
		}
	}
	if group := s.scopeToGroup[lookup]; group != nil {
		cancelScopes(group.scopes, cause)
	}
	if step, ok := s.scopeToStep[lookup]; ok {
		cancelScopes(s.stepScopes[step], cause)
	}
	if sc.Proc != nil && sc.Proc.Cancel != nil {
		sc.Proc.Cancel(cause)
	}
}

func (s *recursiveRetirementState) cancelAll() {
	if s == nil {
		return
	}
	for _, scopes := range s.stepScopes {
		cancelScopes(scopes, process.ErrPipelineStopped)
	}
}

func (s *recursiveRetirementState) resetForRun() {
	if s == nil {
		return
	}
	for _, h := range s.consumerHandles {
		h.retired.Store(false)
	}
	for _, t := range s.targets {
		t.activeConsumers.Store(t.totalConsumers)
		t.retired.Store(false)
	}
}

func cancelScopes(scopes []*Scope, cause error) {
	for _, sc := range scopes {
		if sc != nil && sc.Proc != nil {
			sc.Proc.Cancel(cause)
		}
	}
}

// subtreeReadsRetirableStep reports whether nodeID or any node in its subtree
// reads from a retirable recursive CTE step (or directly contains RECURSIVE_CTE / RECURSIVE_SCAN).
func (c *Compile) subtreeReadsRetirableStep(node *plan.Node) bool {
	if c == nil || c.pn == nil || node == nil || c.recursiveRetirement == nil {
		return false
	}
	qry := c.pn.GetQuery()
	if qry == nil {
		return false
	}
	visited := make(map[*plan.Node]bool)
	var visit func(n *plan.Node) bool
	visit = func(n *plan.Node) bool {
		if n == nil || visited[n] {
			return false
		}
		visited[n] = true
		switch n.NodeType {
		case plan.Node_RECURSIVE_CTE, plan.Node_RECURSIVE_SCAN:
			return true
		case plan.Node_SINK_SCAN:
			for _, src := range n.SourceStep {
				if c.recursiveRetirement.isRetirableStep(src) {
					return true
				}
			}
		}
		for _, childID := range n.Children {
			if childID >= 0 && int(childID) < len(qry.Nodes) {
				if visit(qry.Nodes[childID]) {
					return true
				}
			}
		}
		return false
	}
	return visit(node)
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
			if !exprOnlyReferencesRightCols(arg) {
				return false
			}
		}
		return true
	case *plan.Expr_List:
		if t.List == nil {
			return false
		}
		for _, item := range t.List.List {
			if !exprOnlyReferencesRightCols(item) {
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
	rightID := node.Children[1]
	if rightID < 0 || int(rightID) >= len(qry.Nodes) {
		return false
	}
	right := qry.Nodes[rightID]
	if !c.subtreeReadsRetirableStep(right) {
		return false
	}

	// Case 1: Unconditional existence join (SEMI / ANTI / MARK with empty or const TRUE OnList).
	if isUnconditionalTrueOnList(node.OnList) {
		*buildScopes = c.installBuildSideLimit1(*buildScopes)
		return true
	}

	// Case 2: Three-valued MARK join whose OnList only references right-side columns.
	if node.JoinType == plan.Node_MARK && len(rs) == 1 && len(*buildScopes) >= 1 {
		if hb, ok := build.(*hashbuild.HashBuild); ok &&
			!hb.NeedHashMap && !hb.IsShuffle && !hb.IsDedup &&
			hb.RuntimeFilterSpec == nil && hb.JoinDiagnostic == nil &&
			onListOnlyReferencesRightCols(node.OnList) {
			rewritten := rewriteJoinExprToHashBuildExpr(node.OnList)
			hb.MarkWitnessCond = colexec.RewriteFilterExprList(rewritten)
			return true
		}
	}
	return false
}
