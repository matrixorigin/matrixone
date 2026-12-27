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

package plan

import (
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

type countSortCandidate struct {
	agg           *plan.Node
	consumer      *plan.Node
	aggInput      *plan.Node
	child         int
	sort          *plan.Node
	soleConsumers []int32
}

// removeUnobservedCountSorts removes an unbounded Sort input to a scalar COUNT
// or exact BIGINT SUM. A direct Sort is replaced only on its sole consumer edge.
// An eligible UNION ALL may instead replace individual input Sorts when the
// aggregate is its only consumer and every branch's value lineage is safe.
// Projection cleanup runs first, so ordinary derived-table aliases need no
// separate order-demand propagation. Do not cross LIMIT, windows, joins or
// shared producers to search for more Sorts: their consumers have independent
// contracts. DISTINCT below the Sort remains intact. Sort projections are
// rejected because bypassing them need not preserve positional values.
//
// The Sort may also hold the last outside reference to a LEFT JOIN right
// branch: dropping it would let removeEffectlessLeftJoins prune that branch
// and discard any runtime error its evaluation would raise. The elimination
// therefore keeps every binding its OrderBy releases either protected by a
// surviving reference or owned by a subtree whose pruning is provably free of
// runtime effects. Ownership analysis across all steps is deferred until an
// actual projection or UNION ALL candidate needs it.
func (builder *QueryBuilder) removeUnobservedCountSorts(rootID int32) {
	if builder.sqlCalcFoundRows || builder.isForUpdate {
		return
	}
	seen := make(map[int32]bool)
	producers := make(map[int32]*plan.Node)
	var candidates []countSortCandidate
	var visit func(int32)
	visit = func(id int32) {
		if seen[id] {
			return
		}
		seen[id] = true
		node := builder.qry.Nodes[id]
		// DISTINCT lowering transfers a Project's binding tag to an Aggregate;
		// collect current reachable owners rather than using stale tag2NodeID.
		for _, tag := range node.BindingTags {
			if _, exists := producers[tag]; exists {
				producers[tag] = nil // an ambiguous owner is not a safety proof
			} else {
				producers[tag] = node
			}
		}
		for _, child := range node.Children {
			visit(child)
		}
		if !builder.isScalarCountForSortElimination(node) {
			return
		}
		consumer, edge, inputID := node, 0, node.Children[0]
		var aggInput *plan.Node
		var soleConsumers []int32
		for countSortUnionInputProjection(builder.qry.Nodes[inputID]) {
			soleConsumers = append(soleConsumers, inputID)
			if aggInput == nil {
				aggInput = builder.qry.Nodes[inputID]
			}
			consumer = builder.qry.Nodes[inputID]
			edge = 0
			inputID = consumer.Children[0]
		}
		input := builder.qry.Nodes[inputID]
		if aggInput == nil {
			aggInput = input
		}
		if countSortPlainInput(input) {
			candidates = append(candidates, countSortCandidate{agg: node, consumer: consumer, aggInput: aggInput, child: edge, sort: input, soleConsumers: soleConsumers})
			return
		}
		// Rewiring a UNION ALL changes every one of its consumers. Record the
		// ownership requirements now and prove them only if a Sort is found.
		union := input
		if countSortUnionAllInput(union) {
			unionConsumers := append(append([]int32(nil), soleConsumers...), inputID)
			for i, branchID := range union.Children {
				consumer, edge, sortID := union, i, branchID
				branchConsumers := append([]int32(nil), unionConsumers...)
				for countSortUnionInputProjection(builder.qry.Nodes[sortID]) {
					branchConsumers = append(branchConsumers, sortID)
					consumer = builder.qry.Nodes[sortID]
					edge = 0
					sortID = consumer.Children[0]
				}
				if sort := builder.qry.Nodes[sortID]; countSortPlainInput(sort) {
					candidates = append(candidates, countSortCandidate{agg: node, consumer: consumer, aggInput: aggInput, child: edge, sort: sort, soleConsumers: branchConsumers})
				}
			}
		}
	}
	visit(rootID)

	// Direct Sort candidates need no all-step ownership analysis. Build the
	// consumer map only when a projection or UNION ALL candidate actually needs
	// it, and build it before any candidate is rewired.
	var consumers map[int32]int
	for _, candidate := range candidates {
		if len(candidate.soleConsumers) == 0 {
			continue
		}
		consumers = make(map[int32]int)
		reachable := make(map[int32]bool)
		var countConsumers func(int32)
		countConsumers = func(id int32) {
			if reachable[id] {
				return
			}
			reachable[id] = true
			node := builder.qry.Nodes[id]
			if node == nil {
				return
			}
			for _, child := range node.Children {
				consumers[child]++
				countConsumers(child)
			}
		}
		for _, step := range builder.qry.Steps {
			consumers[step]++
			countConsumers(step)
		}
		break
	}

	proof := countSortValueProof{builder: builder, producers: producers, columns: make(map[[2]int32]bool), positionalColumns: make(map[[2]int32]bool)}
	var released *countSortReleasedBindings
	for _, candidate := range candidates {
		agg, sort := candidate.agg, candidate.sort
		safe := candidate.consumer.Children[candidate.child] == sort.NodeId
		for _, id := range candidate.soleConsumers {
			if consumers[id] != 1 {
				safe = false
				break
			}
			owner := builder.qry.Nodes[id]
			if owner.NodeType != plan.Node_PROJECT {
				continue
			}
			for _, expr := range owner.ProjectList {
				if !safe || !proof.safePositionalExpr(expr, builder.qry.Nodes[owner.Children[0]]) {
					safe = false
					break
				}
			}
		}
		for _, expr := range agg.AggList {
			argSafe := proof.safePositionalExpr(expr.GetF().Args[0], candidate.aggInput)
			if !safe || !argSafe {
				safe = false
				break
			}
		}
		sortChild := builder.qry.Nodes[sort.Children[0]]
		for _, order := range sort.OrderBy {
			if !safe || order == nil || order.Expr == nil || !countSortKeyTypeIsTotal(order.Expr.Typ) ||
				!proof.safePositionalExpr(order.Expr, sortChild) {
				safe = false
				break
			}
		}
		if safe {
			// The liveness snapshot must describe the untouched plan, so build
			// it before the first rewiring rather than at function entry.
			if released == nil {
				released = newCountSortReleasedBindings(builder, rootID)
			}
			safe = builder.eliminationKeepsPrunableBranchesEffectClosed(released, producers, sort)
		}
		if safe {
			// Rewire only this consumer. A shared Sort is still available to
			// another consumer that observes its order.
			candidate.consumer.Children[candidate.child] = sort.Children[0]
			released.recordRemoval(sort)
		}
	}
}

func countSortPlainInput(node *plan.Node) bool {
	return node.NodeType == plan.Node_SORT && len(node.Children) == 1 && len(node.OrderBy) > 0 &&
		node.Limit == nil && node.Offset == nil && node.RankOption == nil &&
		len(node.BindingTags) == 0 && len(node.ProjectList) == 0 && len(node.FilterList) == 0 &&
		len(node.WinSpecList) == 0 && len(node.LockTargets) == 0 && len(node.SourceStep) == 0 &&
		len(node.SendMsgList) == 0 && len(node.RecvMsgList) == 0 && node.SampleFunc == nil
}

// A set-input PROJECT is a positional wrapper or an ordinary alias owner. Keep
// it in place and rewire only its child after proving its expressions and sole
// consumer. Tagged and untagged physical forms have the same ordering contract.
func countSortUnionInputProjection(node *plan.Node) bool {
	return node.NodeType == plan.Node_PROJECT && len(node.Children) == 1 &&
		len(node.BindingTags) <= 1 && len(node.ProjectList) > 0 &&
		node.Limit == nil && node.Offset == nil && node.RankOption == nil && node.SampleFunc == nil &&
		len(node.FilterList) == 0 && len(node.OrderBy) == 0 && len(node.WinSpecList) == 0 &&
		len(node.GroupBy) == 0 && len(node.GroupingFlag) == 0 && len(node.AggList) == 0 &&
		len(node.LockTargets) == 0 && len(node.SourceStep) == 0 &&
		len(node.SendMsgList) == 0 && len(node.RecvMsgList) == 0
}

func countSortUnionAllInput(node *plan.Node) bool {
	return node.NodeType == plan.Node_UNION_ALL && len(node.Children) >= 2 &&
		len(node.BindingTags) <= 1 && len(node.ProjectList) > 0 &&
		node.Limit == nil && node.Offset == nil && node.RankOption == nil && node.SampleFunc == nil &&
		len(node.FilterList) == 0 && len(node.OrderBy) == 0 && len(node.WinSpecList) == 0 &&
		len(node.GroupBy) == 0 && len(node.GroupingFlag) == 0 && len(node.AggList) == 0 &&
		len(node.OnList) == 0 && len(node.DedupKeyExprs) == 0 && len(node.PhysicalEqualityKeyList) == 0 &&
		len(node.LockTargets) == 0 && len(node.TblFuncExprList) == 0 &&
		len(node.SendMsgList) == 0 && len(node.RecvMsgList) == 0 && len(node.SourceStep) == 0
}

func (builder *QueryBuilder) isScalarCountForSortElimination(node *plan.Node) bool {
	if node.NodeType != plan.Node_AGG || len(node.Children) != 1 ||
		len(node.GroupBy) != 0 || len(node.GroupingFlag) != 0 || len(node.AggList) == 0 ||
		len(node.FilterList) != 0 || len(node.OrderBy) != 0 || len(node.WinSpecList) != 0 ||
		len(node.LockTargets) != 0 || len(node.SourceStep) != 0 || len(node.SendMsgList) != 0 || len(node.RecvMsgList) != 0 ||
		node.Limit != nil || node.Offset != nil || node.RankOption != nil || node.SampleFunc != nil {
		return false
	}
	for _, expr := range node.AggList {
		fn := expr.GetF()
		if fn == nil || fn.Func == nil || len(fn.Args) != 1 || fn.Args[0] == nil ||
			uint64(fn.Func.Obj)&function.Distinct != 0 || fn.AggConfig != nil {
			return false
		}
		id, _ := function.DecodeOverloadID(fn.Func.Obj)
		switch id {
		case function.COUNT, function.STARCOUNT:
		case function.SUM:
			// Only this binding reaches sum128Exec: exact signed BIGINT input and
			// a DECIMAL(38,0) result. Float rounding and the checked or scaled
			// accumulators used by other SUM inputs are deliberately excluded.
			canonical := canonicalBoundFunction(builder.GetContext(), expr, "sum")
			if !canonical || types.T(fn.Args[0].Typ.Id) != types.T_int64 ||
				types.T(expr.Typ.Id) != types.T_decimal128 || expr.Typ.Width != 38 || expr.Typ.Scale != 0 {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// In addition to total key evaluation, require a scalar domain whose comparison
// cannot itself fail. Do not elide an unsupported vector/JSON/geometry ordering.
func countSortKeyTypeIsTotal(typ plan.Type) bool {
	t := types.T(typ.Id)
	return t.IsOrdered() || t.IsDecimal() || t.IsMySQLString() || t == types.T_bool || t == types.T_uuid
}

type countSortValueProof struct {
	builder           *QueryBuilder
	producers         map[int32]*plan.Node
	columns           map[[2]int32]bool
	positional        *plan.Node
	positionalColumns map[[2]int32]bool
}

// countSortReleasedBindings decides whether removing one candidate Sort could
// newly expose a plan branch to removeEffectlessLeftJoins. ancestorProt holds,
// for every binding tag, the number of references made by its strict ancestor
// nodes, excluding OnList: the join-pruning rule subtracts the owning join's
// OnList before testing protection, and references inside a producer's own
// subtree never delay that pruning either. removed accumulates the OrderBy
// references of Sorts this rule has already detached, so sequentially
// processed candidates see a consistent count.
type countSortReleasedBindings struct {
	ancestorProt map[int32]int
	removed      map[int32]int
}

func newCountSortReleasedBindings(builder *QueryBuilder, rootID int32) *countSortReleasedBindings {
	released := &countSortReleasedBindings{
		ancestorProt: make(map[int32]int),
		removed:      make(map[int32]int),
	}
	running := make(map[int32]int)
	seen := make(map[int32]bool)
	var walk func(int32)
	walk = func(id int32) {
		if seen[id] {
			// A shared subgraph is counted once; its bindings are already
			// rejected as ambiguous producers before any release is granted.
			return
		}
		seen[id] = true
		node := builder.qry.Nodes[id]
		// A node's own expressions reference its outputs, but they cannot
		// protect the node from pruning, so snapshot before counting them.
		for _, tag := range node.BindingTags {
			released.ancestorProt[tag] = running[tag]
		}
		countSortKeepRefs(node, 1, running)
		for _, child := range node.Children {
			walk(child)
		}
		countSortKeepRefs(node, -1, running)
	}
	walk(rootID)
	return released
}

// countSortKeepRefs mirrors the reference counting of
// removeEffectlessLeftJoins with OnList excluded, because an ON reference
// alone never keeps a binding alive for that rewrite.
func countSortKeepRefs(node *plan.Node, inc int, tagCnt map[int32]int) {
	increaseTagCntForExprList(node.ProjectList, inc, tagCnt)
	increaseTagCntForExprList(node.DedupKeyExprs, inc, tagCnt)
	if node.PreInsertUkCtx != nil {
		for _, exprs := range node.PreInsertUkCtx.KeyDiagnosticExprs {
			increaseTagCntForExprList(exprs.GetList(), inc, tagCnt)
		}
	}
	increaseTagCntForExprList(node.FilterList, inc, tagCnt)
	increaseTagCntForExprList(node.GroupBy, inc, tagCnt)
	increaseTagCntForExprList(node.AggList, inc, tagCnt)
	increaseTagCntForExprList(node.WinSpecList, inc, tagCnt)
	for i := range node.OrderBy {
		increaseTagCnt(node.OrderBy[i].Expr, inc, tagCnt)
	}
	if node.DedupJoinCtx != nil {
		increaseTagCntForColRefList(node.DedupJoinCtx.OldColList, 2*inc, tagCnt)
		increaseTagCntForExprList(node.DedupJoinCtx.UpdateColExprList, 2*inc, tagCnt)
		for _, col := range dedupJoinMetadataCols(node.DedupJoinCtx) {
			if col != nil {
				tagCnt[col.RelPos] += 2 * inc
			}
		}
	}
	for _, updateCtx := range node.UpdateCtxList {
		increaseTagCntForColRefList(updateCtx.InsertCols, 2*inc, tagCnt)
		increaseTagCntForColRefList(updateCtx.DeleteCols, 2*inc, tagCnt)
		increaseTagCntForColRefList(updateCtx.PartitionCols, 2*inc, tagCnt)
		if updateCtx.ChangedRowsCol != nil {
			tagCnt[updateCtx.ChangedRowsCol.RelPos] += 2 * inc
		}
		for _, col := range []*plan.ColRef{updateCtx.AffectedRowsWeightCol, updateCtx.PhysicalChangedRowsCol} {
			if col != nil {
				tagCnt[col.RelPos] += 2 * inc
			}
		}
		increaseTagCntForColRefList(updateCtx.AffectedRowsCols, 2*inc, tagCnt)
	}
}

func (released *countSortReleasedBindings) recordRemoval(sort *plan.Node) {
	for _, order := range sort.OrderBy {
		increaseTagCnt(order.Expr, 1, released.removed)
	}
	delete(released.removed, 0)
}

// eliminationKeepsPrunableBranchesEffectClosed allows the Sort removal only
// when every binding its OrderBy releases either keeps a surviving
// ancestor-level reference or is produced inside a branch whose later pruning
// cannot hide a runtime error or a volatile evaluation.
func (builder *QueryBuilder) eliminationKeepsPrunableBranchesEffectClosed(
	released *countSortReleasedBindings, producers map[int32]*plan.Node, sort *plan.Node) bool {
	sortRefs := make(map[int32]int)
	for _, order := range sort.OrderBy {
		increaseTagCnt(order.Expr, 1, sortRefs)
	}
	// RelPos=0 is a physical positional reference, not a binding tag. Its
	// lineage proof above admits only scan/project/sort/UNION ALL nodes, so no
	// LEFT JOIN pruning decision can depend on this entry.
	delete(sortRefs, 0)
	var releasedTags []int32
	for tag, refs := range sortRefs {
		protection := released.ancestorProt[tag] - released.removed[tag]
		if protection < refs {
			// The Sort cannot hold more ancestor references than the snapshot
			// recorded; never grant a proof from inconsistent counting.
			return false
		}
		if protection == refs {
			releasedTags = append(releasedTags, tag)
		}
	}
	if len(releasedTags) == 0 {
		return true
	}
	// Walk the current plan: earlier candidates may already have been rewired.
	parents := countSortSubtreeParents(builder, sort.Children[0])
	checked := make(map[int32]bool)
	for _, tag := range releasedTags {
		producer := producers[tag]
		if producer == nil {
			return false
		}
		id := producer.NodeId
		if _, ok := parents[id]; !ok {
			// A producer outside the Sort subtree has an unbounded blast
			// radius once its reference is gone.
			return false
		}
		for {
			parent, ok := parents[id]
			if !ok || parent < 0 {
				break
			}
			if anc := builder.qry.Nodes[parent]; anc.NodeType == plan.Node_JOIN &&
				anc.JoinType == plan.Node_LEFT && id == anc.Children[1] && !checked[parent] {
				checked[parent] = true
				if !builder.leftJoinPruneIsEffectClosed(anc) {
					return false
				}
			}
			id = parent
		}
	}
	return true
}

// countSortSubtreeParents maps each node below rootID to its parent, using -1
// as the root sentinel. A shared child keeps its first parent; an ambiguous
// producer is rejected by the producers map before this lookup is trusted.
func countSortSubtreeParents(builder *QueryBuilder, rootID int32) map[int32]int32 {
	parents := map[int32]int32{rootID: -1}
	var walk func(int32)
	walk = func(id int32) {
		for _, child := range builder.qry.Nodes[id].Children {
			if _, seen := parents[child]; seen {
				continue
			}
			parents[child] = id
			walk(child)
		}
	}
	walk(rootID)
	return parents
}

// leftJoinPruneIsEffectClosed proves that removeEffectlessLeftJoins replacing
// this LEFT JOIN by its left child cannot hide a runtime effect: the join's
// own predicates and every expression in its right subtree must be total and
// free of volatile or side-effecting evaluation. Reusing the truncation-safe
// proof keeps this rule at the same standard as the singleton-aggregate and
// LIMIT-pushdown rewrites.
func (builder *QueryBuilder) leftJoinPruneIsEffectClosed(join *plan.Node) bool {
	if !countSortPrunableNodeIsEffectClosed(join) ||
		!countSortPrunableExprListsAreTotal(join) {
		return false
	}
	return builder.prunableSubtreeIsEffectClosed(join.Children[1])
}

// prunableSubtreeIsEffectClosed proves that no node of the subtree rooted at
// rootID loses an effect or a diagnostic when the whole subtree is discarded.
func (builder *QueryBuilder) prunableSubtreeIsEffectClosed(rootID int32) bool {
	stack := []int32{rootID}
	for len(stack) > 0 {
		node := builder.qry.Nodes[stack[len(stack)-1]]
		stack = stack[:len(stack)-1]
		if !countSortPrunableNodeIsEffectClosed(node) ||
			!countSortPrunableExprListsAreTotal(node) {
			return false
		}
		stack = append(stack, node.Children...)
	}
	return true
}

// countSortPrunableNodeIsEffectClosed restricts a prunable branch to plain
// row-producing operators without diagnostics, limits, windows, aggregates or
// DML/locking/adaptive payloads whose removal could lose an effect.
func countSortPrunableNodeIsEffectClosed(node *plan.Node) bool {
	switch node.NodeType {
	case plan.Node_TABLE_SCAN, plan.Node_PROJECT:
	case plan.Node_JOIN:
		if !countSortPrunableJoinType(node.JoinType) {
			return false
		}
	default:
		return false
	}
	if len(node.FilterList) != 0 && node.NodeType != plan.Node_TABLE_SCAN {
		// Pruning drops a non-scan filter's row selection as well as its
		// evaluation. A total scan filter, by contrast, only loses a
		// provably error-free evaluation with the pruned branch.
		return false
	}
	return node.Limit == nil && node.Offset == nil && node.RankOption == nil && node.SampleFunc == nil &&
		len(node.WinSpecList) == 0 && len(node.OrderBy) == 0 &&
		len(node.GroupBy) == 0 && len(node.GroupingFlag) == 0 && len(node.AggList) == 0 &&
		len(node.DedupKeyExprs) == 0 && node.PreInsertCtx == nil && node.PreInsertUkCtx == nil &&
		node.PreInsertSkCtx == nil && node.InsertCtx == nil && node.DeleteCtx == nil &&
		node.PostDmlCtx == nil && len(node.UpdateCtxList) == 0 && len(node.OnUpdateExprs) == 0 &&
		len(node.LockTargets) == 0 && len(node.TblFuncExprList) == 0 && node.RowsetData == nil &&
		node.ClusterTable == nil && node.Fuzzymessage == nil && node.DedupJoinCtx == nil &&
		len(node.SendMsgList) == 0 && len(node.RecvMsgList) == 0 && len(node.SourceStep) == 0
}

// countSortPrunableJoinType admits only join types whose operator cannot raise
// an error of its own. SINGLE, for example, fails at execution when an outer
// row has more than one match; expression totality does not cover that error,
// so discarding such a join would suppress it. Unknown types are rejected.
func countSortPrunableJoinType(joinType plan.Node_JoinType) bool {
	switch joinType {
	case plan.Node_INNER, plan.Node_LEFT, plan.Node_RIGHT, plan.Node_OUTER,
		plan.Node_SEMI, plan.Node_ANTI, plan.Node_MARK:
		return true
	default:
		return false
	}
}

func countSortPrunableExprListsAreTotal(node *plan.Node) bool {
	for _, expr := range node.ProjectList {
		if !isTruncationSafeRowExpr(expr) {
			return false
		}
	}
	for _, expr := range node.FilterList {
		if !isTruncationSafePredicateExpr(expr) {
			return false
		}
	}
	for _, expr := range node.OnList {
		if !isTruncationSafePredicateExpr(expr) {
			return false
		}
	}
	return true
}

// safe follows aliases, DISTINCT group keys and UNION ALL inputs as well as the
// visible expression. Determinism alone is insufficient: pruning a sort-only
// expression can suppress its error, and moving aggregate evaluation before the
// Sort can change volatile calls or diagnostics.
func (proof *countSortValueProof) safe(expr *plan.Expr) bool {
	if expr == nil || expr.AuxId < 0 || expr.PreparedNumeric != nil {
		return false
	}
	if lit := expr.GetLit(); lit != nil {
		return lit.Src == nil
	}
	if fn := expr.GetF(); fn != nil {
		if !proof.totalFunction(expr) {
			return false
		}
		id, _ := function.DecodeOverloadID(fn.Func.Obj)
		for i, arg := range fn.Args {
			if id == function.CAST && i == 1 && arg.GetT() != nil {
				continue
			}
			if !proof.safe(arg) {
				return false
			}
		}
		return true
	}
	col := expr.GetCol()
	if col == nil {
		return false
	}
	if col.RelPos == 0 && proof.positional != nil {
		return proof.safePositionalColumn(proof.positional, col.ColPos)
	}
	key := [2]int32{col.RelPos, col.ColPos}
	if safe, known := proof.columns[key]; known {
		return safe
	}
	// Also terminates a malformed alias cycle without granting a proof.
	proof.columns[key] = false
	node := proof.producers[col.RelPos]
	if node == nil || col.ColPos < 0 || len(node.BindingTags) == 0 || node.BindingTags[0] != col.RelPos {
		return false
	}
	var safe bool
	switch node.NodeType {
	case plan.Node_TABLE_SCAN:
		safe = node.TableDef != nil && int(col.ColPos) < len(node.TableDef.Cols)
	case plan.Node_PROJECT:
		safe = int(col.ColPos) < len(node.ProjectList) && proof.safe(node.ProjectList[col.ColPos])
	case plan.Node_AGG:
		// Only group-key outputs are row expressions. Aggregate/window outputs
		// and materialized/recursive producer boundaries remain conservative.
		safe = int(col.ColPos) < len(node.GroupBy) && proof.safe(node.GroupBy[col.ColPos])
	case plan.Node_UNION_ALL:
		safe = proof.unionAllColumnSafe(node, col.ColPos)
	}
	proof.columns[key] = safe
	return safe
}

func (proof *countSortValueProof) totalFunction(expr *plan.Expr) bool {
	fn := expr.GetF()
	if fn == nil || fn.Func == nil {
		return false
	}
	overload, ok := function.GetFunctionByIdWithoutError(fn.Func.Obj)
	if !ok || overload.CannotFold() || overload.IsRealTimeRelated() {
		return false
	}
	id, _ := function.DecodeOverloadID(fn.Func.Obj)
	switch id {
	case function.CAST:
		return isTruncationSafeRowExpr(expr)
	case function.PLUS:
		if len(fn.Args) != 2 ||
			(!countSortIntegerLiteralIs(fn.Args[0], 0) && !countSortIntegerLiteralIs(fn.Args[1], 0)) {
			return false
		}
		// Rebind the operator and prove the complete declared input domain
		// cannot overflow. This admits the identity k+0, not general addition.
		_, total := exactAffineIntegerRange(proof.builder.GetContext(), expr)
		return total
	case function.MOD:
		if len(fn.Args) != 2 || types.T(expr.Typ.Id) != types.T_int64 ||
			types.T(fn.Args[0].Typ.Id) != types.T_int64 || types.T(fn.Args[1].Typ.Id) != types.T_int64 {
			return false
		}
		divisor, ok := affineIntegerLiteralRange(fn.Args[1])
		// A positive, source-free constant excludes zero-divisor diagnostics and
		// the signed -1 edge. Recheck the released overload instead of trusting
		// the function name or a SQL-text match.
		return ok && divisor.min > 0 && divisor.min == divisor.max &&
			canonicalBoundFunction(proof.builder.GetContext(), expr, fn.Func.ObjName)
	default:
		return false
	}
}

func countSortIntegerLiteralIs(expr *plan.Expr, want int64) bool {
	value, ok := affineIntegerLiteralRange(expr)
	return ok && value.min == want && value.max == want
}

// safePositionalExpr evaluates expr against a physical positional producer.
// Bound tags, when present, still use the ordinary producer proof.
func (proof *countSortValueProof) safePositionalExpr(expr *plan.Expr, producer *plan.Node) bool {
	if producer == nil {
		return false
	}
	previous := proof.positional
	proof.positional = producer
	safe := proof.safe(expr)
	proof.positional = previous
	return safe
}

// safePositionalColumn follows physical RelPos=0 references without confusing
// them with a binding tag. A projected Sort is safe only when the expression at
// the requested output position is itself safe against the Sort's child.
func (proof *countSortValueProof) safePositionalColumn(node *plan.Node, pos int32) bool {
	if node == nil || pos < 0 {
		return false
	}
	key := [2]int32{node.NodeId, pos}
	if safe, known := proof.positionalColumns[key]; known {
		return safe
	}
	proof.positionalColumns[key] = false
	safe := false
	switch node.NodeType {
	case plan.Node_TABLE_SCAN:
		safe = node.TableDef != nil && int(pos) < len(node.TableDef.Cols)
	case plan.Node_PROJECT:
		if len(node.Children) == 1 && int(pos) < len(node.ProjectList) {
			safe = proof.safePositionalExpr(node.ProjectList[pos], proof.builder.qry.Nodes[node.Children[0]])
		}
	case plan.Node_SORT:
		if len(node.Children) == 1 {
			child := proof.builder.qry.Nodes[node.Children[0]]
			if len(node.ProjectList) == 0 {
				safe = proof.safePositionalColumn(child, pos)
			} else if int(pos) < len(node.ProjectList) {
				safe = proof.safePositionalExpr(node.ProjectList[pos], child)
			}
		}
	case plan.Node_UNION_ALL:
		safe = proof.unionAllColumnSafe(node, pos)
	}
	proof.positionalColumns[key] = safe
	return safe
}

// unionAllColumnSafe proves a value expression through every branch. UNION ALL
// preserves multiplicity but can expose either input's expression, so proving
// only the left ProjectList would be unsound.
func (proof *countSortValueProof) unionAllColumnSafe(node *plan.Node, pos int32) bool {
	if node == nil || pos < 0 || int(pos) >= len(node.ProjectList) {
		return false
	}
	for _, childID := range node.Children {
		if !proof.safePositionalColumn(proof.builder.qry.Nodes[childID], pos) {
			return false
		}
	}
	return true
}
