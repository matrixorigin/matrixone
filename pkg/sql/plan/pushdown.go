// Copyright 2024 Matrix Origin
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
	"fmt"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/compare"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const maxVectorIndexTopPushdownLimit = uint64(^uint(0) >> 1)

// Search rewrites may evaluate a scalar filter on rows that would otherwise
// be discarded by MATCH or the L2 bound. Keep casts, volatile expressions
// and other potentially failing computations in their original position.
func safeSearchFilter(expr *plan.Expr) bool {
	if expr.GetCol() != nil {
		return !types.T(expr.Typ.Id).IsArrayRelate()
	}
	if lit := expr.GetLit(); lit != nil {
		return lit.Src == nil
	}
	fn := expr.GetF()
	name := fn.GetFunc().GetObjName()
	if !paginationBooleanOperator(name) && name != "locate" {
		return false
	}
	for _, arg := range fn.Args {
		if !safeSearchFilter(arg) {
			return false
		}
	}
	return true
}

// A filter on a generated value must see the original result, not a second
// evaluation. Independent predicates can cross a disposable generator. For
// stateful expressions even filtering a different column can change which
// rows receive sequence values.
func splitPushdownFilters(node *plan.Node, filters []*plan.Expr) (push, keep []*plan.Expr) {
	if node.Limit != nil || node.Offset != nil {
		return nil, filters
	}
	var exprs []*plan.Expr
	switch node.NodeType {
	case plan.Node_FILL:
		if node.FillType != plan.Node_LINEAR {
			return filters, nil
		}
		// A predicate on a filled value or window boundary must see the
		// midpoint and both its neighbours. Group keys have a separate tag
		// and can still eliminate whole groups below the window.
		for _, filter := range filters {
			if len(node.BindingTags) == 0 || containsTag(filter, node.BindingTags[0]) || !exprCanRemoveProject(filter) {
				keep = append(keep, filter)
			} else {
				push = append(push, filter)
			}
		}
		return push, keep
	case plan.Node_PROJECT:
		exprs = node.ProjectList
	case plan.Node_AGG:
		exprs = node.GroupBy
	default:
		return filters, nil
	}
	var allowed map[[2]int32]bool
	var hasMatch bool
	for i, expr := range exprs {
		if expr != nil && exprCanRemoveProject(expr) {
			continue
		}
		// MATCH has to stay in its projection until the index rewrite
		// supplies its score. It does not make independent columns stateful.
		fn := expr.GetF()
		if node.NodeType == plan.Node_PROJECT && fn.GetFunc().GetObjName() == "fulltext_match" &&
			len(fn.Args) >= 3 && fn.Args[0].GetLit() != nil && fn.Args[0].GetLit().Src == nil {
			hasMatch = true
		} else if !discardableGenerator(fn) {
			return nil, filters
		}
		if len(node.BindingTags) == 0 {
			return nil, filters
		}
		if allowed == nil {
			allowed = make(map[[2]int32]bool, len(exprs))
			for j := range exprs {
				allowed[[2]int32{node.BindingTags[0], int32(j)}] = true
			}
		}
		delete(allowed, [2]int32{node.BindingTags[0], int32(i)})
	}
	if allowed == nil {
		return filters, nil
	}
	if hasMatch {
		// Do not change which rows evaluate a sibling computation.
		for _, expr := range exprs {
			if expr.GetCol() == nil && expr.GetF().GetFunc().GetObjName() != "fulltext_match" {
				return nil, filters
			}
		}
		for _, filter := range filters {
			if !safeSearchFilter(filter) {
				return nil, filters
			}
		}
	}
	for _, filter := range filters {
		if exprColRefsSubsetOf(filter, allowed) && exprCanRemoveProject(filter) {
			push = append(push, filter)
		} else {
			keep = append(keep, filter)
		}
	}
	return push, keep
}

func hasJoinDiagnostic(expr *plan.Expr) bool {
	if f := expr.GetF(); f != nil {
		if ov, ok := function.GetFunctionByIdWithoutError(f.Func.GetObj()); ok &&
			(ov.HasRowScopedDiagnostics() || function.MayWarnOnIntegerCast(f)) {
			return true
		}
	}
	for _, child := range scalarExprChildren(expr) {
		if hasJoinDiagnostic(child) {
			return true
		}
	}
	return false
}

// A single-input predicate can move as a whole. A predicate spanning
// both inputs must be an independent equality to become a join key.
// Leave all other observable calls on their original candidate pairs.
func (builder *QueryBuilder) joinPredicateSensitive(node *Node, expr *Expr, side int8, publicationScope bool) bool {
	if !publicationScope && (node.JoinType == plan.Node_INNER || node.JoinType == plan.Node_LEFT) {
		switch side {
		case JoinSideLeft, JoinSideRight:
			return hasSensitiveEvaluation(expr, func(e *Expr) bool { return builder.jsonReadColumn(e) != nil })
		case JoinSideBoth:
			if doc, _ := builder.jsonJoinOperand(expr); node.JoinType == plan.Node_INNER && doc != nil {
				return false
			}
		}
	}
	return evaluationCountMatters(expr)
}

func (builder *QueryBuilder) pushdownFilters(nodeID int32, filters []*plan.Expr, separateNonEquiConds bool) (int32, []*plan.Expr) {
	originalNodeID := nodeID
	// Record before pushdownFilters
	builder.optimizationHistory = append(builder.optimizationHistory,
		fmt.Sprintf("pushdownFilters:before (nodeID: %d, nodeType: %s, filters: %d)", nodeID, builder.qry.Nodes[nodeID].NodeType, len(filters)))
	node := builder.qry.Nodes[nodeID]
	if node.QueryPublicationBarrier {
		builder.pushQueryPublicationMetadataKeys(node, filters, separateNonEquiConds)
		return nodeID, filters
	}
	if builder.hasPartialQueryPublication(nodeID) {
		return nodeID, filters
	}

	// Legacy positional aggregates have no global binding tags. Keep filters
	// above them because tag-based replacement cannot address their outputs.
	if node.NodeType == plan.Node_AGG && len(node.BindingTags) < 2 {
		return originalNodeID, filters
	}

	var canPushdown, cantPushdown []*plan.Expr

	if len(filters) > 0 {
		filters, cantPushdown = splitPushdownFilters(node, filters)
	}

	switch node.NodeType {
	case plan.Node_PRE_INSERT_UK, plan.Node_UPDATE_UNIQUE:
		// Ordered actions consume every input row before producing the final
		// image. A predicate on that image cannot filter attempted actions.
		childID, residual := builder.pushdownFilters(node.Children[0], nil, separateNonEquiConds)
		if len(residual) > 0 {
			childID = builder.appendNode(&plan.Node{NodeType: plan.Node_FILTER, Children: []int32{childID}, FilterList: residual}, nil)
		}
		node.Children[0] = childID
		return originalNodeID, filters

	case plan.Node_DISTINCT:
		// Late-lowered DISTINCT shares its input projection's tag. Only the
		// visible keys are equal across duplicates. Trailing aggregate payloads
		// and predicates with observable evaluations must see surviving rows.
		input := builder.qry.Nodes[node.Children[0]]
		var keys map[[2]int32]bool
		width := len(input.ProjectList) - len(node.AggList)
		if len(filters) > 0 && width > 0 && input.NodeType == plan.Node_PROJECT && len(input.BindingTags) == 1 {
			keys = make(map[[2]int32]bool, width)
			for i := range width {
				keys[[2]int32{input.BindingTags[0], int32(i)}] = true
			}
		}
		for _, filter := range filters {
			if len(keys) == 0 || evaluationCountMatters(filter) || scalarResultMayChangeWhenRepeated(filter) ||
				!exprColRefsSubsetOfIncludingLists(filter, keys) {
				cantPushdown = append(cantPushdown, filter)
			} else {
				canPushdown = append(canPushdown, filter)
			}
		}
		childID, residual := builder.pushdownFilters(node.Children[0], canPushdown, separateNonEquiConds)
		node.Children[0] = childID
		cantPushdown = append(cantPushdown, residual...)

	case plan.Node_AGG:
		groupTag := node.BindingTags[0]
		aggregateTag := node.BindingTags[1]

		for _, filter := range filters {
			// A global aggregate emits one row even on empty input.
			// Keep column-free predicates on that row.
			// Moving a volatile predicate changes both the number of
			// evaluations and the state it sees before grouping finishes.
			if (len(node.GroupBy) > 0 || exprHasColRef(filter)) &&
				!containsTag(filter, aggregateTag) && !containGrouping(filter) &&
				!referencesSyntheticGroupKey(filter, groupTag, len(node.GroupBy), node.GroupingFlag) &&
				!scalarResultMayChangeWhenRepeated(filter) {
				canPushdown = append(canPushdown, replaceColRefs(filter, groupTag, node.GroupBy))
			} else {
				node.FilterList = append(node.FilterList, filter)
			}
		}

		childID, cantPushdownChild := builder.pushdownFilters(node.Children[0], canPushdown, separateNonEquiConds)

		if len(cantPushdownChild) > 0 {
			childID = builder.appendNode(&plan.Node{
				NodeType:   plan.Node_FILTER,
				Children:   []int32{node.Children[0]},
				FilterList: cantPushdownChild,
			}, nil)
		}

		node.Children[0] = childID

	case plan.Node_SAMPLE:
		groupTag := node.BindingTags[0]
		sampleTag := node.BindingTags[1]

		for _, filter := range filters {
			if !containsTag(filter, sampleTag) {
				canPushdown = append(canPushdown, replaceColRefs(filter, groupTag, node.GroupBy))
			} else {
				node.FilterList = append(node.FilterList, filter)
			}
		}

		childID, cantPushdownChild := builder.pushdownFilters(node.Children[0], canPushdown, separateNonEquiConds)

		if len(cantPushdownChild) > 0 {
			childID = builder.appendNode(&plan.Node{
				NodeType:   plan.Node_FILTER,
				Children:   []int32{node.Children[0]},
				FilterList: cantPushdownChild,
			}, nil)
		}

		node.Children[0] = childID

	case plan.Node_WINDOW:
		windowTag := node.BindingTags[0]

		// Collect only plain PARTITION BY column keys from all window specs.
		// Filters can be safely pushed below the window node only when they
		// exclusively reference columns that are themselves partition keys,
		// because those filters eliminate entire partitions without changing
		// row numbering. Column references nested inside arbitrary partition
		// expressions (e.g. PARTITION BY a+b) are not equivalent to
		// partition keys and must not be treated as pushdown-eligible.
		partCols := make(map[[2]int32]bool)
		for _, w := range node.WinSpecList {
			if we := w.GetW(); we != nil {
				for _, p := range we.PartitionBy {
					if col := p.GetCol(); col != nil {
						partCols[[2]int32{col.RelPos, col.ColPos}] = true
					}
				}
			}
		}

		for _, filter := range filters {
			if containsTag(filter, windowTag) {
				node.FilterList = append(node.FilterList, filter)
			} else if exprColRefsSubsetOf(filter, partCols) {
				canPushdown = append(canPushdown, filter)
			} else {
				cantPushdown = append(cantPushdown, filter)
			}
		}

		childID, cantPushdownChild := builder.pushdownFilters(node.Children[0], canPushdown, separateNonEquiConds)

		if len(cantPushdownChild) > 0 {
			childID = builder.appendNode(&plan.Node{
				NodeType:   plan.Node_FILTER,
				Children:   []int32{node.Children[0]},
				FilterList: cantPushdownChild,
			}, nil)
		}

		node.Children[0] = childID

	case plan.Node_TIME_WINDOW:
		windowTag := node.BindingTags[0]

		for _, filter := range filters {
			if !containsTag(filter, windowTag) {
				canPushdown = append(canPushdown, replaceColRefs(filter, windowTag, node.WinSpecList))
			} else {
				node.FilterList = append(node.FilterList, filter)
			}
		}

		childID, cantPushdownChild := builder.pushdownFilters(node.Children[0], canPushdown, separateNonEquiConds)

		if len(cantPushdownChild) > 0 {
			childID = builder.appendNode(&plan.Node{
				NodeType:   plan.Node_FILTER,
				Children:   []int32{node.Children[0]},
				FilterList: cantPushdownChild,
			}, nil)
		}

		node.Children[0] = childID

	case plan.Node_FILTER:
		// Validation and guarded expressions must see exactly their input rows.
		if _, boundToInput := builder.rowBoundFilters[nodeID]; boundToInput {
			childID, residual := builder.pushdownFilters(node.Children[0], nil, separateNonEquiConds)
			if len(residual) > 0 {
				childID = builder.appendNode(&plan.Node{NodeType: plan.Node_FILTER, Children: []int32{childID}, FilterList: residual}, nil)
			}
			node.Children[0] = childID
			return originalNodeID, append(cantPushdown, filters...)
		}
		// IsEnd filters are terminal assertions/action selectors. Moving their
		// predicates below joins can change both assertion scope and marker layout.
		if node.IsEnd {
			return originalNodeID, filters
		}
		canPushdown = filters
		if !node.RollupFilter {
			publicationScope := builder.queryPublicationBoundaryBelow(nodeID)
			for _, filter := range node.FilterList {
				canPushdown = append(canPushdown, builder.splitPushdownConjunction(filter, publicationScope)...)
			}
		}

		// Incoming predicates describe which projected branch is needed.
		// Local HAVING predicates run on its row, in order. Keep a partial
		// conversion or stateful call and its suffix together so a later
		// constant cannot suppress an earlier evaluation.
		child := builder.qry.Nodes[node.Children[0]]
		var having []*plan.Expr
		if child.NodeType == plan.Node_AGG && len(child.GroupBy) == 0 && len(canPushdown) > len(filters)+1 {
			for i := len(filters); i < len(canPushdown)-1; i++ {
				if f := canPushdown[i]; !function.CanProbeRuntimeConstant(f) && (evaluationCountMatters(f) || !scalarPredicateSafe(f, true)) {
					having, canPushdown = canPushdown[i:], canPushdown[:i:i]
					break
				}
			}
		}
		childID, cantPushdownChild := builder.pushdownFilters(node.Children[0], canPushdown, separateNonEquiConds)
		cantPushdownChild = append(cantPushdownChild, having...)

		if node.RollupFilter {
			if len(cantPushdownChild) > 0 {
				node.Children[0] = childID
				node.FilterList = append(node.FilterList, cantPushdownChild...)
			}
		} else if len(cantPushdownChild) > 0 || node.Limit != nil || node.Offset != nil || node.RankOption != nil {
			// Pushing all predicates into the child does not make pagination
			// disposable. An empty filter compiles to just its row bounds.
			node.Children[0] = childID
			node.FilterList = cantPushdownChild
		} else {
			nodeID = childID
		}

	case plan.Node_JOIN:
		// Record middle: processing JOIN node
		builder.optimizationHistory = append(builder.optimizationHistory,
			fmt.Sprintf("pushdownFilters:middle (nodeID: %d, JOIN, filters: %d, onList: %d)", nodeID, len(filters), len(node.OnList)))
		leftTags := make(map[int32]bool)
		for _, tag := range builder.enumerateTags(node.Children[0]) {
			leftTags[tag] = true
		}

		rightTags := make(map[int32]bool)
		for _, tag := range builder.enumerateTags(node.Children[1]) {
			rightTags[tag] = true
		}

		var markTag int32
		if node.JoinType == plan.Node_MARK {
			markTag = node.BindingTags[0]
		}

		publicationScope := builder.queryPublicationBoundaryBelow(nodeID)
		node.OnList = splitPlanConjunctions(node.OnList)

		getJoinSideForPushdown := getJoinSide
		if separateNonEquiConds {
			// After join ordering, conds can reference tags outside this join subtree.
			// Keep those conds at this join instead of pushing them to one child.
			getJoinSideForPushdown = getJoinSideWithOuterScope
		}

		if node.JoinType == plan.Node_LEFT {
			for _, filter := range filters {
				if builder.rejectsNullExtendedRightSide(node, filter, leftTags, rightTags, separateNonEquiConds, publicationScope) {
					node.JoinType = plan.Node_INNER
					break
				}
			}
		}

		onStart := len(filters)
		var leftPushdown, rightPushdown []*plan.Expr
		if node.JoinType == plan.Node_INNER {
			for _, cond := range node.OnList {
				filters = append(filters, builder.splitPushdownConjunction(cond, publicationScope)...)
			}
			node.OnList = nil
		} else if node.JoinType == plan.Node_LEFT {
			var newOnList []*plan.Expr
			for _, cond := range node.OnList {
				conj := builder.splitPushdownConjunction(cond, publicationScope)
				for _, conjElem := range conj {
					side := getJoinSideForPushdown(conjElem, leftTags, rightTags, markTag)
					if side&JoinSideLeft == 0 && !builder.joinPredicateSensitive(node, conjElem, side, publicationScope) {
						rightPushdown = append(rightPushdown, conjElem)
					} else {
						newOnList = append(newOnList, conjElem)
					}
				}
			}

			node.OnList = newOnList
		}

		// A write must check conversions before later residuals can discard
		// the pair. Input filters and independent hash keys define the candidate
		// pairs. Keep ON separate from the enclosing filter on repeated passes.
		var postJoin []*plan.Expr
		joinSides := make([]int8, 0, len(filters))
		writeJoin := node.JoinType == plan.Node_INNER && (builder.legacyDMLSource || builder.qry.StmtType != plan.Query_SELECT)
		ordered := false
		for i, filter := range filters {
			if i == onStart {
				ordered = false
			}
			side := getJoinSideForPushdown(filter, leftTags, rightTags, markTag)
			if builder.joinPredicateSensitive(node, filter, side, publicationScope) {
				if writeJoin && side == JoinSideBoth && hasJoinDiagnostic(filter) {
					ordered = true
				}
				postJoin = append(postJoin, filter)
				continue
			}
			if ordered && side == JoinSideBoth && !isEquiCond(filter, leftTags, rightTags) {
				postJoin = append(postJoin, filter)
				continue
			}
			filters[len(joinSides)] = filter
			joinSides = append(joinSides, side)
		}
		filters = filters[:len(joinSides)]

		if !separateNonEquiConds {
			var extraFilters []*plan.Expr
			for i, filter := range filters {
				if joinSides[i] != JoinSideBoth || (publicationScope && !builder.queryPublicationExprIsTotal(filter)) {
					continue
				}
				switch exprImpl := filter.Expr.(type) {
				case *plan.Expr_F:
					if exprImpl.F.Func.ObjName == "or" {
						keys := checkDNF(filter)
						for _, key := range keys {
							extraFilter := walkThroughDNF(builder.GetContext(), filter, key)
							if extraFilter != nil {
								extraFilters = append(extraFilters, DeepCopyExpr(extraFilter))
								joinSides = append(joinSides, getJoinSideForPushdown(extraFilter, leftTags, rightTags, markTag))
							}
						}
					}
				}
			}
			filters = append(filters, extraFilters...)
		}

		for i, filter := range filters {
			if joinSides[i]&JoinSideOuter != 0 {
				cantPushdown = append(cantPushdown, filter)
				continue
			}

			switch joinSides[i] {
			case JoinSideNone:
				if publicationScope && !builder.queryPublicationExprIsTotal(filter) {
					cantPushdown = append(cantPushdown, filter)
					continue
				}
				if filter.GetLit().GetBval() {
					break
				}

				switch node.JoinType {
				case plan.Node_INNER:
					leftPushdown = append(leftPushdown, DeepCopyExpr(filter))
					rightPushdown = append(rightPushdown, filter)

				case plan.Node_LEFT, plan.Node_SEMI, plan.Node_ANTI, plan.Node_SINGLE, plan.Node_MARK:
					leftPushdown = append(leftPushdown, filter)

				default:
					cantPushdown = append(cantPushdown, filter)
				}

			case JoinSideLeft:
				if node.JoinType != plan.Node_OUTER {
					leftPushdown = append(leftPushdown, filter)
				} else {
					cantPushdown = append(cantPushdown, filter)
				}

			case JoinSideRight:
				if node.JoinType == plan.Node_INNER || node.JoinType == plan.Node_DEDUP {
					rightPushdown = append(rightPushdown, filter)
				} else {
					cantPushdown = append(cantPushdown, filter)
				}

			case JoinSideBoth:
				if node.JoinType == plan.Node_INNER {
					if separateNonEquiConds {
						if f := filter.GetF(); f != nil {
							if f.Func.ObjName == "=" {
								if getJoinSideForPushdown(f.Args[0], leftTags, rightTags, markTag) != JoinSideBoth {
									if getJoinSideForPushdown(f.Args[1], leftTags, rightTags, markTag) != JoinSideBoth {
										node.OnList = append(node.OnList, filter)
										break
									}
								}
							}
						}
					} else {
						node.OnList = append(node.OnList, filter)
						break
					}
				}

				cantPushdown = append(cantPushdown, filter)

			case JoinSideMark:
				if tryMark := filter.GetCol(); tryMark != nil {
					if tryMark.RelPos == node.BindingTags[0] {
						node.JoinType = plan.Node_SEMI
						node.BindingTags = nil
						break
					}
				} else if fExpr := filter.GetF(); fExpr != nil && filter.Typ.NotNullable && fExpr.Func.ObjName == "not" {
					arg := fExpr.Args[0]
					if tryMark := arg.GetCol(); tryMark != nil {
						if tryMark.RelPos == node.BindingTags[0] {
							node.JoinType = plan.Node_ANTI
							node.BindingTags = nil
							break
						}
					}
				}

				cantPushdown = append(cantPushdown, filter)

			default:
				cantPushdown = append(cantPushdown, filter)
			}
		}

		switch node.JoinType {
		case plan.Node_INNER:
			//when onlist is empty, it will be a cross join, performance will be very poor
			//in this situation, we put the non equal conds in the onlist and go loop join
			if len(node.OnList) == 0 {
				// for tpch q22, do not change the plan for now. will fix in the future
				leftStats := builder.qry.Nodes[node.Children[0]].Stats
				rightStats := builder.qry.Nodes[node.Children[1]].Stats
				if leftStats.Outcnt != 1 && rightStats.Outcnt != 1 {
					node.OnList = cantPushdown
					cantPushdown = nil
				}
			}

		case plan.Node_SEMI, plan.Node_ANTI, plan.Node_SINGLE:
			if len(node.OnList) > 0 {
				var newOnList []*plan.Expr
				hasOtherJoinCond := false
				for _, cond := range node.OnList {
					if getJoinSideForPushdown(cond, leftTags, rightTags, markTag) != JoinSideRight {
						hasOtherJoinCond = true
						break
					}
				}

				for _, cond := range node.OnList {
					joinSide := getJoinSideForPushdown(cond, leftTags, rightTags, markTag)
					if joinSide == JoinSideRight && !evaluationCountMatters(cond) &&
						(!hasOtherJoinCond || existsLocalFilterSafe(cond)) {
						rightPushdown = append(rightPushdown, cond)
					} else {
						newOnList = append(newOnList, cond)
					}
				}

				node.OnList = newOnList
			}
		}

		switch node.JoinType {
		case plan.Node_INNER, plan.Node_SEMI:
			//inner and semi join can deduce new predicate from both side
			if deduced := builder.deducePushdownFilters(rightPushdown, node.OnList, publicationScope); len(deduced) > 0 {
				builder.pushdownFilters(node.Children[0], deduced, separateNonEquiConds)
			}
			if deduced := builder.deducePushdownFilters(leftPushdown, node.OnList, publicationScope); len(deduced) > 0 {
				builder.pushdownFilters(node.Children[1], deduced, separateNonEquiConds)
			}
		case plan.Node_RIGHT, plan.Node_ANTI:
			//right join can deduce new predicate only from right side to left
			if deduced := builder.deducePushdownFilters(rightPushdown, node.OnList, publicationScope); len(deduced) > 0 {
				builder.pushdownFilters(node.Children[0], deduced, separateNonEquiConds)
			}
		case plan.Node_LEFT, plan.Node_SINGLE:
			//left join can deduce new predicate only from left side to right
			if deduced := builder.deducePushdownFilters(leftPushdown, node.OnList, publicationScope); len(deduced) > 0 {
				builder.pushdownFilters(node.Children[1], deduced, separateNonEquiConds)
			}
		}

		if builder.qry.Nodes[node.Children[1]].NodeType == plan.Node_FUNCTION_SCAN {

			for _, filter := range filters {
				down := false
				if builder.checkExprCanPushdown(filter, builder.qry.Nodes[node.Children[0]]) {
					leftPushdown = append(leftPushdown, DeepCopyExpr(filter))
					down = true
				}
				if builder.checkExprCanPushdown(filter, builder.qry.Nodes[node.Children[1]]) {
					rightPushdown = append(rightPushdown, DeepCopyExpr(filter))
					down = true
				}
				if !down {
					cantPushdown = append(cantPushdown, DeepCopyExpr(filter))
				}
			}
		}

		cantPushdown = append(cantPushdown, postJoin...)

		wrapChildFilters := func(childID int32, childFilters []*plan.Expr, childTags map[int32]bool) int32 {
			var filtersForChild []*plan.Expr
			for _, filter := range childFilters {
				if containsOnlyTags(filter, childTags) {
					filtersForChild = append(filtersForChild, filter)
				} else {
					cantPushdown = append(cantPushdown, filter)
				}
			}
			if len(filtersForChild) == 0 {
				return childID
			}
			return builder.appendNode(&plan.Node{
				NodeType:   plan.Node_FILTER,
				Children:   []int32{childID},
				FilterList: filtersForChild,
			}, nil)
		}

		childID, cantPushdownChild := builder.pushdownFilters(node.Children[0], leftPushdown, separateNonEquiConds)

		childID = wrapChildFilters(childID, cantPushdownChild, leftTags)

		node.Children[0] = childID

		childID, cantPushdownChild = builder.pushdownFilters(node.Children[1], rightPushdown, separateNonEquiConds)

		childID = wrapChildFilters(childID, cantPushdownChild, rightTags)

		node.Children[1] = childID

	case plan.Node_UNION, plan.Node_UNION_ALL, plan.Node_MINUS, plan.Node_MINUS_ALL, plan.Node_INTERSECT, plan.Node_INTERSECT_ALL:
		// Record middle: processing UNION/MINUS/INTERSECT node
		builder.optimizationHistory = append(builder.optimizationHistory,
			fmt.Sprintf("pushdownFilters:middle (nodeID: %d, %s, filters: %d)", nodeID, node.NodeType, len(filters)))
		leftChild := builder.qry.Nodes[node.Children[0]]
		rightChild := builder.qry.Nodes[node.Children[1]]
		var canPushDownRight []*plan.Expr
		canPushInputs := len(node.BindingTags) == 1 && len(leftChild.BindingTags) == 1 && len(rightChild.BindingTags) == 1
		var outputCols map[[2]int32]bool
		if len(filters) > 0 && canPushInputs {
			outputCols = make(map[[2]int32]bool, len(node.ProjectList))
			for i := range node.ProjectList {
				outputCols[[2]int32{node.BindingTags[0], int32(i)}] = true
			}
		}

		for _, filter := range filters {
			// Set columns address each child's output slots. Do not substitute
			// their underlying expressions here: a child projection or LIMIT may
			// have to materialize before the predicate is evaluated.
			if !canPushInputs || !exprColRefsSubsetOfIncludingLists(filter, outputCols) || !exprCanRemoveProject(filter) {
				cantPushdown = append(cantPushdown, filter)
				continue
			}
			leftFilter, rightFilter := DeepCopyExpr(filter), DeepCopyExpr(filter)
			replaceColRefTag(leftFilter, node.BindingTags[0], leftChild.BindingTags[0])
			replaceColRefTag(rightFilter, node.BindingTags[0], rightChild.BindingTags[0])
			canPushdown = append(canPushdown, leftFilter)
			canPushDownRight = append(canPushDownRight, rightFilter)
		}

		childID, cantPushdownChild := builder.pushdownFilters(node.Children[0], canPushdown, separateNonEquiConds)
		if len(cantPushdownChild) > 0 {
			childID = builder.appendNode(&plan.Node{
				NodeType:   plan.Node_FILTER,
				Children:   []int32{childID},
				FilterList: cantPushdownChild,
			}, nil)
		}
		node.Children[0] = childID

		childID, cantPushdownChild = builder.pushdownFilters(node.Children[1], canPushDownRight, separateNonEquiConds)
		if len(cantPushdownChild) > 0 {
			childID = builder.appendNode(&plan.Node{
				NodeType:   plan.Node_FILTER,
				Children:   []int32{childID},
				FilterList: cantPushdownChild,
			}, nil)
		}
		node.Children[1] = childID

	case plan.Node_PROJECT:
		child := builder.qry.Nodes[node.Children[0]]
		if (child.NodeType == plan.Node_VALUE_SCAN || child.NodeType == plan.Node_EXTERNAL_SCAN) && child.RowsetData == nil {
			cantPushdown = append(cantPushdown, filters...)
			break
		}

		if len(node.BindingTags) == 0 {
			node.BindingTags = []int32{0}
		}
		projectTag := node.BindingTags[0]

		_, publicationOutput := builder.queryPublicationBoundary(node)
		for _, filter := range filters {
			if !publicationOutput {
				canPushdown = append(canPushdown, replaceColRefs(filter, projectTag, node.ProjectList))
				continue
			}
			candidate := replaceColRefs(DeepCopyExpr(filter), projectTag, node.ProjectList)
			if !builder.queryPublicationExprIsTotal(candidate) {
				cantPushdown = append(cantPushdown, filter)
				continue
			}
			canPushdown = append(canPushdown, candidate)
		}

		childID, cantPushdownChild := builder.pushdownFilters(node.Children[0], canPushdown, separateNonEquiConds)

		if len(cantPushdownChild) > 0 {
			childID = builder.appendNode(&plan.Node{
				NodeType:   plan.Node_FILTER,
				Children:   []int32{childID},
				FilterList: cantPushdownChild,
			}, nil)
		}

		node.Children[0] = childID

	case plan.Node_TABLE_SCAN, plan.Node_EXTERNAL_SCAN:
		// Record middle: processing TABLE_SCAN/EXTERNAL_SCAN node
		builder.optimizationHistory = append(builder.optimizationHistory,
			fmt.Sprintf("pushdownFilters:middle (nodeID: %d, %s, filters: %d)", nodeID, node.NodeType, len(filters)))
		for _, filter := range filters {
			if onlyContainsTag(filter, node.BindingTags[0]) {
				node.FilterList = append(node.FilterList, filter)
			} else {
				cantPushdown = append(cantPushdown, filter)
			}
		}
	case plan.Node_FUNCTION_SCAN:
		downFilters := make([]*plan.Expr, 0)
		selfFilters := make([]*plan.Expr, 0)
		for _, filter := range filters {
			if onlyContainsTag(filter, node.BindingTags[0]) {
				selfFilters = append(selfFilters, DeepCopyExpr(filter))
			} else {
				downFilters = append(downFilters, DeepCopyExpr(filter))
			}
		}
		node.FilterList = append(node.FilterList, selfFilters...)
		if len(node.Children) != 0 {
			childId := node.Children[0]
			var cantPushdownChild []*plan.Expr
			childId, cantPushdownChild = builder.pushdownFilters(childId, downFilters, separateNonEquiConds)
			node.Children[0] = childId
			cantPushdown = append(cantPushdown, cantPushdownChild...)
		} else {
			cantPushdown = append(cantPushdown, downFilters...)
		}

	case plan.Node_APPLY:
		childID, cantPushdownChild := builder.pushdownFilters(node.Children[0], filters, separateNonEquiConds)

		cantPushdown = cantPushdownChild

		node.Children[0] = childID
	default:
		if len(node.Children) > 0 {
			childID, cantPushdownChild := builder.pushdownFilters(node.Children[0], filters, separateNonEquiConds)

			if len(cantPushdownChild) > 0 {
				childID = builder.appendNode(&plan.Node{
					NodeType:   plan.Node_FILTER,
					Children:   []int32{node.Children[0]},
					FilterList: cantPushdownChild,
				}, nil)
			}

			node.Children[0] = childID
		} else {
			cantPushdown = filters
		}
	}

	// Record after pushdownFilters
	if nodeID != originalNodeID {
		builder.optimizationHistory = append(builder.optimizationHistory,
			fmt.Sprintf("pushdownFilters:after (nodeID: %d -> %d, cantPushdown: %d)", originalNodeID, nodeID, len(cantPushdown)))
	} else {
		builder.optimizationHistory = append(builder.optimizationHistory,
			fmt.Sprintf("pushdownFilters:after (nodeID: %d, no change, cantPushdown: %d)", nodeID, len(cantPushdown)))
	}
	return nodeID, cantPushdown
}

func (builder *QueryBuilder) rejectsNullExtendedRightSide(
	node *plan.Node,
	filter *plan.Expr,
	leftTags, rightTags map[int32]bool,
	separateNonEquiConds, publicationScope bool,
) bool {
	if node == nil || node.JoinType != plan.Node_LEFT {
		return false
	}
	joinSide := getJoinSide
	if separateNonEquiConds {
		joinSide = getJoinSideWithOuterScope
	}
	if joinSide(filter, leftTags, rightTags, 0) != JoinSideRight || builder.joinPredicateSensitive(node, filter, JoinSideRight, publicationScope) {
		return false
	}
	if f := filter.GetF(); f != nil {
		for _, arg := range f.Args {
			argSide := joinSide(arg, leftTags, rightTags, 0)
			if argSide == JoinSideBoth || argSide&JoinSideOuter != 0 {
				return false
			}
		}
	}
	if publicationScope && !builder.queryPublicationExprIsTotal(filter) {
		return false
	}
	return rejectsNull(filter, builder.compCtx.GetProcess())
}

// referencesSyntheticGroupKey reports whether expr cannot be rewritten below
// an aggregate because it refers to a group-key position synthesized by that
// aggregate branch. Invalid positions and expression variants that
// replaceColRefs cannot safely rewrite are kept above the aggregate as well.
func referencesSyntheticGroupKey(expr *plan.Expr, groupTag int32, groupCount int, groupingFlag []bool) bool {
	if expr == nil {
		return true
	}

	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_F:
		if exprImpl.F == nil {
			return true
		}
		for _, arg := range exprImpl.F.Args {
			if referencesSyntheticGroupKey(arg, groupTag, groupCount, groupingFlag) {
				return true
			}
		}
		return false

	case *plan.Expr_W:
		// replaceColRefs does not assign its rewritten WindowSpec children back.
		// Keep windows with group output references above the aggregate.
		return exprImpl.W == nil || containsTag(expr, groupTag)

	case *plan.Expr_List:
		// Conservatively keep lists with group output references above the
		// aggregate, where they may include synthetic group keys.
		return exprImpl.List == nil || containsTag(expr, groupTag)

	case *plan.Expr_Col:
		if exprImpl.Col == nil || exprImpl.Col.RelPos != groupTag {
			return exprImpl.Col == nil
		}
		colPos := exprImpl.Col.ColPos
		if colPos < 0 || int(colPos) >= groupCount {
			return true
		}
		return len(groupingFlag) > 0 &&
			(int(colPos) >= len(groupingFlag) || !groupingFlag[colPos])

	case *plan.Expr_Sub, *plan.Expr_Corr:
		return true

	case *plan.Expr_Lit, *plan.Expr_P, *plan.Expr_V, *plan.Expr_Raw,
		*plan.Expr_T, *plan.Expr_Max, *plan.Expr_Vec, *plan.Expr_Fold:
		return false

	default:
		return true
	}
}

// order by limit can be pushed down to left child of left join
func (builder *QueryBuilder) pushdownTopThroughLeftJoin(nodeID int32) {
	if builder.optimizerHints != nil && builder.optimizerHints.pushDownTopThroughLeftJoin != 0 {
		return
	}
	node := builder.qry.Nodes[nodeID]
	var joinnode, nodePushDown *plan.Node
	var tags []int32
	var newNodeID int32

	if node.NodeType != plan.Node_SORT || node.Limit == nil {
		goto END
	}
	joinnode = builder.qry.Nodes[node.Children[0]]
	if joinnode.NodeType != plan.Node_JOIN {
		goto END
	}

	//before join order, only left join
	if joinnode.JoinType != plan.Node_LEFT {
		goto END
	}

	// check orderby column
	tags = builder.enumerateTags(builder.qry.Nodes[joinnode.Children[0]].NodeId)
	for i := range node.OrderBy {
		if !checkExprInTags(node.OrderBy[i].Expr, tags) {
			goto END
		}
	}

	nodePushDown = DeepCopyNode(node)

	if nodePushDown.Offset != nil {
		candidateLimit, ok := buildCandidateLimit(nodePushDown.Limit, nodePushDown.Offset)
		if !ok {
			goto END
		}
		nodePushDown.Offset = nil
		nodePushDown.Limit = candidateLimit
	}
	newNodeID = builder.appendNode(nodePushDown, nil)
	nodePushDown.Children[0] = joinnode.Children[0]
	joinnode.Children[0] = newNodeID

END:
	if len(node.Children) > 0 {
		for _, child := range node.Children {
			builder.pushdownTopThroughLeftJoin(child)
		}
	}
}

func (builder *QueryBuilder) pushdownLimitToTableScan(nodeID int32) {
	if builder.hasPartialQueryPublication(nodeID) {
		return
	}
	if builder.optimizerHints != nil && builder.optimizerHints.pushDownLimitToScan != 0 {
		return
	}
	node := builder.qry.Nodes[nodeID]
	for _, childID := range node.Children {
		builder.pushdownLimitToTableScan(childID)
	}
	if node.NodeType == plan.Node_PROJECT && len(node.Children) > 0 {
		child := builder.qry.Nodes[node.Children[0]]
		if child.NodeType == plan.Node_TABLE_SCAN {
			child.Limit, child.Offset = node.Limit, node.Offset
			node.Limit, node.Offset = nil, nil
		} else if node.Offset == nil &&
			child.NodeType == plan.Node_FUNCTION_SCAN &&
			child.TableDef != nil && child.TableDef.TblFunc != nil &&
			child.TableDef.TblFunc.Name == "mo_check_constraints" {
			// CHECK_CONSTRAINTS is a source function whose rows have no
			// ordering contract.  A plain LIMIT can therefore be evaluated
			// by the producer, but OFFSET (or a sort above it) must remain
			// outside so that the result semantics are unchanged.
			child.Limit = node.Limit
			node.Limit = nil
		}
	}
}

func (builder *QueryBuilder) pushdownVectorIndexTopToTableScan(nodeID int32) {
	node := builder.qry.Nodes[nodeID]
	for _, childID := range node.Children {
		builder.pushdownVectorIndexTopToTableScan(childID)
	}
	if node.NodeType == plan.Node_TABLE_SCAN && node.GetTableDef().GetTableType() == catalog.SystemSI_IVFFLAT_TblType_Entries {
		if ctxVal := builder.compCtx.GetProcess().Ctx.Value(defines.IvfReaderParam{}); ctxVal != nil {
			if readerParam, ok := ctxVal.(*plan.IndexReaderParam); ok {
				applyIvfReaderParamToEntriesScan(node, readerParam)
			}
		}
	}
	if node.NodeType != plan.Node_SORT || node.Limit == nil || node.Offset != nil {
		return
	}

	if len(node.OrderBy) == 0 || len(node.OrderBy) > 2 || len(node.Children) != 1 {
		return
	}

	orderCol := node.OrderBy[0].Expr.GetCol()
	if orderCol == nil {
		return
	}

	projNode := builder.qry.Nodes[node.Children[0]]
	if projNode.NodeType != plan.Node_PROJECT || len(projNode.Children) == 0 {
		return
	}

	if orderCol.ColPos < 0 || int(orderCol.ColPos) >= len(projNode.ProjectList) {
		return
	}
	orderFunc := projNode.ProjectList[orderCol.ColPos]
	if metric.DistFuncOpTypes[orderFunc.GetF().GetFunc().GetObjName()] == "" {
		return
	}

	scanNode := builder.qry.Nodes[projNode.Children[0]]
	if scanNode.NodeType != plan.Node_TABLE_SCAN || scanNode.Offset != nil || scanNode.OrderBy != nil {
		return
	}
	limitVal, literal := getLiteralUint64(node.Limit)
	validLimit := literal && limitVal > 0 && limitVal <= maxVectorIndexTopPushdownLimit
	if len(node.OrderBy) == 1 && !validLimit || scanNode.TableDef.TableType != catalog.SystemSI_IVFFLAT_TblType_Entries {
		return
	}
	proc := builder.compCtx.GetProcess()
	readerParam, _ := proc.Ctx.Value(defines.IvfReaderParam{}).(*plan.IndexReaderParam)
	exact := proc.Ctx.Value(defines.IvfExactSearch{}) != nil
	var keyOrder *plan.OrderBySpec
	if len(node.OrderBy) == 2 {
		keyOrder = ivfEntriesRankKey(node, projNode, scanNode, readerParam)
		if keyOrder == nil || exact {
			return
		}
		// The SQL Top still owns the partition result on both scan paths.
		node.OrderBy[1].Collation = keyOrder.Collation
	}
	if f := orderFunc.GetF(); f.Func.ObjName == metric.DistFn_InnerProduct &&
		len(f.Args) == 2 && types.T(f.Args[0].Typ.Id) == types.T_array_float64 &&
		(exact || readerParam != nil) &&
		localProtocolAtLeast(proc.GetService(), defines.MORPCVersion13) {
		// An internal entries query can rank in SQL when the reader cannot
		// apply all predicates before Top-K. Rank on the full dot product.
		// WHERE still uses the SQL domain, as does the outer final projection.
		projNode.ProjectList[orderCol.ColPos] = &plan.Expr{
			Typ: orderFunc.Typ,
			Expr: &plan.Expr_F{F: &plan.Function{
				Func: &plan.ObjectRef{Obj: function.EncodeOverloadID(function.IVF_F32_L2_SCORE, 2), ObjName: "_ivf_f64_rank_inner_product"},
				Args: f.Args,
			}},
		}
	}
	if !validLimit || builder.optimizerHints != nil && builder.optimizerHints.pushDownLimitToScan != 0 {
		return
	}
	// The reader ranks before the table scan evaluates residual predicates.
	// Keep the SQL sort/limit (and the real distance expression) if any
	// qualifying row could be displaced by a row rejected after ranking.
	if exact {
		return
	}
	if keyOrder != nil && !ivfEntriesRankDistanceSupported(orderFunc, scanNode, proc) {
		return
	}
	filters := scanNode.FilterList
	if args := orderFunc.GetF().Args; len(args) == 2 && len(filters) != 0 && len(scanNode.BindingTags) == 1 {
		if part := args[0].GetCol(); part != nil {
			// The vector reader skips NULL entries before ranking.
			filters, _ = removeIvfCandidateImpliedNotNullFilter(filters, scanNode.BindingTags[0], part.ColPos)
		}
	}
	if !ivfEntriesTopFiltersSupported(scanNode, filters) {
		return
	}
	scanNode.FilterList = filters

	boundedCandidate := builder.compCtx.GetProcess().Ctx.Value(defines.IvfCandidateSearch{}) != nil
	if boundedCandidate {
		// The caller verifies every returned row's version and list. Use
		// composite-prefix conditions only to prune disjoint blocks. A
		// residual row filter between per-block and global Top-K could hide
		// nearer eligible rows. Other plan shapes keep regular SQL Top-K.
		scanNode.FilterList = nil
	}

	scanNode.IndexReaderParam = &plan.IndexReaderParam{
		SkipNaN: boundedCandidate,
		OrderBy: []*plan.OrderBySpec{
			{
				Expr:      orderFunc,
				Collation: node.OrderBy[0].Collation,
				Flag:      node.OrderBy[0].Flag,
			},
		},
		Limit: DeepCopyExpr(node.Limit),
	}
	if keyOrder != nil {
		scanNode.IndexReaderParam.OrderBy = append(scanNode.IndexReaderParam.OrderBy, keyOrder)
	}
	applyIvfReaderParamToEntriesScan(scanNode, readerParam)

	// if there is a limit, outcnt is limit number
	scanNode.Stats.Outcnt = float64(scanNode.Stats.BlockNum) * float64(limitVal)
	scanNode.Stats.Cost = float64(scanNode.Stats.BlockNum * objectio.BlockMaxRows)

	orderFuncTag := builder.genNewBindTag()
	scanNode.BindingTags = append(scanNode.BindingTags, orderFuncTag)
	projNode.ProjectList[orderCol.ColPos] = &plan.Expr{
		Typ: orderFunc.Typ,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				RelPos: orderFuncTag,
				ColPos: 0,
			},
		},
	}

	builder.nameByColRef[[2]int32{orderFuncTag, 0}] = "__dist_func__"
}

// The second sort key is accepted only on the private bounded POST request
// and only when it addresses the entries payload's physical source key.
func ivfEntriesRankKey(sort, project, scan *plan.Node, param *plan.IndexReaderParam) *plan.OrderBySpec {
	order := param.GetOrderBy()
	if len(order) != 2 || len(project.BindingTags) != 1 || len(scan.BindingTags) != 1 ||
		sort.OrderBy[0].Flag&plan.OrderBySpec_DESC != 0 || sort.OrderBy[1].Flag&plan.OrderBySpec_DESC != 0 {
		return nil
	}
	if sort.OrderBy[0].Expr.GetCol().RelPos != project.BindingTags[0] {
		return nil
	}
	projectKey := sort.OrderBy[1].Expr.GetCol()
	if projectKey == nil || projectKey.RelPos != project.BindingTags[0] ||
		projectKey.ColPos < 0 || int(projectKey.ColPos) >= len(project.ProjectList) {
		return nil
	}
	key := project.ProjectList[projectKey.ColPos]
	pk, ok := scan.TableDef.Name2ColIndex[catalog.SystemSI_IVFFLAT_TblCol_Entries_pk]
	if !ok || !exprIsCol(key, scan.BindingTags[0], pk) || key.Typ.Id != order[1].GetExpr().GetTyp().Id {
		return nil
	}
	collation := types.PhysicalKeyCollation(types.T(key.Typ.Id))
	if order[1].Collation != collation ||
		compare.NewOrderWithCollation(vector.ProtoTypeToType(key.Typ), false, false, collation) == nil {
		return nil
	}
	spec := DeepCopyOrderBySpec(sort.OrderBy[1])
	spec.Expr = DeepCopyExpr(key)
	spec.Collation = collation
	return spec
}

func ivfEntriesRankDistanceSupported(expr *plan.Expr, scan *plan.Node, proc *process.Process) bool {
	args := expr.GetF().Args
	entry, ok := scan.TableDef.Name2ColIndex[catalog.SystemSI_IVFFLAT_TblCol_Entries_entry]
	if !ok || len(args) != 2 || !exprIsCol(args[0], scan.BindingTags[0], entry) {
		return false
	}
	// The generated entries SQL binds a base64 decoder. The optimizer folds
	// the reader's expression later. Validate its probe without mutating it.
	probe, err := ConstantFold(batch.EmptyForConstFoldBatch, DeepCopyExpr(args[1]), proc, false, true)
	return err == nil && len(probe.GetLit().GetVecVal()) != 0
}

func ivfEntriesTopFiltersSupported(scan *plan.Node, filters []*plan.Expr) bool {
	if len(scan.RuntimeFilterProbeList) != 0 {
		return false
	}
	if len(filters) == 0 {
		return true
	}
	// Normal centroid selection folds to a prefix probe on the physical
	// composite key. Unlike an INCLUDE column, this is a reader PK filter.
	if len(filters) != 1 || len(scan.BindingTags) != 1 {
		return false
	}
	f := filters[0].GetF()
	if len(f.GetArgs()) != 2 {
		return false
	}
	col := f.Args[0].GetCol()
	pk, ok := scan.TableDef.Name2ColIndex[catalog.CPrimaryKeyColName]
	if !ok || col == nil || col.RelPos != scan.BindingTags[0] || col.ColPos != pk {
		return false
	}
	switch f.GetFunc().GetObjName() {
	case "prefix_eq":
		return f.Args[1].GetLit() != nil && !f.Args[1].GetLit().Isnull
	case "prefix_in":
		return f.Args[1].GetVec() != nil
	default:
		return false
	}
}

func applyIvfReaderParamToEntriesScan(scanNode *plan.Node, readerParam *plan.IndexReaderParam) {
	if scanNode == nil || scanNode.NodeType != plan.Node_TABLE_SCAN ||
		scanNode.GetTableDef().GetTableType() != catalog.SystemSI_IVFFLAT_TblType_Entries ||
		readerParam == nil || readerParam.GetOrigFuncName() == "" {
		return
	}
	if scanNode.IndexReaderParam == nil {
		scanNode.IndexReaderParam = &plan.IndexReaderParam{}
	}
	scanNode.IndexReaderParam.OrigFuncName = readerParam.OrigFuncName
	scanNode.IndexReaderParam.DistRange = readerParam.DistRange
	scanNode.IndexReaderParam.PartitionCnCnt = readerParam.PartitionCnCnt
	scanNode.IndexReaderParam.PartitionCnIdx = readerParam.PartitionCnIdx
}

// exprColRefsSubsetOf returns true when every column reference in expr
// belongs to the given set. An expression with no column references
// (e.g. a constant) is considered a subset. Unhandled expression
// variants conservatively return false to avoid incorrect pushdown.
func exprColRefsSubsetOf(expr *plan.Expr, set map[[2]int32]bool) bool {
	return exprColRefsSubsetOfImpl(expr, set, false)
}

func exprColRefsSubsetOfIncludingLists(expr *plan.Expr, set map[[2]int32]bool) bool {
	return exprColRefsSubsetOfImpl(expr, set, true)
}

func exprColRefsSubsetOfImpl(expr *plan.Expr, set map[[2]int32]bool, allowLists bool) bool {
	if expr == nil {
		return true
	}
	switch e := expr.Expr.(type) {
	case *plan.Expr_Col:
		return set[[2]int32{e.Col.RelPos, e.Col.ColPos}]
	case *plan.Expr_F:
		for _, arg := range e.F.Args {
			if !exprColRefsSubsetOfImpl(arg, set, allowLists) {
				return false
			}
		}
		return true
	case *plan.Expr_List:
		if !allowLists {
			return false
		}
		for _, item := range e.List.List {
			if !exprColRefsSubsetOfImpl(item, set, allowLists) {
				return false
			}
		}
		return true
	case *plan.Expr_Lit, *plan.Expr_P, *plan.Expr_V, *plan.Expr_Raw, *plan.Expr_Vec, *plan.Expr_Max, *plan.Expr_T, *plan.Expr_Fold:
		return true
	default:
		return false
	}
}
