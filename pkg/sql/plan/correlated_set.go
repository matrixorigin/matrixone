// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"bytes"
	"slices"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

func isSetOperation(t plan.Node_NodeType) bool {
	switch t {
	case plan.Node_UNION, plan.Node_UNION_ALL, plan.Node_INTERSECT, plan.Node_INTERSECT_ALL, plan.Node_MINUS, plan.Node_MINUS_ALL:
		return true
	default:
		return false
	}
}

func (builder *QueryBuilder) subtreeContainsSet(root int32) bool {
	return builder.subtreeContains(root, func(node *plan.Node) bool {
		return isSetOperation(node.NodeType) || node.NodeType == plan.Node_DISTINCT
	})
}

func (builder *QueryBuilder) subtreeContains(root int32, match func(*plan.Node) bool) bool {
	seen := make(map[int32]struct{})
	var visit func(int32) bool
	visit = func(id int32) bool {
		if id < 0 || int(id) >= len(builder.qry.Nodes) {
			return false
		}
		if _, ok := seen[id]; ok {
			return false
		}
		seen[id] = struct{}{}
		node := builder.qry.Nodes[id]
		if node == nil {
			return false
		}
		if match(node) {
			return true
		}
		for _, child := range node.Children {
			if visit(child) {
				return true
			}
		}
		return false
	}
	return visit(root)
}

func correlatedSetNodeHasPullablePredicate(node *plan.Node) bool {
	if node.NodeType != plan.Node_FILTER {
		return false
	}
	for _, expr := range node.FilterList {
		if hasCorrCol(expr) {
			return true
		}
	}
	return false
}

func (builder *QueryBuilder) subtreeContainsCorrelation(root int32) bool {
	return builder.subtreeContains(root, correlatedSetNodeHasPullablePredicate)
}

// correlatedUnionExistenceInputs proves that EXISTS can be distributed over
// row-preserving UNION operands. Non-equality and uncorrelated operands prefer
// mark joins; other operands can use the outer-domain set path when available.
func (builder *QueryBuilder) correlatedUnionExistenceInputs(subID int32, kind plan.SubqueryRef_Type, allowDeep bool) (inputs []int32, preferMark, commonKeys bool) {
	return builder.correlatedExistenceInputs(subID, kind, false, allowDeep)
}

type correlatedExistenceProof struct {
	inputs                 []int32
	preferMark, commonKeys bool
}

// The same totality proof also applies to a standalone DISTINCT, including a
// UNION whose identical inputs were folded to DISTINCT during binding.
func (builder *QueryBuilder) correlatedExistenceInputs(subID int32, kind plan.SubqueryRef_Type, includeDistinct, allowDeep bool) (inputs []int32, preferMark, commonKeys bool) {
	if kind != plan.SubqueryRef_EXISTS && kind != plan.SubqueryRef_NOT_EXISTS {
		return nil, false, false
	}
	foundSet := false
	nonEquality := false

	var collect func(int32) bool
	collect = func(id int32) bool {
		node := builder.qry.Nodes[id]
		if node.Limit != nil || node.Offset != nil || len(node.OrderBy) != 0 || node.RankOption != nil ||
			node.NotCacheable || len(node.SourceStep) != 0 {
			return false
		}
		for _, expr := range node.ProjectList {
			if hasCorrCol(expr) || !repeatableUnionExpr(expr) ||
				(mysqlSpecialDisplayColumn(expr) == nil && !paginationExpressionSafeWithLiteralCasts(expr, true)) {
				return false
			}
		}
		switch node.NodeType {
		case plan.Node_UNION, plan.Node_UNION_ALL:
			if len(node.Children) != 2 {
				return false
			}
			foundSet = true
			first := len(inputs)
			if !collect(node.Children[0]) {
				return false
			}
			middle := len(inputs)
			if !collect(node.Children[1]) {
				return false
			}
			if middle == first+1 && len(inputs) == middle+1 &&
				builder.sameUnionExistenceInput(inputs[first], inputs[middle]) {
				inputs = inputs[:middle]
			}
		case plan.Node_DISTINCT:
			foundSet = foundSet || includeDistinct
			return len(node.Children) == 1 && collect(node.Children[0])
		case plan.Node_PROJECT:
			return len(node.Children) == 1 && collect(node.Children[0])
		case plan.Node_FILTER:
			if len(node.Children) != 1 || !correlatedExistenceScan(builder.qry.Nodes[node.Children[0]]) {
				return false
			}
			for _, expr := range node.FilterList {
				deep := !allCorrColsAtDepthOne(expr)
				if !correlatedSetExpressionSafe(expr) || (deep && (!allowDeep || exprHasColRef(expr))) {
					return false
				}
				// A deeper predicate independent of this arm's rows is a gate on
				// that arm's existence, not a common set key.
				nonEquality = nonEquality || deep
				if unsafeCorrelatedSetEquality(expr) {
					// Keep the SQL comparison as a residual MARK predicate.
					nonEquality = true
				}
				nonEquality = nonEquality || (hasCorrCol(expr) && !correlatedSetEquality(expr))
			}
			inputs = append(inputs, id)
		case plan.Node_TABLE_SCAN:
			if !correlatedExistenceScan(node) {
				return false
			}
			inputs = append(inputs, id)
		default:
			return false
		}
		return true
	}
	if !collect(subID) || !foundSet {
		return nil, false, false
	}
	if !nonEquality {
		uncorrelated := false
		filters := make([][]*Expr, len(inputs))
		for i, input := range inputs {
			filters[i] = builder.qry.Nodes[input].FilterList
			correlated := false
			for _, filter := range filters[i] {
				correlated = correlated || hasCorrCol(filter)
			}
			uncorrelated = uncorrelated || !correlated
		}
		if sameCorrelatedSetFilters(filters) {
			return inputs, false, true
		}
		return inputs, uncorrelated, false
	}
	return inputs, true, false
}

func correlatedExistenceScan(node *plan.Node) bool {
	if !correlatedSetScan(node) || len(node.SourceStep) != 0 {
		return false
	}
	for _, filters := range [][]*Expr{node.FilterList, node.BlockFilterList} {
		for _, expr := range filters {
			if hasCorrCol(expr) || !paginationExpressionSafeWithLiteralCasts(expr, true) {
				return false
			}
		}
	}
	return true
}

// Moving a predicate between the containing row and an existence result
// can change when the inner input runs. Require total, repeatable expressions
// and exclude operators that can observe or change that evaluation boundary.
func (builder *QueryBuilder) totalExistenceInput(id int32, witnesses bool) bool {
	node := builder.qry.Nodes[id]
	if node.Limit != nil || node.Offset != nil || node.RankOption != nil ||
		len(node.OrderBy) != 0 || len(node.SourceStep) != 0 || node.NotCacheable ||
		node.IsEnd || node.RollupFilter {
		return false
	}
	switch node.NodeType {
	case plan.Node_TABLE_SCAN:
		if !correlatedExistenceScan(node) {
			return false
		}
	case plan.Node_JOIN:
		if node.JoinType != plan.Node_MARK && !(witnesses && (node.JoinType == plan.Node_INNER || node.JoinType == plan.Node_SEMI)) {
			return false
		}
	case plan.Node_UNION, plan.Node_UNION_ALL:
		if !witnesses {
			return false
		}
	case plan.Node_FILTER, plan.Node_PROJECT:
	default:
		return false
	}
	for _, list := range [][]*Expr{node.OnList, node.FilterList, node.ProjectList} {
		for _, expr := range list {
			if hasCorrCol(expr) || !correlatedSetExpressionSafe(expr) {
				return false
			}
		}
	}
	for _, child := range node.Children {
		if !builder.totalExistenceInput(child, witnesses) {
			return false
		}
	}
	return true
}

// A MARK whose predicate only reads its right input has the same value for
// every row of its left input. Carry those marks to the enclosing scope
// before reducing the intervening EXISTS, which would hide the mark columns.
// The caller has already proved that the input and predicates are total.
func (builder *QueryBuilder) liftIndependentExistenceMarks(
	left, right int32, gates, predicates []*Expr, ctx *BindContext,
) (int32, int32, []*Expr, []*Expr, bool) {
	mappedGates, mappedPredicates := DeepCopyExprList(gates), DeepCopyExprList(predicates)
	var marks, filters []*plan.Node
	id := right
	for builder.qry.Nodes[id].NodeType != plan.Node_TABLE_SCAN {
		node := builder.qry.Nodes[id]
		_, rowBoundFilter := builder.rowBoundFilters[id]
		if len(node.OriginViews) != 0 || node.DirectView != "" || rowBoundFilter {
			return left, right, gates, predicates, false
		}
		switch node.NodeType {
		case plan.Node_PROJECT:
			if len(node.BindingTags) != 1 || len(node.Children) != 1 {
				return left, right, gates, predicates, false
			}
			if builder.isPrepareStatement {
				for _, expr := range node.ProjectList {
					hasParam := false
					_ = visitPlanExprTree(expr, func(e *Expr) error {
						hasParam = hasParam || e.GetP() != nil
						return nil
					})
					if hasParam {
						return left, right, gates, predicates, false
					}
				}
			}
			for _, list := range [][]*Expr{mappedGates, mappedPredicates} {
				for i, expr := range list {
					list[i] = replaceColRefs(expr, node.BindingTags[0], node.ProjectList)
				}
			}
		case plan.Node_FILTER:
			if len(node.Children) != 1 || len(node.ProjectList) != 0 {
				return left, right, gates, predicates, false
			}
			filters = append(filters, node)
		case plan.Node_JOIN:
			if node.JoinType != plan.Node_MARK || node.IsRightJoin || len(node.Children) != 2 || len(node.BindingTags) != 1 ||
				len(node.ProjectList) != 0 || len(node.FilterList) != 0 {
				return left, right, gates, predicates, false
			}
			rightTags := builder.collectBindingTags(builder.qry.Nodes[node.Children[1]])
			for _, pred := range node.OnList {
				if !containsOnlyTags(pred, rightTags) {
					return left, right, gates, predicates, false
				}
			}
			marks = append(marks, node)
		default:
			return left, right, gates, predicates, false
		}
		id = node.Children[0]
	}
	if len(marks) == 0 {
		return left, right, gates, predicates, false
	}
	scanTag := builder.qry.Nodes[id].BindingTags[0]
	for _, gate := range mappedGates {
		if containsTag(gate, scanTag) {
			return left, right, gates, predicates, false
		}
	}
	scanTags := map[int32]bool{scanTag: true}
	for _, node := range filters {
		for _, filter := range node.FilterList {
			if !containsOnlyTags(filter, scanTags) {
				return left, right, gates, predicates, false
			}
		}
	}
	for i := len(marks) - 1; i >= 0; i-- {
		mark := *marks[i]
		mark.Children = []int32{left, mark.Children[1]}
		left = builder.appendNode(&mark, ctx)
	}
	for i := len(filters) - 1; i >= 0; i-- {
		filter := *filters[i]
		filter.Children = []int32{id}
		id = builder.appendNode(&filter, ctx)
	}
	return left, id, mappedGates, mappedPredicates, true
}

// EXISTS distributes over UNION and ignores DISTINCT. MARK joins avoid
// materializing every match.
func (builder *QueryBuilder) flattenCorrelatedSetExists(outerID int32, inputs []int32, kind plan.SubqueryRef_Type, ctx *BindContext) (int32, *Expr, error) {
	marks := make([]*Expr, 0, len(inputs))
	hasGates := false
	for _, id := range inputs {
		inner, preds, err := builder.pullupCorrelatedPredicates(id, ctx, kind, false, predicatePullup{byteKeyBoundary: -1, preserveBoundary: -1})
		if err != nil {
			return 0, nil, err
		}
		filterPreds, joinPreds := decreaseDepthAndDispatch(preds)
		hasGates = hasGates || len(filterPreds) > 0
		joinPreds, err = builder.qualifyMarkPredicates(outerID, inner, joinPreds, true)
		if err != nil {
			return 0, nil, err
		}
		if len(joinPreds) == 0 {
			joinPreds = []*Expr{constTrue}
		}
		var mark *Expr
		outerID, mark, err = builder.insertMarkJoinWithNullablePredicates(outerID, inner, joinPreds, nil, false, true, ctx)
		if err != nil {
			return 0, nil, err
		}
		mark, err = builder.applyExistenceGates(mark, filterPreds, false)
		if err != nil {
			return 0, nil, err
		}
		marks = append(marks, mark)
	}
	result, err := combinePlanExprsBalanced(builder.GetContext(), "or", marks)
	if err != nil {
		return 0, nil, err
	}
	if hasGates {
		result = applyDistributivity(builder.GetContext(), result)
	}
	if kind == plan.SubqueryRef_NOT_EXISTS {
		result, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "not", []*Expr{result})
	}
	return outerID, result, err
}

// A predicate independent of the inner row gates a single existence result.
// In NOT EXISTS, negate the conjunction so a false or NULL gate makes the
// subquery empty rather than filtering the containing row.
func (builder *QueryBuilder) applyExistenceGates(mark *Expr, gates []*Expr, negated bool) (*Expr, error) {
	gates = splitPlanConjunctions(gates)
	predicates := make([]*Expr, len(gates)+1)
	predicates[0] = mark
	copy(predicates[1:], gates)
	for i, expr := range predicates {
		if i == 0 && mark.Typ.NotNullable {
			continue
		}
		if fn := expr.GetF(); fn != nil && fn.Func != nil && function.ProducesNoNull(fn.Func.Obj) {
			continue
		}
		predicate, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "istrue", []*Expr{expr})
		if err != nil {
			return nil, err
		}
		predicates[i] = predicate
	}
	result, err := combinePlanExprsBalanced(builder.GetContext(), "and", predicates)
	if err == nil && negated {
		return BindFuncExprImplByPlanExpr(builder.GetContext(), "not", []*Expr{result})
	}
	return result, err
}

// EXISTS reduces a MARK result to true or false, so it can keep exact nullable
// integer equalities as hash keys. Membership must retain UNKNOWN instead.
// Other predicates stay ISTRUE-qualified unless their inputs prove they cannot
// yield UNKNOWN.
func (builder *QueryBuilder) qualifyMarkPredicates(left, right int32, predicates []*Expr, existenceSemantics bool) ([]*Expr, error) {
	var leftTags, rightTags map[int32]bool
	if existenceSemantics {
		leftTags, rightTags = make(map[int32]bool), make(map[int32]bool)
		for _, tag := range builder.enumerateTags(left) {
			leftTags[tag] = true
		}
		for _, tag := range builder.enumerateTags(right) {
			rightTags[tag] = true
		}
	}
	for i, pred := range predicates {
		if (existenceSemantics && safeCorrelatedIntegerHashEquality(pred, leftTags, rightTags)) ||
			builder.markPredicatesNeverUnknown(left, right, []*Expr{pred}) {
			continue
		}
		qualified, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "istrue", []*Expr{pred})
		if err != nil {
			return nil, err
		}
		predicates[i] = qualified
	}
	return predicates, nil
}

// safeCorrelatedIntegerHashEquality restricts null-preserving MARK keys to
// exact integer equality between the outer and inner sides.
func safeCorrelatedIntegerHashEquality(expr *Expr, leftTags, rightTags map[int32]bool) bool {
	if fn := expr.GetF(); fn != nil && fn.Func != nil && fn.Func.ObjName == "istrue" && len(fn.Args) == 1 {
		expr = fn.Args[0]
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil || len(fn.Args) != 2 ||
		fn.Func.ObjName != "=" && !IsEqualFunc(fn.Func.Obj) {
		return false
	}
	if fn.Args[0] == nil || fn.Args[1] == nil {
		return false
	}
	_, _, leftOK := integerTypeWidth(types.T(fn.Args[0].Typ.Id))
	_, _, rightOK := integerTypeWidth(types.T(fn.Args[1].Typ.Id))
	if !leftOK || !rightOK || !exactHashJoinEquality(fn.Args[0], fn.Args[1]) {
		return false
	}
	firstSide := getJoinSide(fn.Args[0], leftTags, rightTags, 0)
	secondSide := getJoinSide(fn.Args[1], leftTags, rightTags, 0)
	return firstSide == JoinSideLeft && secondSide == JoinSideRight ||
		firstSide == JoinSideRight && secondSide == JoinSideLeft
}

// unionMembershipArms identifies positional UNION inputs whose bound output
// representation is already the set's common representation. No plan node
// may be shared: predicate pull-up mutates each accepted arm in place.
func (builder *QueryBuilder) unionMembershipArms(root int32) ([]int32, bool) {
	project := builder.qry.Nodes[root]
	if project.NodeType != plan.Node_PROJECT || len(project.Children) != 1 || len(project.BindingTags) != 1 ||
		project.Limit != nil || project.Offset != nil || project.RankOption != nil || len(project.ProjectList) == 0 {
		return nil, false
	}
	width := len(project.ProjectList)
	seen := make(map[int32]bool)
	var arms []int32
	sameType := func(left, right plan.Type) bool {
		left.NotNullable = right.NotNullable
		return equalPlanType(&left, &right)
	}
	var visit func(int32) bool
	visit = func(id int32) bool {
		if id < 0 || int(id) >= len(builder.qry.Nodes) || seen[id] {
			return false
		}
		seen[id] = true
		node := builder.qry.Nodes[id]
		if node == nil || node.Limit != nil || node.Offset != nil || node.RankOption != nil ||
			node.NotCacheable || len(node.OrderBy) != 0 || len(node.SourceStep) != 0 {
			return false
		}
		if node.NodeType == plan.Node_UNION || node.NodeType == plan.Node_UNION_ALL {
			if len(node.Children) != 2 || len(node.BindingTags) != 1 || len(node.ProjectList) != width ||
				node.Children[0] < 0 || int(node.Children[0]) >= len(builder.qry.Nodes) {
				return false
			}
			if node.NodeType == plan.Node_UNION {
				// DISTINCT may select a different representative. It is safe
				// to omit only when its physical keys retain every value bit
				// relevant to the bound SQL comparison.
				if len(node.GroupByHashKey) != 0 {
					return false
				}
				for i, expr := range node.ProjectList {
					if _, special := builder.mysqlSpecialStorageByDisplayNode[[2]int32{node.NodeId, int32(i)}]; special || expr == nil {
						return false
					}
					_, canonical, err := PhysicalEqualityKey(builder.GetContext(), expr)
					if err != nil || canonical || !exactHashJoinEquality(expr, expr) {
						return false
					}
				}
			}
			left := builder.qry.Nodes[node.Children[0]]
			if left == nil || len(left.BindingTags) != 1 {
				return false
			}
			for i, expr := range node.ProjectList {
				if expr == nil || project.ProjectList[i] == nil {
					return false
				}
				col := expr.GetCol()
				if col == nil || col.RelPos != left.BindingTags[0] || col.ColPos != int32(i) ||
					!sameType(expr.Typ, project.ProjectList[i].Typ) {
					return false
				}
			}
			return visit(node.Children[0]) && visit(node.Children[1])
		}
		if node.NodeType != plan.Node_PROJECT || len(node.Children) != 1 || len(node.BindingTags) != 1 ||
			len(node.ProjectList) != width {
			return false
		}
		if node.Children[0] < 0 || int(node.Children[0]) >= len(builder.qry.Nodes) {
			return false
		}
		child := builder.qry.Nodes[node.Children[0]]
		if child == nil {
			return false
		}
		if child.NodeType == plan.Node_UNION || child.NodeType == plan.Node_UNION_ALL {
			if len(child.BindingTags) != 1 || len(child.ProjectList) != width {
				return false
			}
			for i, expr := range node.ProjectList {
				if expr == nil || child.ProjectList[i] == nil {
					return false
				}
				col := expr.GetCol()
				if col == nil || col.RelPos != child.BindingTags[0] || col.ColPos != int32(i) ||
					!sameType(expr.Typ, child.ProjectList[i].Typ) {
					return false
				}
			}
			return visit(node.Children[0])
		}
		if child.NodeType != plan.Node_FILTER && child.NodeType != plan.Node_TABLE_SCAN {
			return false
		}
		for i, expr := range node.ProjectList {
			if expr == nil || project.ProjectList[i] == nil || !sameType(expr.Typ, project.ProjectList[i].Typ) {
				return false
			}
		}
		source := node.Children[0]
		if seen[source] {
			return false
		}
		seen[source] = true
		if child.NodeType == plan.Node_FILTER {
			if len(child.Children) != 1 || seen[child.Children[0]] {
				return false
			}
			seen[child.Children[0]] = true
		}
		arms = append(arms, id)
		return true
	}
	if !visit(root) || len(arms) < 2 {
		return nil, false
	}
	return arms, true
}

// Quantified comparisons distribute over UNION in three-valued logic when
// duplicate elimination cannot change a comparison's result.
// Each arm keeps its own correlation predicate and already-coerced output;
// MARK joins preserve SQL three-valued membership semantics.
func (builder *QueryBuilder) flattenCorrelatedUnionMembership(
	outerID, subID int32, subquery *plan.SubqueryRef, subCtx, ctx *BindContext,
) (int32, *Expr, bool, error) {
	switch subquery.Typ {
	case plan.SubqueryRef_IN, plan.SubqueryRef_NOT_IN, plan.SubqueryRef_ANY, plan.SubqueryRef_ALL:
	default:
		return outerID, nil, false, nil
	}
	inputs, _, commonKeys := builder.correlatedUnionExistenceInputs(subID, plan.SubqueryRef_EXISTS, false)
	if len(inputs) == 0 || commonKeys || subquery.Child == nil ||
		hasCorrCol(subquery.Child) || !repeatableUnionExpr(subquery.Child) ||
		!paginationExpressionSafeWithLiteralCasts(subquery.Child, true) {
		return outerID, nil, false, nil
	}
	outerTags := make(map[int32]bool)
	for _, tag := range builder.enumerateTags(outerID) {
		outerTags[tag] = true
	}
	if !containsOnlyTags(subquery.Child, outerTags) {
		return outerID, nil, false, nil
	}
	hasUncorrelatedArm := false
	allCorrelatedArmsHaveExactKey := true
	for _, input := range inputs {
		correlated := false
		hasExactKey := false
		for _, filter := range builder.qry.Nodes[input].FilterList {
			if !hasCorrCol(filter) {
				continue
			}
			correlated = true
			for _, predicate := range splitPlanConjunctions([]*Expr{filter}) {
				if correlatedSetEquality(predicate) && !unsafeCorrelatedSetEquality(predicate) {
					hasExactKey = true
					break
				}
			}
		}
		hasUncorrelatedArm = hasUncorrelatedArm || !correlated
		allCorrelatedArmsHaveExactKey = allCorrelatedArmsHaveExactKey && (!correlated || hasExactKey)
	}
	// Keep all-correlated arms on the keyed path. Splitting an unkeyed predicate
	// into MARK joins could compare every outer row with every input row.
	if !hasUncorrelatedArm && !allCorrelatedArmsHaveExactKey {
		return outerID, nil, false, nil
	}
	arms, ok := builder.unionMembershipArms(subID)
	root := builder.qry.Nodes[subID]
	if !ok || root.BindingTags[0] != subCtx.rootTag() {
		return outerID, nil, false, nil
	}
	op := "="
	if subquery.Typ == plan.SubqueryRef_ANY || subquery.Typ == plan.SubqueryRef_ALL {
		op = subquery.Op
	}
	comparison, err := builder.generateRowComparison(op, DeepCopyExpr(subquery.Child), subCtx, false)
	if err != nil {
		return 0, nil, false, err
	}
	if subquery.Typ == plan.SubqueryRef_ALL {
		comparison, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "not", []*Expr{comparison})
		if err != nil {
			return 0, nil, false, err
		}
	}
	if !paginationExpressionSafeWithLiteralCasts(comparison, true) || unsafeCorrelatedSetMembership(comparison) {
		return outerID, nil, false, nil
	}
	marks := make([]*Expr, 0, len(arms))
	for _, armID := range arms {
		arm, preds, pullErr := builder.pullupCorrelatedPredicates(armID, ctx, subquery.Typ, false, predicatePullup{byteKeyBoundary: -1, preserveBoundary: -1})
		if pullErr != nil {
			return 0, nil, false, pullErr
		}
		_, joinPreds := decreaseDepthAndDispatch(preds)
		joinPreds, err = builder.qualifyMarkPredicates(outerID, arm, joinPreds, false)
		if err != nil {
			return 0, nil, false, err
		}
		armComparison := DeepCopyExpr(comparison)
		replaceColRefTag(armComparison, subCtx.rootTag(), builder.qry.Nodes[arm].BindingTags[0])
		allPreds := append(slices.Clone(joinPreds), armComparison)
		armComparison.Typ.NotNullable = builder.markPredicatesNeverUnknown(outerID, arm, allPreds)
		var mark *Expr
		outerID, mark, err = builder.insertMarkJoin(outerID, arm, joinPreds, armComparison, false, ctx)
		if err != nil {
			return 0, nil, false, err
		}
		marks = append(marks, mark)
	}
	result, err := combinePlanExprsBalanced(builder.GetContext(), "or", marks)
	if err == nil && (subquery.Typ == plan.SubqueryRef_NOT_IN || subquery.Typ == plan.SubqueryRef_ALL) {
		result, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "not", []*Expr{result})
	}
	return outerID, result, true, err
}

func (builder *QueryBuilder) sameUnionExistenceInput(left, right int32) bool {
	l, leftOK := builder.collectPlanIdentity(left, false)
	r, rightOK := builder.collectPlanIdentity(right, false)
	if !leftOK || !rightOK {
		return false
	}
	leftNodes, leftOK := l.normalize(true)
	rightNodes, rightOK := r.normalize(true)
	if !leftOK || !rightOK {
		return false
	}
	// Compare equivalent correlated equalities in the same direction while
	// retaining their actual local positions, outer references, and types.
	for _, nodes := range [][]*plan.Node{leftNodes, rightNodes} {
		for _, node := range nodes {
			for i, filter := range node.FilterList {
				if normalized, ok := normalizeCorrelatedSetFilter(filter, func(*plan.ColRef) bool { return true }); ok {
					node.FilterList[i] = normalized
				}
			}
			if !sortTotalPlanFilters(node.FilterList) || !sortTotalPlanFilters(node.BlockFilterList) {
				return false
			}
		}
	}
	return equalPlanIdentities(leftNodes, rightNodes)
}

// Filters are conjunctive. Only reorder their proof copies when every
// expression is total and repeatable, so evaluation errors and side effects
// cannot depend on their original order.
func sortTotalPlanFilters(filters []*Expr) bool {
	if len(filters) < 2 {
		return true
	}
	type entry struct {
		expr *Expr
		key  []byte
	}
	entries := make([]entry, len(filters))
	for i, expr := range filters {
		if !paginationExpressionSafeWithLiteralCasts(expr, true) || !repeatableUnionExpr(expr) {
			return true
		}
		key, err := proto.Marshal(expr)
		if err != nil {
			return false
		}
		entries[i] = entry{expr: expr, key: key}
	}
	slices.SortFunc(entries, func(a, b entry) int { return bytes.Compare(a.key, b.key) })
	for i, item := range entries {
		filters[i] = item.expr
	}
	return true
}

// sameUngroupedSetInput proves that every aggregate operand has the same
// stable input, so all operands become empty at the same time.
func (builder *QueryBuilder) sameUngroupedSetInput(set *plan.Node) bool {
	if len(set.Children) != 2 {
		return false
	}
	var inputs [2]int32
	for i, child := range set.Children {
		for {
			node := builder.qry.Nodes[child]
			if node.Limit != nil || node.Offset != nil || node.NotCacheable || len(node.OrderBy) != 0 || len(node.SourceStep) != 0 {
				return false
			}
			if node.NodeType == plan.Node_AGG {
				if len(node.GroupBy) != 0 || len(node.Children) != 1 {
					return false
				}
				inputs[i] = node.Children[0]
				break
			}
			if node.NodeType != plan.Node_PROJECT || len(node.Children) != 1 {
				return false
			}
			child = node.Children[0]
		}
		id := inputs[i]
		for {
			node := builder.qry.Nodes[id]
			if node.Limit != nil || node.Offset != nil || node.NotCacheable || len(node.OrderBy) != 0 || len(node.SourceStep) != 0 {
				return false
			}
			for _, list := range [][]*Expr{node.FilterList, node.BlockFilterList, node.ProjectList} {
				for _, expr := range list {
					if !repeatableUnionExpr(expr) {
						return false
					}
				}
			}
			if node.NodeType == plan.Node_TABLE_SCAN {
				if !correlatedSetScan(node) {
					return false
				}
				break
			}
			if (node.NodeType != plan.Node_FILTER && node.NodeType != plan.Node_PROJECT) || len(node.Children) != 1 {
				return false
			}
			id = node.Children[0]
		}
	}
	return builder.sameUnionExistenceInput(inputs[0], inputs[1])
}

// sameCorrelatedSetFilters proves that all set inputs use the same correlated
// equality keys. Local scan binding tags are irrelevant across the operands;
// outer bindings, types, and key positions must still agree.
func sameCorrelatedSetFilters(filters [][]*Expr) bool {
	var first []*Expr
	for i, group := range filters {
		var keys []*Expr
		var ordinal int32
		for _, filter := range group {
			if !hasCorrCol(filter) {
				continue
			}
			if !allCorrColsAtDepthOne(filter) {
				return false
			}
			key, ok := normalizeCorrelatedSetFilter(filter, func(col *plan.ColRef) bool {
				col.RelPos, col.ColPos, col.Name, col.TblName, col.DbName = 0, ordinal, "", "", ""
				ordinal++
				return true
			})
			if !ok {
				return false
			}
			keys = append(keys, key)
		}
		if i == 0 {
			first = keys
			continue
		}
		if len(first) != len(keys) {
			return false
		}
		for j := range first {
			if !proto.Equal(first[j], keys[j]) {
				return false
			}
		}
	}
	return true
}

func normalizeCorrelatedSetFilter(expr *Expr, mapColumn func(*plan.ColRef) bool) (*Expr, bool) {
	if !correlatedKeyEquality(expr) {
		return nil, false
	}
	copy := DeepCopyExpr(expr)
	fn := copy.GetF()
	if fn.Func.ObjName == "istrue" {
		fn = fn.Args[0].GetF()
	}
	if !hasCorrCol(fn.Args[0]) {
		fn.Args[0], fn.Args[1] = fn.Args[1], fn.Args[0]
	}
	ok := true
	_ = visitPlanExprTree(copy, func(e *Expr) error {
		if col := e.GetCol(); col != nil && !mapColumn(col) {
			ok = false
		}
		return nil
	})
	return copy, ok
}

// Inspect nested equality predicates too: the optimizer can extract a common
// conjunct from AND/OR and use it as a hash-join key.
func unsafeCorrelatedSetEquality(expr *Expr) bool {
	unsafe := false
	_ = visitPlanExprTree(expr, func(current *Expr) error {
		fn := current.GetF()
		if fn == nil || fn.Func == nil || len(fn.Args) != 2 ||
			(fn.Func.ObjName != "=" && !IsEqualFunc(fn.Func.Obj)) {
			return nil
		}
		left, right := fn.Args[0], fn.Args[1]
		if hasCorrCol(right) && !exprHasColRef(right) && !hasCorrCol(left) && exprHasColRef(left) {
			left, right = right, left
		}
		if hasCorrCol(left) && !exprHasColRef(left) && !hasCorrCol(right) && exprHasColRef(right) &&
			!exactHashJoinEquality(left, right) {
			unsafe = true
		}
		return nil
	})
	return unsafe
}

func unsafeCorrelatedSetMembership(expr *Expr) bool {
	unsafe := false
	_ = visitPlanExprTree(expr, func(current *Expr) error {
		fn := current.GetF()
		if fn != nil && fn.Func != nil && len(fn.Args) == 2 &&
			(fn.Func.ObjName == "=" || fn.Func.ObjName == "<>" || fn.Func.ObjName == "!=" || IsEqualFunc(fn.Func.Obj)) &&
			!exactHashJoinEquality(fn.Args[0], fn.Args[1]) {
			unsafe = true
		}
		return nil
	})
	return unsafe
}

// Set operators compare their bound output values, not their input expressions.
// Reuse the physical equality-key owner when it supplies a canonical key.
func (builder *QueryBuilder) correlatedSetValuesHaveExactKeys(node *plan.Node) bool {
	values := node.ProjectList
	if node.NodeType == plan.Node_DISTINCT {
		if len(node.Children) != 1 {
			return false
		}
		values = builder.qry.Nodes[node.Children[0]].ProjectList
	}
	if len(values) == 0 {
		return false
	}
	return builder.correlatedSetExprsHaveExactKeys(values)
}

func (builder *QueryBuilder) correlatedSetExprsHaveExactKeys(values []*Expr) bool {
	for _, value := range values {
		_, canonical, err := PhysicalEqualityKey(builder.GetContext(), value)
		if err != nil || (!canonical && !exactHashJoinEquality(value, value)) {
			return false
		}
	}
	return true
}

// Every operator that compares values within a newly partitioned subquery
// must use equality keys with the same semantics as the SQL values. UNION ALL
// does not compare its inputs, but its children may still group or deduplicate.
func (builder *QueryBuilder) correlatedSetNodeHasExactKeys(node *plan.Node) bool {
	switch {
	case isSetOperation(node.NodeType):
		return node.NodeType == plan.Node_UNION_ALL || builder.correlatedSetValuesHaveExactKeys(node)
	case node.NodeType == plan.Node_DISTINCT:
		return builder.correlatedSetValuesHaveExactKeys(node)
	case node.NodeType == plan.Node_AGG:
		if len(node.GroupByHashKey) == 0 {
			if !builder.correlatedSetExprsHaveExactKeys(node.GroupBy) {
				return false
			}
		} else {
			for _, pos := range node.GroupByHashKey {
				if pos < 0 || int(pos) >= len(node.GroupBy) ||
					!builder.correlatedSetExprsHaveExactKeys(node.GroupBy[pos:pos+1]) {
					return false
				}
			}
		}
		for _, expr := range node.AggList {
			f := expr.GetF()
			if f == nil || f.Func == nil {
				return false
			}
			if uint64(f.Func.Obj)&function.Distinct != 0 && !builder.correlatedSetExprsHaveExactKeys(f.Args) {
				return false
			}
		}
	}
	return true
}

func (builder *QueryBuilder) hasCorrelatedDerivedSetBoundary(id int32) bool {
	if _, ok := builder.correlatedDerivedSetBoundary[id]; ok {
		return true
	}
	for _, child := range builder.qry.Nodes[id].Children {
		if builder.hasCorrelatedDerivedSetBoundary(child) {
			return true
		}
	}
	return false
}

// A non-equality predicate can select several inner keys for one outer row.
// Deduplicating on the inner key before filtering would count those keys as
// separate scalar results. Join each set operand to the outer row domain
// before its DISTINCT or GROUP BY, and carry the row identity in the set key.
func (builder *QueryBuilder) partitionCorrelatedInput(outerID, subID int32, kind plan.SubqueryRef_Type, ctx *BindContext, selective bool, demand *Expr, strictKeys bool) (int32, *plan.Expr, bool, bool, error) {
	// Prove the inner boundary before copying any outer input. Spectator outer
	// rows must not introduce errors or repeat side effects.
	var columns []*Expr
	columnSet := make(map[[2]int32]bool)
	needsPartitioning := false
	rootDistinct := false
	correlationNeedsDomain := false
	hasUngrouped := false
	foundSet, foundWindow, fallibleWindow := false, false, false
	fallibleProjection := false
	unsafeEquality := false
	unsafeSetValues := false
	var scans []int32
	var constrainedFilters []*Expr
	filtersByScan := make(map[int32][]*Expr)
	var check func(int32, bool) bool
	check = func(id int32, inSet bool) bool {
		node := builder.qry.Nodes[id]
		if node.Limit != nil || node.Offset != nil || len(node.OrderBy) > 0 && node.NodeType != plan.Node_PARTITION && node.NodeType != plan.Node_SORT ||
			node.RankOption != nil || node.NotCacheable || len(node.SourceStep) > 0 {
			return false
		}
		set := isSetOperation(node.NodeType)
		distinct := node.NodeType == plan.Node_DISTINCT
		_, derivedBoundary := builder.correlatedDerivedSetBoundary[id]
		unsafeSetValues = unsafeSetValues || !builder.correlatedSetNodeHasExactKeys(node)
		switch {
		case set:
			if len(node.Children) != 2 || len(node.BindingTags) != 1 {
				return false
			}
			foundSet = true
			// The common-key pull-up handles UNION only. Membership set
			// operators must retain the per-outer-row domain as a set key.
			needsPartitioning = needsPartitioning || (node.NodeType != plan.Node_UNION && node.NodeType != plan.Node_UNION_ALL)
		case node.NodeType == plan.Node_WINDOW:
			repeatable, total := windowInputSafety(node)
			if !repeatable {
				return false
			}
			foundWindow = true
			fallibleWindow = fallibleWindow || !total
		case node.NodeType == plan.Node_SORT:
			if len(builder.ctxByNode[subID].windows) == 0 {
				return false
			}
			for _, order := range node.OrderBy {
				if paginationHasCorrCol(order.Expr) || !correlatedSetExpressionSafe(order.Expr) {
					return false
				}
			}
		case node.NodeType == plan.Node_PARTITION:
			if len(node.Children) != 1 {
				return false
			}
		case node.NodeType == plan.Node_TABLE_SCAN:
			if !correlatedSetScan(node) {
				return false
			}
			scans = append(scans, id)
		case node.NodeType == plan.Node_PROJECT || node.NodeType == plan.Node_FILTER || distinct:
			if len(node.Children) != 1 {
				return false
			}
			if distinct {
				if derivedBoundary || !inSet {
					foundSet = true
					// A direct DISTINCT can retain a proven equality key: its
					// value is fixed for each matching outer row. Non-equality
					// correlations below it will require the outer domain.
					rootDistinct = rootDistinct || (!inSet && !derivedBoundary)
					needsPartitioning = needsPartitioning || (!inSet && derivedBoundary)
				}
			}
		case node.NodeType == plan.Node_AGG:
			if len(node.Children) != 1 || len(node.BindingTags) < 2 || slices.Contains(node.GroupingFlag, false) {
				return false
			}
			ungrouped := len(node.GroupBy) == 0
			for _, agg := range node.AggList {
				if !paginationAggregateSafe(agg) || hasCorrCol(agg) {
					return false
				}
				if ungrouped && aggexec.GetEmptyResultKind(agg.GetF().Func.Obj&function.DistinctMask) == aggexec.EmptyResultUnsupported {
					return false
				}
			}
			hasUngrouped = hasUngrouped || ungrouped
		default:
			return false
		}
		for _, exprs := range [][]*Expr{node.ProjectList, node.GroupBy, node.BlockFilterList} {
			for _, expr := range exprs {
				if hasCorrCol(expr) {
					return false
				}
				if mysqlSpecialDisplayColumn(expr) != nil || paginationExpressionSafeWithLiteralCasts(expr, true) {
					continue
				}
				// A repeatable scalar arm can still fail on rows outside its
				// correlated filter. Keep its projection above the domain join.
				if kind != plan.SubqueryRef_SCALAR || !inSet || node.NodeType != plan.Node_PROJECT ||
					!exprHasColRef(expr) || !correlatedScalarDomainRepeatableExpr(expr) {
					return false
				}
				fallibleProjection = true
			}
		}
		for _, filter := range node.FilterList {
			if !correlatedSetExpressionSafe(filter) {
				if !hasCorrCol(filter) {
					return false
				}
				constrainedFilters = append(constrainedFilters, filter)
			}
			if !hasCorrCol(filter) {
				continue
			}
			compatible := true
			_ = visitPlanExprTree(filter, func(expr *Expr) error {
				if corr := expr.GetCorr(); corr != nil {
					if corr.Depth != 1 {
						compatible = false
					} else if ref := [2]int32{corr.RelPos, corr.ColPos}; !columnSet[ref] {
						columnSet[ref] = true
						columns = append(columns, DeepCopyExpr(expr))
					}
				}
				return nil
			})
			if !compatible {
				return false
			}
			unsafeEquality = unsafeEquality || unsafeCorrelatedSetEquality(filter)
			if node.NodeType != plan.Node_FILTER || !inSet ||
				builder.qry.Nodes[node.Children[0]].NodeType != plan.Node_TABLE_SCAN {
				return false
			}
			scanID := node.Children[0]
			filtersByScan[scanID] = append(filtersByScan[scanID], filter)
			correlationNeedsDomain = correlationNeedsDomain || !correlatedSetEquality(filter)
			needsPartitioning = needsPartitioning || correlationNeedsDomain
		}
		for _, child := range node.Children {
			if !check(child, inSet || set || distinct || node.NodeType == plan.Node_WINDOW) {
				return false
			}
		}
		return true
	}
	if !check(subID, false) || !(foundSet || foundWindow) || len(columns) == 0 {
		return subID, nil, false, false, nil
	}
	if fallibleProjection {
		if !foundSet || unsafeSetValues || foundWindow || builder.isForUpdate || builder.qry.StmtType != plan.Query_SELECT {
			return subID, nil, false, false, nil
		}
		// A common key or a preserved scan can include unrequested rows.
		// Evaluate each arm once per distinct tuple of actual parameters.
		needsPartitioning = true
		outerID = builder.beforeScalarJoins(outerID)
	}
	if foundWindow {
		// Appending a GROUP BY key would lose the implicit empty group.
		needsPartitioning = needsPartitioning || hasUngrouped || fallibleWindow
		// An exact inner equality key needs no copy of the outer input.
		// All other correlations must filter each parameter's rows first.
		for _, filters := range filtersByScan {
			if _, ok := correlatedWindowKeys(filters); !ok {
				needsPartitioning = true
			}
		}
		if !foundSet && !needsPartitioning {
			return subID, nil, false, false, nil
		}
	}
	// Consider the input below pagination as a candidate domain. The checks
	// below must prove it safe before copying it; the final join still
	// enforces cardinality on the actual selected rows.
	outerRoot := outerID
	if input, ok := correlatedSetInputBeforePage(builder.qry.Nodes[outerID]); ok {
		outerID = input
	}
	// A domain is keyed either by one source row or by the values of all
	// correlated columns. The latter also handles joined and null-extended
	// outer inputs while preserving duplicate outer rows.
	slices.SortFunc(columns, func(a, b *Expr) int {
		if a.GetCorr().RelPos != b.GetCorr().RelPos {
			return int(a.GetCorr().RelPos) - int(b.GetCorr().RelPos)
		}
		return int(a.GetCorr().ColPos) - int(b.GetCorr().ColPos)
	})
	outerTags := make(map[int32]bool)
	for _, tag := range builder.enumerateTags(outerID) {
		outerTags[tag] = true
	}
	sourceTag := columns[0].GetCorr().RelPos
	singleSource := true
	for _, column := range columns {
		corr := column.GetCorr()
		if !outerTags[corr.RelPos] {
			return subID, nil, false, false, nil
		}
		singleSource = singleSource && corr.RelPos == sourceTag
	}
	var outerScan *plan.Node
	var outerKey *Expr
	var outerFilters []*Expr
	var scanDomain bool
	if singleSource {
		outerScan, outerKey, outerFilters, scanDomain = builder.correlatedSetScanDomain(outerID, sourceTag)
	}
	// A filtered scan keyed by its own primary key is already an exact,
	// duplicate-free domain. A preserved side of a join may be a superset.
	if fallibleProjection && outerID == outerRoot {
		input := builder.qry.Nodes[outerID]
		if input.NodeType == plan.Node_FILTER && len(input.Children) == 1 {
			input = builder.qry.Nodes[input.Children[0]]
		}
		if !scanDomain || input != outerScan || !columnSet[[2]int32{sourceTag, outerKey.GetCol().ColPos}] {
			scanDomain, outerFilters = false, nil
		}
	}
	valueDomainSafe := false
	var whereFilters []*Expr
	if scanDomain {
		scanTags := map[int32]bool{sourceTag: true}
		// A preserved input may still be filtered by WHERE conditions on other
		// bindings. Use the actual outer relation when a semijoin can both
		// apply those conditions and avoid materializing duplicate matches.
		whereFilters = splitPlanConjunctions(ctx.whereFilters)
		filters := whereFilters
		if selective && demand != nil {
			filters = append(slices.Clone(filters), demand)
		}
		externalFilter := false
		for _, filter := range filters {
			if containsOnlyTags(filter, outerTags) && !containsOnlyTags(filter, scanTags) && !hasCorrCol(filter) &&
				paginationExpressionSafeWithLiteralCasts(filter, true) {
				externalFilter = true
				break
			}
		}
		if externalFilter && builder.correlatedSetValueDomainSafe(outerID, columns) {
			var safeFilters []*Expr
			for _, filter := range filters {
				if containsOnlyTags(filter, outerTags) && !hasCorrCol(filter) &&
					paginationExpressionSafeWithLiteralCasts(filter, true) {
					safeFilters = append(safeFilters, filter)
				}
			}
			_, _, _, valueDomainSafe = builder.correlatedSetDomainSemiJoin(outerID, columns, safeFilters)
			if valueDomainSafe {
				scanDomain, outerFilters = false, nil
			}
		}
		if scanDomain {
			outerTags = scanTags
		}
	}
	// Repeated parameters must not multiply the rows sorted by a window.
	// Keep a scan identity when it is already part of the parameter tuple.
	if foundWindow && scanDomain && !columnSet[[2]int32{sourceTag, outerKey.GetCol().ColPos}] &&
		builder.qry.StmtType == plan.Query_SELECT && !builder.isForUpdate && builder.correlatedSetValueDomainSafe(outerScan.NodeId, columns) {
		outerID, scanDomain, valueDomainSafe = outerScan.NodeId, false, true
	}
	if !scanDomain && outerKey != nil {
		ref := outerKey.GetCol()
		if !columnSet[[2]int32{ref.RelPos, ref.ColPos}] {
			// Distinct parameter tuples can be shared across source rows unless
			// the tuple already includes the source's unique identity.
			outerKey = nil
			if len(columns) == 1 && columns[0].Typ.NotNullable &&
				correlatedPaginationPartitionTypeSupported(types.T(columns[0].Typ.Id)) {
				col := columns[0].GetCorr()
				if col.ColPos >= 0 && int(col.ColPos) < len(outerScan.TableDef.Cols) &&
					outerScan.TableDef.Cols[col.ColPos] != nil &&
					outerScan.TableDef.Cols[col.ColPos].Typ.NotNullable {
					// A non-null integer's native equality is also its exact
					// parameter identity; no tuple encoding is needed.
					outerKey = DeepCopyExpr(columns[0])
				}
			}
		}
	}
	if outerKey != nil {
		if ref := outerKey.GetCol(); ref != nil {
			outerKey.Expr = &plan.Expr_Corr{Corr: &plan.CorrColRef{RelPos: ref.RelPos, ColPos: ref.ColPos, Depth: 1}}
		}
	}
	if !scanDomain {
		mode := ordinarySetDomain
		if fallibleProjection {
			mode = scalarSetDomain
		}
		if builder.isForUpdate || builder.qry.StmtType != plan.Query_SELECT ||
			(!valueDomainSafe && !builder.correlatedSetValueDomainInputSafe(outerID, columns, mode, nil)) {
			return subID, nil, false, false, nil
		}
		if outerKey == nil {
			var err error
			outerKey, err = BindFuncExprImplByPlanExpr(builder.GetContext(), function.SerialFullFunctionName, DeepCopyExprList(columns))
			if err != nil {
				return subID, nil, false, false, err
			}
			outerKey.Typ.NotNullable = true
		}
	}

	guarded := selective
	if guarded && (demand == nil || hasCorrCol(demand) || !containsOnlyTags(demand, outerTags) ||
		!paginationExpressionSafeWithLiteralCasts(demand, true)) {
		if strictKeys || hasUngrouped || fallibleWindow || fallibleProjection || !correlationNeedsDomain || unsafeEquality || len(constrainedFilters) != 0 {
			return subID, nil, false, false, nil
		}
		// The existing total non-equality domain does not require the new
		// aggregate-completion or derived-set transformations.
		guarded = false
	}
	if !needsPartitioning && (!rootDistinct || !unsafeEquality) {
		filters := make([][]*Expr, len(scans))
		for i, scan := range scans {
			filters[i] = filtersByScan[scan]
		}
		if (!strictKeys || !unsafeEquality && !unsafeSetValues) && sameCorrelatedSetFilters(filters) && (!hasUngrouped ||
			kind == plan.SubqueryRef_SCALAR && builder.scalarSetHasSharedAggregateInput(subID)) {
			if len(constrainedFilters) == 0 {
				// The common-key input is total; only the final join must be
				// restricted to rows that demand the subquery result.
				return subID, nil, guarded, true, nil
			}
			if !selective {
				// Identical equality keys already use the ordinary pull-up path.
				// It does not need an additional filtered domain.
				return subID, nil, false, false, nil
			}
		}
	}
	if unsafeEquality {
		return subID, nil, false, false, nil
	}
	if unsafeSetValues && (strictKeys || hasUngrouped || !correlationNeedsDomain) {
		return subID, nil, false, false, nil
	}

	if guarded {
		outerFilters = append(outerFilters, demand)
	}
	if whereFilters == nil {
		whereFilters = splitPlanConjunctions(ctx.whereFilters)
	}
	for _, filter := range whereFilters {
		// A bound parameter is stable while repeating the original WHERE
		// within this execution, including its binder-inserted integer cast.
		safe := containsOnlyTags(filter, outerTags) && !hasCorrCol(filter) &&
			(paginationExpressionSafeWithLiteralCasts(filter, true) ||
				fallibleProjection && correlatedScalarDomainPredicateSafe(filter))
		if (fallibleProjection || fallibleWindow) && !safe {
			current, other := correlatedScalarDomainSubqueries(filter, subID)
			if !current || other {
				return subID, nil, false, false, nil
			}
		}
		if guarded && !safe {
			return subID, nil, false, false, moerr.NewNYI(builder.GetContext(), "conditional correlated set without a safe outer filter")
		}
		if safe && (guarded || !scanDomain || containsTag(filter, sourceTag)) {
			outerFilters = append(outerFilters, filter)
		}
	}
	if len(constrainedFilters) != 0 {
		ranges := integerRangesFromFilters(outerFilters)
		for _, filter := range constrainedFilters {
			if !correlatedSetExpressionSafeWithColumns(filter, ranges) {
				return subID, nil, false, false, nil
			}
		}
	}
	var outerPage *plan.Node
	if scanDomain {
		outerPage = builder.repeatableCorrelatedSetPage(outerRoot, outerScan, columns)
	}
	// Never evaluate a fallible arm on a superset of the selected page.
	if fallibleProjection && outerID != outerRoot && outerPage == nil {
		return subID, nil, false, false, nil
	}
	outerDomain := func() (int32, *Expr, map[[2]int32]*Expr) {
		if !scanDomain {
			return builder.copyCorrelatedSetValueDomain(outerID, ctx, outerFilters, columns, outerKey)
		}
		filters := outerScan.FilterList
		if outerPage == nil {
			filters = append(append([]*Expr(nil), filters...), outerFilters...)
		}
		source := builder.copyScanForIndexPrefilter(ctx, outerScan, filters)
		tag := builder.qry.Nodes[source].BindingTags[0]
		if outerPage != nil {
			tags := map[int32]int32{sourceTag: tag}
			page := DeepCopyNode(outerPage)
			page.Children = []int32{source}
			for _, order := range page.OrderBy {
				remapCorrelatedSetDomainExpr(order.Expr, tags)
			}
			source = builder.appendNode(page, ctx)
			// Demand is evaluated on the selected page, not before OFFSET.
			if len(outerFilters) != 0 {
				filters := DeepCopyExprList(outerFilters)
				for _, filter := range filters {
					remapCorrelatedSetDomainExpr(filter, tags)
				}
				source = builder.appendNode(&plan.Node{NodeType: plan.Node_FILTER, Children: []int32{source}, FilterList: filters}, ctx)
			}
		}
		mapping := make(map[[2]int32]*Expr, len(columns))
		for _, column := range columns {
			corr := column.GetCorr()
			mapping[[2]int32{corr.RelPos, corr.ColPos}] = GetColExpr(column.Typ, tag, corr.ColPos)
		}
		return source, GetColExpr(outerKey.Typ, tag, outerKey.GetCorr().ColPos), mapping
	}
	var partition func(int32) (int32, *Expr, map[[2]int32]*Expr, error)
	partition = func(id int32) (int32, *Expr, map[[2]int32]*Expr, error) {
		node := builder.qry.Nodes[id]
		if node.NodeType == plan.Node_TABLE_SCAN {
			source, key, mapping := outerDomain()
			join := builder.appendNode(&plan.Node{
				NodeType: plan.Node_JOIN,
				JoinType: plan.Node_INNER,
				Children: []int32{id, source},
				SpillMem: builder.joinSpillMem,
			}, ctx)
			return join, key, mapping, nil
		}
		left, key, mapping, err := partition(node.Children[0])
		if err != nil {
			return 0, nil, nil, err
		}
		node.Children[0] = left
		switch node.NodeType {
		case plan.Node_FILTER:
			for _, filter := range node.FilterList {
				err = visitPlanExprTree(filter, func(expr *Expr) error {
					if c := expr.GetCorr(); c != nil {
						col := mapping[[2]int32{c.RelPos, c.ColPos}]
						if col == nil {
							return moerr.NewInternalError(builder.GetContext(), "missing correlated set domain column")
						}
						*expr = *DeepCopyExpr(col)
					}
					return nil
				})
				if err != nil {
					return 0, nil, nil, err
				}
			}
		case plan.Node_WINDOW:
			builder.addWindowPartitionKeys(node, []*Expr{key}, ctx)
		case plan.Node_AGG:
			ungrouped := len(node.GroupBy) == 0
			key = builder.pullupThroughAgg(ctx, node, node.BindingTags[0], key)
			if ungrouped {
				domainForAggregate := func() (int32, *Expr) {
					input, inputKey, _ := outerDomain()
					return input, inputKey
				}
				id, key, err = builder.completeCorrelatedSetAggregate(id, key, domainForAggregate, ctx)
				if err != nil {
					return 0, nil, nil, err
				}
			}
		case plan.Node_PROJECT:
			key = builder.pullupThroughProj(ctx, node, node.BindingTags[0], key)
		default:
			if isSetOperation(node.NodeType) {
				node.Children[1], _, _, err = partition(node.Children[1])
				if err != nil {
					return 0, nil, nil, err
				}
				key = builder.pullupThroughProj(ctx, node, node.BindingTags[0], key)
			}
		}
		return id, key, mapping, nil
	}
	root, key, _, err := partition(subID)
	if err != nil {
		return subID, nil, false, false, err
	}
	predicate, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*Expr{outerKey, key})
	return root, predicate, guarded, false, err
}

// Scalar UNION DISTINCT can use the common-key path if every aggregate arm
// has the same input and returns NULL when that input is empty.
func (builder *QueryBuilder) scalarSetHasSharedAggregateInput(id int32) bool {
	for {
		node := builder.qry.Nodes[id]
		if node.Limit != nil || node.Offset != nil || len(node.OrderBy) != 0 || node.RankOption != nil || node.NotCacheable {
			return false
		}
		if node.NodeType == plan.Node_UNION {
			if !builder.sameUngroupedSetInput(node) {
				return false
			}
			for _, child := range node.Children {
				if int(child) >= len(builder.ctxByNode) || builder.ctxByNode[child] == nil ||
					!scalarAggregateResultReturnsNullOnEmpty(builder.ctxByNode[child]) {
					return false
				}
			}
			return true
		}
		if node.NodeType != plan.Node_PROJECT || len(node.Children) != 1 {
			return false
		}
		for _, expr := range node.ProjectList {
			if expr.GetCol() == nil {
				return false
			}
		}
		id = node.Children[0]
	}
}

// completeCorrelatedSetAggregate restores one empty-input aggregate result
// per outer row before a set operation observes the branch's values.
func (builder *QueryBuilder) completeCorrelatedSetAggregate(id int32, groupKey *Expr, domain func() (int32, *Expr), ctx *BindContext) (int32, *Expr, error) {
	node := builder.qry.Nodes[id]
	oldTag := node.BindingTags[1]
	newTag := builder.genNewBindTag()
	node.BindingTags[1] = newTag
	builder.tag2NodeID[newTag] = id
	domainID, domainKey := domain()
	// The join and the projection above it remap column references
	// independently. Keep their copies of the parameter key separate.
	on, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*Expr{DeepCopyExpr(domainKey), groupKey})
	if err != nil {
		return 0, nil, err
	}
	joined := builder.appendNode(&plan.Node{NodeType: plan.Node_JOIN, JoinType: plan.Node_LEFT,
		Children: []int32{domainID, id}, OnList: []*Expr{on}, SpillMem: builder.joinSpillMem}, ctx)
	marker := DeepCopyExpr(groupKey)
	marker.Typ.NotNullable = false
	missing, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "isnull", []*Expr{marker})
	if err != nil {
		return 0, nil, err
	}
	values := make([]*Expr, 0, len(node.AggList)+1)
	for i, aggregate := range node.AggList {
		value := GetColExpr(aggregate.Typ, newTag, int32(i))
		value.Typ.NotNullable = false
		kind := aggexec.GetEmptyResultKind(aggregate.GetF().Func.Obj & function.DistinctMask)
		if kind != aggexec.EmptyResultNull {
			empty, err := makeAggregateEmptyResultExpr(kind, aggregate.Typ)
			if err != nil {
				return 0, nil, err
			}
			value, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "case", []*Expr{DeepCopyExpr(missing), empty, value})
			if err != nil {
				return 0, nil, err
			}
		}
		values = append(values, value)
	}
	keyPos := int32(len(values))
	values = append(values, domainKey)
	project := builder.appendNode(&plan.Node{NodeType: plan.Node_PROJECT, Children: []int32{joined},
		ProjectList: values, BindingTags: []int32{oldTag}}, ctx)
	return project, GetColExpr(domainKey.Typ, oldTag, keyPos), nil
}

func correlatedSetScan(node *plan.Node) bool {
	return node.NodeType == plan.Node_TABLE_SCAN && node.TableDef != nil &&
		node.TableDef.TableType == catalog.SystemOrdinaryRel &&
		!node.TableDef.IsTemporary && !node.TableDef.IsDynamic && node.TableDef.ViewSql == nil &&
		len(node.Children) == 0 && len(node.BindingTags) == 1 && !node.NotCacheable &&
		node.Limit == nil && node.Offset == nil && len(node.OrderBy) == 0 && node.RankOption == nil
}
