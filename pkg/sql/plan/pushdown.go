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
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
)

// rewriteLeftJoinNullFiltersToAnti recognizes the relational anti-join idiom
//
//	left LEFT JOIN right ON match
//	WHERE right.proven_not_null_column IS NULL
//
// when the null-extended side is otherwise unobservable.  A matched right row
// can never pass the predicate, while an unmatched row always does, so the
// result is exactly a left ANTI join.  The marker must trace through pure column
// projections to a NOT NULL scan column.  A general non-NULL expression is not
// sufficient: it may reject the NULL-extended row (for example COALESCE), or its
// evaluation may raise an error that the rewrite would otherwise suppress.
// Keep the proof independent of stats and fail closed for computed or nullable
// markers, volatile predicates, non-equi joins, or any other consumer of the
// right-side bindings.
//
// tagCnt contains references from ancestors only.  This lets the rewrite
// distinguish the anti marker in the current FILTER from a right-side value
// that must still be produced above it.
func (builder *QueryBuilder) rewriteLeftJoinNullFiltersToAnti(
	nodeID int32,
	tagCnt map[int32]int,
) (int32, bool) {
	if builder == nil || builder.qry == nil || nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) {
		return nodeID, false
	}
	if builder.outerAntiPlanningDisabled() {
		return nodeID, false
	}
	node := builder.qry.Nodes[nodeID]
	if node == nil {
		return nodeID, false
	}

	changed := false
	if rewrittenID, ok := builder.tryRewriteLeftJoinNullFilter(nodeID, tagCnt); ok {
		nodeID = rewrittenID
		node = builder.qry.Nodes[nodeID]
		changed = true
	}

	increaseNodeTagCnt(node, 1, tagCnt)
	for i, childID := range node.Children {
		var childChanged bool
		node.Children[i], childChanged = builder.rewriteLeftJoinNullFiltersToAnti(childID, tagCnt)
		changed = changed || childChanged
	}
	increaseNodeTagCnt(node, -1, tagCnt)
	return nodeID, changed
}

func (builder *QueryBuilder) tryRewriteLeftJoinNullFilter(
	nodeID int32,
	ancestorTagCnt map[int32]int,
) (int32, bool) {
	node := builder.qry.Nodes[nodeID]
	if node.NodeType != plan.Node_FILTER || len(node.Children) != 1 || len(node.FilterList) == 0 {
		return nodeID, false
	}
	joinID := node.Children[0]
	if joinID < 0 || int(joinID) >= len(builder.qry.Nodes) {
		return nodeID, false
	}
	join := builder.qry.Nodes[joinID]
	if join == nil || join.NodeType != plan.Node_JOIN || join.JoinType != plan.Node_LEFT ||
		join.IsRightJoin || !builder.IsEquiJoin(join) {
		return nodeID, false
	}
	for _, expr := range join.OnList {
		if ContainsVolatileFunction(expr) {
			return nodeID, false
		}
	}

	leftTags := make(map[int32]bool)
	for _, tag := range builder.enumerateTags(join.Children[0]) {
		leftTags[tag] = true
	}
	rightTags := make(map[int32]bool)
	for _, tag := range builder.enumerateTags(join.Children[1]) {
		rightTags[tag] = true
		if ancestorTagCnt[tag] > 0 {
			return nodeID, false
		}
	}
	if nodeExprListsReferenceTagsExceptFilters(node, rightTags) {
		return nodeID, false
	}

	kept := make([]*plan.Expr, 0, len(node.FilterList))
	found := false
	for _, filter := range node.FilterList {
		if builder.isLeftJoinAntiNullMarker(filter, join.Children[1], leftTags, rightTags) {
			found = true
			continue
		}
		if exprRefsAnyTag(filter, rightTags) || ContainsVolatileFunction(filter) {
			return nodeID, false
		}
		kept = append(kept, filter)
	}
	if !found {
		return nodeID, false
	}

	join.JoinType = plan.Node_ANTI
	node.FilterList = kept
	builder.optimizationHistory = append(builder.optimizationHistory,
		fmt.Sprintf("left-null-to-anti: filter=%d join=%d", node.NodeId, join.NodeId))
	if len(kept) == 0 && len(node.ProjectList) == 0 && len(node.OrderBy) == 0 &&
		node.Limit == nil && node.Offset == nil {
		return joinID, true
	}
	return nodeID, true
}

// outerAntiPlanningDisabled is the operational rollback boundary for the
// outer/anti planning rules.  The default keeps the rules enabled; setting
// optimizer_hints to outerAntiPlanning=1 restores the legacy behavior.
func (builder *QueryBuilder) outerAntiPlanningDisabled() bool {
	return builder != nil && builder.optimizerHints != nil &&
		builder.optimizerHints.outerAntiPlanning != 0
}

func (builder *QueryBuilder) isLeftJoinAntiNullMarker(
	expr *plan.Expr,
	rightChildID int32,
	leftTags, rightTags map[int32]bool,
) bool {
	if expr == nil || ContainsVolatileFunction(expr) {
		return false
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil ||
		(fn.Func.ObjName != "isnull" && fn.Func.ObjName != "is_null") || len(fn.Args) != 1 {
		return false
	}
	arg := fn.Args[0]
	if getJoinSide(arg, leftTags, rightTags, 0) != JoinSideRight {
		return false
	}
	return builder.isLeftJoinAntiMarkerColumn(arg, rightChildID)
}

func (builder *QueryBuilder) isLeftJoinAntiMarkerColumn(
	expr *plan.Expr,
	nodeID int32,
) bool {
	if expr == nil || !expr.Typ.NotNullable || expr.GetCol() == nil {
		return false
	}
	return builder.leftJoinAntiMarkerOriginatesFromNotNullScan(
		expr.GetCol(),
		nodeID,
	)
}

func (builder *QueryBuilder) leftJoinAntiMarkerOriginatesFromNotNullScan(
	col *plan.ColRef,
	nodeID int32,
) bool {
	if builder == nil || builder.qry == nil || col == nil ||
		nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) {
		return false
	}
	node := builder.qry.Nodes[nodeID]
	if node == nil {
		return false
	}

	if sourceExpr, childID, materialized := materializedOutputExprBeforeRemap(node, col); materialized {
		if sourceExpr == nil || !sourceExpr.Typ.NotNullable || sourceExpr.GetCol() == nil {
			return false
		}
		return builder.leftJoinAntiMarkerOriginatesFromNotNullScan(
			sourceExpr.GetCol(),
			childID,
		)
	}

	for _, bindingTag := range node.BindingTags {
		if bindingTag != col.RelPos {
			continue
		}
		if node.NodeType != plan.Node_TABLE_SCAN || node.TableDef == nil ||
			col.ColPos < 0 || int(col.ColPos) >= len(node.TableDef.Cols) ||
			node.TableDef.Cols[col.ColPos] == nil {
			return false
		}
		return node.TableDef.Cols[col.ColPos].Typ.NotNullable
	}

	for childIdx, childID := range node.Children {
		if !builder.nodeContainsBindingTag(childID, col.RelPos) {
			continue
		}
		if nodeNullExtendsChild(node, childIdx) {
			return false
		}
		return builder.leftJoinAntiMarkerOriginatesFromNotNullScan(col, childID)
	}
	return false
}

func nodeExprListsReferenceTagsExceptFilters(node *plan.Node, tags map[int32]bool) bool {
	if node == nil {
		return false
	}
	for _, exprs := range [][]*plan.Expr{
		node.ProjectList,
		node.OnList,
		node.GroupBy,
		node.AggList,
		node.WinSpecList,
		node.TimeWindowPartitionBy,
		node.TblFuncExprList,
		node.BlockFilterList,
		node.FillVal,
		node.OnUpdateExprs,
	} {
		for _, expr := range exprs {
			if exprRefsAnyTag(expr, tags) {
				return true
			}
		}
	}
	for _, order := range node.OrderBy {
		if order != nil && exprRefsAnyTag(order.Expr, tags) {
			return true
		}
	}
	return false
}

func increaseNodeTagCnt(node *plan.Node, inc int, tagCnt map[int32]int) {
	if node == nil {
		return
	}
	increaseTagCntForExprList(node.ProjectList, inc, tagCnt)
	increaseTagCntForExprList(node.OnList, inc, tagCnt)
	increaseTagCntForExprList(node.FilterList, inc, tagCnt)
	increaseTagCntForExprList(node.GroupBy, inc, tagCnt)
	increaseTagCntForExprList(node.AggList, inc, tagCnt)
	increaseTagCntForExprList(node.WinSpecList, inc, tagCnt)
	for _, order := range node.OrderBy {
		if order != nil {
			increaseTagCnt(order.Expr, inc, tagCnt)
		}
	}
}

const maxVectorIndexTopPushdownLimit = uint64(^uint(0) >> 1)

func (builder *QueryBuilder) referencesGuardedPagination(expr *plan.Expr) bool {
	// An unmatched partition has a real row number before the join, so
	// pushing the guarded result there can evaluate an unused scalar.
	return len(builder.guardedPaginationTags) > 0 && exprRefsAnyTag(expr, builder.guardedPaginationTags)
}

func (builder *QueryBuilder) filterPushdownBarrier(expr *plan.Expr) bool {
	return ContainsVolatileFunction(expr) ||
		builder.containsStatementInvariantFilterDiagnostic(expr)
}

// DATABASE() is stable within one execution, but must not be folded into a
// cached plan. Filter the TABLES arms before the local arm observes live
// AUTO_INCREMENT state for a table outside the requested schema.
func (builder *QueryBuilder) canPushTablesDatabaseFilter(node *plan.Node, filter *plan.Expr) bool {
	eq := filter.GetF()
	if len(eq.GetArgs()) != 2 || !IsEqualFunc(eq.Func.GetObj()) {
		return false
	}
	column, value := eq.Args[0], eq.Args[1]
	if column.GetCol() == nil {
		column, value = value, column
	}
	col, db := column.GetCol(), value.GetF()
	if col == nil || db == nil || len(db.Args) != 0 || db.Func.GetObj() != function.EncodeOverloadID(function.DATABASE, 0) {
		return false
	}
	// At an inner join the predicate still names the view's output, not a
	// UNION arm. Use its binding, not the table name or the other join input.
	if node.NodeType == plan.Node_JOIN {
		id, ok := builder.tag2NodeID[col.RelPos]
		if node.JoinType != plan.Node_INNER || !ok {
			return false
		}
		node = builder.qry.Nodes[id]
		for node.NodeType == plan.Node_PROJECT {
			if len(node.Children) != 1 || len(node.BindingTags) != 1 || node.BindingTags[0] != col.RelPos ||
				node.Limit != nil || node.Offset != nil || !passesTablesColumn(node, column) {
				return false
			}
			column = node.ProjectList[col.ColPos]
			col = column.GetCol()
			node = builder.qry.Nodes[node.Children[0]]
		}
	}
	if node.NodeType != plan.Node_UNION_ALL || len(node.BindingTags) != 1 || col.RelPos != node.BindingTags[0] ||
		len(node.Children) != 2 || !inInformationSchemaTables(node) {
		return false
	}
	for _, child := range node.Children {
		if !passesTablesColumn(builder.qry.Nodes[child], column) {
			return false
		}
	}
	return true
}

func inInformationSchemaTables(node *plan.Node) bool {
	if len(node.ViewPath) == 0 {
		return false
	}
	owner := node.ViewPath[len(node.ViewPath)-1]
	return strings.EqualFold(owner.GetDatabaseName(), INFORMATION_SCHEMA) && strings.EqualFold(owner.GetViewName(), "tables")
}

func inInformationSchemaColumns(node *plan.Node) bool {
	if len(node.ViewPath) == 0 {
		return false
	}
	owner := node.ViewPath[len(node.ViewPath)-1]
	return strings.EqualFold(owner.GetDatabaseName(), INFORMATION_SCHEMA) && strings.EqualFold(owner.GetViewName(), "columns")
}

func unwrapColOrCastCol(e *plan.Expr) *plan.ColRef {
	if e == nil {
		return nil
	}
	if col := e.GetCol(); col != nil {
		return col
	}
	fn := e.GetF()
	if fn != nil && fn.Func.GetObjName() == "cast" && len(fn.Args) == 2 {
		return fn.Args[0].GetCol()
	}
	return nil
}

func extractDatabaseEqCol(filter *plan.Expr) *plan.ColRef {
	eq := filter.GetF()
	if len(eq.GetArgs()) != 2 || !IsEqualFunc(eq.Func.GetObj()) {
		return nil
	}
	isDatabaseFn := func(e *plan.Expr) bool {
		fn := e.GetF()
		return fn != nil && len(fn.Args) == 0 && fn.Func.GetObj() == function.EncodeOverloadID(function.DATABASE, 0)
	}
	lhs, rhs := eq.Args[0], eq.Args[1]
	if isDatabaseFn(lhs) {
		return unwrapColOrCastCol(rhs)
	}
	if isDatabaseFn(rhs) {
		return unwrapColOrCastCol(lhs)
	}
	return nil
}

// isInfoSchemaColumnsDatabaseEqFilter matches `col = DATABASE()` and
// `cast(col as ...) = DATABASE()` predicates on information_schema.COLUMNS so
// they can push past UNION ALL and APPLY before mo_view_columns binds views
// outside the current database.
func (builder *QueryBuilder) isInfoSchemaColumnsDatabaseEqFilter(node *plan.Node, filter *plan.Expr) bool {
	if !inInformationSchemaColumns(node) || builder.containsStatementInvariantFilterDiagnostic(filter) {
		return false
	}
	return extractDatabaseEqCol(filter) != nil
}

// canPushInfoSchemaColumnsDatabaseFilter allows a single-input `col = DATABASE()`
// predicate on information_schema.COLUMNS to push past an inner join so it can
// reach the view's UNION ALL and APPLY nodes before mo_view_columns binds views
// outside the current database.
func (builder *QueryBuilder) canPushInfoSchemaColumnsDatabaseFilter(node *plan.Node, filter *plan.Expr) bool {
	if node.NodeType != plan.Node_JOIN || node.JoinType != plan.Node_INNER ||
		builder.containsStatementInvariantFilterDiagnostic(filter) {
		return false
	}
	col := extractDatabaseEqCol(filter)
	if col == nil {
		return false
	}
	id, ok := builder.tag2NodeID[col.RelPos]
	if !ok {
		return false
	}
	target := builder.qry.Nodes[id]
	for target.NodeType == plan.Node_PROJECT {
		if len(target.Children) != 1 || len(target.BindingTags) != 1 || target.BindingTags[0] != col.RelPos ||
			target.Limit != nil || target.Offset != nil {
			return false
		}
		if col.ColPos < 0 || int(col.ColPos) >= len(target.ProjectList) {
			return false
		}
		nextCol := unwrapColOrCastCol(target.ProjectList[col.ColPos])
		if nextCol == nil {
			return false
		}
		col = nextCol
		target = builder.qry.Nodes[target.Children[0]]
	}
	return target.NodeType == plan.Node_UNION_ALL &&
		len(target.BindingTags) == 1 &&
		col.RelPos == target.BindingTags[0] &&
		inInformationSchemaColumns(target)
}

func passesTablesColumn(node *plan.Node, column *plan.Expr) bool {
	pos := column.GetCol().ColPos
	if pos < 0 || int(pos) >= len(node.ProjectList) {
		return false
	}
	project := node.ProjectList[pos]
	return project.GetCol() != nil && project.Typ.Id == column.Typ.Id && project.Typ.PadSpace == column.Typ.PadSpace &&
		project.Typ.SameCollation(column.Typ)
}

// Filtering both bags before subtraction preserves multiplicities when the
// predicate is constant within each physical equality class. An integer key
// copied unchanged into the physical tuple supplies that proof independently
// of other keys that normalize their visible values.
func (builder *QueryBuilder) canPushKeyedMinusAllFilters(node *plan.Node, filters []*plan.Expr) bool {
	if node.NodeType != plan.Node_MINUS_ALL || len(filters) == 0 || len(node.Children) != 2 ||
		len(node.BindingTags) != 1 || len(node.PhysicalEqualityKeyList) != len(node.ProjectList) {
		return false
	}
	left, right := builder.qry.Nodes[node.Children[0]], builder.qry.Nodes[node.Children[1]]
	for _, filter := range filters {
		// Move the conjunction together. Leaving an unproven conjunct above
		// MINUS ALL could suppress its evaluation on surviving rows.
		fn := filter.GetF()
		if fn.GetFunc() == nil || len(fn.Args) != 2 || filter.PreparedNumeric != nil ||
			filter.Typ.Id != int32(types.T_bool) || builder.filterPushdownBarrier(filter) {
			return false
		}
		id, overload := function.DecodeOverloadID(fn.Func.Obj)
		if overload != 0 || !comparisonEvaluationIsTotal(id, fn.Args[0].Typ, fn.Args[1].Typ) ||
			!minusAllIntegerOperand(node, left, right, fn.Args[0]) ||
			!minusAllIntegerOperand(node, left, right, fn.Args[1]) {
			return false
		}
	}
	return left != right && builder.plainMinusAllFilterArm(left) && builder.plainMinusAllFilterArm(right)
}

// A filtered-out row must have no branch projection diagnostics. Only
// admit direct reads from an ordinary scan: even a deterministic CAST can
// error or warn for particular values, depending on its target and overload.
func (builder *QueryBuilder) plainMinusAllFilterArm(project *plan.Node) bool {
	if project.NodeType != plan.Node_PROJECT || len(project.Children) != 1 ||
		len(project.BindingTags) != 1 || !plainUnboundedInputNode(project) ||
		!builder.isPlainOrdinaryScan(project.Children[0], builder.ctxByNode[project.NodeId]) {
		return false
	}
	scan := builder.qry.Nodes[project.Children[0]]
	for _, expr := range project.ProjectList {
		if !existsLocalColumn(expr, scan.BindingTags[0]) {
			return false
		}
	}
	return SetMembershipNodeEvaluationIsTotal(project)
}

func minusAllIntegerOperand(set, left, right *plan.Node, operand *plan.Expr) bool {
	if operand == nil || operand.PreparedNumeric != nil || !types.T(operand.Typ.Id).IsInteger() {
		return false
	}
	if fn := operand.GetF(); fn != nil {
		// Binding may widen an integer column or narrow a known integer
		// literal to the column domain. Both casts must be lossless.
		if fn.Func == nil || fn.GetSyntaxExplicitCast() || len(fn.Args) != 2 ||
			fn.Args[1].GetT() == nil || isMediumIntPlanType(operand.Typ) {
			return false
		}
		id, overload := function.DecodeOverloadID(fn.Func.Obj)
		if id != function.CAST || (overload != 0 && overload != 2) {
			return false
		}
		source := fn.Args[0]
		return (integerDomainFits(types.T(source.Typ.Id), types.T(operand.Typ.Id)) ||
			integerLiteralFitsAssignmentTarget(source, operand.Typ)) &&
			minusAllIntegerOperand(set, left, right, source)
	}
	if lit := operand.GetLit(); lit != nil {
		return lit.Src == nil
	}
	col := operand.GetCol()
	if col == nil || col.RelPos != set.BindingTags[0] || col.ColPos < 0 ||
		int(col.ColPos) >= len(set.ProjectList) || int(col.ColPos) >= len(left.ProjectList) ||
		int(col.ColPos) >= len(right.ProjectList) {
		return false
	}
	output := set.ProjectList[col.ColPos]
	key := set.PhysicalEqualityKeyList[col.ColPos]
	if output.GetCol() == nil || key.GetCol() == nil ||
		key.GetCol().RelPos != output.GetCol().RelPos || key.GetCol().ColPos != output.GetCol().ColPos {
		return false
	}
	for _, expr := range []*plan.Expr{output, key, left.ProjectList[col.ColPos], right.ProjectList[col.ColPos]} {
		if expr.GetCol() == nil || expr.PreparedNumeric != nil || !isSameColumnType(expr.Typ, operand.Typ) {
			return false
		}
	}
	return true
}

// normalizeScalarReaggFilters makes filters name the group slots of the scalar
// reaggregation nodeID. The slots carry columns that also have older names: an
// earlier scalar's output, or the column a removed projection forwarded.
func (builder *QueryBuilder) normalizeScalarReaggFilters(nodeID, groupTag int32, filters []*plan.Expr) {
	aliases := builder.scalarReaggAliases[nodeID]
	if len(aliases) == 0 || len(filters) == 0 {
		return
	}
	byRef := make(map[[2]int32]int32, len(aliases))
	for _, alias := range aliases {
		byRef[alias.ref] = alias.groupPos
	}
	for _, filter := range filters {
		normalizeScalarReaggFilterRefs(filter, groupTag, byRef)
	}
}

func normalizeScalarReaggFilterRefs(expr *plan.Expr, groupTag int32, aliases map[[2]int32]int32) {
	if expr == nil {
		return
	}
	switch e := expr.Expr.(type) {
	case *plan.Expr_Col:
		if e.Col != nil {
			if groupPos, ok := aliases[[2]int32{e.Col.RelPos, e.Col.ColPos}]; ok {
				e.Col.RelPos, e.Col.ColPos = groupTag, groupPos
			}
		}
	case *plan.Expr_F:
		for _, arg := range e.F.Args {
			normalizeScalarReaggFilterRefs(arg, groupTag, aliases)
		}
	case *plan.Expr_List:
		for _, item := range e.List.List {
			normalizeScalarReaggFilterRefs(item, groupTag, aliases)
		}
	}
}

func (builder *QueryBuilder) pushdownFilters(nodeID int32, filters []*plan.Expr, separateNonEquiConds bool) (int32, []*plan.Expr) {
	originalNodeID := nodeID
	if builder.checkPlanningCanceled() != nil {
		return originalNodeID, filters
	}
	// Record before pushdownFilters
	builder.optimizationHistory = append(builder.optimizationHistory,
		fmt.Sprintf("pushdownFilters:before (nodeID: %d, nodeType: %s, filters: %d)", nodeID, builder.qry.Nodes[nodeID].NodeType, len(filters)))
	node := builder.qry.Nodes[nodeID]
	if !builder.subqueryPredicatePlanningDisabled() && !separateNonEquiConds &&
		node.NodeType == plan.Node_JOIN && node.JoinType == plan.Node_MARK && len(filters) > 0 {
		rewrittenID, remaining := builder.rewriteFilteringOrOfExists(nodeID, filters)
		if rewrittenID != nodeID {
			return builder.pushdownFilters(rewrittenID, remaining, separateNonEquiConds)
		}
	}

	var canPushdown, cantPushdown []*plan.Expr
	if _, expandsGroupingSets := DecodeGroupingSetExpandOption(node.ExtraOptions); expandsGroupingSets {
		// Expansion synthesizes NULL keys and an empty-input grouping row.
		// Its output predicates cannot be evaluated against the input domain.
		cantPushdown = append(cantPushdown, filters...)
		filters = nil
	}

	if node.Limit != nil || node.Offset != nil {
		// can not push down over limit or offset: a predicate above OFFSET filters the
		// rows that survive pagination, so pushing it below would change which rows OFFSET
		// skips (e.g. an outer WHERE across an OFFSET-only subquery would run before the skip).
		cantPushdown = append(cantPushdown, filters...)
		filters = nil
	}

	switch node.NodeType {
	case plan.Node_AGG:
		// Sort ROLLUP materializes one ordered stream and synthesizes subtotal
		// rows after the input has been consumed. A predicate from above the
		// aggregate must remain above that boundary; pushing it into the child
		// would filter the input before the grand total is produced.
		if IsSortRollupOption(node.ExtraOptions) {
			node.FilterList = append(node.FilterList, filters...)
			return originalNodeID, nil
		}
		// Legacy positional aggregates have no global binding tags. Keep filters
		// above them because tag-based replacement cannot address their outputs.
		if len(node.BindingTags) < 2 {
			return originalNodeID, filters
		}
		groupTag := node.BindingTags[0]
		aggregateTag := node.BindingTags[1]
		builder.normalizeScalarReaggFilters(nodeID, groupTag, filters)
		builder.normalizeScalarReaggFilters(nodeID, groupTag, node.FilterList)

		for _, filter := range filters {
			if builder.filterPushdownBarrier(filter) {
				node.FilterList = append(node.FilterList, filter)
				continue
			}
			// A predicate with no column references is not safe below a global
			// aggregate. If it evaluates to false, filtering the aggregate input
			// still leaves the single global-aggregate output row alive. This can
			// happen after set-operation columns are replaced by branch literals,
			// and for a grouping-set branch, whose folded GROUPING tests are
			// constants and whose all-rolled-up set emits a row on empty input.
			if (len(node.GroupBy) == 0 || hasInactiveGroupingColumn(node.GroupingFlag)) &&
				!exprHasColRef(filter) {
				node.FilterList = append(node.FilterList, filter)
				continue
			}
			hasAggregate := containsTag(filter, aggregateTag)
			if !hasAggregate &&
				!referencesSyntheticGroupKey(filter, groupTag, len(node.GroupBy), node.GroupingFlag) {
				if fullTextProjectsMatch(node.GroupBy) {
					filter = fullTextProjectedScoreAsBool(builder.GetContext(), DeepCopyExpr(filter), groupTag, node.GroupBy)
				}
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
			if builder.filterPushdownBarrier(filter) {
				node.FilterList = append(node.FilterList, filter)
			} else if !containsTag(filter, sampleTag) {
				if fullTextProjectsMatch(node.GroupBy) {
					filter = fullTextProjectedScoreAsBool(builder.GetContext(), DeepCopyExpr(filter), groupTag, node.GroupBy)
				}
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
			if builder.filterPushdownBarrier(filter) {
				node.FilterList = append(node.FilterList, filter)
			} else if containsTag(filter, windowTag) {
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
			if builder.filterPushdownBarrier(filter) {
				node.FilterList = append(node.FilterList, filter)
			} else if !containsTag(filter, windowTag) {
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
		// IsEnd filters are terminal assertions/action selectors. Moving their
		// predicates below joins can change both assertion scope and marker layout.
		// Barrier filters are cardinality-changing semantic boundaries over a
		// final DML row image. Unlike ASSERT they discard rows, but have the same
		// non-reorderability requirement.
		if node.IsEnd {
			cantPushdown = append(cantPushdown, filters...)
			return originalNodeID, cantPushdown
		}
		if node.FilterIsBarrier {
			var safeFilters []*plan.Expr
			if _, safePolicy := builder.dmlRewriteFilters[nodeID]; safePolicy {
				preparedDiagnosticsFree := builder.preparedParameterDiagnosticsFree()
				for _, filter := range filters {
					if dmlRewritePredicateIsTotal(filter, preparedDiagnosticsFree) {
						safeFilters = append(safeFilters, filter)
					} else {
						cantPushdown = append(cantPushdown, filter)
					}
				}
			} else {
				cantPushdown = append(cantPushdown, filters...)
			}
			childID, cantPushdownChild := builder.pushdownFilters(node.Children[0], safeFilters, separateNonEquiConds)
			if len(cantPushdownChild) > 0 {
				childID = builder.appendNode(&plan.Node{
					NodeType:   plan.Node_FILTER,
					Children:   []int32{childID},
					FilterList: cantPushdownChild,
				}, nil)
			}
			node.Children[0] = childID
			return originalNodeID, cantPushdown
		}
		canPushdown = filters
		if !node.RollupFilter {
			for _, filter := range node.FilterList {
				canPushdown = append(canPushdown, splitPlanConjunction(applyDistributivity(
					builder.GetContext(), filter, !builder.subqueryPredicatePlanningDisabled()))...)
			}
		}
		if !node.RollupFilter && !separateNonEquiConds {
			node.Children[0], canPushdown = builder.rewriteFilteringOrOfExists(node.Children[0], canPushdown)
		}

		childID, cantPushdownChild := builder.pushdownFilters(node.Children[0], canPushdown, separateNonEquiConds)

		if node.RollupFilter {
			if len(cantPushdownChild) > 0 {
				node.Children[0] = childID
				node.FilterList = append(node.FilterList, cantPushdownChild...)
			}
		} else if len(cantPushdownChild) > 0 {
			node.Children[0] = childID
			node.FilterList = cantPushdownChild
		} else {
			nodeID = childID
		}

	case plan.Node_ASSERT:
		// ASSERT is a row-preserving semantic boundary. Its predicates describe
		// the row image at this exact point in the DML pipeline, so neither the
		// assertion nor filters from its parent may cross it.
		childID, cantPushdownChild := builder.pushdownFilters(node.Children[0], nil, separateNonEquiConds)
		if len(cantPushdownChild) > 0 {
			childID = builder.appendNode(&plan.Node{
				NodeType:   plan.Node_FILTER,
				Children:   []int32{childID},
				FilterList: cantPushdownChild,
			}, nil)
		}
		node.Children[0] = childID
		cantPushdown = append(cantPushdown, filters...)

	case plan.Node_JOIN:
		if builder.joinOwnsConstantDiagnostic(node) {
			// ON diagnostics belong to these two logical inputs. Keep complete
			// hash keys here, and do not let incoming WHERE predicates or other
			// ON conjuncts pre-filter an input and erase diagnostic activation.
			node.OnList = splitPlanConjunctions(node.OnList)
			cantPushdown = append(cantPushdown, filters...)
			for i, child := range node.Children {
				childID, remaining := builder.pushdownFilters(child, nil, separateNonEquiConds)
				if len(remaining) > 0 {
					childID = builder.appendNode(&plan.Node{
						NodeType: plan.Node_FILTER, Children: []int32{childID}, FilterList: remaining,
					}, nil)
				}
				node.Children[i] = childID
			}
			break
		}
		dedupIgnoreHasReleaseRows := node.JoinType == plan.Node_DEDUP &&
			node.OnDuplicateAction == plan.Node_IGNORE && node.DedupJoinCtx != nil &&
			len(node.DedupJoinCtx.OldColList) > 1
		if node.JoinType == plan.Node_DEDUP &&
			(node.OnDuplicateAction == plan.Node_UPDATE || dedupIgnoreHasReleaseRows) {
			// DEDUP UPDATE mutates columns from its right input into the final row
			// image. DEDUP IGNORE can also carry delete-only rows that release keys
			// for later candidates. A predicate above either form must stay above
			// the join or it can change conflict detection.
			for i, child := range node.Children {
				childID, cantPushdownChild := builder.pushdownFilters(child, nil, separateNonEquiConds)
				if len(cantPushdownChild) > 0 {
					childID = builder.appendNode(&plan.Node{
						NodeType:   plan.Node_FILTER,
						Children:   []int32{childID},
						FilterList: cantPushdownChild,
					}, nil)
				}
				node.Children[i] = childID
			}
			cantPushdown = append(cantPushdown, filters...)
			break
		}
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

		node.OnList = splitPlanConjunctions(node.OnList)

		// A LEFT JOIN without a condition whose right side always yields one
		// row pairs every left row with that row, as a cross join does. When a
		// filter above it equates the two sides, the join becomes INNER with
		// that equality as its condition, which join ordering can place. Any
		// other filter would leave a product join, slower than the LEFT one.
		if node.JoinType == plan.Node_LEFT && joinConditionAlwaysTrue(node.OnList) &&
			hasCrossSideEquality(filters, leftTags, rightTags) &&
			builder.exactlyOneRow(node.Children[1]) {
			node.JoinType = plan.Node_INNER
			node.OnList = nil
		}

		getJoinSideForPushdown := getJoinSide
		if separateNonEquiConds {
			// After join ordering, conds can reference tags outside this join subtree.
			// Keep those conds at this join instead of pushing them to one child.
			getJoinSideForPushdown = getJoinSideWithOuterScope
		}

		if node.JoinType == plan.Node_INNER {
			for _, cond := range node.OnList {
				filters = append(filters, splitPlanConjunction(applyDistributivity(
					builder.GetContext(), cond, !builder.subqueryPredicatePlanningDisabled()))...)
			}

			node.OnList = nil
		}

		var leftPushdown, rightPushdown []*plan.Expr
		var turnInner bool

		joinSides := make([]int8, len(filters))

		for i, filter := range filters {
			canTurnInner := true

			joinSides[i] = getJoinSideForPushdown(filter, leftTags, rightTags, markTag)
			if f := filter.GetF(); f != nil {
				for _, arg := range f.Args {
					argSide := getJoinSideForPushdown(arg, leftTags, rightTags, markTag)
					if argSide == JoinSideBoth || argSide&JoinSideOuter != 0 {
						canTurnInner = false
						break
					}
				}
			}

			if canTurnInner && node.JoinType == plan.Node_LEFT && joinSides[i] == JoinSideRight &&
				!builder.referencesGuardedPagination(filter) && rejectsNull(filter, builder.compCtx.GetProcess()) {
				for _, cond := range node.OnList {
					filters = append(filters, splitPlanConjunction(applyDistributivity(
						builder.GetContext(), cond, !builder.subqueryPredicatePlanningDisabled()))...)
				}

				node.JoinType = plan.Node_INNER
				node.OnList = nil
				turnInner = true

				break
			}

			// TODO: FULL OUTER join should be handled here. However we don't have FULL OUTER join now.
		}

		if turnInner {
			joinSides = make([]int8, len(filters))

			for i, filter := range filters {
				joinSides[i] = getJoinSideForPushdown(filter, leftTags, rightTags, markTag)
			}
		} else if node.JoinType == plan.Node_LEFT {
			var newOnList []*plan.Expr
			for _, cond := range node.OnList {
				conj := splitPlanConjunction(applyDistributivity(
					builder.GetContext(), cond, !builder.subqueryPredicatePlanningDisabled()))
				for _, conjElem := range conj {
					if builder.filterPushdownBarrier(conjElem) {
						newOnList = append(newOnList, conjElem)
						continue
					}
					side := getJoinSideForPushdown(conjElem, leftTags, rightTags, markTag)
					if side&JoinSideLeft == 0 {
						rightPushdown = append(rightPushdown, conjElem)
					} else {
						newOnList = append(newOnList, conjElem)
					}
				}
			}

			node.OnList = newOnList
		}

		if !separateNonEquiConds {
			var extraFilters []*plan.Expr
			for i, filter := range filters {
				if joinSides[i] != JoinSideBoth {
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
			// Only the right side of the matching LEFT join lacks the
			// null extension used by the guard. Enclosing joins can use
			// the produced scalar as an ordinary join key.
			if node.JoinType == plan.Node_LEFT && joinSides[i] == JoinSideRight && builder.referencesGuardedPagination(filter) {
				cantPushdown = append(cantPushdown, filter)
				continue
			}
			if builder.filterPushdownBarrier(filter) {
				singleInput := joinSides[i] == JoinSideLeft || joinSides[i] == JoinSideRight
				if !singleInput ||
					(!builder.canPushTablesDatabaseFilter(node, filter) &&
						!builder.canPushInfoSchemaColumnsDatabaseFilter(node, filter)) {
					cantPushdown = append(cantPushdown, filter)
					continue
				}
			}

			switch joinSides[i] {
			case JoinSideNone:
				if filter.GetLit().GetBval() {
					break
				}
				switch node.JoinType {
				case plan.Node_INNER:
					leftPushdown = append(leftPushdown, DeepCopyExpr(filter))
					rightPushdown = append(rightPushdown, filter)

				case plan.Node_LEFT, plan.Node_SEMI, plan.Node_ANTI, plan.Node_SINGLE, plan.Node_MARK,
					plan.Node_ASOF, plan.Node_ASOF_LEFT:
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
				// Only existential markers may use the broader totality proof.
				// Recheck the current inputs and predicates: earlier rewrites may
				// have changed them since the marker was created. IN/ANY/ALL keep
				// their existing three-valued conversion gate.
				if !builder.subqueryPredicatePlanningDisabled() &&
					!areTruncationSafePredicates(node.OnList) &&
					!(node.MarkExistenceOnly && builder.existentialJoinPredicatesAreTotal(node.OnList, node.Children...)) {
					cantPushdown = append(cantPushdown, filter)
					break
				}
				if isMarkColumn(filter, node.BindingTags[0]) {
					node.JoinType = plan.Node_SEMI
					if !builder.subqueryPredicatePlanningDisabled() {
						node.OnList = unwrapIsTrueFromMarkJoinEqualities(node.OnList, leftTags, rightTags, markTag)
					}
					node.BindingTags = nil
					break
				}
				if fExpr := filter.GetF(); fExpr != nil {
					funcID, _ := function.DecodeOverloadID(fExpr.Func.GetObj())
					if funcID == function.ISTRUE && len(fExpr.Args) == 1 &&
						isMarkColumn(fExpr.Args[0], node.BindingTags[0]) {
						node.JoinType = plan.Node_SEMI
						if !builder.subqueryPredicatePlanningDisabled() {
							node.OnList = unwrapIsTrueFromMarkJoinEqualities(node.OnList, leftTags, rightTags, markTag)
						}
						node.BindingTags = nil
						break
					}
					if filter.Typ.NotNullable && fExpr.Func.ObjName == "not" && len(fExpr.Args) == 1 &&
						isTrueMarkColumn(fExpr.Args[0], node.BindingTags[0]) {
						node.JoinType = plan.Node_ANTI
						if !builder.subqueryPredicatePlanningDisabled() {
							node.OnList = unwrapIsTrueFromMarkJoinEqualities(node.OnList, leftTags, rightTags, markTag)
						}
						// NOT EXISTS reads the mark through IS TRUE, where UNKNOWN
						// is no match; NOT IN and <op> ALL read the bare mark.
						if isMarkColumn(fExpr.Args[0], node.BindingTags[0]) {
							builder.markNullAwareAnti(node, leftTags, rightTags)
						}
						node.BindingTags = nil
						break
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

		case plan.Node_LEFT, plan.Node_SEMI, plan.Node_ANTI, plan.Node_SINGLE,
			plan.Node_ASOF, plan.Node_ASOF_LEFT:
			if len(node.OnList) > 0 {
				var newOnList []*plan.Expr

				for _, cond := range node.OnList {
					joinSide := getJoinSideForPushdown(cond, leftTags, rightTags, markTag)
					if joinSide == JoinSideRight && !builder.filterPushdownBarrier(cond) {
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
			if deduced := deduceNewFilterList(rightPushdown, node.OnList); len(deduced) > 0 {
				builder.pushdownFilters(node.Children[0], deduced, separateNonEquiConds)
			}
			if deduced := deduceNewFilterList(leftPushdown, node.OnList); len(deduced) > 0 {
				builder.pushdownFilters(node.Children[1], deduced, separateNonEquiConds)
			}
		case plan.Node_RIGHT, plan.Node_ANTI:
			//right join can deduce new predicate only from right side to left
			if deduced := deduceNewFilterList(rightPushdown, node.OnList); len(deduced) > 0 {
				builder.pushdownFilters(node.Children[0], deduced, separateNonEquiConds)
			}
		case plan.Node_LEFT, plan.Node_SINGLE, plan.Node_ASOF, plan.Node_ASOF_LEFT:
			//left join can deduce new predicate only from left side to right
			if deduced := deduceNewFilterList(leftPushdown, node.OnList); len(deduced) > 0 {
				builder.pushdownFilters(node.Children[1], deduced, separateNonEquiConds)
			}
		}

		if builder.qry.Nodes[node.Children[1]].NodeType == plan.Node_FUNCTION_SCAN {

			for _, filter := range filters {
				if builder.filterPushdownBarrier(filter) {
					continue
				}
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
		// Physical equality keys can identify distinct visible values (for
		// example PAD SPACE 'a' and 'a '). An outer byte-sensitive predicate
		// must not change which rows match, cancel or survive deduplication.
		// Only bypass this barrier for proven integer predicates on MINUS ALL.
		if node.NodeType != plan.Node_UNION_ALL && len(node.PhysicalEqualityKeyList) > 0 &&
			!builder.canPushKeyedMinusAllFilters(node, filters) {
			cantPushdown = append(cantPushdown, filters...)
			filters = nil
		}
		// Record middle: processing UNION/MINUS/INTERSECT node
		builder.optimizationHistory = append(builder.optimizationHistory,
			fmt.Sprintf("pushdownFilters:middle (nodeID: %d, %s, filters: %d)", nodeID, node.NodeType, len(filters)))
		leftChild := builder.qry.Nodes[node.Children[0]]
		rightChild := builder.qry.Nodes[node.Children[1]]
		var canPushDownRight []*plan.Expr

		for _, filter := range filters {
			if builder.filterPushdownBarrier(filter) &&
				!builder.canPushTablesDatabaseFilter(node, filter) &&
				!(node.NodeType == plan.Node_UNION_ALL && builder.isInfoSchemaColumnsDatabaseEqFilter(node, filter)) {
				cantPushdown = append(cantPushdown, filter)
				continue
			}
			// Set operands use positional references. Substitution must not
			// copy an allocation into a filter as well as its projection.
			if replaceColRefsIntroducesVolatile(filter, -1, leftChild.ProjectList) ||
				replaceColRefsIntroducesVolatile(filter, -1, rightChild.ProjectList) {
				cantPushdown = append(cantPushdown, filter)
				continue
			}
			left, right := filter, filter
			if fullTextProjectsMatch(leftChild.ProjectList) {
				left = fullTextProjectedScoreAsBool(builder.GetContext(), DeepCopyExpr(filter), -1, leftChild.ProjectList)
			}
			if fullTextProjectsMatch(rightChild.ProjectList) {
				right = fullTextProjectedScoreAsBool(builder.GetContext(), DeepCopyExpr(filter), -1, rightChild.ProjectList)
			}
			canPushdown = append(canPushdown, replaceColRefsForSet(DeepCopyExpr(left), leftChild.ProjectList))
			canPushDownRight = append(canPushDownRight, replaceColRefsForSet(right, rightChild.ProjectList))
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

		childID, cantPushdownChild = builder.pushdownFilters(node.Children[1], canPushDownRight, separateNonEquiConds)
		if len(cantPushdownChild) > 0 {
			childID = builder.appendNode(&plan.Node{
				NodeType:   plan.Node_FILTER,
				Children:   []int32{node.Children[1]},
				FilterList: cantPushdownChild,
			}, nil)
		}
		node.Children[1] = childID

	case plan.Node_PROJECT:
		// A predecessor catalog can have a compact generated-column DAG whose
		// expansion is exponential. Keep predicates above its staged evaluation;
		// rewriting through every projection would recreate the oversized tree.
		if node.ExtraOptions == virtualTimestampStageOption {
			cantPushdown = append(cantPushdown, filters...)
			break
		}
		child := builder.qry.Nodes[node.Children[0]]
		if (child.NodeType == plan.Node_VALUE_SCAN || child.NodeType == plan.Node_EXTERNAL_SCAN) && child.RowsetData == nil {
			cantPushdown = append(cantPushdown, filters...)
			break
		}

		if len(node.BindingTags) == 0 {
			node.BindingTags = []int32{0}
		}
		projectTag := node.BindingTags[0]

		// A reader belongs to this query block even when it does not
		// reference a projected column. Keep its conjunction together:
		// a sibling predicate might otherwise prune required allocations.
		if builder.filtersObserveSequence(nodeID, filters) {
			cantPushdown = append(cantPushdown, filters...)
			filters = nil
		}
		projectsMatch := fullTextProjectsMatch(node.ProjectList)
		for _, filter := range filters {
			if projectsMatch {
				filter = fullTextProjectedScoreAsBool(builder.GetContext(), DeepCopyExpr(filter), projectTag, node.ProjectList)
			}
			introducesVolatile := replaceColRefsIntroducesVolatile(filter, projectTag, node.ProjectList)
			rewritten := replaceColRefs(DeepCopyExpr(filter), projectTag, node.ProjectList)
			if introducesVolatile {
				cantPushdown = append(cantPushdown, filter)
				continue
			}
			canPushdown = append(canPushdown, rewritten)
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
	case plan.Node_FUNCTION_SCAN, plan.Node_INDEX_SEARCH_SCAN:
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
		leftTags := make(map[int32]bool)
		for _, tag := range builder.enumerateTags(node.Children[0]) {
			leftTags[tag] = true
		}
		for _, filter := range filters {
			if (builder.filterPushdownBarrier(filter) && !builder.isInfoSchemaColumnsDatabaseEqFilter(node, filter)) || !containsOnlyTags(filter, leftTags) {
				cantPushdown = append(cantPushdown, filter)
			} else {
				canPushdown = append(canPushdown, filter)
			}
		}
		childID, cantPushdownChild := builder.pushdownFilters(node.Children[0], canPushdown, separateNonEquiConds)

		cantPushdown = append(cantPushdown, cantPushdownChild...)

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
			// A leaf (e.g. SINK_SCAN): APPEND rather than overwrite, so filters the
			// limit/offset guard above already moved into cantPushdown are preserved. A
			// recursive-CTE consumer SINK_SCAN carries Offset (#29332), so an outer WHERE
			// blocked by the guard would otherwise be silently dropped here (#29065).
			cantPushdown = append(cantPushdown, filters...)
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

// markNullAwareAnti marks an ANTI join made from the bare mark of NOT IN or
// <op> ALL as null-aware: NOT mark is TRUE only when the comparison is FALSE
// for every row of the list, so an UNKNOWN comparison must count as a match,
// where a plain ANTI join counts it as no match. Only uncorrelated joins with
// one condition are marked; correlated forms, whose correlation must stay
// "UNKNOWN is no match", keep the plain ANTI join for now. A comparison that
// reads only the list is pushed into it before the join runs and keeps
// main's answer (#35955).
//
// <op> ALL (a condition without an equality) runs as a loop join with or
// without the mark and reuses its UNKNOWN tracking, so both operands are
// taken as possibly NULL. NOT IN (one equality, a hash join) records which
// operand is not proven NOT NULL (nullAwareOperandProven): the outer one
// needs "the list has a row", the list one "the list has a NULL key". With
// both proven the join stays main's plain ANTI join.
func (builder *QueryBuilder) markNullAwareAnti(node *plan.Node, leftTags, rightTags map[int32]bool) {
	if len(node.OnList) != 1 || len(node.Children) != 2 {
		return
	}
	fn := node.OnList[0].GetF()
	if fn == nil || !IsEqualFunc(fn.Func.GetObj()) {
		node.NullAwareOuter, node.NullAwareList = true, true
		return
	}
	if len(fn.Args) != 2 || builder.quantifiedSubqueries > 1 {
		// With a second IN, ANY or ALL subquery in the statement, a NULL this
		// join now returns correctly could reach a join that still handles
		// it as main does and turn into a wrong row where main's two wrongs
		// gave the right one: all of them keep main's join.
		return
	}
	outer, list := fn.Args[0], fn.Args[1]
	if getJoinSide(outer, leftTags, rightTags, 0) == JoinSideRight {
		outer, list = list, outer
	}
	if getJoinSide(outer, leftTags, rightTags, 0) != JoinSideLeft ||
		getJoinSide(list, leftTags, rightTags, 0) != JoinSideRight {
		// Not one key from each side: keep main's join.
		return
	}
	node.NullAwareOuter = !builder.nullAwareOperandProven(outer, node.Children[0])
	node.NullAwareList = !builder.nullAwareOperandProven(list, node.Children[1])
}

func isMarkColumn(expr *plan.Expr, markTag int32) bool {
	col := expr.GetCol()
	return col != nil && col.RelPos == markTag
}

func isTrueMarkColumn(expr *plan.Expr, markTag int32) bool {
	if isMarkColumn(expr, markTag) {
		return true
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil || len(fn.Args) != 1 {
		return false
	}
	funcID, _ := function.DecodeOverloadID(fn.Func.GetObj())
	return funcID == function.ISTRUE && isMarkColumn(fn.Args[0], markTag)
}

type existenceJoinKey struct {
	outer       *plan.Expr
	inner       *plan.Expr
	equality    *plan.Expr
	innerArgIdx int
}

// rewriteFilteringOrOfExists turns a filtering disjunction of positive
// existential MARK joins into one SEMI join over the UNION ALL of their key
// inputs.  A MARK chain must otherwise materialize every large build before
// the OR can be evaluated, even though a WHERE predicate only needs to know
// whether any branch has a match.
//
// The rule accepts a consecutive MARK prefix with proven-total equality keys.
// Shared keys become hash keys; branch-specific keys remain residual conditions.
// Projected markers, NOT EXISTS, IN/ANY three-valued markers, non-equality
// correlations, and branches without a shared key retain their MARK semantics.
func (builder *QueryBuilder) rewriteFilteringOrOfExists(
	nodeID int32,
	filters []*plan.Expr,
) (int32, []*plan.Expr) {
	if builder.subqueryPredicatePlanningDisabled() {
		return nodeID, filters
	}
	remaining := append([]*plan.Expr(nil), filters...)
	for {
		rewritten := false
		for i, filter := range remaining {
			newNodeID, ok := builder.rewriteOneFilteringOrOfExists(nodeID, filter)
			if !ok {
				continue
			}
			nodeID = newNodeID
			remaining = append(remaining[:i], remaining[i+1:]...)
			rewritten = true
			break
		}
		if !rewritten {
			return nodeID, remaining
		}
	}
}

func (builder *QueryBuilder) rewriteOneFilteringOrOfExists(
	nodeID int32,
	filter *plan.Expr,
) (int32, bool) {
	var markTags []int32
	if !collectPositiveExistenceMarkTags(filter, &markTags) || len(markTags) < 2 {
		return nodeID, false
	}

	wanted := make(map[int32]struct{}, len(markTags))
	for _, tag := range markTags {
		if _, exists := wanted[tag]; exists {
			return nodeID, false
		}
		wanted[tag] = struct{}{}
	}

	markNodes := make([]*plan.Node, 0, len(markTags))
	baseID := nodeID
	for len(markNodes) < len(markTags) {
		if baseID < 0 || int(baseID) >= len(builder.qry.Nodes) {
			return nodeID, false
		}
		markNode := builder.qry.Nodes[baseID]
		if markNode.NodeType != plan.Node_JOIN || markNode.JoinType != plan.Node_MARK ||
			len(markNode.Children) != 2 || len(markNode.BindingTags) != 1 {
			return nodeID, false
		}
		if _, ok := wanted[markNode.BindingTags[0]]; !ok {
			return nodeID, false
		}
		delete(wanted, markNode.BindingTags[0])
		markNodes = append(markNodes, markNode)
		baseID = markNode.Children[0]
	}
	if len(wanted) != 0 {
		return nodeID, false
	}

	branchKeys := make([][]existenceJoinKey, len(markNodes))
	for i, markNode := range markNodes {
		if builder.planSubtreeContainsVolatile(markNode.Children[1], nil) {
			return nodeID, false
		}
		keys, ok := builder.extractExistenceJoinKeys(markNode)
		if !ok {
			return nodeID, false
		}
		branchKeys[i] = keys
	}

	return builder.rewriteFilteringExistenceUnion(nodeID, baseID, markNodes, branchKeys)
}

func collectPositiveExistenceMarkTags(expr *plan.Expr, tags *[]int32) bool {
	fn := expr.GetF()
	if fn == nil || fn.Func == nil {
		return false
	}
	funcID, _ := function.DecodeOverloadID(fn.Func.GetObj())
	if funcID == function.OR {
		return len(fn.Args) == 2 &&
			collectPositiveExistenceMarkTags(fn.Args[0], tags) &&
			collectPositiveExistenceMarkTags(fn.Args[1], tags)
	}

	if funcID != function.ISTRUE || len(fn.Args) != 1 {
		return false
	}
	marker := fn.Args[0].GetCol()
	if marker == nil || marker.ColPos != 0 {
		return false
	}
	*tags = append(*tags, marker.RelPos)
	return true
}

// Before remapAllColRefs, aggregate result len(GroupBy)+i is still identified
// by (aggregateTag, i). Track these global references through the unary path
// from EXISTS to its first aggregate. A nil demand means keep every output.
type existenceDemand struct {
	owner     *BindContext
	refs      map[[2]int32]bool
	discarded [][2]int32
}

func (d *existenceDemand) observe(expr *plan.Expr) bool {
	if ContainsVolatileFunction(expr) {
		return true
	}
	_ = plan.VisitExprTree(expr, func(e *plan.Expr) error {
		if col := e.GetCol(); col != nil {
			d.refs[[2]int32{col.RelPos, col.ColPos}] = true
		}
		return nil
	})
	return false
}

func (d *existenceDemand) volatile(node *plan.Node) (bool, *existenceDemand) {
	if d == nil || len(node.Children) != 1 || len(node.SourceStep) != 0 ||
		node.RankOption != nil || node.ExtraOptions != "" || node.SampleFunc != nil {
		return nodeHasExecutionExpr(node, ContainsVolatileFunction), nil
	}

	local := *node
	var outputs []*plan.Expr
	var tag int32
	switch {
	case node.NodeType == plan.Node_PROJECT && len(node.BindingTags) == 1:
		outputs, tag = node.ProjectList, node.BindingTags[0]
		local.ProjectList = nil
	case node.NodeType == plan.Node_AGG && len(node.BindingTags) == 2:
		outputs, tag = node.AggList, node.BindingTags[1]
		local.AggList = nil
	case node.NodeType == plan.Node_WINDOW && len(node.BindingTags) == 1:
		// Check the window result after local filters have registered their references.
		local.WinSpecList = nil
	case node.NodeType == plan.Node_FILTER || node.NodeType == plan.Node_SORT || node.NodeType == plan.Node_PARTITION:
	default:
		// DISTINCT and other opaque consumers may need the complete row.
		return nodeHasExecutionExpr(node, ContainsVolatileFunction), nil
	}

	// Local expressions (including HAVING, sort keys and page bounds) can
	// demand outputs even when the parent discards the entire SELECT list.
	if nodeHasExecutionExpr(&local, d.observe) {
		return true, nil
	}
	for i, expr := range outputs {
		ref := [2]int32{tag, int32(i)}
		if !d.refs[ref] {
			if node.NodeType == plan.Node_AGG {
				d.discarded = append(d.discarded, ref)
			}
			continue
		}
		if d.observe(expr) {
			return true, nil
		}
	}
	if node.NodeType == plan.Node_AGG {
		return false, nil // Check all inputs below the aggregate.
	}
	return false, d
}

// For aggregate pull-up under EXISTS or NOT EXISTS, only local CTE producers
// contribute per-invocation volatility. The enclosing block owns publication
// of its CTEs on the join path.
func (builder *QueryBuilder) planSubtreeContainsVolatile(nodeID int32, demand *existenceDemand) bool {
	var uses map[int32]int
	if demand != nil {
		demand.refs = make(map[[2]int32]bool)
		demand.discarded = nil
		// This subquery has not yet been attached to a statement step.
		uses = builder.nodeUseCounts(append([]int32{nodeID}, builder.qry.Steps...))
	}
	visited := make(map[int32]bool)
	var visit func(int32, *existenceDemand) bool
	visit = func(currentID int32, required *existenceDemand) bool {
		if currentID < 0 || int(currentID) >= len(builder.qry.Nodes) || visited[currentID] {
			return false
		}
		visited[currentID] = true
		node := builder.qry.Nodes[currentID]
		if node == nil {
			return false
		}
		if uses[currentID] > 1 {
			required = nil
		}
		volatile, childDemand := required.volatile(node)
		if volatile {
			return true
		}
		if childDemand != nil && node.NodeType == plan.Node_WINDOW {
			ref := [2]int32{node.BindingTags[0], node.WindowIdx}
			if input, ok := builder.prunedWindowInput(node, childDemand.refs[ref]); ok {
				return visit(input, childDemand)
			}
			if anyExecutionExpr(childDemand.observe, node.WinSpecList...) {
				return true
			}
		}
		for _, childID := range node.Children {
			if visit(childID, childDemand) {
				return true
			}
		}
		for _, step := range node.SourceStep {
			if step < 0 || int(step) >= len(builder.qry.Steps) {
				continue
			}
			producer := builder.qry.Steps[step]
			if bound := builder.semanticCTESinks[producer]; demand != nil &&
				bound != nil && !bound.ref.declaredIn(demand.owner) {
				continue
			}
			if visit(producer, nil) {
				return true
			}
		}
		return false
	}
	return visit(nodeID, demand)
}

func (builder *QueryBuilder) extractExistenceJoinKeys(markNode *plan.Node) ([]existenceJoinKey, bool) {
	if len(markNode.OnList) == 0 ||
		!builder.existentialJoinPredicatesAreTotal(markNode.OnList, markNode.Children...) {
		return nil, false
	}
	leftTags := make(map[int32]bool)
	for _, tag := range builder.enumerateTags(markNode.Children[0]) {
		leftTags[tag] = true
	}
	rightTags := make(map[int32]bool)
	for _, tag := range builder.enumerateTags(markNode.Children[1]) {
		rightTags[tag] = true
	}

	keys := make([]existenceJoinKey, 0, len(markNode.OnList))
	for _, predicate := range markNode.OnList {
		fn := predicate.GetF()
		if fn == nil || fn.Func == nil || len(fn.Args) != 2 || !IsEqualFunc(fn.Func.GetObj()) {
			return nil, false
		}
		leftSide := getJoinSideWithOuterScope(fn.Args[0], leftTags, rightTags, markNode.BindingTags[0])
		rightSide := getJoinSideWithOuterScope(fn.Args[1], leftTags, rightTags, markNode.BindingTags[0])

		var outer, inner *plan.Expr
		innerArgIdx := 1
		switch {
		case leftSide == JoinSideLeft && rightSide == JoinSideRight:
			outer, inner = fn.Args[0], fn.Args[1]
		case leftSide == JoinSideRight && rightSide == JoinSideLeft:
			outer, inner = fn.Args[1], fn.Args[0]
			innerArgIdx = 0
		default:
			return nil, false
		}
		for _, key := range keys {
			if exprStructuralEqual(key.outer, outer) {
				return nil, false
			}
		}
		keys = append(keys, existenceJoinKey{
			outer:       outer,
			inner:       inner,
			equality:    predicate,
			innerArgIdx: innerArgIdx,
		})
	}
	return keys, true
}

func unwrapIsTrueFromMarkJoinEqualities(
	conditions []*plan.Expr,
	leftTags, rightTags map[int32]bool,
	markTag int32,
) []*plan.Expr {
	for i, condition := range conditions {
		isTrue := condition.GetF()
		if isTrue == nil || isTrue.Func == nil || len(isTrue.Args) != 1 {
			continue
		}
		funcID, _ := function.DecodeOverloadID(isTrue.Func.GetObj())
		if funcID != function.ISTRUE {
			continue
		}

		equality := isTrue.Args[0]
		equalFunc := equality.GetF()
		if equalFunc == nil || equalFunc.Func == nil || len(equalFunc.Args) != 2 || !IsEqualFunc(equalFunc.Func.GetObj()) {
			continue
		}
		if !isTruncationSafePredicateExpr(equality) {
			continue
		}

		leftSide := getJoinSideWithOuterScope(equalFunc.Args[0], leftTags, rightTags, markTag)
		rightSide := getJoinSideWithOuterScope(equalFunc.Args[1], leftTags, rightTags, markTag)
		if leftSide == JoinSideLeft && rightSide == JoinSideRight ||
			leftSide == JoinSideRight && rightSide == JoinSideLeft {
			conditions[i] = equality
		}
	}

	return conditions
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
		// replaceColRefs does not recurse into Expr_List. Keep a list that
		// contains any group output reference above the aggregate, including
		// active keys, rather than pushing an expression with stale tags.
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
	// TopN can cut off ON evaluation for later left rows. Keep any predicate
	// whose errors or side effects belong to that evaluation domain.
	if joinnode.JoinType != plan.Node_LEFT || builder.joinOwnsConstantDiagnostic(joinnode) ||
		!areTruncationSafePredicates(joinnode.OnList) {
		goto END
	}

	// check orderby column
	tags = builder.enumerateTags(builder.qry.Nodes[joinnode.Children[0]].NodeId)
	for i := range node.OrderBy {
		if !checkExprInTags(node.OrderBy[i].Expr, tags) {
			goto END
		}
	}

	// The outer SORT retains its LIMIT. Copying a volatile LIMIT would create
	// a second execution owner and evaluate it more than once.
	if ContainsVolatileFunction(node.Limit) {
		goto END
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

// pushDownProductDemand keeps the original pagination above Product and adds
// bounds only to inputs whose evaluation can safely stop early.
func (builder *QueryBuilder) pushDownProductDemand(rootID int32) {
	if len(builder.qry.Steps) != 1 || builder.isForUpdate ||
		builder.sqlCalcFoundRows || len(builder.qry.SelectLockReferences) != 0 {
		return
	}
	hints := builder.optimizerHints
	singleConsumer := builder.singleConsumerCheck(rootID)
	var visit func(int32)
	visit = func(id int32) {
		node := builder.qry.Nodes[id]
		for _, child := range node.Children {
			visit(child)
		}
		if (node.NodeType != plan.Node_PROJECT && node.NodeType != plan.Node_SORT) ||
			len(node.Children) != 1 || len(node.FilterList) != 0 || node.RankOption != nil ||
			node.SampleFunc != nil || node.ExtraOptions != "" || node.ValuesWarningRow() != 0 {
			return
		}
		limit, literal := getLiteralUint64(node.Limit)
		if !literal || limit == 0 || node.Limit.GetLit().Src != nil {
			return
		}
		for _, expr := range node.ProjectList {
			if !productDemandSafeOutput(expr) {
				return
			}
		}
		join := builder.qry.Nodes[node.Children[0]]
		if join.NodeType != plan.Node_JOIN || join.JoinType != plan.Node_INNER || len(join.Children) != 2 ||
			len(join.OnList) != 0 || len(join.FilterList) != 0 || len(join.ProjectList) != 0 ||
			len(join.OrderBy) != 0 || join.Limit != nil || join.Offset != nil ||
			!singleConsumer(id) || !singleConsumer(join.NodeId) {
			return
		}
		left, right := builder.qry.Nodes[join.Children[0]], builder.qry.Nodes[join.Children[1]]
		if !productDemandScan(left, singleConsumer) || !productDemandScan(right, singleConsumer) {
			return
		}

		switch node.NodeType {
		case plan.Node_PROJECT:
			if len(node.OrderBy) != 0 || node.Offset != nil || hints != nil && hints.pushDownLimitToScan != 0 {
				return
			}
			// If both inputs are nonempty, either their product is below K
			// and neither needs truncation, or min(L,K)*min(R,K) is still >= K.
			left.Limit = DeepCopyExpr(node.Limit)
			right.Limit = DeepCopyExpr(node.Limit)
		case plan.Node_SORT:
			if len(node.OrderBy) != 1 || hints != nil && hints.pushDownTopThroughLeftJoin != 0 {
				return
			}
			builder.pushDownSingletonProductTop(node, join, left, right)
		}
	}
	visit(rootID)
}

func productDemandSafeOutput(expr *plan.Expr) bool {
	lit := expr.GetLit()
	return expr.GetCol() != nil || lit != nil && lit.Src == nil
}

func productDemandScan(scan *plan.Node, singleConsumer func(int32) bool) bool {
	return scan.NodeType == plan.Node_TABLE_SCAN && len(scan.Children) == 0 &&
		scan.TableDef != nil && scan.TableDef.TableType == catalog.SystemOrdinaryRel &&
		!scan.TableDef.IsTemporary && !features.IsPartitioned(scan.TableDef.FeatureFlag) &&
		scan.ObjRef != nil && scan.ObjRef.SchemaName != catalog.MO_CATALOG && scan.ObjRef.PubInfo == nil &&
		scan.ObjRef.SubscriptionName == "" && !IsSnapshotValid(scan.ObjRef.Snapshot) && !IsSnapshotValid(scan.ScanSnapshot) &&
		!scan.IndexScanInfo.IsIndexScan && scan.IndexReaderParam == nil &&
		len(scan.BindingTags) == 1 && len(scan.OrderBy) == 0 && len(scan.ProjectList) == 0 &&
		scan.Limit == nil && scan.Offset == nil && scan.SampleFunc == nil &&
		scan.RankOption == nil && !scan.FilterIsBarrier && len(scan.RuntimeFilterProbeList) == 0 &&
		scan.ValuesWarningRow() == 0 && areTruncationSafePredicates(scan.FilterList) && singleConsumer(scan.NodeId)
}

func (builder *QueryBuilder) pushDownSingletonProductTop(sort, join, left, right *plan.Node) {
	order := sort.OrderBy[0].Expr.GetCol()
	if order == nil || sort.Offset.GetLit().GetSrc() != nil {
		return
	}
	ordered, singleton, orderedChild := left, right, 0
	if order.RelPos == right.BindingTags[0] {
		ordered, singleton, orderedChild = right, left, 1
	}
	if order.RelPos != ordered.BindingTags[0] || !productDemandIntegerPrimaryKey(ordered, order.ColPos) {
		return
	}
	positions, ok := sqlEqualityCompatiblePrimaryKeyColumnPositions(singleton.TableDef)
	if !ok || len(positions) != 1 {
		return
	}
	key := singleton.TableDef.Cols[positions[0]]
	if !types.T(key.Typ.Id).IsInteger() || !indexPartFixedByEquality(key.Name, singleton) {
		return
	}
	limit, ok := buildCandidateLimit(sort.Limit, sort.Offset)
	if !ok {
		return
	}
	// Keep the extra Top bounded even when an outer OFFSET is very large.
	if rows, _ := getLiteralUint64(limit); rows > objectio.BlockMaxRows {
		return
	}
	// A singleton contributes zero or one row to each ordered key. The
	// primary key makes that order total, and the final sort owns OFFSET.
	join.Children[orderedChild] = builder.appendNode(&plan.Node{
		NodeType: plan.Node_SORT,
		Children: []int32{ordered.NodeId},
		OrderBy:  DeepCopyOrderBySpecList(sort.OrderBy),
		Limit:    limit,
		SpillMem: sort.SpillMem,
	}, nil)
}

func productDemandIntegerPrimaryKey(scan *plan.Node, colPos int32) bool {
	positions, ok := sqlEqualityCompatiblePrimaryKeyColumnPositions(scan.TableDef)
	return ok && len(positions) == 1 && positions[0] == colPos &&
		types.T(scan.TableDef.Cols[colPos].Typ.Id).IsInteger()
}

func (builder *QueryBuilder) pushdownLimitToTableScan(nodeID int32) {
	if builder.optimizerHints != nil && builder.optimizerHints.pushDownLimitToScan != 0 {
		return
	}
	node := builder.qry.Nodes[nodeID]
	for _, childID := range node.Children {
		builder.pushdownLimitToTableScan(childID)
	}
	if node.NodeType == plan.Node_PROJECT && len(node.Children) > 0 &&
		(node.Limit != nil || node.Offset != nil) {
		for _, expr := range node.ProjectList {
			if ContainsVolatileFunction(expr) {
				// Moving pagination below the projection would skip volatile
				// evaluations for rows beyond the requested window.
				return
			}
		}
		child := builder.qry.Nodes[node.Children[0]]
		if (child.NodeType == plan.Node_TABLE_SCAN && !scanHasFullTextBooleanComposition(child)) ||
			builder.canPushLimitToSort(node, child) {
			if limit, offset, ok := composePagination(
				child.Limit, child.Offset, node.Limit, node.Offset,
			); ok {
				child.Limit, child.Offset = limit, offset
				node.Limit, node.Offset = nil, nil
			}
		} else if canPushLimitToGenerateSeries(node, child) {
			// Compilation retains the global LIMIT at the function scan.
			// Only a serial numeric producer also uses it to cap generation.
			child.Limit, node.Limit = node.Limit, nil
		} else if canPushLimitToCallbackUdtf(node, child) {
			// A callback table function stops calling NEXTFUNC once it
			// has made the rows LIMIT and OFFSET read. The LIMIT stays
			// above it as well: compilation keeps a pushed LIMIT at the
			// function scan, and the project keeps an OFFSET.
			if node.Offset == nil {
				child.Limit, node.Limit = node.Limit, nil
			} else if limit, ok := buildCandidateLimit(node.Limit, node.Offset); ok {
				child.Limit = limit
			}
		} else if node.Offset == nil &&
			child.NodeType == plan.Node_FUNCTION_SCAN &&
			child.TableDef != nil && child.TableDef.TblFunc != nil &&
			child.TableDef.TblFunc.Name == "mo_check_constraints" {
			// CHECK_CONSTRAINTS is a source function whose rows have no
			// ordering contract.  A plain LIMIT can therefore be evaluated
			// by the producer, but OFFSET (or a sort above it) must remain
			// outside so that the result semantics are unchanged.
			if limit, offset, ok := composePagination(
				child.Limit, child.Offset, node.Limit, nil,
			); ok {
				child.Limit, child.Offset = limit, offset
				node.Limit = nil
			}
		}
	}
}

// canPushLimitToCallbackUdtf says whether the LIMIT of project can cap a
// callback table function's rows: the function is called once, from
// constant arguments (not per row of another FROM item), and the project
// passes its rows through in order.
func canPushLimitToCallbackUdtf(project, scan *plan.Node) bool {
	if scan.NodeType != plan.Node_FUNCTION_SCAN ||
		scan.GetTableDef().GetTblFunc().GetName() != UdtfFunctionName ||
		len(scan.Children) != 0 || !plainUnboundedInputNode(scan) ||
		project.Limit == nil || len(project.Children) != 1 || project.RankOption != nil ||
		len(project.OrderBy) != 0 || len(project.FilterList) != 0 || project.ExtraOptions != "" {
		return false
	}
	// A literal LIMIT 0 on the project lets compilation skip the producer.
	if limit, ok := getLiteralUint64(project.Limit); ok && limit == 0 {
		return false
	}
	for _, arg := range scan.TblFuncExprList {
		if exprHasColRef(arg) || hasCorrCol(arg) {
			return false
		}
	}
	return true
}

func canPushLimitToGenerateSeries(project, scan *plan.Node) bool {
	if scan.NodeType != plan.Node_FUNCTION_SCAN ||
		scan.GetTableDef().GetTblFunc().GetName() != "generate_series" ||
		len(scan.Children) != 0 || !plainUnboundedInputNode(scan) ||
		len(scan.TblFuncExprList) != 2 || len(project.Children) != 1 ||
		project.Offset != nil || project.RankOption != nil || len(project.OrderBy) != 0 ||
		len(project.FilterList) != 0 || project.ExtraOptions != "" {
		return false
	}
	count, ok := getLiteralUint64(project.Limit)
	if !ok || count == 0 || project.Limit.GetLit().Src != nil || project.Limit.PreparedNumeric != nil {
		return false
	}
	for _, arg := range scan.TblFuncExprList {
		literal := arg.GetLit()
		if literal == nil || literal.Isnull || literal.Src != nil || arg.PreparedNumeric != nil {
			return false
		}
		switch literal.Value.(type) {
		case *plan.Literal_I32Val, *plan.Literal_I64Val:
		default:
			return false
		}
	}
	for _, expr := range project.ProjectList {
		if expr.GetCol() == nil || expr.PreparedNumeric != nil {
			return false
		}
	}
	return true
}

// canPushLimitToSort recognizes the row-preserving boundary above a derived
// table's ordering. Give the existing sort ownership of the composed pagination
// so compilation can choose Top-N, without pushing demand below the ordering.
func (builder *QueryBuilder) canPushLimitToSort(project, sort *plan.Node) bool {
	if sort.NodeType != plan.Node_SORT || len(project.Children) != 1 || len(sort.Children) != 1 ||
		len(project.OrderBy) != 0 || project.RankOption != nil || sort.RankOption != nil ||
		len(project.FilterList) != 0 || len(sort.FilterList) != 0 {
		return false
	}
	// The final PROJECT's literal LIMIT 0 also suppresses producer steps.
	// Moving it to SORT would omit only the consumer, leaving recursive CTE
	// producers waiting for receivers that compilation never constructs.
	if limit, ok := getLiteralUint64(project.Limit); ok && limit == 0 {
		return false
	}
	if _, expands := DecodeGroupingSetExpandOption(project.ExtraOptions); expands {
		return false
	}
	// Computed ordering can become a specialized search whose candidate budget
	// is not interchangeable with outer pagination. Preserve that boundary,
	// including keys still materialized by an input PROJECT before inlining.
	for _, order := range sort.OrderBy {
		if order.Expr.GetCol() == nil {
			return false
		}
	}
	var inputProjection []*plan.Expr
	input := builder.qry.Nodes[sort.Children[0]]
	if input.NodeType == plan.Node_PROJECT {
		inputProjection = input.ProjectList
	}
	// SORT applies its own projection after ordering/pagination. Neither that
	// projection nor the outer one may hide evaluations when demand moves.
	for _, exprs := range [3][]*plan.Expr{project.ProjectList, sort.ProjectList, inputProjection} {
		for _, expr := range exprs {
			if expr.GetCol() == nil {
				return false
			}
		}
	}
	return true
}

func (builder *QueryBuilder) pushdownVectorIndexTopToTableScan(nodeID int32) {
	node := builder.qry.Nodes[nodeID]
	for _, childID := range node.Children {
		builder.pushdownVectorIndexTopToTableScan(childID)
	}
	if builder.optimizerHints != nil && builder.optimizerHints.pushDownLimitToScan != 0 {
		return
	}

	if node.NodeType != plan.Node_SORT || node.Limit == nil || node.Offset != nil {
		return
	}

	if len(node.OrderBy) != 1 {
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

	// The ORDER BY column indexes the child project's list, but the two can disagree:
	// pruning a derived table's projection (`select count(*) from (<top-k>) t`) empties
	// the list while the sort keeps its pre-pruning ColPos. This runs on the final plan,
	// after applyIndices, and the entries-table gate that would reject such a shape is
	// below — so check before dereferencing rather than panicking the CN.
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
	if !literal || limitVal == 0 {
		return
	}
	if limitVal > maxVectorIndexTopPushdownLimit {
		return
	}
	if scanNode.TableDef.TableType != catalog.SystemSI_IVFFLAT_TblType_Entries {
		return
	}

	scanNode.IndexReaderParam = &plan.IndexReaderParam{
		OrderBy: []*plan.OrderBySpec{
			{
				Expr:      orderFunc,
				Collation: node.OrderBy[0].Collation,
				Flag:      node.OrderBy[0].Flag,
			},
		},
		Limit: DeepCopyExpr(node.Limit),
	}

	// if there is a limit, outcnt is limit number
	scanNode.Stats.Outcnt = float64(scanNode.Stats.BlockNum) * float64(limitVal)
	scanNode.Stats.Cost = float64(scanNode.Stats.BlockNum * objectio.BlockMaxRows)

	orderFuncTag := builder.genNewBindTag()
	scanNode.BindingTags = append(scanNode.BindingTags, orderFuncTag)
	projNode.ProjectList[orderCol.ColPos] = GetColExpr(orderFunc.Typ, orderFuncTag, 0)

	builder.nameByColRef[[2]int32{orderFuncTag, 0}] = "__dist_func__"
}

// exprColRefsSubsetOf returns true when every column reference in expr
// belongs to the given set. An expression with no column references
// (e.g. a constant) is considered a subset. Unhandled expression
// variants conservatively return false to avoid incorrect pushdown.
func exprColRefsSubsetOf(expr *plan.Expr, set map[[2]int32]bool) bool {
	if expr == nil {
		return true
	}
	switch e := expr.Expr.(type) {
	case *plan.Expr_Col:
		return set[[2]int32{e.Col.RelPos, e.Col.ColPos}]
	case *plan.Expr_F:
		for _, arg := range e.F.Args {
			if !exprColRefsSubsetOf(arg, set) {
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
