// Copyright 2023 Matrix Origin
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
	"slices"
	"strconv"
	"strings"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/rule"
)

// Count incoming edges across live steps. A shared parent is visited once,
// so its uniquely owned children stay distinguishable from shared inputs.
func (builder *QueryBuilder) nodeUseCounts(roots []int32) map[int32]int {
	uses := make(map[int32]int)
	var count func(int32)
	count = func(id int32) {
		uses[id]++
		if uses[id] == 1 {
			for _, child := range builder.qry.Nodes[id].Children {
				count(child)
			}
		}
	}
	for _, root := range roots {
		count(root)
	}
	return uses
}

// Compute ownership once, only if a rewrite needs to change an input's demand.
func (builder *QueryBuilder) singleConsumerCheck(rootID int32) func(int32) bool {
	var uses map[int32]int
	return func(id int32) bool {
		if uses == nil {
			roots := builder.qry.Steps
			if !slices.Contains(roots, rootID) {
				roots = append(slices.Clone(roots), rootID)
			}
			uses = builder.nodeUseCounts(roots)
		}
		return uses[id] == 1
	}
}

func (builder *QueryBuilder) countColRefs(nodeID int32, colRefCnt map[[2]int32]int) {
	node := builder.qry.Nodes[nodeID]

	increaseRefCntForExprList(node.ProjectList, 1, colRefCnt)
	increaseRefCntForExprList(node.OnList, 1, colRefCnt)
	if node.SingleJoinDistinctKey != nil {
		increaseRefCnt(node.SingleJoinDistinctKey, 1, colRefCnt)
	}
	increaseRefCntForExprList(node.FilterList, 1, colRefCnt)
	increaseRefCntForExprList(node.GroupBy, 1, colRefCnt)
	increaseRefCntForExprList(node.AggList, 1, colRefCnt)
	increaseRefCntForExprList(node.WinSpecList, 1, colRefCnt)
	increaseRefCntForExprList(odkuSourceExpressions(node.PreInsertUkCtx.GetOdkuActions()), 2, colRefCnt)

	for i := range node.OrderBy {
		increaseRefCnt(node.OrderBy[i].Expr, 1, colRefCnt)
	}

	if node.DedupJoinCtx != nil {
		increaseRefCntForColRefList(node.DedupJoinCtx.OldColList, 2, colRefCnt)
		for _, cap := range node.DedupJoinCtx.OldColCaptureList {
			colRefCnt[[2]int32{cap.BuildPlaceholder.RelPos, cap.BuildPlaceholder.ColPos}] += 2
			colRefCnt[[2]int32{cap.ProbeSource.RelPos, cap.ProbeSource.ColPos}] += 2
		}
	}

	for _, updateCtx := range node.UpdateCtxList {
		increaseRefCntForColRefList(updateCtx.InsertCols, 2, colRefCnt)
		increaseRefCntForColRefList(updateCtx.DeleteCols, 2, colRefCnt)
		increaseRefCntForColRefList(updateCtx.PartitionCols, 2, colRefCnt)
	}

	if node.NodeType == plan.Node_LOCK_OP {
		for _, lockTarget := range node.LockTargets {
			colRefCnt[[2]int32{lockTarget.PrimaryColRelPos, lockTarget.PrimaryColIdxInBat}] += 1
		}
	}

	for _, childID := range node.Children {
		builder.countColRefs(childID, colRefCnt)
	}
}

// removeSimpleProjections On top of each subquery or view it has a PROJECT node, which interrupts optimizer rules such as join order.
func (builder *QueryBuilder) removeSimpleProjections(nodeID int32, parentType plan.Node_NodeType, flag bool, colRefCnt map[[2]int32]int) (int32, map[[2]int32]*plan.Expr) {
	node := builder.qry.Nodes[nodeID]
	if node.NodeType == plan.Node_SINK {
		return builder.removeSimpleProjections(node.Children[0], plan.Node_UNKNOWN, flag, colRefCnt)
	}
	projMap := make(map[[2]int32]*plan.Expr)

	switch node.NodeType {
	case plan.Node_JOIN:
		leftFlag := flag || nodeNullExtendsChild(node, 0)
		rightFlag := flag || nodeNullExtendsChild(node, 1)

		newChildID, childProjMap := builder.removeSimpleProjections(node.Children[0], plan.Node_JOIN, leftFlag, colRefCnt)
		node.Children[0] = newChildID
		for ref, expr := range childProjMap {
			projMap[ref] = expr
		}

		origRightID := node.Children[1]
		rightParentType := plan.Node_JOIN
		if node.SingleJoinDistinctKey != nil {
			// The executor reads the key as a column of the build input.
			rightParentType = plan.Node_UNKNOWN
		}
		newChildID, childProjMap = builder.removeSimpleProjections(origRightID, rightParentType, rightFlag, colRefCnt)
		// When OldColCaptureList is set, the build-side (right child) PROJECT
		// contains NULL placeholder slots that the DEDUP JOIN writes captured
		// values into at runtime. Removing this PROJECT would lose those
		// slots and leave OldColCaptureList.BuildPlaceholder references
		// dangling (they point to Lit expressions that can't be remapped to
		// column references). Keep the original PROJECT in the tree.
		if node.DedupJoinCtx != nil && len(node.DedupJoinCtx.OldColCaptureList) > 0 && newChildID != origRightID {
			newChildID = origRightID
			childProjMap = nil
		}
		node.Children[1] = newChildID
		for ref, expr := range childProjMap {
			projMap[ref] = expr
		}

	// WINDOW forwards input columns, so it must propagate the join's
	// null-extension constraint through the default path. Otherwise a
	// computed value below the window can be evaluated on a missing row.
	case plan.Node_AGG, plan.Node_PROJECT, plan.Node_TIME_WINDOW, plan.Node_FILL:
		for i, childID := range node.Children {
			newChildID, childProjMap := builder.removeSimpleProjections(childID, node.NodeType, false, colRefCnt)
			node.Children[i] = newChildID
			for ref, expr := range childProjMap {
				projMap[ref] = expr
			}
		}

	case plan.Node_MULTI_UPDATE:
		for i, childID := range node.Children {
			newChildID, childProjMap := builder.removeSimpleProjections(childID, node.NodeType, true, colRefCnt)
			node.Children[i] = newChildID
			for ref, expr := range childProjMap {
				projMap[ref] = expr
			}
		}

	case plan.Node_APPLY:
		leftParent := node.NodeType
		right := builder.qry.Nodes[node.Children[1]]
		if right.NodeType == plan.Node_FUNCTION_SCAN && right.GetTableDef().GetTblFunc().GetName() == UpdateRolesTableFunction {
			// The function arguments refer to the match projection. Keep that
			// binding until APPLY remaps its correlated input expressions.
			leftParent = plan.Node_UNKNOWN
		}
		newLeft, leftMap := builder.removeSimpleProjections(node.Children[0], leftParent, flag, colRefCnt)
		node.Children[0] = newLeft
		for ref, expr := range leftMap {
			projMap[ref] = expr
		}
		newRight, rightMap := builder.removeSimpleProjections(node.Children[1], node.NodeType, flag, colRefCnt)
		node.Children[1] = newRight
		for ref, expr := range rightMap {
			projMap[ref] = expr
		}

	case plan.Node_LOCK_OP:
		childParentType := node.NodeType
		if _, preserve := builder.preserveLockProjection[nodeID]; preserve {
			// Keep the immediate PROJECT as the stable positional row-image boundary
			// consumed by the shared irregular-maintenance sink.
			childParentType = plan.Node_UNKNOWN
		}
		for i, childID := range node.Children {
			newChildID, childProjMap := builder.removeSimpleProjections(childID, childParentType, true, colRefCnt)
			node.Children[i] = newChildID
			for ref, expr := range childProjMap {
				projMap[ref] = expr
			}
		}

	default:
		childParentType := node.NodeType
		if node.QueryPublicationBarrier {
			childParentType = plan.Node_UNKNOWN
		}
		if parentType == plan.Node_UNKNOWN {
			if _, boundToInput := builder.rowBoundFilters[nodeID]; boundToInput {
				// Carry the caller's projection boundary through the filter.
				childParentType = parentType
			}
		}
		for i, childID := range node.Children {
			newChildID, childProjMap := builder.removeSimpleProjections(childID, childParentType, flag, colRefCnt)
			node.Children[i] = newChildID
			for ref, expr := range childProjMap {
				projMap[ref] = expr
			}
		}
	}

	replaceColumnsForNode(node, projMap)

	if builder.irregularMaintDeleteStep >= 0 && len(node.BindingTags) > 0 &&
		node.BindingTags[0] == builder.irregularMaintDeletePkRef[0] {
		// Late index deletes resolve this tagged output when the source SINK is
		// remapped. Keep its projection as the ordinary column-remapping boundary.
		return nodeID, projMap
	}

	if builder.canRemoveProject(parentType, node) {
		allColRef := true
		tag := node.BindingTags[0]
		for i, proj := range node.ProjectList {
			refCnt := colRefCnt[[2]int32{tag, int32(i)}]
			if flag || refCnt > 1 {
				if proj.GetCol() == nil && (proj.GetLit() == nil || flag) {
					allColRef = false
					break
				}
			}
		}

		if allColRef {
			tag := node.BindingTags[0]
			for i, proj := range node.ProjectList {
				projMap[[2]int32{tag, int32(i)}] = proj
			}

			nodeID = node.Children[0]
		}
	}

	return nodeID, projMap
}

func increaseRefCntForExprList(exprs []*plan.Expr, inc int, colRefCnt map[[2]int32]int) {
	for _, expr := range exprs {
		if expr == nil {
			continue
		}
		increaseRefCnt(expr, inc, colRefCnt)
	}
}

func increaseRefCntForColRefList(cols []plan.ColRef, inc int, colRefCnt map[[2]int32]int) {
	for _, col := range cols {
		colRefCnt[[2]int32{col.RelPos, col.ColPos}] += inc
	}
}

// FIXME: We should remove PROJECT node for more cases, but keep them now to avoid intricate issues.
func (builder *QueryBuilder) canRemoveProject(parentType plan.Node_NodeType, node *plan.Node) bool {
	if boundary, publicationOutput := builder.queryPublicationBoundary(node); publicationOutput &&
		(!boundary.total || boundary.keepForJoinRewrite && !builder.queryPublicationJoinRewritesDone) {
		return false
	}
	if node.NodeType != plan.Node_PROJECT || node.Limit != nil || node.Offset != nil || builder.groupingProjections[node] {
		return false
	}

	if parentType == plan.Node_DISTINCT || parentType == plan.Node_UNKNOWN {
		return false
	}
	if parentType == plan.Node_UNION || parentType == plan.Node_UNION_ALL || parentType == plan.Node_VECTOR_QUERY_TOP {
		return false
	}
	if parentType == plan.Node_MINUS || parentType == plan.Node_MINUS_ALL {
		return false
	}
	if parentType == plan.Node_INTERSECT || parentType == plan.Node_INTERSECT_ALL {
		return false
	}
	if parentType == plan.Node_FUNCTION_SCAN || parentType == plan.Node_EXTERNAL_FUNCTION {
		return false
	}
	if parentType == plan.Node_DELETE {
		return false
	}
	if parentType == plan.Node_INSERT || parentType == plan.Node_PRE_INSERT || parentType == plan.Node_PRE_INSERT_UK || parentType == plan.Node_UPDATE_UNIQUE || parentType == plan.Node_PRE_INSERT_SK {
		return false
	}
	for _, expr := range node.ProjectList {
		if !exprCanRemoveProject(expr) {
			return false
		}
	}

	childType := builder.qry.Nodes[node.Children[0]].NodeType
	// A PROJECT is also the rewrite boundary for a fulltext-filtered scan.
	// Removing it can expose the scan directly under a WINDOW or an outer JOIN,
	// neither of which can safely perform the scan-local fulltext rewrite.
	if childType == plan.Node_TABLE_SCAN && builder.scanHasMatchedFullTextFilter(builder.qry.Nodes[node.Children[0]]) {
		return false
	}
	if childType == plan.Node_VALUE_SCAN || childType == plan.Node_EXTERNAL_SCAN {
		return parentType == plan.Node_PROJECT
	}
	if childType == plan.Node_FUNCTION_SCAN || childType == plan.Node_EXTERNAL_FUNCTION {
		return parentType == plan.Node_PROJECT
	}
	if childType == plan.Node_TABLE_SCAN {
		if parentType == plan.Node_PROJECT {
			return true
		}

		for _, proj := range node.ProjectList {
			if proj.GetLit() != nil {
				return false
			}
		}
	}

	return true
}

func exprCanRemoveProject(expr *Expr) bool {
	return canDiscardProjection(expr, false)
}

func canDiscardProjection(expr *Expr, allowAutoIncrement bool) bool {
	switch ne := expr.Expr.(type) {
	case *plan.Expr_F:
		// fulltext_match is a planner placeholder: applyIndices replaces it
		// with the score column produced by fulltext_index_scan.  Inlining a
		// projection that contains it can move the placeholder into a WINDOW
		// (for example through a multi-CTE query) where the fulltext rewrite
		// cannot associate it with the source scan anymore.  Keep that PROJECT
		// until applyIndices has performed the replacement; the second
		// removeSimpleProjections pass can remove it afterwards.
		if ne.F.Func.ObjName == "fulltext_match" {
			return false
		}
		overload, exists := function.GetFunctionByIdWithoutError(ne.F.Func.Obj)
		if !exists || overload.IsRealTimeRelated() || overload.HasRowScopedDiagnostics() {
			return false
		}
		// The TABLES view observes live allocator state. An unused UNION ALL
		// output can skip that lookup, but it must never be folded or moved.
		if overload.CannotFold() && !(allowAutoIncrement && ne.F.Func.Obj == function.EncodeOverloadID(function.INTERNAL_AUTO_INCREMENT, 0)) {
			return false
		}
		for _, arg := range ne.F.GetArgs() {
			if !canDiscardProjection(arg, allowAutoIncrement) {
				return false
			}
		}
	case *plan.Expr_List:
		for _, item := range ne.List.List {
			if !canDiscardProjection(item, allowAutoIncrement) {
				return false
			}
		}
	case *plan.Expr_W:
		if !exprCanRemoveProject(ne.W.WindowFunc) {
			return false
		}
		for _, partitionBy := range ne.W.PartitionBy {
			if !exprCanRemoveProject(partitionBy) {
				return false
			}
		}
		for _, orderBy := range ne.W.OrderBy {
			if !exprCanRemoveProject(orderBy.Expr) {
				return false
			}
		}
	}
	return true
}

func replaceColumnsForNode(node *plan.Node, projMap map[[2]int32]*plan.Expr) {
	replaceODKUSourceColumns(node.PreInsertUkCtx.GetOdkuActions(), projMap)
	replaceColumnsForExprList(node.ProjectList, projMap)
	replaceColumnsForExprList(node.OnList, projMap)
	node.SingleJoinDistinctKey = replaceColumnsForExpr(node.SingleJoinDistinctKey, projMap)
	replaceColumnsForExprList(node.FilterList, projMap)
	replaceColumnsForExprList(node.GroupBy, projMap)
	replaceColumnsForExprList(node.AggList, projMap)
	replaceColumnsForExprList(node.WinSpecList, projMap)
	replaceColumnsForExprList(node.TimeWindowPartitionBy, projMap)

	for i := range node.OrderBy {
		node.OrderBy[i].Expr = replaceColumnsForExpr(node.OrderBy[i].Expr, projMap)
	}

	if node.DedupJoinCtx != nil {
		replaceColumnsForColRefList(node.DedupJoinCtx.OldColList, projMap)
		for i := range node.DedupJoinCtx.OldColCaptureList {
			cap := &node.DedupJoinCtx.OldColCaptureList[i]
			if projExpr, ok := projMap[[2]int32{cap.BuildPlaceholder.RelPos, cap.BuildPlaceholder.ColPos}]; ok {
				if col := projExpr.GetCol(); col != nil {
					cap.BuildPlaceholder.RelPos = col.RelPos
					cap.BuildPlaceholder.ColPos = col.ColPos
				}
				// Lit expressions (NULL placeholders) are left unchanged —
				// they will be resolved by the fullProjTag PROJECT which
				// must not be removed (see removeSimpleProjections guard).
			}
			if projExpr, ok := projMap[[2]int32{cap.ProbeSource.RelPos, cap.ProbeSource.ColPos}]; ok {
				if col := projExpr.GetCol(); col != nil {
					cap.ProbeSource.RelPos = col.RelPos
					cap.ProbeSource.ColPos = col.ColPos
				}
			}
		}
	}

	for _, updateCtx := range node.UpdateCtxList {
		replaceColumnsForColRefList(updateCtx.InsertCols, projMap)
		replaceColumnsForColRefList(updateCtx.DeleteCols, projMap)
		replaceColumnsForColRefList(updateCtx.PartitionCols, projMap)
	}

	if node.NodeType == plan.Node_LOCK_OP {
		for _, lockTarget := range node.LockTargets {
			colRef := [2]int32{lockTarget.PrimaryColRelPos, lockTarget.PrimaryColIdxInBat}
			if expr, ok := projMap[colRef]; ok {
				if e, ok := expr.Expr.(*plan.Expr_Col); ok {
					lockTarget.PrimaryColRelPos = e.Col.RelPos
					lockTarget.PrimaryColIdxInBat = e.Col.ColPos
				}
			}
		}
	}
}

func replaceColumnsForExprList(exprList []*plan.Expr, projMap map[[2]int32]*plan.Expr) {
	for i, expr := range exprList {
		if expr == nil {
			continue
		}
		exprList[i] = replaceColumnsForExpr(expr, projMap)
	}
}

func replaceColumnsForColRefList(cols []plan.ColRef, projMap map[[2]int32]*plan.Expr) {
	for i := range cols {
		mapID := [2]int32{cols[i].RelPos, cols[i].ColPos}
		if projExpr, ok := projMap[mapID]; ok {
			newCol := projExpr.Expr.(*plan.Expr_Col).Col
			cols[i].RelPos = newCol.RelPos
			cols[i].ColPos = newCol.ColPos
		}
	}
}

func replaceColumnsForExpr(expr *plan.Expr, projMap map[[2]int32]*plan.Expr) *plan.Expr {
	if expr == nil {
		return nil
	}

	switch ne := expr.Expr.(type) {
	case *plan.Expr_Col:
		mapID := [2]int32{ne.Col.RelPos, ne.Col.ColPos}
		if projExpr, ok := projMap[mapID]; ok {
			return DeepCopyExpr(projExpr)
		}

	case *plan.Expr_F:
		for i, arg := range ne.F.Args {
			ne.F.Args[i] = replaceColumnsForExpr(arg, projMap)
		}

	case *plan.Expr_W:
		ne.W.WindowFunc = replaceColumnsForExpr(ne.W.WindowFunc, projMap)
		for i, arg := range ne.W.PartitionBy {
			ne.W.PartitionBy[i] = replaceColumnsForExpr(arg, projMap)
		}
		for i, order := range ne.W.OrderBy {
			ne.W.OrderBy[i].Expr = replaceColumnsForExpr(order.Expr, projMap)
		}
	}
	return expr
}

func (builder *QueryBuilder) swapJoinChildren(nodeID int32) {
	node := builder.qry.Nodes[nodeID]

	for _, child := range node.Children {
		builder.swapJoinChildren(child)
	}

	if node.IsRightJoin {
		node.Children[0], node.Children[1] = node.Children[1], node.Children[0]
		if node.JoinType == plan.Node_LEFT {
			node.JoinType = plan.Node_RIGHT
		}
	}
}

func (builder *QueryBuilder) remapHavingClause(
	expr *plan.Expr,
	groupTag, aggregateTag int32,
	groupSize, aggregateSize int32,
	aggPos []int32,
) error {
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_Col:
		if exprImpl.Col.RelPos == groupTag {
			if exprImpl.Col.ColPos < 0 || exprImpl.Col.ColPos >= groupSize {
				return moerr.NewInternalErrorf(
					builder.GetContext(),
					"invalid group column %d in HAVING during column pruning",
					exprImpl.Col.ColPos,
				)
			}
			exprImpl.Col.Name = builder.nameByColRef[[2]int32{groupTag, exprImpl.Col.ColPos}]
			exprImpl.Col.RelPos = -1
		} else if exprImpl.Col.RelPos == aggregateTag {
			oldPos := exprImpl.Col.ColPos
			if oldPos < 0 || oldPos >= aggregateSize {
				return moerr.NewInternalErrorf(
					builder.GetContext(),
					"invalid aggregate column %d in HAVING during column pruning",
					oldPos,
				)
			}
			newPos := oldPos
			if aggPos != nil {
				if int(oldPos) >= len(aggPos) || aggPos[oldPos] < 0 {
					return moerr.NewInternalErrorf(
						builder.GetContext(),
						"invalid aggregate column %d in HAVING during column pruning",
						oldPos,
					)
				}
				newPos = aggPos[oldPos]
			}
			exprImpl.Col.Name = builder.nameByColRef[[2]int32{aggregateTag, oldPos}]
			exprImpl.Col.RelPos = -2
			exprImpl.Col.ColPos = newPos + groupSize
		} else {
			return moerr.NewInternalErrorf(
				builder.GetContext(),
				"invalid relation tag %d in HAVING during column pruning",
				exprImpl.Col.RelPos,
			)
		}

	case *plan.Expr_F:
		for _, arg := range exprImpl.F.Args {
			if err := builder.remapHavingClause(arg, groupTag, aggregateTag, groupSize, aggregateSize, aggPos); err != nil {
				return err
			}
		}

	case *plan.Expr_List:
		for _, item := range exprImpl.List.List {
			if err := builder.remapHavingClause(item, groupTag, aggregateTag, groupSize, aggregateSize, aggPos); err != nil {
				return err
			}
		}
	}

	return nil
}

func (builder *QueryBuilder) remapWindowClause(
	expr *plan.Expr,
	windowTag int32,
	windowIdx int32,
	projectionSize int32,
	colMap map[[2]int32][2]int32,
	remapInfo *RemapInfo,
) error {
	// Each Window node appends only its own window result after the child
	// projection list. Earlier window results share the same windowTag but
	// already belong to the child projection, so they must be remapped via
	// the child column map instead of being treated as the current node's
	// appended output.
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_Col:
		if exprImpl.Col.RelPos == windowTag && exprImpl.Col.ColPos == windowIdx {
			// Each Window node appends exactly one local output column, so the
			// current window result always lands at projectionSize regardless of
			// its global windowIdx under the shared windowTag.
			exprImpl.Col.Name = builder.nameByColRef[[2]int32{windowTag, windowIdx}]
			exprImpl.Col.RelPos = -1
			exprImpl.Col.ColPos = projectionSize
		} else {
			err := builder.remapSingleColRef(exprImpl.Col, colMap, remapInfo)
			if err != nil {
				return err
			}
		}

	case *plan.Expr_F:
		for _, arg := range exprImpl.F.Args {
			err := builder.remapWindowClause(arg, windowTag, windowIdx, projectionSize, colMap, remapInfo)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

// if join cond is a=b and a=c, we can remove a=c to improve join performance
func (builder *QueryBuilder) removeRedundantJoinCond(nodeID int32, colMap map[[2]int32]int, colGroup []int) []int {
	if builder.hasPartialQueryPublication(nodeID) {
		return colGroup
	}
	if builder.optimizerHints != nil && builder.optimizerHints.removeRedundantJoinCond != 0 {
		return colGroup
	}
	node := builder.qry.Nodes[nodeID]
	for i := range node.Children {
		colGroup = builder.removeRedundantJoinCond(node.Children[i], colMap, colGroup)
	}
	if len(node.OnList) == 0 {
		return colGroup
	}

	newOnList := make([]*plan.Expr, 0)
	for _, expr := range node.OnList {
		if exprf := expr.GetF(); exprf != nil {
			if IsEqualFunc(exprf.Func.GetObj()) {
				leftcol := exprf.Args[0].GetCol()
				rightcol := exprf.Args[1].GetCol()
				if leftcol != nil && rightcol != nil {
					left, leftok := colMap[[2]int32{leftcol.RelPos, leftcol.ColPos}]
					if !leftok {
						left = len(colGroup)
						colGroup = append(colGroup, left)
						colMap[[2]int32{leftcol.RelPos, leftcol.ColPos}] = left
					}
					right, rightok := colMap[[2]int32{rightcol.RelPos, rightcol.ColPos}]
					if !rightok {
						right = len(colGroup)
						colGroup = append(colGroup, right)
						colMap[[2]int32{rightcol.RelPos, rightcol.ColPos}] = right
					}
					for colGroup[left] != colGroup[colGroup[left]] {
						colGroup[left] = colGroup[colGroup[left]]
					}
					for colGroup[right] != colGroup[colGroup[right]] {
						colGroup[right] = colGroup[colGroup[right]]
					}
					if colGroup[left] == colGroup[right] {
						continue
					}
					newOnList = append(newOnList, expr)
					colGroup[colGroup[left]] = colGroup[right]
				} else {
					newOnList = append(newOnList, expr)
				}
			} else {
				newOnList = append(newOnList, expr)
			}
		} else {
			newOnList = append(newOnList, expr)
		}
	}
	node.OnList = newOnList

	return colGroup
}

// determineHashOnPK propagates uniqueness through scans and joins only.
// Check the expressions that disappear with the input, including predicates
// already pushed into a scan. Do not assume other operators are discardable.
func (builder *QueryBuilder) canDiscardJoinInput(nodeID int32) bool {
	node := builder.qry.Nodes[nodeID]
	if node.NodeType != plan.Node_TABLE_SCAN && node.NodeType != plan.Node_JOIN {
		return false
	}
	for _, exprs := range [][]*plan.Expr{node.OnList, node.FilterList, node.BlockFilterList, node.ProjectList} {
		if slices.ContainsFunc(exprs, mustEvaluate) {
			return false
		}
	}
	for _, child := range node.Children {
		if !builder.canDiscardJoinInput(child) {
			return false
		}
	}
	return true
}

func (builder *QueryBuilder) removeEffectlessLeftJoins(nodeID int32, tagCnt map[int32]int) int32 {
	if builder.optimizerHints != nil && builder.optimizerHints.removeEffectLessLeftJoins != 0 {
		return nodeID
	}
	node := builder.qry.Nodes[nodeID]
	if len(node.Children) == 0 || builder.hasPartialQueryPublication(nodeID) {
		return nodeID
	}

	increaseTagCntForExprList(node.ProjectList, 1, tagCnt)
	increaseTagCntForExprList(node.OnList, 1, tagCnt)
	increaseTagCntForExprList(node.FilterList, 1, tagCnt)
	increaseTagCntForExprList(node.GroupBy, 1, tagCnt)
	increaseTagCntForExprList(node.AggList, 1, tagCnt)
	increaseTagCntForExprList(node.WinSpecList, 1, tagCnt)
	increaseTagCntForExprList(odkuSourceExpressions(node.PreInsertUkCtx.GetOdkuActions()), 2, tagCnt)

	for i := range node.OrderBy {
		increaseTagCnt(node.OrderBy[i].Expr, 1, tagCnt)
	}

	if node.DedupJoinCtx != nil {
		increaseTagCntForColRefList(node.DedupJoinCtx.OldColList, 2, tagCnt)
	}

	for _, updateCtx := range node.UpdateCtxList {
		increaseTagCntForColRefList(updateCtx.InsertCols, 2, tagCnt)
		increaseTagCntForColRefList(updateCtx.DeleteCols, 2, tagCnt)
		increaseTagCntForColRefList(updateCtx.PartitionCols, 2, tagCnt)
	}

	for i, childID := range node.Children {
		node.Children[i] = builder.removeEffectlessLeftJoins(childID, tagCnt)
	}
	increaseTagCntForExprList(node.OnList, -1, tagCnt)

	if node.NodeType != plan.Node_JOIN || node.JoinType != plan.Node_LEFT {
		goto END
	}

	// if output column is in right, can not optimize this one
	for _, tag := range builder.enumerateTags(node.Children[1]) {
		if tagCnt[tag] > 0 {
			goto END
		}
	}

	// Uniqueness preserves row counts, but dropping the join also skips ON
	// and the entire right input. The left input still runs.
	if !node.Stats.HashmapStats.HashOnPK ||
		slices.ContainsFunc(node.OnList, mustEvaluate) ||
		!builder.canDiscardJoinInput(node.Children[1]) {
		goto END
	}

	nodeID = node.Children[0]

END:
	increaseTagCntForExprList(node.ProjectList, -1, tagCnt)
	increaseTagCntForExprList(node.FilterList, -1, tagCnt)
	increaseTagCntForExprList(node.GroupBy, -1, tagCnt)
	increaseTagCntForExprList(node.AggList, -1, tagCnt)
	increaseTagCntForExprList(node.WinSpecList, -1, tagCnt)
	increaseTagCntForExprList(odkuSourceExpressions(node.PreInsertUkCtx.GetOdkuActions()), -2, tagCnt)

	for i := range node.OrderBy {
		increaseTagCnt(node.OrderBy[i].Expr, -1, tagCnt)
	}

	if node.DedupJoinCtx != nil {
		increaseTagCntForColRefList(node.DedupJoinCtx.OldColList, -2, tagCnt)
	}

	for _, updateCtx := range node.UpdateCtxList {
		increaseTagCntForColRefList(updateCtx.InsertCols, -2, tagCnt)
		increaseTagCntForColRefList(updateCtx.DeleteCols, -2, tagCnt)
		increaseTagCntForColRefList(updateCtx.PartitionCols, -2, tagCnt)
	}

	return nodeID
}

func increaseTagCntForExprList(exprs []*plan.Expr, inc int, tagCnt map[int32]int) {
	for _, expr := range exprs {
		if expr == nil {
			continue
		}
		increaseTagCnt(expr, inc, tagCnt)
	}
}

func increaseTagCntForColRefList(cols []plan.ColRef, inc int, tagCnt map[int32]int) {
	for _, col := range cols {
		tagCnt[col.RelPos] += inc
	}
}

func increaseTagCnt(expr *plan.Expr, inc int, tagCnt map[int32]int) {
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_Col:
		tagCnt[exprImpl.Col.RelPos] += inc

	case *plan.Expr_F:
		for _, arg := range exprImpl.F.Args {
			increaseTagCnt(arg, inc, tagCnt)
		}
	case *plan.Expr_W:
		increaseTagCnt(exprImpl.W.WindowFunc, inc, tagCnt)
		for _, arg := range exprImpl.W.PartitionBy {
			increaseTagCnt(arg, inc, tagCnt)
		}
		for _, order := range exprImpl.W.OrderBy {
			increaseTagCnt(order.Expr, inc, tagCnt)
		}
	}
}

func findHashOnPKTable(nodeID, tag int32, builder *QueryBuilder) *plan.TableDef {
	node := builder.qry.Nodes[nodeID]
	if node.NodeType == plan.Node_TABLE_SCAN {
		if node.BindingTags[0] == tag {
			return node.TableDef
		}
	} else if node.NodeType == plan.Node_JOIN && node.JoinType == plan.Node_INNER {
		if node.Stats.HashmapStats.HashOnPK {
			return findHashOnPKTable(node.Children[0], tag, builder)
		}
	}
	return nil
}

func determineHashOnPK(nodeID int32, builder *QueryBuilder) map[uint64][]uint64 {
	if builder.optimizerHints != nil && builder.optimizerHints.determineHashOnPK != 0 {
		return nil
	}
	node := builder.qry.Nodes[nodeID]

	if node.NodeType == plan.Node_TABLE_SCAN {
		if node.TableDef.Pkey == nil {
			return nil
		}
		tag := uint64(node.BindingTags[0]) << 32
		colMap := make(map[uint64][]uint64)
		for _, name := range node.TableDef.Pkey.Names {
			k := tag | uint64(node.TableDef.Name2ColIndex[name])
			colMap[k] = []uint64{k}
		}
		return colMap
	}

	if node.NodeType != plan.Node_JOIN {
		for i := range node.Children {
			determineHashOnPK(node.Children[i], builder)
		}
		return nil
	}

	// A later pass can change the join inputs or add another hash key.
	if node.Stats != nil && node.Stats.HashmapStats != nil {
		node.Stats.HashmapStats.HashOnPK = false
	}
	leftColMap := determineHashOnPK(node.Children[0], builder)
	rightColMap := determineHashOnPK(node.Children[1], builder)
	if rightColMap == nil {
		return nil
	}

	leftTags := make(map[int32]bool)
	for _, tag := range builder.enumerateTags(node.Children[0]) {
		leftTags[tag] = true
	}

	rightTags := make(map[int32]bool)
	for _, tag := range builder.enumerateTags(node.Children[1]) {
		rightTags[tag] = true
	}

	exprs := make([]*plan.Expr, 0)
	for _, expr := range node.OnList {
		if equi := isEquiCond(expr, leftTags, rightTags); equi {
			exprs = append(exprs, expr)
		}
	}

	exprLeftCols := make([]uint64, len(exprs))
	exprRightCols := make([]uint64, len(exprs))
	for i, cond := range exprs {
		// isEquiCond has put the build key on the right. HashOnPK uses
		// hash IDs as row positions, so even an extra key that skips a
		// NULL row invalidates the shortcut. Require direct, non-null
		// build columns for every equality, not just the primary key.
		args := cond.GetF().Args
		right := args[1].GetCol()
		if right == nil || !args[1].Typ.NotNullable {
			return nil
		}
		exprRightCols[i] = (uint64(right.RelPos) << 32) | uint64(right.ColPos)
		if left := args[0].GetCol(); left != nil {
			exprLeftCols[i] = (uint64(left.RelPos) << 32) | uint64(left.ColPos)
		} else {
			// An expression cannot establish a column equivalence with (0, 0).
			exprLeftCols[i] = ^uint64(0)
		}
	}

	rightColKey := make([]uint64, len(exprs))
	for key, value := range rightColMap {
		find := false
		for _, col := range value {
			for i, rightCol := range exprRightCols {
				if col == rightCol {
					rightColKey[i] = ^key
					find = true
					break
				}
			}
			if find {
				break
			}
		}
		if !find {
			return nil
		}
	}

	node.Stats.HashmapStats.HashOnPK = true
	if leftColMap == nil {
		return nil
	}

	leftColKey := make([]uint64, len(exprs))
	for key, value := range leftColMap {
		find := false
		for _, col := range value {
			for i, leftCol := range exprLeftCols {
				if col == leftCol {
					leftColKey[i] = ^key
					find = true
					break
				}
			}
			if find {
				break
			}
		}
	}

	for i := range leftColKey {
		if leftColKey[i] != 0 && rightColKey[i] != 0 {
			leftColMap[^leftColKey[i]] = append(leftColMap[^leftColKey[i]], rightColMap[^rightColKey[i]]...)
		}
	}

	return leftColMap
}

func getHashColsNDVRatio(nodeID int32, builder *QueryBuilder) (float64, bool) {
	node := builder.qry.Nodes[nodeID]
	if node.NodeType != plan.Node_JOIN {
		return 1, true
	}
	result, ok := getHashColsNDVRatio(builder.qry.Nodes[node.Children[1]].NodeId, builder)
	if !ok {
		return 1, false
	}

	leftTags := make(map[int32]bool)
	for _, tag := range builder.enumerateTags(node.Children[0]) {
		leftTags[tag] = true
	}

	rightTags := make(map[int32]bool)
	for _, tag := range builder.enumerateTags(node.Children[1]) {
		rightTags[tag] = true
	}

	exprs := make([]*plan.Expr, 0)
	for _, expr := range node.OnList {
		if equi := isEquiCond(expr, leftTags, rightTags); equi {
			exprs = append(exprs, expr)
		}
	}

	hashCols := make([]*plan.ColRef, 0)
	for _, cond := range exprs {
		switch condImpl := cond.Expr.(type) {
		case *plan.Expr_F:
			expr := condImpl.F.Args[1]
			switch exprImpl := expr.Expr.(type) {
			case *plan.Expr_Col:
				hashCols = append(hashCols, exprImpl.Col)
			}
		}
	}

	if len(hashCols) == 0 {
		return 1, false
	}

	tableDef := findHashOnPKTable(node.Children[1], hashCols[0].RelPos, builder)
	if tableDef == nil {
		return 1, false
	}
	hashColPos := make([]int32, len(hashCols))
	for i := range hashCols {
		hashColPos[i] = hashCols[i].ColPos
	}
	return builder.getColNDVRatio(hashColPos, tableDef) * result, true
}

func checkExprInTags(expr *plan.Expr, tags []int32) bool {
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_F:
		for i := range exprImpl.F.Args {
			if !checkExprInTags(exprImpl.F.Args[i], tags) {
				return false
			}
		}
		return true

	case *plan.Expr_Col:
		for i := range tags {
			if tags[i] == exprImpl.Col.RelPos {
				return true
			}
		}
	}
	return false
}

func (builder *QueryBuilder) rewriteDistinctToAGG(nodeID int32) error {
	node := builder.qry.Nodes[nodeID]
	if len(node.Children) > 0 {
		for _, child := range node.Children {
			if err := builder.rewriteDistinctToAGG(child); err != nil {
				return err
			}
		}
	}
	if node.NodeType != plan.Node_DISTINCT {
		return nil
	}
	var filters []*plan.Node
	curID := node.Children[0]
	for {
		cur := builder.qry.Nodes[curID]
		if cur.NodeType != plan.Node_FILTER {
			break
		}
		if len(cur.Children) != 1 || len(cur.BindingTags) != 0 || len(cur.ProjectList) != 0 ||
			cur.Limit != nil || cur.Offset != nil {
			return nil
		}
		filters = append(filters, cur)
		curID = cur.Children[0]
	}
	project := builder.qry.Nodes[curID]
	if project.NodeType != plan.Node_PROJECT || len(project.Children) != 1 ||
		(len(filters) > 0 && (len(project.BindingTags) != 1 || project.Limit != nil || project.Offset != nil)) {
		return nil
	}
	if builder.qry.Nodes[project.Children[0]].NodeType == plan.Node_VALUE_SCAN {
		return nil
	}

	origProjects := project.ProjectList
	origTags := slices.Clone(project.BindingTags)
	groups, hashKeys, childID, err := builder.distinctGroupKeysWithMaterialization(project, len(filters) > 0)
	if err != nil {
		return err
	}
	if len(filters) > 0 {
		matTag := project.BindingTags[0]
		for _, filter := range filters {
			for _, expr := range filter.FilterList {
				replaceColRefTag(expr, origTags[0], matTag)
			}
		}
		childID = filters[0].NodeId
	}
	node.NodeType = plan.Node_AGG
	node.GroupBy = groups
	node.GroupByHashKey = hashKeys
	if len(hashKeys) > 0 {
		node.ProjectList = make([]*plan.Expr, len(origProjects))
		for i, expr := range origProjects {
			node.ProjectList[i] = GetColExpr(expr.Typ, -1, int32(i))
		}
	}
	node.BindingTags = append(origTags, builder.genNewBindTag())
	for _, tag := range node.BindingTags {
		builder.tag2NodeID[tag] = node.NodeId
	}
	node.Children[0] = childID
	node.SpillMem = builder.aggSpillMem
	return nil
}

// distinctGroupKeysWithMaterialization constructs the complete DISTINCT
// aggregation tuple before optimization and column pruning. When any expression
// that needs a separate physical equality key may change across evaluations, or
// when an intervening filter sits between PROJECT and DISTINCT (e.g. HAVING on
// a bare SELECT alias), it materializes the full logical tuple (and any
// non-volatile physical equality keys such as raw ENUM ordinals) once in the
// child PROJECT so the tagged AGG preserves single evaluation, post-projection
// filtering, and complete tuple identity.
func (builder *QueryBuilder) distinctGroupKeysWithMaterialization(project *plan.Node, materialize bool) ([]*Expr, []int32, int32, error) {
	var ctx *BindContext
	if project.NodeId >= 0 && int(project.NodeId) < len(builder.ctxByNode) {
		ctx = builder.ctxByNode[project.NodeId]
	}
	var physical []*plan.Expr
	var volatileMask []bool
	hasVolatilePhysical := false
	for i, expr := range project.ProjectList {
		key, ok, err := ctx.groupEqualityKey(builder.GetContext(), expr)
		if err != nil {
			return nil, nil, 0, err
		}
		if ok && key != expr {
			if physical == nil {
				physical = slices.Clone(project.ProjectList)
			}
			physical[i] = key
			if scalarResultMayChangeWhenRepeated(expr) {
				if volatileMask == nil {
					volatileMask = make([]bool, len(project.ProjectList))
				}
				volatileMask[i] = true
				hasVolatilePhysical = true
			}
		}
	}
	if !hasVolatilePhysical && !materialize {
		groups, hashKeys, err := builder.finalizeDistinctGroupKeys(project, project.ProjectList, physical)
		return groups, hashKeys, project.Children[0], err
	}

	matTag := builder.genNewBindTag()
	matProjects := slices.Clone(project.ProjectList)
	aggGroups := make([]*plan.Expr, len(project.ProjectList))
	var aggPhysical []*plan.Expr
	if physical != nil {
		aggPhysical = make([]*plan.Expr, len(project.ProjectList))
	}
	for i, expr := range project.ProjectList {
		aggGroups[i] = GetColExpr(expr.Typ, matTag, int32(i))
	}
	if physical != nil {
		for i, expr := range project.ProjectList {
			if volatileMask != nil && volatileMask[i] {
				var key *Expr
				var err error
				if ctx.unicodeCIResult(expr) && types.T(aggGroups[i].Typ.Id).IsMySQLString() {
					key, err = unicodeWeight(builder.GetContext(), aggGroups[i])
				} else {
					key, _, err = PhysicalEqualityKey(builder.GetContext(), aggGroups[i])
				}
				if err != nil {
					return nil, nil, 0, err
				}
				aggPhysical[i] = key
				continue
			}
			if physical[i] == expr {
				aggPhysical[i] = aggGroups[i]
				continue
			}
			keySlot := int32(-1)
			for j, existing := range matProjects {
				if proto.Equal(existing, physical[i]) {
					keySlot = int32(j)
					break
				}
			}
			if keySlot < 0 {
				keySlot = int32(len(matProjects))
				matProjects = append(matProjects, DeepCopyExpr(physical[i]))
			}
			aggPhysical[i] = GetColExpr(physical[i].Typ, matTag, keySlot)
		}
	}

	groups, hashKeys, err := builder.finalizeDistinctGroupKeys(project, aggGroups, aggPhysical)
	if err != nil {
		return nil, nil, 0, err
	}
	project.ProjectList = matProjects
	project.BindingTags = []int32{matTag}
	if hasVolatilePhysical {
		project.NotCacheable = true
	}
	builder.tag2NodeID[matTag] = project.NodeId
	return groups, hashKeys, project.NodeId, nil
}

// distinctGroupKeys supplies both DISTINCT aggregation and consumers of its
// physical equality. Raw ENUM shadows refer to the same logical group.
func (builder *QueryBuilder) distinctGroupKeys(project *plan.Node) ([]*Expr, []int32, error) {
	var ctx *BindContext
	if project.NodeId >= 0 && int(project.NodeId) < len(builder.ctxByNode) {
		ctx = builder.ctxByNode[project.NodeId]
	}
	var physical []*plan.Expr
	for i, expr := range project.ProjectList {
		key, ok, err := ctx.groupEqualityKey(builder.GetContext(), expr)
		if err != nil {
			return nil, nil, err
		}
		if ok && key != expr {
			if physical == nil {
				physical = slices.Clone(project.ProjectList)
			}
			physical[i] = key
		}
	}
	return builder.finalizeDistinctGroupKeys(project, project.ProjectList, physical)
}

func (builder *QueryBuilder) finalizeDistinctGroupKeys(project *plan.Node, groups, physical []*plan.Expr) ([]*Expr, []int32, error) {
	var ctx *BindContext
	if project.NodeId >= 0 && int(project.NodeId) < len(builder.ctxByNode) {
		ctx = builder.ctxByNode[project.NodeId]
	}
	if ctx != nil && len(project.BindingTags) == 1 && project.BindingTags[0] == ctx.projectTag {
		// Filters can use the unrounded operand. DISTINCT compares the
		// declared value, never its guard digits or selector payload.
		// A projected primary key already fixes row identity. Avoid
		// constructing extra hash keys that block projectUniqueGroups.
		if ctx.quotients.filterOnly && builder.distinctStoresQuotients(ctx) {
			if physical == nil {
				physical = slices.Clone(groups)
			}
			slot := len(ctx.projects)
			for i, value := range ctx.projects {
				d, ok := ctx.quotients.columns[int32(i)]
				if !ok {
					continue
				}
				if d.typ.Scale != value.Typ.Scale || d.typ.Id != value.Typ.Id {
					key, err := appendCastBeforeExpr(builder.GetContext(), DeepCopyExpr(groups[i]), d.typ)
					if err != nil {
						return nil, nil, err
					}
					physical[i] = key
				}
				if d.digits.GetCol() != nil && slot < len(physical) {
					physical[slot] = physical[i]
					slot++
				}
			}
		}
		// Raw positions belong to the original projection, not to later
		// result projections that may share its binding context.
		for visible, raw := range ctx.mysqlSpecialRawProjectPositions {
			if visible >= 0 && raw >= 0 && int(visible) < len(groups) && int(raw) < len(groups) {
				// Membership compares the original SET values. Two distinct
				// bitmaps can have the same display (the empty member).
				if ctx.memberConsumer == quantifiedMember && isSetPlanType(&groups[raw].Typ) {
					continue
				}
				if physical == nil {
					physical = slices.Clone(groups)
				}
				physical[raw] = physical[visible]
			}
		}
	}
	return CompactPhysicalGroupKeys(groups, physical)
}

// These zero-argument generators cannot fail on input data or change session
// state. An unused result can be dropped even when it cannot be copied (RAND)
// or folded at prepare time (the statement clock). Precision arguments require
// validation, so the same proof does not apply to those overloads.
func discardableGenerator(fn *plan.Function) bool {
	if fn.GetFunc() == nil || len(fn.Args) != 0 {
		return false
	}
	id, _ := function.DecodeOverloadID(fn.Func.Obj)
	switch id {
	case function.RANDOM, function.CURRENT_TIMESTAMP, function.LOCALTIME,
		function.CURRENT_DATE, function.CURRENT_TIME, function.UTC_DATE, function.UTC_TIME, function.UTC_TIMESTAMP:
		return true
	}
	return false
}

// Only unchanged scan columns prove uniqueness. Computed keys can still
// carry a tighter range than their declared type through a projection.
type groupingKeyInfo struct {
	column *plan.ColRef
	bounds integerExpressionRange
}

// A plain key never needs a range. At an arithmetic use, an unconstrained
// input can still be bounded by its execution type.
func (info groupingKeyInfo) integerBounds(expr *plan.Expr) integerExpressionRange {
	if info.bounds.min != nil {
		return info.bounds
	}
	domain, _ := integerTypeRange(types.T(expr.Typ.Id))
	return domain
}

func (builder *QueryBuilder) analyzeGroupingKey(key *plan.Expr, input *plan.Node, checked map[[2]int32]groupingKeyInfo) (groupingKeyInfo, bool) {
	if col := key.GetCol(); col != nil {
		if col.RelPos != input.BindingTags[0] || col.ColPos < 0 {
			return groupingKeyInfo{}, false
		}
		if input.NodeType == plan.Node_TABLE_SCAN {
			return groupingKeyInfo{column: col}, true
		}
		if int(col.ColPos) >= len(input.ProjectList) {
			return groupingKeyInfo{}, false
		}
		projected := input.ProjectList[col.ColPos]
		if projected == nil || !equalPlanType(&key.Typ, &projected.Typ) {
			return groupingKeyInfo{}, false
		}
		// A projected expression may be referenced more than once. Never
		// expand a shared expression tree once per path through the aliases.
		slot := [2]int32{col.RelPos, col.ColPos}
		if base, ok := checked[slot]; ok {
			return base, true
		}
		base, ok := builder.analyzeGroupingKey(projected, builder.qry.Nodes[input.Children[0]], checked)
		if ok {
			checked[slot] = base
		}
		return base, ok
	}
	if lit := key.GetLit(); lit != nil {
		var info groupingKeyInfo
		if bounds, ok := integerExpressionBounds(key); ok {
			info.bounds = bounds
		}
		return info, lit.Src == nil
	}
	fn := key.GetF()
	if fn == nil || fn.Func == nil {
		return groupingKeyInfo{}, false
	}
	if discardableGenerator(fn) {
		return groupingKeyInfo{}, true
	}
	name := fn.Func.ObjName
	if name == "in" || name == "not_in" {
		if len(fn.Args) != 2 || !constantGroupingList(fn.Args[1]) {
			return groupingKeyInfo{}, false
		}
		_, safe := builder.analyzeGroupingKey(fn.Args[0], input, checked)
		return groupingKeyInfo{}, safe
	}
	if paginationBooleanOperator(name) {
		var result groupingKeyInfo
		trackRange := types.T(key.Typ.Id).IsInteger() && (name == "case" || name == "coalesce" || name == "ifnull")
		// Check every branch, but only result arms contribute to the range.
		for i, arg := range fn.Args {
			child, safe := builder.analyzeGroupingKey(arg, input, checked)
			if !safe {
				return groupingKeyInfo{}, false
			}
			if !trackRange || name == "case" && i%2 == 0 && i != len(fn.Args)-1 {
				continue
			}
			if arg.Typ.Id != key.Typ.Id {
				trackRange = false
				result.bounds = integerExpressionRange{}
				continue
			}
			result.bounds = result.bounds.union(child.integerBounds(arg))
		}
		return result, true
	}

	var operands [2]integerExpressionRange
	if len(fn.Args) > len(operands) {
		return groupingKeyInfo{}, false
	}
	for i, arg := range fn.Args {
		if name == "cast" && i == 1 && arg.GetT() != nil {
			continue
		}
		child, safe := builder.analyzeGroupingKey(arg, input, checked)
		if !safe {
			return groupingKeyInfo{}, false
		}
		operands[i] = child.integerBounds(arg)
	}
	bounds, ok := groupingIntegerBounds(key, operands[0], operands[1])
	if !ok && (paginationCastConversionSafe(key) || paginationIntegerLiteralCastSafe(key)) {
		return groupingKeyInfo{}, true
	}
	return groupingKeyInfo{bounds: bounds}, ok
}

func constantGroupingList(expr *plan.Expr) bool {
	if expr.GetVec() != nil {
		return true
	}
	if expr.GetList() == nil {
		return false
	}
	for _, value := range expr.GetList().List {
		if paginationIntegerLiteralCastSafe(value) {
			value = value.GetF().Args[0]
		}
		if lit := value.GetLit(); lit == nil || lit.Src != nil {
			return false
		}
	}
	return true
}

func isScalarAggregate(node *plan.Node) bool {
	return node.NodeType == plan.Node_AGG && len(node.GroupBy) == 0 && len(node.AggList) > 0
}

func hasVolatileGroupingConsumer(node *plan.Node) bool {
	return groupingConsumerMatches(node, scalarResultMayChangeWhenRepeated)
}

func groupingConsumerMatches(node *plan.Node, match func(*plan.Expr) bool) bool {
	// Aggregate IDs may carry DISTINCT flags. Only their arguments run per row.
	for _, agg := range node.AggList {
		if agg.GetF() == nil || slices.ContainsFunc(agg.GetF().Args, match) {
			return true
		}
	}
	return slices.ContainsFunc(node.FilterList, match) ||
		slices.ContainsFunc(node.ProjectList, match)
}

// A scalar aggregate drains its input. A projection can then evaluate every
// key without building a hash table. Only pass this guarantee through unary
// filters and projections, and never through a row limit.
func (builder *QueryBuilder) rewriteEffectlessAggToProject(rootID int32) {
	single := builder.singleConsumerCheck(rootID)
	var visit func(int32, int32)
	visit = func(id, drainRoot int32) {
		node := builder.qry.Nodes[id]
		if node.Limit != nil || node.Offset != nil {
			drainRoot = -1
		}
		for _, child := range node.Children {
			switch {
			case isScalarAggregate(node):
				visit(child, id)
			case len(node.Children) == 1 && (node.NodeType == plan.Node_PROJECT || node.NodeType == plan.Node_FILTER):
				visit(child, drainRoot)
			default:
				visit(child, -1)
			}
		}
		if node.NodeType == plan.Node_AGG {
			builder.projectUniqueGroups(id, drainRoot, single)
		}
	}
	visit(rootID, -1)
}

// SequencePublication marks unique grouping keys that must finish before
// any consumer observes the session sequence state.
const SequencePublication = "sequence_publication"

// A projection can pair sequence reads with writes in row order. A group
// evaluates whole vectors instead. Only replace the latter when the sole
// required expression is a single, unconditional allocation.
func singleNextvalKey(key *plan.Expr) bool {
	for fn := key.GetF(); fn != nil && fn.Func != nil; fn = key.GetF() {
		id, _ := function.DecodeOverloadID(fn.Func.Obj)
		if id == function.NEXTVAL && len(fn.Args) == 1 {
			name := fn.Args[0].GetLit()
			return name != nil && name.Src == nil && name.GetSval() != ""
		}
		if id != function.CAST || len(fn.Args) != 2 {
			return false
		}
		key = fn.Args[0]
	}
	return false
}

func (builder *QueryBuilder) projectUniqueGroups(id, drainRoot int32, single func(int32) bool) {
	node := builder.qry.Nodes[id]
	if len(node.Children) != 1 || len(node.BindingTags) < 2 || node.AggList != nil || node.ProjectList != nil || node.FilterList != nil ||
		len(node.GroupByHashKey) != 0 || slices.Contains(node.GroupingFlag, false) {
		return
	}
	input := builder.qry.Nodes[node.Children[0]]
	scan := input
	for scan.NodeType == plan.Node_PROJECT {
		if len(scan.BindingTags) != 1 || len(scan.Children) != 1 {
			return
		}
		scan = builder.qry.Nodes[scan.Children[0]]
	}
	if scan.NodeType != plan.Node_TABLE_SCAN || len(scan.BindingTags) != 1 || scan.TableDef == nil || scan.TableDef.Pkey == nil {
		return
	}
	groupCol := make([]int32, 0, len(node.GroupBy))
	checked := make(map[[2]int32]groupingKeyInfo)
	var required *plan.Expr
	requiredCount := 0
	for _, key := range node.GroupBy {
		info, safe := builder.analyzeGroupingKey(key, input, checked)
		if !safe {
			if drainRoot < 0 || key == nil {
				return
			}
			requiredCount++
			required = key
		}
		if info.column != nil {
			groupCol = append(groupCol, info.column.ColPos)
		}
	}
	if !containsAllPKs(groupCol, scan.TableDef) {
		return
	}
	if requiredCount > 0 {
		// Full consumption alone is insufficient. A streaming projection
		// exposes each batch before later keys run. A volatile consumer
		// (e.g. CURRVAL after NEXTVAL) can observe that difference.
		publish := false
		for cur := drainRoot; ; cur = builder.qry.Nodes[cur].Children[0] {
			if !single(cur) {
				return
			}
			if cur == id {
				break
			}
			consumer := builder.qry.Nodes[cur]
			if hasVolatileGroupingConsumer(consumer) {
				// Materialization finishes the inner writes but preserves input
				// batch boundaries. A downstream writer could change what a
				// later batch reads. Only sequence reads may vary here.
				if groupingConsumerMatches(consumer, func(expr *plan.Expr) bool {
					return scalarResultMayVary(expr, true)
				}) {
					return
				}
				publish = true
			}
		}
		if publish {
			if node.ExtraOptions != "" || requiredCount != 1 || !singleNextvalKey(required) {
				return
			}
			node.ExtraOptions = SequencePublication
		}
		if builder.groupingProjections == nil {
			builder.groupingProjections = make(map[*plan.Node]bool)
		}
		builder.groupingProjections[node] = true
	}
	groupingToProject(node)
}

func groupingToProject(node *plan.Node) {
	node.NodeType = plan.Node_PROJECT
	node.BindingTags = node.BindingTags[:1]
	node.ProjectList = node.GroupBy
	node.GroupBy = nil
	node.SpillMem = 0
}

func makeBetweenExprFromDateFormat(equalFunc *plan.Function, dateformatFunc *plan.Function, intervalStr string, builder *QueryBuilder) *plan.Expr {
	dateExpr := DeepCopyExpr(equalFunc.Args[1])
	if intervalStr == "year" {
		sval, _ := dateExpr.GetLit().GetValue().(*plan.Literal_Sval)
		sval.Sval = sval.Sval + "0101"
	}
	begin, err := forceCastExpr(builder.GetContext(), dateExpr, dateformatFunc.Args[0].Typ)
	if err != nil {
		return nil
	}
	begin, err = ConstantFold(batch.EmptyForConstFoldBatch, begin, builder.compCtx.GetProcess(), false, true)
	if err != nil {
		return nil
	}
	interval := MakeIntervalExpr(1, intervalStr)
	end, err := bindFuncExprAndConstFold(builder.GetContext(), builder.compCtx.GetProcess(), "+", []*Expr{DeepCopyExpr(begin), interval})
	if err != nil {
		return nil
	}
	interval = MakeIntervalExpr(1, "microsecond")
	end, err = bindFuncExprAndConstFold(builder.GetContext(), builder.compCtx.GetProcess(), "-", []*Expr{DeepCopyExpr(end), interval})
	if err != nil {
		return nil
	}
	args := []*Expr{dateformatFunc.Args[0], begin, end}
	newFilter, err := bindFuncExprAndConstFold(builder.GetContext(), builder.compCtx.GetProcess(), "between", args)
	if err != nil {
		return nil
	}
	return newFilter
}

func (builder *QueryBuilder) optimizeDateFormatExpr(nodeID int32) {
	if builder.optimizerHints != nil && builder.optimizerHints.optimizeDateFormatExpr != 0 {
		return
	}
	// for date_format(col,'%Y-%m-%d')= '2024-01-19', change this to col between [2024-01-19 00:00:00,2024-01-19 23:59:59]
	node := builder.qry.Nodes[nodeID]
	for _, childID := range node.Children {
		builder.optimizeDateFormatExpr(childID)
	}
	if node.NodeType != plan.Node_TABLE_SCAN || len(node.FilterList) == 0 {
		return
	}
	for i := range node.FilterList {
		expr := node.FilterList[i]
		equalFunc := expr.GetF()
		if equalFunc != nil && equalFunc.Func.ObjName == "=" {
			dateformatFunc := equalFunc.Args[0].GetF()
			if dateformatFunc == nil || dateformatFunc.Func.ObjName != "date_format" {
				continue
			}
			col := dateformatFunc.Args[0].GetCol()
			if col == nil {
				continue
			}
			if dateformatFunc.Args[1].GetLit() == nil {
				continue
			}
			str := dateformatFunc.Args[1].GetLit().GetSval()
			if len(str) == 0 {
				continue
			}
			if equalFunc.Args[1].GetLit() == nil {
				continue
			}
			dateSval := equalFunc.Args[1].GetLit().GetSval()
			var newFilter *plan.Expr
			switch str {
			case "%Y-%m-%d":
				if len(dateSval) != 10 || dateSval[4] != '-' || dateSval[7] != '-' {
					continue
				}
				newFilter = makeBetweenExprFromDateFormat(equalFunc, dateformatFunc, "day", builder)
			case "%Y%m%d":
				if len(dateSval) != 8 {
					continue
				}
				newFilter = makeBetweenExprFromDateFormat(equalFunc, dateformatFunc, "day", builder)
			case "%Y":
				if len(dateSval) != 4 {
					continue
				}
				newFilter = makeBetweenExprFromDateFormat(equalFunc, dateformatFunc, "year", builder)
			}
			if newFilter != nil {
				node.FilterList[i] = newFilter
			}
		}
	}
}

func (builder *QueryBuilder) optimizeLikeExpr(nodeID int32) {
	if builder.optimizerHints != nil && builder.optimizerHints.optimizeLikeExpr != 0 {
		return
	}
	// for a like "abc%", change it to prefix_equal(a,"abc")
	// for a like "abc%def", add an extra filter prefix_equal(a,"abc")
	node := builder.qry.Nodes[nodeID]

	for _, childID := range node.Children {
		builder.optimizeLikeExpr(childID)
	}
	if node.NodeType != plan.Node_TABLE_SCAN || len(node.FilterList) == 0 {
		return
	}
	var newFilters []*plan.Expr
	for i := range node.FilterList {
		expr := node.FilterList[i]
		fun := expr.GetF()
		if fun != nil && fun.Func.ObjName == "like" {
			// A byte prefix is not a necessary condition for a case-insensitive LIKE.
			if len(fun.Args) > 0 && fun.Args[0].Typ.EnumEncoding == uint32(types.CharsetUTF8) {
				continue
			}
			// Explicit ESCAPE changes how wildcard bytes are interpreted. Keep
			// the original predicate intact instead of applying the two-argument
			// prefix rewrite with its hard-coded default escape semantics.
			if len(fun.Args) != 2 {
				continue
			}
			col := fun.Args[0].GetCol()
			if col == nil {
				continue
			}
			if fun.Args[1].GetLit() == nil {
				continue
			}
			str := fun.Args[1].GetLit().GetSval()
			if len(str) == 0 {
				continue
			}
			index1 := strings.IndexByte(str, '_')
			if index1 > 0 && str[index1-1] == '\\' {
				index1--
			}
			index2 := strings.IndexByte(str, '%')
			if index2 > 0 && str[index2-1] == '\\' {
				index2--
			}
			if index1 == -1 && index2 == -1 {
				// it's col like string without wildcard, can change to equal
				fun.Func.ObjName = function.EqualFunctionName
				fun.Func.Obj = function.EqualFunctionEncodedID
				continue
			}

			indexOfWildCard := index1
			if index1 == -1 {
				indexOfWildCard = index2
			}
			if index2 != -1 && index2 < index1 {
				indexOfWildCard = index2
			}
			if indexOfWildCard <= 0 {
				continue
			}
			newStr := str[:indexOfWildCard]

			newFilter := node.FilterList[i]
			// if no _ and % in the last, we can replace the origin filter
			replaceOrigin := (index1 == -1) && (index2 == len(str)-1)
			if !replaceOrigin {
				newFilter = DeepCopyExpr(newFilter)
				newFilters = append(newFilters, newFilter)
			}
			newFunc := newFilter.GetF()
			newFunc.Func.ObjName = function.PrefixEqualFunctionName
			newFunc.Func.Obj = function.PrefixEqualFunctionEncodedID
			newFunc.Args[1].GetLit().Value.(*plan.Literal_Sval).Sval = newStr
			if replaceOrigin {
				node.BlockFilterList = append(node.BlockFilterList, DeepCopyExpr(newFilter))
			}
		}
	}
	if len(newFilters) > 0 {
		node.FilterList = append(node.FilterList, newFilters...)
		node.BlockFilterList = append(node.BlockFilterList, DeepCopyExprList(newFilters)...)
	}
}

func (builder *QueryBuilder) forceJoinOnOneCN(nodeID int32, force bool) {
	if builder.optimizerHints != nil && builder.optimizerHints.forceOneCN != 0 {
		return
	}

	node := builder.qry.Nodes[nodeID]
	if node.NodeType == plan.Node_TABLE_SCAN {
		node.Stats.ForceOneCN = force
	} else if node.NodeType == plan.Node_JOIN {
		if node.JoinType == plan.Node_DEDUP && !node.Stats.HashmapStats.Shuffle {
			force = true
		}

		if len(node.RuntimeFilterBuildList) > 0 {
			policy := analyzeRuntimeFilterJoinPolicy(node)
			// A merge aggregate can move the probe off the scan's CN.
			// Keep a runtime filter crossing that boundary local.
			_, groupedProbe := builder.setProbeGroups[node.Children[0]]
			if (policy.requiresLocalDelivery || groupedProbe) &&
				(node.JoinType == plan.Node_INDEX || !node.Stats.HashmapStats.Shuffle) {
				force = true
			}
		}
	}
	for _, childID := range node.Children {
		builder.forceJoinOnOneCN(childID, force)
	}
}

func handleOptimizerHints(str string, builder *QueryBuilder) {
	strs := strings.Split(str, "=")
	if len(strs) != 2 {
		return
	}
	key := strs[0]
	value, err := strconv.Atoi(strs[1])
	if err != nil {
		return
	}
	if builder.optimizerHints == nil {
		builder.optimizerHints = &OptimizerHints{}
	}
	switch key {
	case "pushDownLimitToScan":
		builder.optimizerHints.pushDownLimitToScan = value
	case "pushDownTopThroughLeftJoin":
		builder.optimizerHints.pushDownTopThroughLeftJoin = value
	case "pushDownSemiAntiJoins":
		builder.optimizerHints.pushDownSemiAntiJoins = value
	case "aggPushDown":
		builder.optimizerHints.aggPushDown = value
	case "aggPullUp":
		builder.optimizerHints.aggPullUp = value
	case "removeEffectLessLeftJoins":
		builder.optimizerHints.removeEffectLessLeftJoins = value
	case "removeRedundantJoinCond":
		builder.optimizerHints.removeRedundantJoinCond = value
	case "optimizeLikeExpr":
		builder.optimizerHints.optimizeLikeExpr = value
	case "optimizeDateFormatExpr":
		builder.optimizerHints.optimizeDateFormatExpr = value
	case "determineHashOnPK":
		builder.optimizerHints.determineHashOnPK = value
	case "sendMessageFromTopToScan":
		builder.optimizerHints.sendMessageFromTopToScan = value
	case "determineShuffle":
		builder.optimizerHints.determineShuffle = value
	case "blockFilter":
		builder.optimizerHints.blockFilter = value
	case "applyIndices":
		builder.optimizerHints.applyIndices = value
	case "runtimeFilter":
		builder.optimizerHints.runtimeFilter = value
	case "joinOrdering":
		builder.optimizerHints.joinOrdering = value
	case "forceOneCN":
		builder.optimizerHints.forceOneCN = value
	case "execType":
		builder.optimizerHints.execType = value
	case "disableRightJoin":
		builder.optimizerHints.disableRightJoin = value
	case "disableRightSingleRF":
		builder.optimizerHints.disableRightSingleRF = value
	case "printShuffle":
		builder.optimizerHints.printShuffle = value
	case "skipDedup":
		builder.optimizerHints.skipDedup = value
	}
}

func (builder *QueryBuilder) parseOptimizeHints() {
	// Session variables include the global default inherited at connection
	// creation. CN runtime variables are shared by unrelated sessions.
	v, err := builder.compCtx.ResolveVariable("optimizer_hints", true, false)
	if err != nil {
		return
	}
	str, ok := v.(string)
	if !ok || len(str) == 0 {
		return
	}
	kvs := strings.Split(str, ",")
	for i := range kvs {
		handleOptimizerHints(kvs[i], builder)
	}
}

func (builder *QueryBuilder) optimizeFilters(rootID int32, deferredPoints map[int32]struct{}) int32 {
	rootID, _ = builder.pushdownFilters(rootID, nil, false)
	transposeTableScanFilters(builder.compCtx.GetProcess(), builder.qry, rootID)
	foldTableScanFilters(builder.compCtx.GetProcess(), builder.qry, rootID, false)
	ReCalcNodeStats(rootID, builder, true, true, true)
	builder.rewriteInDomainNotInFilters(rootID)
	compositePartBlockFilters, _ := builder.collectCompositePartBlockFilters(rootID, false, deferredPoints)
	builder.mergeFiltersOnCompositeKey(rootID, true, deferredPoints)
	builder.retainConsumedCompositePartBlockFilters(compositePartBlockFilters)
	foldTableScanFilters(builder.compCtx.GetProcess(), builder.qry, rootID, true)
	builder.optimizeDateFormatExpr(rootID)
	builder.optimizeLikeExpr(rootID)
	ReCalcNodeStats(rootID, builder, false, true, true)
	builder.appendCompoundKeyBlockFilters(rootID)
	builder.appendCompositePartBlockFilters(compositePartBlockFilters)
	sortFilterListByStats(builder.GetContext(), rootID, builder)
	return rootID
}

// plan for dml  don't go optimizer, which cause some problem, and this need refactoring
// this is a temp solution to work around some bugs
func (builder *QueryBuilder) tempOptimizeForDML() {
	for _, rootID := range builder.qry.Steps {
		ReCalcNodeStats(rootID, builder, true, false, true)
		builder.handleHashMapMessages(rootID)
	}
}

func (builder *QueryBuilder) lockTableIfLockNoRowsAtTheEndForDelAndUpdate() (err error) {
	query := builder.qry
	if !builder.isForUpdate {
		if query.StmtType != plan.Query_DELETE && query.StmtType != plan.Query_UPDATE {
			return
		}
	}

	baseNode := query.Nodes[0]
	if baseNode.NodeType != plan.Node_TABLE_SCAN {
		return
	}
	tableDef := baseNode.TableDef
	// The no-row fallback locks scalar PK values from the predicate.
	// A component is not a packed key. Do not derive missing-row locks
	// from an optimizer-generated composite scan predicate either.
	if tableDef.Pkey == nil || len(tableDef.Pkey.Names) != 1 {
		return
	}
	objRef := baseNode.ObjRef
	tableIDs := make(map[uint64]bool)
	tableIDs[tableDef.TblId] = true
	for _, idx := range tableDef.Indexes {
		if idx.TableExist {
			_, idxTableDef, e := builder.compCtx.ResolveIndexTableByRef(objRef, idx.IndexTableName, nil)
			if e != nil {
				err = e
				return
			}
			if idxTableDef == nil {
				return
			}
			tableIDs[idxTableDef.TblId] = false
		}
	}

	var lockTarget *plan.LockTarget

	for i := 1; i < len(query.Nodes); i++ {
		node := query.Nodes[i]
		if node.NodeType != plan.Node_LOCK_OP {
			continue
		}

		for _, target := range node.LockTargets {
			isMain, ok := tableIDs[target.TableId]
			if !ok {
				return //unsupport multi delete/multi update
			}
			if isMain && !target.LockTable { // do nothing if already a table lock
				lockTarget = target
			}
		}
	}

	if lockTarget != nil {
		var lockRows *Expr
		pkName := tableDef.Name + "." + tableDef.Pkey.PkeyColName
		for _, expr := range baseNode.FilterList {
			f := expr.GetF()
			if f == nil || len(f.Args) != 2 {
				continue
			}
			op := f.Func.GetObjName()
			if op != "=" && op != "in" {
				continue
			}
			key, value := f.Args[0], f.Args[1]
			if op == "=" && key.GetCol() == nil {
				key, value = value, key
			}
			if col := key.GetCol(); col != nil && col.Name == pkName && rule.IsConstant(value, true) {
				lockRows = value
			}
		}
		lockTarget.LockRows = lockRows
		lockTarget.LockTableAtTheEnd = false
	}

	return
}
