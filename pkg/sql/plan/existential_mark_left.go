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
	"maps"
	"slices"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// rewriteSmallOuterExistentialMarks plans an EXISTS that is used as a value,
// such as `CASE WHEN EXISTS (...)`, as a LEFT join with the distinct
// correlated keys of the subquery when the outer input is small:
//
//	outer MARK JOIN inner ON o1 = i1
//	=> outer LEFT JOIN (SELECT DISTINCT i1 FROM inner) d ON o1 = d.i1
//	   mark = d.i1 IS NOT NULL
//
// A MARK join always builds its hash table on the subquery, so six outer rows
// still pay for hashing every row of the subquery. The LEFT join lets the
// usual rules build on the small outer side, and the outer keys then filter
// the subquery's scan through the DISTINCT. DISTINCT keeps one match per outer
// row, and a key that matched with `=` is not NULL, so the mark is exact.
//
// When the keys are the subquery table's primary key, the DISTINCT is left
// out: every outer row matches at most one row anyway.
//
// Only an existential MARK join whose predicates are proven total qualifies
// (MarkExistenceOnly): IN, ANY and ALL need a three-valued mark, and a
// predicate other than an equality between the two inputs cannot be grouped.
// The rewrite must also deliver the outer keys to the subquery's scan as a
// runtime filter; otherwise the DISTINCT reads and groups the whole subquery,
// which costs more than the MARK join. So the keys must be columns of one scan,
// either its whole primary key or a single column the filter can carry through
// the DISTINCT, and the join must build on the outer side. It returns whether
// it rewrote anything.
func (builder *QueryBuilder) rewriteSmallOuterExistentialMarks(rootID int32) bool {
	if builder.qry.StmtType != plan.Query_SELECT || builder.compCtx == nil {
		return false
	}
	marks := make(map[[2]int32]*plan.Expr)
	distinct := sync.OnceValue(func() bool { return !builder.hasFixedLeftJoin(rootID) })
	builder.collectSmallOuterExistentialMarks(rootID, marks, distinct)
	if len(marks) == 0 {
		return false
	}
	builder.replaceExistentialMarks(rootID, marks)
	return true
}

// replaceExistentialMarks replaces the marks in the subtree of nodeID. A scalar
// reaggregation groups by the marks of its input and outputs them under their
// own references (scalarReaggAliases), so nothing above it changes. It returns
// the marks that the subtree outputs that way.
func (builder *QueryBuilder) replaceExistentialMarks(nodeID int32, marks map[[2]int32]*plan.Expr) map[[2]int32]bool {
	node := builder.qry.Nodes[nodeID]
	kept := make(map[[2]int32]bool)
	for _, child := range node.Children {
		maps.Copy(kept, builder.replaceExistentialMarks(child, marks))
	}
	visible := marks
	if len(kept) != 0 {
		visible = maps.Clone(marks)
		maps.DeleteFunc(visible, func(ref [2]int32, _ *plan.Expr) bool { return kept[ref] })
	}
	replaceColumnsForNode(node, visible)
	for _, alias := range builder.scalarReaggAliases[nodeID] {
		if marks[alias.ref] != nil {
			kept[alias.ref] = true
		}
	}
	return kept
}

// hasFixedLeftJoin reports whether the plan keeps a LEFT join. Without an
// equality it never becomes a RIGHT join, and no runtime filter crosses an
// aggregate in a plan with a LEFT join (deepRuntimeFilterTreeNode).
func (builder *QueryBuilder) hasFixedLeftJoin(nodeID int32) bool {
	node := builder.qry.Nodes[nodeID]
	if node.NodeType == plan.Node_JOIN && node.JoinType == plan.Node_LEFT && !builder.IsEquiJoin(node) {
		return true
	}
	return slices.ContainsFunc(node.Children, builder.hasFixedLeftJoin)
}

func (builder *QueryBuilder) collectSmallOuterExistentialMarks(nodeID int32, marks map[[2]int32]*plan.Expr, distinct func() bool) {
	node := builder.qry.Nodes[nodeID]
	for _, child := range node.Children {
		builder.collectSmallOuterExistentialMarks(child, marks, distinct)
	}
	if markTag, mark := builder.existentialMarkToLeftJoin(node, distinct); mark != nil {
		marks[[2]int32{markTag, 0}] = mark
	}
}

// existentialMarkToLeftJoin rewrites one MARK join in place and returns its
// mark tag and the expression that replaces the mark, or nil when the join
// does not qualify. Without distinct, only the primary key qualifies.
func (builder *QueryBuilder) existentialMarkToLeftJoin(node *plan.Node, distinct func() bool) (int32, *plan.Expr) {
	if node.NodeType != plan.Node_JOIN || node.JoinType != plan.Node_MARK || !node.MarkExistenceOnly ||
		len(node.Children) != 2 || len(node.BindingTags) != 1 || len(node.OnList) == 0 {
		return 0, nil
	}
	// Hints that keep a join left-sided would build on the subquery anyway.
	if hints := builder.optimizerHints; hints != nil && (hints.disableRightJoin != 0 || hints.joinOrdering != 0) {
		return 0, nil
	}
	outer, inner := builder.qry.Nodes[node.Children[0]], builder.qry.Nodes[node.Children[1]]
	if outer.Stats == nil || inner.Stats == nil ||
		outer.Stats.Outcnt >= inner.Stats.Outcnt ||
		outer.Stats.Outcnt > float64(GetInFilterCardLimit(builder.compCtx.GetProcess().GetService())) {
		return 0, nil
	}

	markTag := node.BindingTags[0]
	outerTags, innerTags := make(map[int32]bool), make(map[int32]bool)
	for _, tag := range builder.enumerateTags(outer.NodeId) {
		outerTags[tag] = true
	}
	for _, tag := range builder.enumerateTags(inner.NodeId) {
		innerTags[tag] = true
	}
	// innerArg[i] is the position of the subquery's operand in OnList[i].
	innerArg := make([]int, len(node.OnList))
	groupBy := make([]*plan.Expr, len(node.OnList))
	outerKeys := make([]*plan.Expr, len(node.OnList))
	for i, pred := range node.OnList {
		f := pred.GetF()
		if f == nil || len(f.Args) != 2 || !IsEqualFunc(f.Func.GetObj()) || isJSONNumericComparisonArgs(f.Args) {
			return 0, nil
		}
		l := getJoinSideWithOuterScope(f.Args[0], outerTags, innerTags, markTag)
		r := getJoinSideWithOuterScope(f.Args[1], outerTags, innerTags, markTag)
		switch {
		case l == JoinSideLeft && r == JoinSideRight:
			innerArg[i] = 1
		case l == JoinSideRight && r == JoinSideLeft:
			innerArg[i] = 0
		default:
			return 0, nil
		}
		groupBy[i] = DeepCopyExpr(f.Args[innerArg[i]])
		outerKeys[i] = f.Args[1-innerArg[i]]
	}

	// The subquery reaches the join only through these keys, so its
	// projections can be read through. Grouping the scan's own columns keeps
	// their NDV visible to the estimates; through a projection it is unknown.
	source := inner
	for source.NodeType == plan.Node_PROJECT && len(source.Children) == 1 &&
		len(source.BindingTags) == 1 && len(source.FilterList) == 0 && source.Limit == nil && source.Offset == nil {
		projected := make(map[[2]int32]*plan.Expr, len(source.ProjectList))
		for i, expr := range source.ProjectList {
			projected[[2]int32{source.BindingTags[0], int32(i)}] = expr
		}
		for i := range groupBy {
			groupBy[i] = replaceColumnsForExpr(groupBy[i], projected)
		}
		source = builder.qry.Nodes[source.Children[0]]
	}

	// The rewrite pays off only when the outer keys reach the subquery's scan
	// as a runtime filter. A filter crosses an aggregate on one column only,
	// and a scan takes several columns only as its whole primary key.
	if source.NodeType != plan.Node_TABLE_SCAN || source.TableDef == nil || len(source.BindingTags) == 0 ||
		source.Limit != nil || source.Offset != nil {
		return 0, nil
	}
	scanTag := source.BindingTags[0]
	keyCols := make(map[int32]bool, len(groupBy))
	for i, key := range groupBy {
		col := key.GetCol()
		if col == nil || col.RelPos != scanTag || keyCols[col.ColPos] {
			return 0, nil
		}
		keyCols[col.ColPos] = true
		// The filter is sent only for an exact encoding of the key pair.
		if _, ok := builder.exactRuntimeFilterPlanEncoding(
			makeTypeByPlan2Expr(key), makeTypeByPlan2Expr(outerKeys[i]), false); !ok {
			return 0, nil
		}
	}
	unique := false
	if pk, ok := sqlEqualityCompatiblePrimaryKeyColumnPositions(source.TableDef); ok && len(pk) == len(keyCols) {
		unique = true
		for _, pos := range pk {
			unique = unique && keyCols[pos]
		}
	}
	if !unique && len(groupBy) != 1 {
		return 0, nil
	}
	if !unique && !distinct() {
		return 0, nil
	}

	build := source.NodeId
	keys := groupBy
	// The DISTINCT is planned speculatively, for its estimate: undo removes it.
	mark := len(builder.qry.Nodes)
	undo := func() {
		for _, n := range builder.qry.Nodes[mark:] {
			for _, tag := range n.BindingTags {
				delete(builder.tag2NodeID, tag)
			}
		}
		builder.qry.Nodes = builder.qry.Nodes[:mark]
		builder.ctxByNode = builder.ctxByNode[:mark]
	}
	if !unique {
		// One match per outer row: join the distinct keys. The filter reaches
		// the scan through them only on the terms deep runtime filters use.
		if !areTruncationSafePredicates(source.FilterList) || !areTruncationSafePredicates(source.BlockFilterList) {
			return 0, nil
		}
		groupTag := builder.genNewBindTag()
		agg := &plan.Node{
			NodeType:    plan.Node_AGG,
			Children:    []int32{source.NodeId},
			GroupBy:     groupBy,
			BindingTags: []int32{groupTag, builder.genNewBindTag()},
			SpillMem:    builder.aggSpillMem,
		}
		if builder.deepRuntimeFilterGroupKey(agg, &plan.ColRef{RelPos: groupTag, ColPos: 0}) == nil {
			return 0, nil
		}
		build = builder.appendNode(agg, builder.ctxByNode[node.NodeId])
		builder.determineGroupByHashKey(agg)
		keys = make([]*plan.Expr, len(groupBy))
		for i, key := range groupBy {
			keys[i] = GetColExpr(key.Typ, groupTag, int32(i))
		}
	}
	// The outer side must be the build side, or nothing sends the filter. Its
	// fan-out aware size also covers the guard that keeps a product off it.
	if !buildsOnLeftInput(builder.fanoutAwareRows(outer.NodeId), builder.qry.Nodes[build].Stats.Outcnt) {
		undo()
		return 0, nil
	}
	// A key that matched with `=` is not NULL.
	markExpr, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "isnotnull", []*plan.Expr{DeepCopyExpr(keys[0])})
	if err != nil {
		undo()
		return 0, nil
	}
	for i, pred := range node.OnList {
		pred.GetF().Args[innerArg[i]] = DeepCopyExpr(keys[i])
	}
	node.Children[1] = build
	node.JoinType = plan.Node_LEFT
	node.BindingTags = nil
	node.MarkExistenceOnly = false
	return markTag, markExpr
}
