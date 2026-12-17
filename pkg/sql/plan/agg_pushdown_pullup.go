// Copyright 2022 Matrix Origin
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
	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

func sumPushdownInput(expr *plan.Expr) *plan.Expr {
	if expr == nil {
		return nil
	}
	fn := expr.GetF()
	if !IsBuiltinFunction(fn, function.SUM) ||
		uint64(fn.Func.Obj)&function.Distinct != 0 || len(fn.Args) != 1 || fn.Args[0] == nil {
		return nil
	}
	return fn.Args[0]
}

// A signed 256-bit accumulator can hold the exact sum of a 128-bit input
// over the product of two uint64-sized scans. Inputs already stored as 256-bit
// values, approximate numbers and DISTINCT require different semantics.
func sumPushdownExact(expr *plan.Expr) bool {
	input := sumPushdownInput(expr)
	if input == nil {
		return false
	}
	arg := makeTypeByPlan2Type(input.Typ)
	switch arg.Oid { // typeswitch:partial only physically bounded exact inputs are admitted.
	case types.T_int8, types.T_int16, types.T_int32, types.T_int64, types.T_year,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64, types.T_bit:
	case types.T_decimal64:
		if arg.Width <= 0 || arg.Width > 18 || arg.Scale < 0 || arg.Scale > arg.Width {
			return false
		}
	case types.T_decimal128:
		if arg.Width <= 0 || arg.Width > 38 || arg.Scale < 0 || arg.Scale > arg.Width {
			return false
		}
	default:
		return false
	}
	return aggexec.SumReturnType([]types.Type{arg}).Eq(makeTypeByPlan2Type(expr.Typ))
}

func sumPushdownJoinColumns(join, left, right *plan.Node) (*plan.ColRef, *plan.ColRef) {
	if len(join.OnList) != 1 || len(left.BindingTags) != 1 || len(right.BindingTags) != 1 ||
		len(join.FilterList) != 0 || len(join.BlockFilterList) != 0 || len(join.ProjectList) != 0 ||
		join.Limit != nil || join.Offset != nil || join.RankOption != nil || len(join.OrderBy) != 0 ||
		right.TableDef == nil {
		return nil, nil
	}
	cond := join.OnList[0].GetF()
	if cond == nil || cond.Func == nil || cond.Func.ObjName != "=" || len(cond.Args) != 2 ||
		cond.Args[0] == nil || cond.Args[1] == nil {
		return nil, nil
	}
	a, b := cond.Args[0].Typ, cond.Args[1].Typ
	// Grouping must not merge keys that the original join distinguishes.
	// Reuse the raw equality contract, excluding special types and differing
	// string semantics that are not represented by the physical OID alone.
	if isEnumOrSetPlanType(&a) || isEnumOrSetPlanType(&b) ||
		(types.T(a.Id).IsMySQLString() && (a.Charset != b.Charset ||
			a.CollationVersion != b.CollationVersion || a.PadSpace != b.PadSpace)) ||
		!keycodec.SupportsExactRawRuntimeFilterPair(makeTypeByPlan2Type(a), makeTypeByPlan2Type(b)) {
		return nil, nil
	}
	leftCol, rightCol := getJoinCondCol(join.OnList[0], left.BindingTags[0], right.BindingTags[0])
	if leftCol == nil || leftCol.Col == nil || rightCol == nil || rightCol.Col == nil {
		return nil, nil
	}
	return leftCol.Col, rightCol.Col
}

type sumPushdownMode uint8

const (
	sumPushdownNone sumPushdownMode = iota
	sumPushdownWideGrouped
)

// Grouping is a cost choice, never part of the arithmetic safety proof.
// The second result indicates whether statistics support a cost decision.
func sumGroupingWorthwhile(builder *QueryBuilder, source, other *plan.Node, sourceKey, otherKey *plan.ColRef) (bool, bool) {
	if source.Stats == nil || other.Stats == nil || IsDefaultStats(source.Stats) || IsDefaultStats(other.Stats) {
		return false, false
	}
	sourceRows, otherRows := source.Stats.Outcnt, other.Stats.Outcnt
	sourceNDV, otherNDV := builder.getColNdv(sourceKey), builder.getColNdv(otherKey)
	if !finitePositive(sourceRows) || !finitePositive(otherRows) ||
		!finitePositive(sourceNDV) || !finitePositive(otherNDV) {
		return false, false
	}
	if sourceNDV > sourceRows {
		sourceNDV = sourceRows
	}
	// A range estimate is advisory: stale statistics can only change the
	// selected cost, not the result or the safety of either plan.
	sourceStats, otherStats := builder.getStatsInfoByCol(sourceKey), builder.getStatsInfoByCol(otherKey)
	otherTotal := otherRows
	if sourceStats != nil && otherStats != nil && sourceStats.GetStats() != nil && otherStats.GetStats() != nil {
		a, b := sourceStats.GetStats(), otherStats.GetStats()
		if finitePositive(b.TableCnt) && b.TableCnt > otherTotal {
			otherTotal = b.TableCnt
		}
		amin, aok := a.MinValMap[sourceKey.Name]
		amax, amaxOK := a.MaxValMap[sourceKey.Name]
		bmin, bok := b.MinValMap[otherKey.Name]
		bmax, bmaxOK := b.MaxValMap[otherKey.Name]
		// Equal endpoints may be the uninitialized-zone-map sentinel.
		if aok && amaxOK && bok && bmaxOK && amin < amax && bmin < bmax && (amax < bmin || bmax < amin) {
			return false, true
		}
	}
	// Mean fanout can miss hot keys, even when NDV is close to row count.
	// NDV itself is estimated and can be capped at 99% of the row count.
	// Allow for that uncertainty when estimating a possible hot key; this
	// affects cost only, and input and output work still bound the decision.
	fanout := otherTotal - min(otherNDV, otherTotal*0.99) + 1
	if fanout < 1 {
		fanout = 1
	}
	if fanout > otherRows {
		fanout = otherRows
	}
	before := sourceRows * fanout
	after := sourceRows + sourceNDV*fanout
	if !finitePositive(before) || !finitePositive(after) {
		return false, false
	}
	return before > 2*after, true
}

func chooseSumPushdown(agg, join, leftChild, rightChild *plan.Node, builder *QueryBuilder) (sumPushdownMode, int) {
	if builder.joinOwnsConstantDiagnostic(join) {
		return sumPushdownNone, 0
	}
	if leftChild.NodeType != plan.Node_TABLE_SCAN || rightChild.NodeType != plan.Node_TABLE_SCAN {
		return sumPushdownNone, 0
	}
	if len(agg.GroupBy) != 0 {
		return sumPushdownNone, 0
	}
	if len(agg.AggList) != 1 {
		return sumPushdownNone, 0
	}
	input := sumPushdownInput(agg.AggList[0])
	if input == nil {
		return sumPushdownNone, 0
	}
	colAgg := input.GetCol()
	if colAgg == nil || len(leftChild.BindingTags) != 1 || len(rightChild.BindingTags) != 1 {
		return sumPushdownNone, 0
	}
	source, other, side := leftChild, rightChild, 0
	if colAgg.RelPos == rightChild.BindingTags[0] {
		source, other, side = rightChild, leftChild, 1
	} else if colAgg.RelPos != leftChild.BindingTags[0] {
		return sumPushdownNone, 0
	}
	joinKey, otherKey := sumPushdownJoinColumns(join, source, other)
	if joinKey == nil {
		return sumPushdownNone, 0
	}
	if !sumPushdownExact(agg.AggList[0]) || len(agg.BindingTags) != 2 ||
		len(agg.FilterList) != 0 || len(agg.ProjectList) != 0 || len(agg.GroupingFlag) != 0 {
		return sumPushdownNone, side
	}
	worthwhile, known := sumGroupingWorthwhile(builder, source, other, joinKey, otherKey)
	if !known {
		// With incomplete stats, use the source NDV and estimated join size.
		ndv := builder.getColNdv(joinKey)
		worthwhile = join.Stats != nil && ndv >= 0 && ndv <= join.Stats.Outcnt
	}
	if worthwhile {
		return sumPushdownWideGrouped, side
	}
	return sumPushdownNone, side
}

func replaceCol(expr *plan.Expr, oldRelPos, oldColPos, newRelPos, newColPos int32) {
	if expr == nil {
		return
	}
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_F:
		for _, arg := range exprImpl.F.Args {
			replaceCol(arg, oldRelPos, oldColPos, newRelPos, newColPos)
		}

	case *plan.Expr_Col:
		if exprImpl.Col.RelPos == oldRelPos && exprImpl.Col.ColPos == oldColPos {
			exprImpl.Col.RelPos = newRelPos
			exprImpl.Col.ColPos = newColPos
		}
	}
}

func filterTag(expr *Expr, tag int32) *Expr {
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_F:
		for _, arg := range exprImpl.F.Args {
			retExpr := filterTag(arg, tag)
			if retExpr != nil {
				return retExpr
			}
		}
	case *plan.Expr_Col:
		if exprImpl.Col.RelPos == tag {
			return expr
		}
	}
	return nil
}

// applyExactSumPushdown uses the existing SUM and CAST operators with a wide
// intermediate, and narrows only the final result to the original type.
func applyExactSumPushdown(agg, join, source *plan.Node, side int, builder *QueryBuilder) int32 {
	original := agg.AggList[0]
	input := DeepCopyExpr(sumPushdownInput(original))
	wideType := Type{Id: int32(types.T_decimal256), Width: 65}
	if types.T(input.Typ.Id).IsDecimal() {
		wideType.Scale = input.Typ.Scale
	}
	var err error
	// YEAR can be widened to an integer, but has no direct DECIMAL cast.
	if types.T(input.Typ.Id) == types.T_year {
		input, err = appendCastBeforeExpr(builder.GetContext(), input, makeSimplePlan2Type(types.T_int64))
		if err != nil {
			return agg.NodeId
		}
	}
	var target Type
	switch types.T(input.Typ.Id) { // typeswitch:partial choose a safe partial accumulator.
	case types.T_int8, types.T_int16:
		target = makeSimplePlan2Type(types.T_int64)
	case types.T_uint8, types.T_uint16, types.T_uint32:
		target = makeSimplePlan2Type(types.T_uint64)
	case types.T_uint64, types.T_bit:
		target = wideType
	case types.T_decimal128:
		// SUM validates the declared precision when a group is published. A
		// partial group is not the final result and must retain the full range
		// of the stored values, including values written by older versions.
		target = wideType
	}
	if target.Id != 0 {
		input, err = appendCastBeforeExpr(builder.GetContext(), input, target)
		if err != nil {
			return agg.NodeId
		}
	}
	partial, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "sum", []*plan.Expr{input})
	if err != nil {
		return agg.NodeId
	}
	groupTag, partialTag := builder.genNewBindTag(), builder.genNewBindTag()
	input = GetColExpr(partial.Typ, partialTag, 0)
	combined, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "sum", []*plan.Expr{input})
	if err != nil {
		return agg.NodeId
	}
	if types.T(combined.Typ.Id) != types.T_decimal256 {
		input, err = appendCastBeforeExpr(builder.GetContext(), input, wideType)
		if err != nil {
			return agg.NodeId
		}
		combined, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "sum", []*plan.Expr{input})
		if err != nil {
			return agg.NodeId
		}
	}
	wideTag := builder.genNewBindTag()
	wideRef := GetColExpr(combined.Typ, wideTag, 0)
	var final *plan.Expr
	if types.T(original.Typ.Id) == types.T_decimal128 {
		final, err = appendCastBeforeExprWithOverload(builder.GetContext(), wideRef, original.Typ, function.ExactDecimalCastOverload)
	} else {
		final, err = appendCastBeforeExpr(builder.GetContext(), wideRef, original.Typ)
	}
	if err != nil {
		return agg.NodeId
	}

	leftTag := source.BindingTags[0]
	joinCol, _ := sumPushdownJoinColumns(join, source, builder.qry.Nodes[join.Children[1-side]])
	group := DeepCopyExpr(filterTag(join.OnList[0], leftTag))
	partialID := builder.appendNode(&plan.Node{
		NodeType: plan.Node_AGG, Children: []int32{source.NodeId},
		GroupBy: []*plan.Expr{group}, AggList: []*plan.Expr{partial},
		BindingTags: []int32{groupTag, partialTag}, SpillMem: builder.aggSpillMem,
	}, builder.ctxByNode[join.NodeId])
	join.Children[side] = partialID
	replaceCol(join.OnList[0], leftTag, joinCol.ColPos, groupTag, 0)

	originalTag := agg.BindingTags[1]
	agg.BindingTags[1] = wideTag
	agg.AggList[0] = combined
	return builder.appendNode(&plan.Node{
		NodeType: plan.Node_PROJECT, Children: []int32{agg.NodeId},
		BindingTags: []int32{originalTag}, ProjectList: []*plan.Expr{final},
	}, builder.ctxByNode[agg.NodeId])
}

// agg pushdown only support node->(filter)->inner join->agg for now
// we can change it to node->agg->(filter)->inner join
func (builder *QueryBuilder) aggPushDown(nodeID int32) int32 {
	if builder.optimizerHints != nil && builder.optimizerHints.aggPushDown != 0 {
		return nodeID
	}
	node := builder.qry.Nodes[nodeID]

	if node.NodeType != plan.Node_AGG {
		if len(node.Children) > 0 {
			for i, child := range node.Children {
				node.Children[i] = builder.aggPushDown(child)
			}
		}
		return nodeID
	}
	//current node is node_agg, child must be a join
	//for now ,only support inner join
	join := builder.qry.Nodes[node.Children[0]]
	if join.NodeType != plan.Node_JOIN || join.JoinType != plan.Node_INNER {
		return nodeID
	}

	leftChild := builder.qry.Nodes[join.Children[0]]
	rightChild := builder.qry.Nodes[join.Children[1]]

	mode, side := chooseSumPushdown(node, join, leftChild, rightChild, builder)
	if mode == sumPushdownNone {
		return nodeID
	}
	return applyExactSumPushdown(node, join, builder.qry.Nodes[join.Children[side]], side, builder)
}

func getJoinCondCol(cond *Expr, leftTag int32, rightTag int32) (*plan.Expr_Col, *plan.Expr_Col) {
	if cond == nil {
		return nil, nil
	}
	fun := cond.GetF()
	if fun == nil || fun.Func == nil || !IsEqualFunc(fun.Func.Obj) || len(fun.Args) != 2 || isJSONNumericComparisonArgs(fun.Args) {
		return nil, nil
	}
	leftRef := fun.Args[0].GetCol()
	rightRef := fun.Args[1].GetCol()
	if leftRef == nil || rightRef == nil {
		return nil, nil
	}
	if leftRef.RelPos != leftTag {
		leftRef, rightRef = rightRef, leftRef
	}
	if leftRef.RelPos != leftTag || rightRef.RelPos != rightTag {
		return nil, nil
	}
	return &plan.Expr_Col{Col: leftRef}, &plan.Expr_Col{Col: rightRef}
}

func replaceAllColRefInExprList(exprlist []*plan.Expr, from []*plan.Expr_Col, to []*plan.Expr_Col) {
	for _, expr := range exprlist {
		if expr == nil {
			continue
		}
		for i := range from {
			replaceCol(expr, from[i].Col.RelPos, from[i].Col.ColPos, to[i].Col.RelPos, to[i].Col.ColPos)
		}
	}
}

func replaceAllColRefInPlan(nodeID int32, exceptID int32, from []*plan.Expr_Col, to []*plan.Expr_Col, builder *QueryBuilder) {
	//change all nodes in plan, except join and its children
	if nodeID == exceptID {
		return
	}
	node := builder.qry.Nodes[nodeID]
	if len(node.Children) > 0 {
		for _, child := range node.Children {
			replaceAllColRefInPlan(child, exceptID, from, to, builder)
		}
	}
	replaceAllColRefInExprList(node.OnList, from, to)
	replaceAllColRefInExprList(node.ProjectList, from, to)
	replaceAllColRefInExprList(node.FilterList, from, to)
	replaceAllColRefInExprList(node.AggList, from, to)
	replaceAllColRefInExprList(node.GroupBy, from, to)
	for _, orderby := range node.OrderBy {
		for i := range from {
			replaceCol(orderby.Expr, from[i].Col.RelPos, from[i].Col.ColPos, to[i].Col.RelPos, to[i].Col.ColPos)
		}
	}
}

func addAnyValue(expr *plan.Expr, agg *plan.Node, builder *QueryBuilder) {
	col, _ := expr.Expr.(*plan.Expr_Col)
	idx := -1
	for i := range agg.AggList {
		fun, _ := agg.AggList[i].Expr.(*plan.Expr_F)
		if !IsBuiltinFunction(fun.F, function.ANY_VALUE) {
			continue
		}
		colAgg := fun.F.Args[0].Expr.(*plan.Expr_Col)
		if col.Col.RelPos == colAgg.Col.RelPos && col.Col.ColPos == colAgg.Col.ColPos {
			idx = i
			break
		}
	}
	if idx == -1 {
		idx = len(agg.AggList)
		anyValueExpr, _ := BindFuncExprImplByPlanExpr(builder.compCtx.GetContext(), "any_value", []*plan.Expr{DeepCopyExpr(expr)})
		agg.AggList = append(agg.AggList, anyValueExpr)
	}
	col.Col.RelPos = agg.BindingTags[1]
	col.Col.ColPos = int32(idx)
}

func addAnyValueForNonPKCol(expr *plan.Expr, cols []*plan.Expr_Col, agg *plan.Node, builder *QueryBuilder) {
	if expr == nil {
		return
	}
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_F:
		for _, arg := range exprImpl.F.Args {
			addAnyValueForNonPKCol(arg, cols, agg, builder)
		}

	case *plan.Expr_Col:
		if exprImpl.Col.RelPos == cols[0].Col.RelPos {
			for i := range cols {
				if exprImpl.Col.RelPos == cols[i].Col.RelPos && exprImpl.Col.ColPos == cols[i].Col.ColPos {
					return
				}
			}
			//nonPK col, need to add any_value
			//first check if it is already in agg list
			addAnyValue(expr, agg, builder)
		}
	}

}

func addAnyValueForNonPKInExprList(exprlist []*plan.Expr, cols []*plan.Expr_Col, agg *plan.Node, builder *QueryBuilder) {
	for _, expr := range exprlist {
		if expr == nil {
			continue
		}
		addAnyValueForNonPKCol(expr, cols, agg, builder)
	}
}

func addAnyValueForNonPKInPlan(nodeID int32, exceptID int32, cols []*plan.Expr_Col, agg *plan.Node, builder *QueryBuilder) {
	//change all nodes in plan, except join and its children
	if nodeID == exceptID {
		return
	}
	node := builder.qry.Nodes[nodeID]
	if len(node.Children) > 0 {
		for _, child := range node.Children {
			addAnyValueForNonPKInPlan(child, exceptID, cols, agg, builder)
		}
	}

	addAnyValueForNonPKInExprList(node.OnList, cols, agg, builder)
	addAnyValueForNonPKInExprList(node.ProjectList, cols, agg, builder)
	addAnyValueForNonPKInExprList(node.FilterList, cols, agg, builder)
	addAnyValueForNonPKInExprList(node.AggList, cols, agg, builder)
	addAnyValueForNonPKInExprList(node.GroupBy, cols, agg, builder)
	for _, orderby := range node.OrderBy {
		addAnyValueForNonPKCol(orderby.Expr, cols, agg, builder)
	}
}

// planHasFullTextMatchOnTag reports whether a node outside the exceptID subtree holds a
// fulltext_match whose arguments reference a column of binding tag.
func planHasFullTextMatchOnTag(nodeID, exceptID, tag int32, builder *QueryBuilder) bool {
	if nodeID == exceptID {
		return false
	}
	node := builder.qry.Nodes[nodeID]
	for _, child := range node.Children {
		if planHasFullTextMatchOnTag(child, exceptID, tag, builder) {
			return true
		}
	}
	for _, list := range [][]*plan.Expr{node.OnList, node.ProjectList, node.FilterList, node.AggList, node.GroupBy} {
		for _, expr := range list {
			if fullTextMatchReferencesTag(expr, tag) {
				return true
			}
		}
	}
	for _, orderby := range node.OrderBy {
		if orderby != nil && fullTextMatchReferencesTag(orderby.Expr, tag) {
			return true
		}
	}
	return false
}

func fullTextMatchReferencesTag(expr *plan.Expr, tag int32) bool {
	for _, match := range collectNestedFullTextMatches(expr, nil) {
		for _, arg := range match.GetF().Args {
			if col := arg.GetCol(); col != nil && col.RelPos == tag {
				return true
			}
		}
	}
	return false
}

// Aggregate pullup can remove every input row of a group before the aggregate
// evaluates. Admit only inputs whose evaluation is total across that boundary.
// Function metadata does not cover every execution-time error, so do not try to
// whitelist individual scalar functions here.
func aggPullupHasOnlyTotalInputs(agg *plan.Node) bool {
	for _, aggregate := range agg.AggList {
		fn := aggregate.GetF()
		if fn == nil {
			return false
		}
		for _, input := range fn.Args {
			if input.GetCol() == nil && input.GetLit() == nil {
				return false
			}
		}
	}
	return true
}

func applyAggPullup(rootID int32, join, agg, leftScan, rightScan *plan.Node, builder *QueryBuilder) bool {
	//rightcol must be primary key of right table
	// or we  add rowid in group by, implement this in the future
	pkPositions, ok := sqlEqualityCompatiblePrimaryKeyColumnPositions(rightScan.TableDef)
	if !ok || len(agg.BindingTags) == 0 || len(leftScan.BindingTags) != 1 ||
		len(rightScan.BindingTags) != 1 || leftScan.TableDef == nil ||
		agg.Stats == nil || leftScan.Stats == nil || join.Stats == nil {
		return false
	}

	if len(join.OnList) != len(pkPositions) || len(join.OnList) != len(agg.GroupBy) || !builder.IsEquiJoin(join) {
		return false
	}

	leftCols := make([]*plan.Expr_Col, len(join.OnList))
	rightColPos := make([]int32, len(join.OnList))
	rightCols := make([]*plan.Expr_Col, len(join.OnList))
	groupColsInAgg := make([]*plan.ColRef, len(agg.GroupBy))
	seenGroupOutput := make(map[int32]struct{}, len(join.OnList))

	for i, groupExpr := range agg.GroupBy {
		groupCol := groupExpr.GetCol()
		if groupCol == nil || groupCol.RelPos != leftScan.BindingTags[0] ||
			groupCol.ColPos < 0 || int(groupCol.ColPos) >= len(leftScan.TableDef.Cols) ||
			leftScan.TableDef.Cols[groupCol.ColPos] == nil ||
			!sqlEqualityJoinUsesOneIdentityDomain(
				groupExpr.Typ, leftScan.TableDef.Cols[groupCol.ColPos].Typ) {
			return false
		}
		groupColsInAgg[i] = groupCol
	}

	for i := range join.OnList {
		leftCol, rightCol := getJoinCondCol(join.OnList[i], agg.BindingTags[0], rightScan.BindingTags[0])
		joinFn := join.OnList[i].GetF()
		if leftCol == nil || rightCol == nil || joinFn == nil || !sqlEqualityJoinUsesOneIdentityDomain(
			joinFn.Args[0].Typ, joinFn.Args[1].Typ) {
			return false
		}
		groupOutput := leftCol.Col.ColPos
		if groupOutput < 0 || int(groupOutput) >= len(agg.GroupBy) {
			return false
		}
		if _, duplicate := seenGroupOutput[groupOutput]; duplicate {
			return false
		}
		rightPos := rightCol.Col.ColPos
		if rightPos < 0 || int(rightPos) >= len(rightScan.TableDef.Cols) ||
			rightScan.TableDef.Cols[rightPos] == nil ||
			!sqlEqualityJoinUsesOneIdentityDomain(
				joinFn.Args[0].Typ, agg.GroupBy[groupOutput].Typ) ||
			!sqlEqualityJoinUsesOneIdentityDomain(
				joinFn.Args[1].Typ, rightScan.TableDef.Cols[rightPos].Typ) {
			return false
		}
		seenGroupOutput[groupOutput] = struct{}{}
		leftCols[i] = leftCol
		rightCols[i] = rightCol
		rightColPos[i] = rightPos
	}
	if !containsAllSQLEqualityCompatiblePKs(rightColPos, rightScan.TableDef) {
		return false
	}

	if agg.Stats.Outcnt/leftScan.Stats.Outcnt < join.Stats.Outcnt/agg.Stats.Outcnt || join.Stats.Selectivity > 0.95 {
		return false
	}

	if !aggPullupHasOnlyTotalInputs(agg) {
		return false
	}

	// The pullup rewrites rightScan columns above the join to any_value outputs of the agg. A
	// MATCH on those columns would then reference the agg instead of the scan, and no fulltext
	// index could serve it.
	if planHasFullTextMatchOnTag(rootID, join.NodeId, rightScan.BindingTags[0], builder) {
		return false
	}

	addAnyValueForNonPKInPlan(rootID, join.NodeId, rightCols, agg, builder)

	replaceAllColRefInPlan(rootID, join.NodeId, rightCols, leftCols, builder)

	join.Children[0] = agg.Children[0]
	agg.Children[0] = join.NodeId

	for i := range leftCols {
		j := leftCols[i].Col.ColPos
		leftCols[i].Col.RelPos = groupColsInAgg[j].RelPos
		leftCols[i].Col.ColPos = groupColsInAgg[j].ColPos
	}
	return true

}

func (builder *QueryBuilder) aggPullup(rootID, nodeID int32) int32 {
	// agg pullup only support node->agg->(filter)->inner join  for now
	// we can change it to node->(filter)->inner join->agg
	if builder.optimizerHints != nil && builder.optimizerHints.aggPullUp != 0 {
		return nodeID
	}
	node := builder.qry.Nodes[nodeID]

	if len(node.Children) > 0 {
		for i, child := range node.Children {
			node.Children[i] = builder.aggPullup(rootID, child)
		}
	} else {
		return nodeID
	}

	join := node
	if join.NodeType != plan.Node_JOIN || join.JoinType != plan.Node_INNER {
		return nodeID
	}

	agg := builder.qry.Nodes[join.Children[0]]
	if agg.NodeType != plan.Node_AGG {
		return nodeID
	}
	leftScan := builder.qry.Nodes[agg.Children[0]]
	if leftScan.NodeType != plan.Node_TABLE_SCAN {
		return nodeID
	}
	rightScan := builder.qry.Nodes[join.Children[1]]
	for rightScan.NodeType == plan.Node_JOIN && rightScan.JoinType == plan.Node_SEMI {
		rightScan = builder.qry.Nodes[rightScan.Children[0]]
	}
	if rightScan.NodeType != plan.Node_TABLE_SCAN {
		return nodeID
	}

	if applyAggPullup(rootID, join, agg, leftScan, rightScan, builder) {
		return agg.NodeId
	}
	return nodeID
}
