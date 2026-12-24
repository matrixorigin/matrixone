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
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

func sumPushdownInput(expr *plan.Expr) *plan.Expr {
	if expr == nil {
		return nil
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil || fn.Func.ObjName != "sum" ||
		uint64(fn.Func.Obj)&function.Distinct != 0 || len(fn.Args) != 1 || fn.Args[0] == nil {
		return nil
	}
	return fn.Args[0]
}

// sumPushdownSafe admits only sums whose accumulator can contain every value
// from one table scan, including groups discarded by the join. Do not use
// declared DECIMAL precision as a bound: updates can store values outside it.
func sumPushdownSafe(expr *plan.Expr) bool {
	input := sumPushdownInput(expr)
	if input == nil {
		return false
	}
	arg := makeTypeByPlan2Type(input.Typ)
	switch arg.Oid { // typeswitch:partial SUM pushdown only admits proven bounded exact inputs.
	case types.T_int64:
	case types.T_decimal64:
		if arg.Width <= 0 || arg.Width > 18 {
			return false
		}
	default:
		return false
	}
	result := makeTypeByPlan2Type(expr.Typ)
	return aggexec.SumReturnType([]types.Type{arg}).Eq(result) &&
		aggexec.SumReturnType([]types.Type{result}).Eq(result)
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

// Only ordinary, unpartitioned tables have the single-column PK domain proof
// used below. Special relations and snapshots retain the conservative plan.
func sumPushdownPrimaryKeyBits(scan *plan.Node) (int, bool) {
	if scan == nil || scan.NodeType != plan.Node_TABLE_SCAN || scan.TableDef == nil || scan.ObjRef == nil {
		return 0, false
	}
	table := scan.TableDef
	if table.TableType != catalog.SystemOrdinaryRel || table.IsTemporary || table.IsDynamic ||
		table.Partition != nil || table.FeatureFlag&(features.Partitioned|features.Partition) != 0 ||
		scan.ObjRef.PubInfo != nil || scan.ObjRef.SubscriptionName != "" ||
		scan.ScanSnapshot.GetTS() != nil || scan.ObjRef.Snapshot.GetTS() != nil ||
		scan.ObjRef.Obj <= 0 || uint64(scan.ObjRef.Obj) != table.TblId ||
		table.Pkey == nil || len(table.Pkey.Names) != 1 {
		return 0, false
	}
	pos, ok := table.Name2ColIndex[table.Pkey.Names[0]]
	if !ok || pos < 0 || int(pos) >= len(table.Cols) || table.Cols[pos] == nil ||
		table.Cols[pos].Name != table.Pkey.Names[0] {
		return 0, false
	}
	typ := types.T(table.Cols[pos].Typ.Id)
	if !isSupportedIntegralType(typ) {
		return 0, false
	}
	return integralBitSize(typ), true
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
	// Reuse the raw equality contract, excluding special and collated domains
	// whose comparison may carry semantics outside the physical vector type.
	if types.T(a.Id) == types.T_enum || types.T(b.Id) == types.T_enum ||
		isEnumOrSetPlanType(&a) || isEnumOrSetPlanType(&b) ||
		(types.T(a.Id).IsMySQLString() && (a.EnumEncoding != 0 || b.EnumEncoding != 0)) ||
		!keycodec.SupportsExactRawRuntimeFilterPair(makeTypeByPlan2Type(a), makeTypeByPlan2Type(b)) {
		return nil, nil
	}
	leftCol, rightCol := getJoinCondCol(join.OnList[0], left.BindingTags[0], right.BindingTags[0])
	if leftCol == nil || leftCol.Col == nil || rightCol == nil || rightCol.Col == nil {
		return nil, nil
	}
	return leftCol.Col, rightCol.Col
}

// The narrow accumulator is safe for at most 2^64 joined rows. The other
// key is unique, or both primary-key domains prove this bound.
func sumPushdownJoinBounded(source, other *plan.Node, otherKey *plan.ColRef) bool {
	otherBits, ok := sumPushdownPrimaryKeyBits(other)
	if !ok {
		return false
	}
	key := other.TableDef.Name2ColIndex[other.TableDef.Pkey.Names[0]]
	if key == otherKey.ColPos {
		return true
	}
	sourceBits, ok := sumPushdownPrimaryKeyBits(source)
	return ok && sourceBits+otherBits <= 64
}

type sumPushdownMode uint8

const (
	sumPushdownNone sumPushdownMode = iota
	sumPushdownBounded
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
	if sumPushdownSafe(agg.AggList[0]) && sumPushdownJoinBounded(source, other, otherKey) {
		if worthwhile, known := sumGroupingWorthwhile(builder, source, other, joinKey, otherKey); known && !worthwhile {
			return sumPushdownNone, side
		}
		ndv := builder.getColNdv(joinKey)
		if ndv >= 0 && ndv <= join.Stats.Outcnt {
			return sumPushdownBounded, side
		}
		return sumPushdownNone, side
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

func applyAggPushdown(agg, join, source *plan.Node, side int, builder *QueryBuilder) {
	leftChildTag := source.BindingTags[0]
	newAggList := DeepCopyExprList(agg.AggList)

	// Rebind against the actual partial result, including width and scale.
	// A failed speculative rewrite leaves the original plan untouched.
	original := agg.AggList[0]
	arg := DeepCopyExpr(original.GetF().Args[0])
	arg.Typ = original.Typ
	rebound, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "sum", []*plan.Expr{arg})
	if err != nil || rebound == nil || !makeTypeByPlan2Type(rebound.Typ).Eq(makeTypeByPlan2Type(original.Typ)) {
		return
	}
	rebound.Typ = original.Typ
	agg.AggList[0] = rebound

	newGroupBy := []*plan.Expr{DeepCopyExpr(filterTag(join.OnList[0], leftChildTag))}

	newGroupTag := builder.genNewBindTag()
	newAggTag := builder.genNewBindTag()
	newNodeID := builder.appendNode(
		&plan.Node{
			NodeType:    plan.Node_AGG,
			Children:    []int32{source.NodeId},
			GroupBy:     newGroupBy,
			AggList:     newAggList,
			BindingTags: []int32{newGroupTag, newAggTag},
			SpillMem:    builder.aggSpillMem,
		},
		builder.ctxByNode[join.NodeId])

	//set child pointer
	join.Children[side] = newNodeID

	//replace relpos for exprs in join and agg node
	colGroupBy, _ := filterTag(join.OnList[0], leftChildTag).Expr.(*plan.Expr_Col)
	replaceCol(join.OnList[0], leftChildTag, colGroupBy.Col.ColPos, newGroupTag, 0)

	colAgg, _ := filterTag(agg.AggList[0], leftChildTag).Expr.(*plan.Expr_Col)
	replaceCol(agg.AggList[0], leftChildTag, colAgg.Col.ColPos, newAggTag, 0)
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
	case types.T_int8, types.T_int16, types.T_int32:
		target = makeSimplePlan2Type(types.T_int64)
	case types.T_uint8, types.T_uint16, types.T_uint32:
		target = makeSimplePlan2Type(types.T_uint64)
	case types.T_uint64, types.T_bit, types.T_decimal128:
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
	if types.T(input.Typ.Id) != types.T_decimal256 {
		input, err = appendCastBeforeExpr(builder.GetContext(), input, wideType)
		if err != nil {
			return agg.NodeId
		}
	}
	combined, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "sum", []*plan.Expr{input})
	if err != nil {
		return agg.NodeId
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
	if mode == sumPushdownWideGrouped {
		return applyExactSumPushdown(node, join, builder.qry.Nodes[join.Children[side]], side, builder)
	}
	applyAggPushdown(node, join, builder.qry.Nodes[join.Children[side]], side, builder)
	return nodeID
}

func getJoinCondCol(cond *Expr, leftTag int32, rightTag int32) (*plan.Expr_Col, *plan.Expr_Col) {
	fun, ok := cond.Expr.(*plan.Expr_F)
	if !ok || fun.F.Func.ObjName != "=" {
		return nil, nil
	}
	leftCol, ok := fun.F.Args[0].Expr.(*plan.Expr_Col)
	if !ok {
		return nil, nil
	}
	rightCol, ok := fun.F.Args[1].Expr.(*plan.Expr_Col)
	if !ok {
		return nil, nil
	}
	if leftCol.Col.RelPos != leftTag {
		leftCol, rightCol = rightCol, leftCol
	}
	if leftCol.Col.RelPos != leftTag || rightCol.Col.RelPos != rightTag {
		return nil, nil
	}
	return leftCol, rightCol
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
		if fun.F.Func.ObjName != "any_value" {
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

// A selective join can discard a whole group. Both evaluating each input
// and accumulating it must be safe to skip. Even direct columns can raise
// errors in JSON_OBJECTAGG (NULL keys) or SUM/AVG (decimal overflow).
func aggPullupAggregatesSafe(agg *plan.Node) bool {
	direct := func(arg *plan.Expr) bool {
		return arg.GetCol() != nil || arg.GetLit() != nil
	}
	for _, expr := range agg.AggList {
		if aggregateHasSafeInputs(expr, direct) {
			continue
		}
		// Reuse the one-scan accumulator bound, not a row-count estimate.
		if !sumPushdownSafe(expr) || !direct(sumPushdownInput(expr)) {
			return false
		}
	}
	return true
}

func applyAggPullup(rootID int32, join, agg, leftScan, rightScan *plan.Node, builder *QueryBuilder) bool {
	//rightcol must be primary key of right table
	// or we  add rowid in group by, implement this in the future
	pkNames := rightScan.TableDef.Pkey.Names

	if len(join.OnList) != len(pkNames) || len(join.OnList) != len(agg.GroupBy) {
		return false
	}
	// IsEquiJoin can swap operands in place. Reject unsafe inputs first.
	if !aggPullupAggregatesSafe(agg) || !builder.IsEquiJoin(join) {
		return false
	}

	leftCols := make([]*plan.Expr_Col, len(join.OnList))
	rightColPos := make([]int32, len(join.OnList))
	rightCols := make([]*plan.Expr_Col, len(join.OnList))
	groupColsInAgg := make([]*plan.Expr_Col, len(join.OnList))

	for i := range join.OnList {
		leftCol, rightCol := getJoinCondCol(join.OnList[i], agg.BindingTags[0], rightScan.BindingTags[0])
		if leftCol == nil {
			return false
		}
		groupColInAgg, ok := agg.GroupBy[i].Expr.(*plan.Expr_Col)
		if !ok {
			return false
		}
		leftCols[i] = leftCol
		rightCols[i] = rightCol
		rightColPos[i] = rightCol.Col.ColPos
		groupColsInAgg[i] = groupColInAgg
	}
	// Only the scan's join columns prove that each group matches at
	// most one row. Group output ordinals belong to a different schema.
	if !containsAllPKs(rightColPos, rightScan.TableDef) {
		return false
	}

	if agg.Stats.Outcnt/leftScan.Stats.Outcnt < join.Stats.Outcnt/agg.Stats.Outcnt || join.Stats.Selectivity > 0.95 {
		return false
	}

	addAnyValueForNonPKInPlan(rootID, join.NodeId, rightCols, agg, builder)

	replaceAllColRefInPlan(rootID, join.NodeId, rightCols, leftCols, builder)

	join.Children[0] = agg.Children[0]
	agg.Children[0] = join.NodeId

	for i := range leftCols {
		j := leftCols[i].Col.ColPos
		leftCols[i].Col.RelPos = groupColsInAgg[j].Col.RelPos
		leftCols[i].Col.ColPos = groupColsInAgg[j].Col.ColPos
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
