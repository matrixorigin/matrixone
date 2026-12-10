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
	"slices"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// Preserve the syntactic bounds before the binder's DISTINCT elision for MIN
// and MAX or other rewrites can erase the distinction between eligible calls
// and compound predicates, wrapped arguments, or aggregate aliases.
func (builder *QueryBuilder) recordGroupedExtremumHaving(ctx *BindContext, id int32, having *tree.Where) {
	if having == nil || having.RollupHaving || ctx.isDistinct || ctx.isGroupingSet || ctx.groupingFuncAllowed ||
		ctx.timeTag > 0 || len(ctx.windows) != 0 || len(ctx.groups) == 0 ||
		len(ctx.aggregates) < 1 || len(ctx.aggregates) > 2 {
		return
	}
	comparison, ok := unwrapParenExpr(having.Expr).(*tree.ComparisonExpr)
	if !ok {
		return
	}
	switch comparison.Op {
	case tree.GREAT_THAN, tree.GREAT_THAN_EQUAL, tree.LESS_THAN, tree.LESS_THAN_EQUAL:
	default:
		return
	}
	left, right := unwrapParenExpr(comparison.Left), unwrapParenExpr(comparison.Right)
	leftExtremum, rightExtremum := plainHavingExtremumCall(left), plainHavingExtremumCall(right)
	if len(ctx.aggregates) == 2 && leftExtremum && rightExtremum ||
		len(ctx.aggregates) == 1 && (leftExtremum && plainHavingThreshold(right) ||
			rightExtremum && plainHavingThreshold(left)) {
		builder.groupedExtremumHaving = append(builder.groupedExtremumHaving, id)
	}
}

func plainHavingExtremumCall(expr tree.Expr) bool {
	call, ok := expr.(*tree.FuncExpr)
	if !ok || call.FuncName == nil || call.Type == tree.FUNC_TYPE_DISTINCT || call.WindowSpec != nil ||
		len(call.OrderBy) != 0 || call.WithinGroup || len(call.Exprs) != 1 {
		return false
	}
	_, direct := unwrapParenExpr(call.Exprs[0]).(*tree.UnresolvedName)
	return direct && (call.FuncName.Compare() == "min" || call.FuncName.Compare() == "max")
}

func plainHavingThreshold(expr tree.Expr) bool {
	switch v := expr.(type) {
	case *tree.NumVal:
		return v.ValType == tree.P_int64 || v.ValType == tree.P_null
	case *tree.ParamExpr:
		return true
	case *tree.UnaryExpr:
		literal, ok := unwrapParenExpr(v.Expr).(*tree.NumVal)
		return ok && literal.Kind() == tree.Int && v.Op == tree.UNARY_MINUS
	}
	return false
}

func (builder *QueryBuilder) rewriteGroupedExtremumHaving() {
	if len(builder.groupedExtremumHaving) == 0 || builder.qry.StmtType != plan.Query_SELECT ||
		builder.isForUpdate || builder.sqlCalcFoundRows {
		return
	}
	owned := builder.singleConsumerCheck(builder.groupedExtremumHaving[0])
	for _, id := range builder.groupedExtremumHaving {
		having := builder.qry.Nodes[id]
		if having.NodeType != plan.Node_FILTER || len(having.Children) != 1 || len(having.FilterList) != 1 ||
			having.RollupFilter || having.FilterIsBarrier || !scalarAggPlainNode(having) {
			continue
		}
		agg := builder.qry.Nodes[having.Children[0]]
		if agg.NodeType != plan.Node_AGG || len(agg.Children) != 1 || len(agg.BindingTags) != 2 ||
			len(agg.GroupBy) == 0 || hasInactiveGroupingColumn(agg.GroupingFlag) || !plainUnboundedInputNode(agg) ||
			!scalarAggPlainNode(agg) {
			continue
		}
		ctx := builder.ctxByNode[id]
		scanID := agg.Children[0]
		if !builder.isPlainOrdinaryScan(scanID, ctx) {
			continue
		}
		scan := builder.qry.Nodes[scanID]
		if scan.IndexSearchScan != nil || !groupedExtremumSlotsAreDirect(ctx, agg, scan.BindingTags[0]) {
			continue
		}
		comparison := having.FilterList[0].GetF()
		op, ok := groupedCountFunctionID(comparison)
		if !ok || len(comparison.Args) != 2 ||
			comparison.Args[0].Typ.Id != int32(types.T_int64) || comparison.Args[1].Typ.Id != int32(types.T_int64) {
			continue
		}
		leftID, left := groupedHavingExtremum(comparison.Args[0], agg, scan.BindingTags[0])
		rightID, right := groupedHavingExtremum(comparison.Args[1], agg, scan.BindingTags[0])
		if len(agg.AggList) == 2 {
			if left == nil || right == nil || left.GetCol().ColPos != right.GetCol().ColPos ||
				!(op == function.GREAT_THAN && leftID == function.MIN && rightID == function.MAX ||
					op == function.LESS_THAN && leftID == function.MAX && rightID == function.MIN) ||
				!owned(id) || !owned(agg.NodeId) || !owned(scanID) {
				continue
			}
			// Ordinary nonempty groups either have MIN <= MAX or both extrema
			// are NULL. HAVING accepts neither. Keep the aggregation and schema
			// and let the existing literal-false scan path supply empty readers.
			scan.FilterList = []*plan.Expr{MakePlan2BoolConstExprWithType(false)}
			continue
		}
		if len(agg.AggList) != 1 || (left == nil) == (right == nil) {
			continue
		}
		extremum, argument, slot := leftID, left, 0
		if argument == nil {
			extremum, argument, slot = rightID, right, 1
		}
		if !existentialHavingDirection(op, extremum, slot) ||
			!groupedExtremumNonKey(argument.GetCol().ColPos, agg.GroupBy, scan.TableDef) {
			continue
		}
		threshold := comparison.Args[1-slot]
		if threshold.PreparedNumeric != nil || threshold.GetLit() == nil && threshold.GetP() == nil ||
			threshold.GetLit().GetSrc() != nil || !owned(id) || !owned(agg.NodeId) || !owned(scanID) {
			continue
		}
		// Filtering removes only values that cannot determine the surviving
		// group's sole extremum. Preserve the bound overload and threshold.
		predicate := DeepCopyExpr(having.FilterList[0])
		predicate.GetF().Args[slot] = DeepCopyExpr(argument)
		scan.FilterList = []*plan.Expr{predicate}
		having.FilterList = nil
	}
}

func groupedExtremumSlotsAreDirect(ctx *BindContext, agg *plan.Node, scanTag int32) bool {
	for _, group := range agg.GroupBy {
		if !existsLocalColumn(group, scanTag) || !types.T(group.Typ.Id).IsInteger() {
			return false
		}
	}
	for _, project := range ctx.projects {
		if !existsLocalColumn(project, agg.BindingTags[0]) &&
			!(len(agg.AggList) == 1 && groupedCountSlot(project, agg.BindingTags[1])) {
			return false
		}
	}
	return true
}

func groupedHavingExtremum(ref *plan.Expr, agg *plan.Node, scanTag int32) (int32, *plan.Expr) {
	if !existsLocalColumn(ref, agg.BindingTags[1]) {
		return 0, nil
	}
	pos := ref.GetCol().ColPos
	if pos < 0 || int(pos) >= len(agg.AggList) {
		return 0, nil
	}
	fn := agg.AggList[pos].GetF()
	id, ok := groupedCountFunctionID(fn)
	if !ok || id != function.MIN && id != function.MAX || len(fn.Args) != 1 ||
		fn.Args[0].Typ.Id != int32(types.T_int64) || !existsLocalColumn(fn.Args[0], scanTag) {
		return 0, nil
	}
	return id, fn.Args[0]
}

func groupedExtremumNonKey(pos int32, groups []*plan.Expr, table *plan.TableDef) bool {
	if pos < 0 || int(pos) >= len(table.Cols) || slices.Contains(table.GetPkey().GetNames(), table.Cols[pos].Name) {
		return false
	}
	for _, group := range groups {
		if group.GetCol().ColPos == pos {
			return false
		}
	}
	return true
}

func existentialHavingDirection(op, extremum int32, slot int) bool {
	greater := op == function.GREAT_THAN || op == function.GREAT_EQUAL
	less := op == function.LESS_THAN || op == function.LESS_EQUAL
	if slot == 1 {
		greater, less = less, greater
	}
	return extremum == function.MAX && greater || extremum == function.MIN && less
}
