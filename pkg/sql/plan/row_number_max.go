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
	"context"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// A scalar MAX that observes every row number sees the input cardinality,
// except that MAX over an empty input returns NULL.
func (builder *QueryBuilder) replaceScalarRowNumberMax(rootID int32) {
	if len(builder.qry.Steps) != 1 || len(builder.userWindowNodes) != 1 ||
		len(builder.cteRefs) != 0 || builder.isForUpdate || builder.sqlCalcFoundRows {
		return
	}
	root := builder.qry.Nodes[rootID]
	if !isZeroOffsetWindowProjection(root) || !plainUnboundedInputNode(root) {
		return
	}
	agg := builder.qry.Nodes[root.Children[0]]
	if !builder.isPlainMaxStage(agg) || !isUnboundedWindowIdentityEdge(agg) ||
		len(agg.GroupBy) != 0 || len(agg.GroupingFlag) != 0 {
		return
	}
	resultType := root.ProjectList[0].Typ
	if !existsLocalColumn(root.ProjectList[0], agg.BindingTags[1]) ||
		root.ProjectList[0].GetCol().ColPos != 0 || resultType.Id != int32(types.T_uint64) ||
		!sameRowNumberMaxType(agg.AggList[0].Typ, resultType) {
		return
	}
	outer := builder.ctxByNode[agg.NodeId]
	maxAst := unwrapParenExpr(outer.projectByAst[0].ast).(*tree.FuncExpr)
	maxFn := agg.AggList[0].GetF()
	if len(maxAst.Exprs) != 1 || !isRowNumberMaxBuiltin(maxFn, function.MAX, 1) {
		return
	}
	if _, ok := unwrapParenExpr(maxAst.Exprs[0]).(*tree.UnresolvedName); !ok {
		return
	}
	derived := builder.qry.Nodes[agg.Children[0]]
	if !isZeroOffsetWindowProjection(derived) || !plainUnboundedInputNode(derived) ||
		!referencesWindowIdentitySlot(maxFn.Args[0], derived, 0) ||
		maxFn.Args[0].Typ.Id != int32(types.T_uint64) {
		return
	}
	window := builder.qry.Nodes[derived.Children[0]]
	if _, ok := builder.userWindowNodes[window.NodeId]; !ok ||
		window.NodeType != plan.Node_WINDOW || !isUnboundedWindowIdentityEdge(window) ||
		!scalarAggPlainNode(window) || len(window.LockTargets) != 0 || len(window.ViewPath) != 0 ||
		len(window.WinSpecList) != 1 || window.WindowIdx != 0 ||
		!referencesWindowIdentitySlot(derived.ProjectList[0], window, 0) ||
		derived.ProjectList[0].Typ.Id != int32(types.T_uint64) {
		return
	}
	inner := builder.ctxByNode[window.NodeId]
	if inner == nil || inner != builder.ctxByNode[derived.NodeId] ||
		inner.hasHaving || inner.isDistinct || len(inner.projectByAst) != 1 {
		return
	}
	// Named windows have already been expanded. The syntax bit distinguishes
	// a user-authored frame from the binder's identical-looking default.
	call, ok := unwrapParenExpr(inner.projectByAst[0].ast).(*tree.FuncExpr)
	if !ok || len(call.Exprs) != 0 || call.WindowSpec == nil || call.WindowSpec.HasFrame ||
		len(call.WindowSpec.PartitionBy) != 0 || len(call.WindowSpec.OrderBy) == 0 {
		return
	}
	spec := window.WinSpecList[0].GetW()
	if spec == nil || len(spec.PartitionBy) != 0 || len(spec.OrderBy) != len(call.WindowSpec.OrderBy) ||
		!isRowNumberMaxBuiltin(spec.WindowFunc.GetF(), function.ROW_NUMBER, 0) ||
		spec.WindowFunc.Typ.Id != int32(types.T_uint64) {
		return
	}

	input := builder.qry.Nodes[window.Children[0]]
	scan := input
	if input.NodeType == plan.Node_FILTER {
		if len(input.Children) != 1 || input.Children[0] >= input.NodeId ||
			!scalarAggPlainNode(input) || input.FilterIsBarrier || input.RankOption != nil ||
			len(input.BindingTags) != 0 || len(input.LockTargets) != 0 ||
			builder.ctxByNode[input.NodeId] != inner ||
			len(input.FilterList) == 0 || len(input.FilterList) != len(inner.whereFilters) {
			return
		}
		scan = builder.qry.Nodes[input.Children[0]]
	}
	if !builder.isPlainOrdinaryScan(scan.NodeId, inner) || scan.IndexSearchScan != nil {
		return
	}
	for i, key := range spec.OrderBy {
		if _, ok := unwrapParenExpr(call.WindowSpec.OrderBy[i].Expr).(*tree.UnresolvedName); !ok ||
			zeroOffsetStoredBigInt(key.Expr, scan) == nil {
			return
		}
	}
	if input != scan {
		for i, predicate := range input.FilterList {
			if predicate != inner.whereFilters[i] || !isRowNumberMaxFilter(predicate, scan) ||
				builder.filterPushdownBarrier(predicate) {
				return
			}
		}
	}

	ctx := builder.GetContext()
	count, err := BindFuncExprImplByPlanExpr(ctx, "starcount", []*Expr{makePlan2Int64ConstExprWithType(1)})
	if err != nil || count.Typ.Id != int32(types.T_int64) || !count.Typ.NotNullable {
		return
	}
	// Binding can infer MAX of a non-nullable argument as non-nullable.
	// The original scalar aggregate's materialized slot is nullable because
	// an empty input can produce NULL. Preserve the materialized contract.
	resultType.NotNullable = false
	value, err := bindRowNumberMaxResult(ctx, count.Typ, agg.BindingTags[1], resultType)
	if err != nil || !sameRowNumberMaxType(value.Typ, resultType) {
		return
	}

	// Publish together after binding succeeds. The window and derived
	// projection become unreachable without renumbering the query graph.
	agg.AggList[0] = count
	agg.Children[0] = input.NodeId
	root.ProjectList[0] = value
	outer.aggregates[0] = count
	outer.projects[0] = value
	clear(outer.aggregateByAst)
	builder.nameByColRef[[2]int32{agg.BindingTags[1], 0}] = "starcount(1)"
}

func sameRowNumberMaxType(left, right Type) bool {
	return left.Id == right.Id && left.NotNullable == right.NotNullable &&
		left.Width == right.Width && left.Scale == right.Scale
}

func isRowNumberMaxBuiltin(fn *plan.Function, id int32, args int) bool {
	if !IsBuiltinFunction(fn, id) || uint64(fn.Func.Obj)&function.Distinct != 0 ||
		fn.AggConfig != nil || len(fn.Args) != args {
		return false
	}
	_, overload := function.DecodeOverloadID(fn.Func.Obj)
	return overload == 0
}

func isRowNumberMaxFilter(expr *Expr, scan *plan.Node) bool {
	fn := expr.GetF()
	if !IsBuiltinFunction(fn, function.EQUAL, function.NOT_EQUAL, function.GREAT_THAN,
		function.GREAT_EQUAL, function.LESS_THAN, function.LESS_EQUAL) ||
		len(fn.Args) != 2 || !isTruncationSafePredicateExpr(expr) {
		return false
	}
	left, right := fn.Args[0], fn.Args[1]
	if left.GetCol() == nil {
		left, right = right, left
	}
	if zeroOffsetStoredBigInt(left, scan) == nil || left.PreparedNumeric != nil ||
		right.Typ.Id != int32(types.T_int64) || right.PreparedNumeric != nil {
		return false
	}
	if lit := right.GetLit(); lit != nil {
		return lit.Src == nil
	}
	return right.GetP() != nil
}

func bindRowNumberMaxResult(ctx context.Context, countType Type, tag int32, resultType Type) (*Expr, error) {
	isEmpty, err := BindFuncExprImplByPlanExpr(ctx, "=", []*Expr{
		GetColExpr(countType, tag, 0), makePlan2Int64ConstExprWithType(0),
	})
	if err != nil {
		return nil, err
	}
	// NULLIF(count, 0) is lowered to CASE with the same signed count reference.
	nullableCount, err := BindFuncExprImplByPlanExpr(ctx, "case", []*Expr{
		isEmpty, makePlan2NullConstExprWithType(), GetColExpr(countType, tag, 0),
	})
	if err != nil {
		return nil, err
	}
	return appendExplicitCastBeforeExpr(ctx, nullableCount, resultType)
}
