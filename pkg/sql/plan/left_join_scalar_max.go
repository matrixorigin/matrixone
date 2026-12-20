// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

func (builder *QueryBuilder) bindLeftJoinOn(
	on tree.Expr, leftID int32, ctx, leftCtx, rightCtx *BindContext,
) (int32, []*plan.Expr, error) {
	terms := splitAstConjunction(on)
	conds := make([]*plan.Expr, len(terms))
	flattened := false
	for i, term := range terms {
		binder := ctx.binder
		scalarArg := leftJoinScalarMaxOperand(term)
		if scalarArg >= 0 {
			binder = NewJoinOnBinder(builder, ctx)
		}
		cond, err := bindCondition(term, NoAlias, ctx, binder)
		if err != nil {
			return 0, nil, err
		}
		if scalarArg >= 0 {
			eq := cond.GetF()
			if eq == nil || !IsEqualFunc(eq.Func.Obj) || len(eq.Args) != 2 ||
				!builder.leftJoinScalarMaxBindings(eq.Args[scalarArg].GetSub(), eq.Args[1-scalarArg].GetCol(), leftCtx, rightCtx) {
				return 0, nil, moerr.NewNYI(builder.GetContext(), "subquery in JOIN condition")
			}
			// The scalar must preserve its input rows when no aggregate group
			// matches. The parent JOIN still evaluates the original comparison.
			leftID, eq.Args[scalarArg], err = builder.flattenSubqueries(leftID, eq.Args[scalarArg], leftCtx)
			if err != nil {
				return 0, nil, err
			}
			flattened = true
		}
		conds[i] = cond
	}
	if flattened {
		// A different ON conjunct can still reference an enclosing query.
		// The LEFT join cannot execute either kind of unresolved expression.
		for _, cond := range conds {
			if hasCorrCol(cond) || hasSubquery(cond) {
				return 0, nil, moerr.NewNYI(builder.GetContext(), "subquery in JOIN condition")
			}
		}
	}
	return leftID, conds, nil
}

// Inspect the original predicate before binding can normalize quantified
// comparisons or fold away expressions across the subquery boundary.
func leftJoinScalarMaxOperand(term tree.Expr) int {
	eq, ok := term.(*tree.ComparisonExpr)
	if !ok || eq.Op != tree.EQUAL || eq.SubOp >= tree.ANY {
		return -1
	}
	left, right := unwrapParenExpr(eq.Left), unwrapParenExpr(eq.Right)
	if sub, ok := left.(*tree.Subquery); ok && leftJoinScalarMaxSource(sub) && leftJoinColumnName(right) {
		return 0
	}
	if sub, ok := right.(*tree.Subquery); ok && leftJoinScalarMaxSource(sub) && leftJoinColumnName(left) {
		return 1
	}
	return -1
}

func leftJoinColumnName(expr tree.Expr) bool {
	col, ok := unwrapParenExpr(expr).(*tree.UnresolvedName)
	return ok && !col.Star
}

func leftJoinScalarMaxSource(sub *tree.Subquery) bool {
	if sub.Exists {
		return false
	}
	source := sub.Select
unwrap:
	for {
		switch stmt := source.(type) {
		case *tree.ParenSelect:
			source = stmt.Select
		case *tree.Select:
			if stmt.With != nil || stmt.Limit != nil || stmt.SelectLockInfo != nil || stmt.Ep != nil ||
				stmt.OrderBy != nil || stmt.TimeWindow != nil || stmt.RankOption != nil || stmt.IsPerform {
				return false
			}
			source = stmt.Select
		default:
			break unwrap
		}
	}
	sel, ok := source.(*tree.SelectClause)
	if !ok || sel.Distinct || sel.GroupBy != nil || sel.Having != nil || len(sel.Exprs) != 1 ||
		sel.From == nil || len(sel.From.Tables) != 1 || sel.Where == nil {
		return false
	}
	sourceTable := sel.From.Tables[0]
	if join, ok := sourceTable.(*tree.JoinTableExpr); ok && join.Right == nil {
		sourceTable = join.Left
	}
	from, ok := sourceTable.(*tree.AliasedTableExpr)
	if !ok {
		return false
	}
	if _, ok := from.Expr.(*tree.TableName); !ok {
		return false
	}
	agg, ok := unwrapParenExpr(sel.Exprs[0].Expr).(*tree.FuncExpr)
	if !ok || agg.Type == tree.FUNC_TYPE_DISTINCT || agg.WindowSpec != nil || agg.OrderBy != nil ||
		len(agg.Exprs) != 1 || !leftJoinColumnName(agg.Exprs[0]) {
		return false
	}
	for _, pred := range splitAstConjunction(sel.Where.Expr) {
		eq, ok := pred.(*tree.ComparisonExpr)
		if !ok || eq.Op != tree.EQUAL || eq.SubOp >= tree.ANY || !leftJoinColumnName(eq.Left) || !leftJoinColumnName(eq.Right) {
			return false
		}
	}
	return true
}

func (builder *QueryBuilder) leftJoinScalarMaxBindings(
	ref *plan.SubqueryRef, right *plan.ColRef, leftCtx, rightCtx *BindContext,
) bool {
	if right == nil || rightCtx.bindingByTag[right.RelPos] == nil ||
		ref == nil || ref.Typ != plan.SubqueryRef_SCALAR || ref.RowSize != 1 || ref.Child != nil {
		return false
	}
	ctx := builder.ctxByNode[ref.NodeId]
	if !ctx.isCorrelated || len(ctx.bindings) != 1 || len(ctx.aggregates) != 1 || len(ctx.whereFilters) == 0 {
		return false
	}
	local := ctx.bindings[0]
	agg := ctx.aggregates[0].GetF()
	if builder.qry.Nodes[local.nodeId].NodeType != plan.Node_TABLE_SCAN || agg == nil || len(agg.Args) != 1 {
		return false
	}
	if id, _ := function.DecodeOverloadID(agg.Func.Obj); id != function.MAX {
		return false
	}
	if col := agg.Args[0].GetCol(); col == nil || col.RelPos != local.tag {
		return false
	}
	for _, pred := range ctx.whereFilters {
		eq := pred.GetF()
		if eq == nil || !IsEqualFunc(eq.Func.Obj) || len(eq.Args) != 2 {
			return false
		}
		inner, outer := eq.Args[0], eq.Args[1]
		if inner.GetCorr() != nil {
			inner, outer = outer, inner
		}
		col, corr := inner.GetCol(), outer.GetCorr()
		// Each outer row must compare equal to at most one complete GROUP BY
		// key. This branch supports that proof for matching integer types.
		if col == nil || col.RelPos != local.tag || corr == nil || corr.Depth != 1 ||
			leftCtx.bindingByTag[corr.RelPos] == nil || inner.Typ.Id != outer.Typ.Id ||
			!types.T(inner.Typ.Id).IsInteger() || isSetPlanType(&inner.Typ) || isSetPlanType(&outer.Typ) {
			return false
		}
	}
	return true
}
