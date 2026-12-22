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
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// A staged candidate belongs to one root WHERE bind and must be consumed
// at an eligible EXISTS site before that WHERE can be flattened.
type deepNotExistsCandidate struct {
	owner  *BindContext
	expr   *Expr
	filter *plan.Node
}

func (builder *QueryBuilder) stageDeepNotExists(from int32, where []*Expr, ctx *BindContext) []*Expr {
	outer := ctx.parent
	if outer == nil || outer.deepNotExistsCandidates == nil || outer.bindingSubquery != ctx ||
		!ctx.deepExistenceInput || len(where) < 2 || builder.isForUpdate ||
		builder.udfExpansionDepth != 0 {
		return where
	}
	index := -1
	for i, expr := range where {
		if sub := expr.GetSub(); sub != nil && sub.Typ == plan.SubqueryRef_NOT_EXISTS {
			if index >= 0 {
				return where
			}
			index = i
		}
	}
	if index < 0 {
		return where
	}
	local := deepExistenceBinding(ctx)
	if local == nil || local.nodeId != from || !deepExistenceScan(builder.qry.Nodes[from], local) {
		return where
	}
	expr := where[index]
	ref := expr.GetSub()
	inner := builder.ctxByNode[ref.NodeId]
	filter := builder.deepExistenceFilter(ref.NodeId, inner)
	if filter == nil || !deepExistencePredicates(filter.FilterList, deepExistenceBinding(inner), outer, 2) {
		return where
	}
	remaining := slices.Delete(slices.Clone(where), index, index+1)
	if !deepExistencePredicates(remaining, local, outer, 1) {
		return where
	}
	outer.deepNotExistsCandidates = append(outer.deepNotExistsCandidates, deepNotExistsCandidate{owner: ctx, expr: expr, filter: filter})
	return remaining
}

// An independent test of C can leave the EXISTS over B, but must stay at
// that EXISTS site so it does not filter rows accepted by another OR arm.
func (builder *QueryBuilder) splitDeepNotExists(from int32, where []*Expr, candidates []deepNotExistsCandidate, outer *BindContext) error {
	// A SEMI pushed below a FULL OUTER JOIN can leave unmatched rows
	// on the opposite side. Keep the original rejection for this input.
	if builder.subtreeContains(from, func(node *plan.Node) bool {
		return node.NodeType == plan.Node_JOIN && node.JoinType == plan.Node_OUTER
	}) {
		return builder.deepNotExistsRejected()
	}

	owners := make(map[*BindContext]int, len(candidates))
	for i, candidate := range candidates {
		owners[candidate.owner] = i
	}
	type existsSite struct {
		expr   *Expr
		filter *plan.Node
	}
	sites := make([]existsSite, len(candidates))
	var findSites func(*Expr, bool) bool
	findSites = func(expr *Expr, allowed bool) bool {
		if expr == nil {
			return true
		}
		if ref := expr.GetSub(); ref != nil {
			ctx := builder.ctxByNode[ref.NodeId]
			if i, ok := owners[ctx]; ok {
				if !allowed || ref.Typ != plan.SubqueryRef_EXISTS || ref.Child != nil || sites[i].expr != nil {
					return false
				}
				filter := builder.deepExistenceFilter(ref.NodeId, ctx)
				if filter == nil || !deepExistencePredicates(filter.FilterList, deepExistenceBinding(ctx), outer, 1) {
					return false
				}
				sites[i] = existsSite{expr: expr, filter: filter}
			}
			return findSites(ref.Child, false)
		}
		if literal := expr.GetLit(); literal != nil {
			return findSites(literal.Src, false)
		}
		name := expr.GetF().GetFunc().GetObjName()
		allowed = allowed && (name == "and" || name == "or")
		for _, child := range scalarExprChildren(expr) {
			if !findSites(child, allowed) {
				return false
			}
		}
		return true
	}
	for _, expr := range where {
		if !findSites(expr, true) {
			return builder.deepNotExistsRejected()
		}
	}
	for _, site := range sites {
		if site.expr == nil {
			return builder.deepNotExistsRejected()
		}
	}

	for i, candidate := range candidates {
		site := sites[i]
		replacement, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "and", []*Expr{DeepCopyExpr(site.expr), candidate.expr})
		if err != nil {
			return err
		}
		if err = builder.prepareDeepExistenceKeys(from, outer, site.filter.FilterList); err != nil {
			return err
		}
		filters := DeepCopyExprList(candidate.filter.FilterList)
		if err = builder.prepareDeepExistenceKeys(from, outer, filters); err != nil {
			return err
		}
		var adjuster correlationDepthAdjuster
		for i, filter := range filters {
			filters[i], _ = adjuster.decreaseDepth(filter)
		}
		candidate.filter.FilterList = filters
		builder.ctxByNode[candidate.expr.GetSub().NodeId].whereFilters = filters
		*site.expr = *replacement
	}
	return nil
}

// Keep comparisons as residuals when hash encoding cannot implement their
// SQL equality, or when a local column already supplies an exact key. A
// second bare equality on the same local column could be deduplicated using
// equivalences from an outer join or from a different MARK.
func (builder *QueryBuilder) prepareDeepExistenceKeys(from int32, outer *BindContext, filters []*Expr) error {
	hashColumns := make(map[int32]bool)
	for i, filter := range filters {
		fn := filter.GetF()
		if fn.GetFunc().GetObjName() != "=" || len(fn.GetArgs()) != 2 {
			continue
		}
		local, ancestor := fn.Args[0], fn.Args[1]
		if local.GetCorr() != nil {
			local, ancestor = ancestor, local
		}
		corr, column := ancestor.GetCorr(), local.GetCol()
		if corr == nil || column == nil {
			continue
		}
		if hashColumns[column.ColPos] || !exactHashJoinEquality(local, ancestor) {
			residual, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "istrue", []*Expr{filter})
			if err != nil {
				return err
			}
			filters[i] = residual
			continue
		}
		hashColumns[column.ColPos] = true

		if filter.Typ.NotNullable && !builder.deepExistenceKeyNotNullable(from, outer, ancestor) {
			ancestor.Typ.NotNullable = false
			filter.Typ.NotNullable = false
		}
	}
	return nil
}

// Trust a declared non-null type only on a direct base-table slot. Derived
// inputs, such as VALUES, can carry a type inferred from only part of the
// input. Also check that no join can null-extend the base-table slot.
func (builder *QueryBuilder) deepExistenceKeyNotNullable(from int32, outer *BindContext, ancestor *Expr) bool {
	corr := ancestor.GetCorr()
	binding := outer.bindingByTag[corr.RelPos]
	source := builder.qry.Nodes[binding.nodeId]
	if !correlatedSetScan(source) || source.BindingTags[0] != corr.RelPos ||
		int(corr.ColPos) >= len(source.TableDef.Cols) || !source.TableDef.Cols[corr.ColPos].Typ.NotNullable {
		return false
	}
	return builder.colRefEffectivelyNotNullableBeforeRemap(GetColExpr(ancestor.Typ, corr.RelPos, corr.ColPos), from)
}

func (builder *QueryBuilder) deepNotExistsRejected() error {
	return moerr.NewNYIf(builder.GetContext(), "deep correlated predicate containing inner columns cannot be pulled above mark join")
}

func deepExistenceBinding(ctx *BindContext) *Binding {
	if ctx == nil || len(ctx.bindings) != 1 {
		return nil
	}
	return ctx.bindings[0]
}

// Require the FILTER to belong to this SELECT, over its own base table, with
// only transparent projections in the path from the subquery reference.
func (builder *QueryBuilder) deepExistenceFilter(root int32, ctx *BindContext) *plan.Node {
	local := deepExistenceBinding(ctx)
	if local == nil || !ctx.deepExistenceInput || ctx.isDistinct || ctx.normalizeGroupingSetDistinct {
		return nil
	}
	var filter *plan.Node
	for id := root; ; {
		node := builder.qry.Nodes[id]
		if builder.ctxByNode[id] != ctx || node.Limit != nil || node.Offset != nil || node.RankOption != nil ||
			len(node.OrderBy) != 0 || len(node.SourceStep) != 0 || node.NotCacheable ||
			node.IsEnd || node.RollupFilter || len(node.OnList) != 0 || len(node.LockTargets) != 0 {
			return nil
		}
		for _, expr := range node.ProjectList {
			if !deepExistenceLocalExpr(expr, local) {
				return nil
			}
		}
		switch node.NodeType {
		case plan.Node_TABLE_SCAN:
			if id == local.nodeId && deepExistenceScan(node, local) {
				return filter
			}
			return nil
		case plan.Node_FILTER:
			if filter != nil {
				return nil
			}
			filter = node
		case plan.Node_PROJECT:
			if len(node.FilterList) != 0 {
				return nil
			}
		default:
			return nil
		}
		if len(node.Children) != 1 || len(node.BlockFilterList) != 0 {
			return nil
		}
		id = node.Children[0]
	}
}

func deepExistenceScan(node *plan.Node, local *Binding) bool {
	if !correlatedExistenceScan(node) || node.BindingTags[0] != local.tag || node.DirectView != "" ||
		len(node.OriginViews) != 0 || len(node.LockTargets) != 0 {
		return false
	}
	for _, list := range [][]*Expr{node.FilterList, node.BlockFilterList} {
		for _, expr := range list {
			if !deepExistenceLocalExpr(expr, local) {
				return false
			}
		}
	}
	return true
}

func deepExistenceColumn(expr *Expr, local *Binding) bool {
	col := expr.GetCol()
	return col != nil && col.RelPos == local.tag && col.ColPos >= 0 && int(col.ColPos) < len(local.cols)
}

func deepExistencePredicates(filters []*Expr, local *Binding, outer *BindContext, depth int32) bool {
	hasKey := false
	for _, expr := range filters {
		if deepExistenceKey(expr, local, outer, depth) {
			hasKey = true
		} else if !deepExistenceLocalExpr(expr, local) && !deepExistenceImplicitCastComparison(expr, local) {
			return false
		}
	}
	return hasKey
}

func deepExistenceKey(expr *Expr, local *Binding, outer *BindContext, depth int32) bool {
	fn := expr.GetF()
	if fn.GetFunc().GetObjName() != "=" || len(fn.GetArgs()) != 2 || !correlatedSetExpressionSafe(expr) {
		return false
	}
	column, ancestor := fn.Args[0], fn.Args[1]
	if column.GetCorr() != nil {
		column, ancestor = ancestor, column
	}
	corr := ancestor.GetCorr()
	if !deepExistenceColumn(column, local) || corr == nil || corr.Depth != depth || corr.ColPos < 0 {
		return false
	}
	binding := outer.bindingByTag[corr.RelPos]
	return binding != nil && int(corr.ColPos) < len(binding.cols)
}

func deepExistenceLocalExpr(expr *Expr, local *Binding) bool {
	return correlatedSetExpressionSafe(expr) && deepExistenceLocalRefs(expr, local)
}

func deepExistenceLocalRefs(expr *Expr, local *Binding) bool {
	if expr == nil {
		return false
	}
	switch item := expr.Expr.(type) {
	case *plan.Expr_Col:
		return deepExistenceColumn(expr, local)
	case *plan.Expr_Lit:
		return item.Lit.Src == nil || deepExistenceLocalRefs(item.Lit.Src, local)
	case *plan.Expr_P, *plan.Expr_T, *plan.Expr_Vec:
		return true
	case *plan.Expr_F, *plan.Expr_List:
		for _, child := range scalarExprChildren(expr) {
			if !deepExistenceLocalRefs(child, local) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

// Keep binder-inserted casts on their original inputs. Parameters retain
// their normal conversion at execution. For a quoted integer, prove the
// conversion cannot fail even if the split evaluates it for more rows.
func deepExistenceImplicitCastComparison(expr *Expr, local *Binding) bool {
	fn := expr.GetF()
	switch fn.GetFunc().GetObjName() {
	case "=", "<=>", "<>", "!=", "<", "<=", ">", ">=":
	default:
		return false
	}
	if len(fn.Args) != 2 {
		return false
	}
	column, value := fn.Args[0], fn.Args[1]
	if !deepExistenceColumn(column, local) {
		column, value = value, column
	}
	if !deepExistenceColumn(column, local) {
		return false
	}
	cast := value.GetF()
	if cast.GetFunc().GetObjName() != "cast" || len(cast.GetArgs()) != 2 {
		return false
	}
	fid, overload := function.DecodeOverloadID(cast.Func.Obj)
	arg, target := cast.Args[0], cast.Args[1]
	columnType := makeTypeByPlan2Expr(column)
	castType := makeTypeByPlan2Expr(value)
	if fid != function.CAST || overload != 0 || target.GetT() == nil || makeTypeByPlan2Expr(target) != castType {
		return false
	}
	if arg.GetP() != nil {
		return types.T(arg.Typ.Id) == types.T_text && castType == columnType
	}
	// Integer range depends on the OID. DDL and implicit casts can carry
	// different display widths and scales for the same integer type.
	lit := arg.GetLit()
	if lit == nil || lit.Isnull || lit.Src != nil || !columnType.Oid.IsInteger() || castType.Oid != columnType.Oid {
		return false
	}
	s, ok := literalStringValue(lit, arg.Typ)
	if !ok {
		return false
	}
	_, ok = normalizeStringIntegralLiteral(s, columnType.Oid)
	return ok
}
