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
	indexplugin "github.com/matrixorigin/matrixone/pkg/indexplugin"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// An ungrouped scalar MAX emits exactly one row, including on empty input.
// Its unobserved product contributes each left row once to COUNT(*).
func (builder *QueryBuilder) eliminateScalarMaxProductCount(rootID int32) {
	stmt := builder.routedRootSelect
	if stmt == nil || builder.qry.StmtType != plan.Query_SELECT || len(builder.qry.Steps) != 1 ||
		builder.qry.Correlation != nil || builder.isForUpdate || builder.sqlCalcFoundRows ||
		builder.persistedViewTarget != "" || builder.zeroScalarPolicy != zeroScalarExecutable ||
		builder.optimizerHints != nil && builder.optimizerHints.aggPushDown != 0 {
		return
	}

	nodes := builder.qry.Nodes
	project := nodes[rootID]
	if project.NodeType != plan.Node_PROJECT || len(project.Children) != 1 {
		return
	}
	count := nodes[project.Children[0]]
	if !builder.isPlainUngroupedStarcount(count) {
		return
	}

	parent, join := count, nodes[count.Children[0]]
	var leftFilter *plan.Node
	if join.NodeType == plan.Node_FILTER && len(join.Children) == 1 {
		leftFilter, parent, join = join, join, nodes[join.Children[0]]
	}
	if join.NodeType != plan.Node_JOIN || join.JoinType != plan.Node_INNER ||
		len(join.Children) != 2 || len(join.BindingTags) != 0 || !scalarMaxProductSyntax(stmt) ||
		!leftJoinCountPlainProject(project) || !scalarMaxProductResult(project, count) ||
		!scalarMaxProductPlainNode(project) || !scalarMaxProductPlainNode(count) || !scalarMaxProductPlainNode(join) {
		return
	}

	maxProject := nodes[join.Children[1]]
	if !leftJoinCountPlainProject(maxProject) || !scalarMaxProductPlainNode(maxProject) {
		return
	}
	max := nodes[maxProject.Children[0]]
	if !builder.isPlainMaxStage(max) || len(max.GroupBy) != 0 || !scalarMaxProductResult(maxProject, max) ||
		!scalarMaxProductPlainNode(max) {
		return
	}
	right := nodes[max.Children[0]]
	var rightFilter *plan.Node
	if right.NodeType == plan.Node_FILTER && len(right.Children) == 1 {
		rightFilter, right = right, nodes[right.Children[0]]
	}

	left := nodes[join.Children[0]]
	leftOwner, rightOwner := builder.ctxByNode[project.NodeId], builder.ctxByNode[maxProject.NodeId]
	if !builder.scalarMaxProductScan(left, leftOwner) || !builder.scalarMaxProductScan(right, rightOwner) ||
		leftOwner.queryBlockOwner == rightOwner.queryBlockOwner ||
		slices.ContainsFunc(right.TableDef.Indexes, func(index *plan.IndexDef) bool {
			return index.GetIndexTableName() != "" && indexplugin.IsPluginAlgo(index.GetIndexAlgo())
		}) ||
		!scalarMaxProductMax(max.AggList[0], right) ||
		!builder.scalarMaxProductFilter(leftFilter, left, leftOwner, false) ||
		!builder.scalarMaxProductFilter(rightFilter, right, rightOwner, true) ||
		!builder.scalarMaxProductOwnsInputs(leftOwner, rightOwner, maxProject, max, rightFilter, right) {
		return
	}

	// Binding already recorded the right relation's catalog dependency.
	// Keep its authorization even though it leaves the executable graph.
	builder.appendValidationCarrier(validationPrivilegeCarrier(right))
	parent.Children[0] = left.NodeId
}

func scalarMaxProductSyntax(stmt *tree.Select) bool {
	clause := scalarMaxProductSelectClause(stmt)
	if clause == nil || clause.Where != nil && !scalarMaxProductFilterSyntax(clause.Where.Expr, true) {
		return false
	}
	call, ok := unwrapParenExpr(clause.Exprs[0].Expr).(*tree.FuncExpr)
	if !ok || len(call.Exprs) != 1 {
		return false
	}
	star, ok := unwrapParenExpr(call.Exprs[0]).(*tree.NumVal)
	if !ok || star.ValType != tree.P_star {
		return false
	}
	join, ok := clause.From.Tables[0].(*tree.JoinTableExpr)
	if !ok || join.Cond != nil ||
		(join.JoinType != tree.JOIN_TYPE_CROSS && join.JoinType != tree.JOIN_TYPE_INNER) ||
		!scalarMaxProductTableSyntax(join.Left) {
		return false
	}
	alias, ok := join.Right.(*tree.AliasedTableExpr)
	if !ok || len(alias.IndexHints) != 0 {
		return false
	}
	paren, ok := alias.Expr.(*tree.ParenTableExpr)
	if !ok {
		return false
	}
	derived, ok := paren.Expr.(*tree.Select)
	if !ok {
		return false
	}
	inner := scalarMaxProductSelectClause(derived)
	if inner == nil || inner.Where != nil && !scalarMaxProductFilterSyntax(inner.Where.Expr, false) {
		return false
	}
	source, ok := inner.From.Tables[0].(*tree.JoinTableExpr)
	if !ok || source.Right != nil || !scalarMaxProductTableSyntax(source.Left) {
		return false
	}
	max, ok := unwrapParenExpr(inner.Exprs[0].Expr).(*tree.FuncExpr)
	if !ok || len(max.Exprs) != 1 {
		return false
	}
	arg, ok := unwrapParenExpr(max.Exprs[0]).(*tree.UnresolvedName)
	return ok && !arg.Star
}

// Check authored syntax before accepting a bound filter whose casts or
// operator arguments may have been folded during binding.
func scalarMaxProductFilterSyntax(expr tree.Expr, allowParameters bool) bool {
	switch expr := unwrapParenExpr(expr).(type) {
	case *tree.AndExpr:
		return scalarMaxProductFilterSyntax(expr.Left, allowParameters) && scalarMaxProductFilterSyntax(expr.Right, allowParameters)
	case *tree.ComparisonExpr:
		switch expr.Op {
		case tree.EQUAL, tree.NOT_EQUAL, tree.GREAT_THAN, tree.GREAT_THAN_EQUAL, tree.LESS_THAN, tree.LESS_THAN_EQUAL:
			return expr.Escape == nil &&
				scalarMaxProductFilterOperand(expr.Left, allowParameters) && scalarMaxProductFilterOperand(expr.Right, allowParameters)
		}
	case *tree.NumVal:
		return expr.ValType == tree.P_bool
	}
	return false
}

func scalarMaxProductFilterOperand(expr tree.Expr, allowParameters bool) bool {
	switch expr := unwrapParenExpr(expr).(type) {
	case *tree.UnresolvedName:
		return !expr.Star
	case *tree.NumVal:
		return expr.ValType == tree.P_int64 || expr.ValType == tree.P_uint64
	case *tree.ParamExpr:
		return allowParameters
	default:
		return false
	}
}

func scalarMaxProductSelectClause(stmt *tree.Select) *tree.SelectClause {
	if stmt.IsPerform || stmt.With != nil || stmt.TimeWindow != nil || len(stmt.OrderBy) != 0 ||
		stmt.Limit != nil || stmt.RankOption != nil || stmt.SelectLockInfo != nil ||
		stmt.Ep != nil && stmt.Ep.Outfile || len(stmt.IntoVars) != 0 {
		return nil
	}
	clause, ok := stmt.Select.(*tree.SelectClause)
	if !ok || clause.Distinct || clause.Having != nil || clause.GroupBy != nil || len(clause.Windows) != 0 ||
		len(clause.IntoVars) != 0 || clause.IntoExport != nil && clause.IntoExport.Outfile ||
		clause.From == nil || len(clause.From.Tables) != 1 || len(clause.Exprs) != 1 {
		return nil
	}
	return clause
}

func scalarMaxProductTableSyntax(expr tree.TableExpr) bool {
	if alias, ok := expr.(*tree.AliasedTableExpr); ok {
		if len(alias.IndexHints) != 0 {
			return false
		}
		expr = alias.Expr
	}
	table, ok := expr.(*tree.TableName)
	return ok && table.AtTsExpr == nil && table.IcebergRef == nil
}

func scalarMaxProductResult(project, agg *plan.Node) bool {
	expr := project.ProjectList[0]
	col := expr.GetCol()
	return col != nil && col.RelPos == agg.BindingTags[1] && col.ColPos == 0 &&
		expr.AuxId >= 0 && expr.PreparedNumeric == nil &&
		isSameColumnType(expr.Typ, agg.AggList[0].Typ) &&
		expr.Typ.NotNullable == agg.AggList[0].Typ.NotNullable
}

func scalarMaxProductMax(expr *plan.Expr, scan *plan.Node) bool {
	fn := expr.GetF()
	if fn == nil || fn.Func == nil || len(fn.Args) != 1 || !IsBuiltinFunction(fn, function.MAX) ||
		uint64(fn.Func.Obj)&function.Distinct != 0 || fn.AggConfig != nil ||
		expr.AuxId < 0 || expr.PreparedNumeric != nil {
		return false
	}
	arg := fn.Args[0]
	return arg.PreparedNumeric == nil && types.T(arg.Typ.Id).IsInteger() &&
		scalarMaxProductColumn(arg, scan)
}

func (builder *QueryBuilder) scalarMaxProductScan(scan *plan.Node, owner *BindContext) bool {
	return ordinaryLocalScan(scan) && builder.isPlainOrdinaryScan(scan.NodeId, owner) &&
		!owner.isCorrelated && scan.ObjRef.Obj != 0 && uint64(scan.ObjRef.Obj) == scan.TableDef.TblId &&
		scan.TableDef.TblFunc == nil && scalarMaxProductPlainNode(scan)
}

// Every slot outside the rule's shape must have no local semantics.
func scalarMaxProductPlainNode(node *plan.Node) bool {
	plain := *node
	plain.FilterList = nil
	if !plainUnboundedInputNode(&plain) || len(node.BlockFilterList) != 0 ||
		node.NodeType != plan.Node_FILTER && len(node.FilterList) != 0 ||
		node.IsRightJoin || node.RollupFilter || len(node.GroupByHashKey) != 0 ||
		node.RowsetData != nil || node.DeleteCtx != nil || node.InsertCtx != nil ||
		node.PreInsertCtx != nil || node.PreInsertUkCtx != nil || node.PreInsertSkCtx != nil ||
		len(node.UpdateCtxList) != 0 || node.PostDmlCtx != nil ||
		node.NodeType != plan.Node_TABLE_SCAN && (node.TableDef != nil || node.ObjRef != nil || node.ParentObjRef != nil) {
		return false
	}
	switch node.NodeType {
	case plan.Node_AGG:
		plain.AggList = nil
	case plan.Node_PROJECT:
		plain.ProjectList = nil
	}
	return !joinNodeHasLocalSemantics(&plain) && SetMembershipNodeEvaluationIsTotal(&plain)
}

func (builder *QueryBuilder) scalarMaxProductFilter(filter, scan *plan.Node, owner *BindContext, right bool) bool {
	if filter == nil {
		return true
	}
	ctx := builder.ctxByNode[filter.NodeId]
	if ctx == nil || ctx.queryBlockOwner != owner.queryBlockOwner || len(filter.BindingTags) != 0 ||
		len(filter.FilterList) == 0 || !scalarMaxProductPlainNode(filter) {
		return false
	}
	for _, predicate := range filter.FilterList {
		if !scalarMaxProductLocalFilter(predicate, scan, right) {
			return false
		}
		if !scalarMaxProductTotalPredicate(predicate) ||
			builder.containsStatementInvariantFilterDiagnostic(predicate) {
			return false
		}
	}
	return true
}

func scalarMaxProductTotalPredicate(expr *plan.Expr) bool {
	if isTruncationSafePredicateExpr(expr) {
		return true
	}
	// The comparison binder can preserve a narrow scan column by casting an
	// integer literal into its domain. The generic totality check reasons
	// about the entire source type, so it can decline this exact literal.
	fn := expr.GetF()
	if fn == nil || len(fn.Args) != 2 || expr.Typ.Id != int32(types.T_bool) {
		return false
	}
	overload, ok := function.GetFunctionByIdWithoutError(fn.Func.Obj)
	if !ok || overload.CannotFold() || overload.IsRealTimeRelated() {
		return false
	}
	id, _ := function.DecodeOverloadID(fn.Func.Obj)
	left, right := fn.Args[0], fn.Args[1]
	if id == function.AND {
		return scalarMaxProductTotalPredicate(left) && scalarMaxProductTotalPredicate(right)
	}
	return comparisonEvaluationIsTotal(id, left.Typ, right.Typ) &&
		scalarMaxProductTotalOperand(left) && scalarMaxProductTotalOperand(right)
}

func scalarMaxProductTotalOperand(expr *plan.Expr) bool {
	if isTruncationSafePredicateValue(expr) {
		return true
	}
	fn := expr.GetF()
	if !IsBuiltinFunction(fn, function.CAST) || fn.SyntaxExplicitCast ||
		len(fn.Args) != 2 || fn.Args[1].GetT() == nil {
		return false
	}
	_, overload := function.DecodeOverloadID(fn.Func.Obj)
	return overload == 0 && integerLiteralFitsAssignmentTarget(fn.Args[0], expr.Typ)
}

// Both filters must be total: removing the join can change the optimizer's
// placement and order of the retained left predicates. Only the left filter
// can keep parameter markers, which remain in its original expressions.
func scalarMaxProductLocalFilter(expr *plan.Expr, scan *plan.Node, right bool) bool {
	if expr == nil || right && (expr.AuxId < 0 || expr.PreparedNumeric != nil) {
		return false
	}
	switch value := expr.Expr.(type) {
	case *plan.Expr_Col:
		return types.T(expr.Typ.Id).IsInteger() && scalarMaxProductColumn(expr, scan)
	case *plan.Expr_Lit:
		return value.Lit != nil && (value.Lit.Src == nil || !right && value.Lit.Src.GetP() != nil) &&
			(types.T(expr.Typ.Id).IsInteger() || expr.Typ.Id == int32(types.T_bool))
	case *plan.Expr_P:
		return !right
	case *plan.Expr_F:
		if value.F == nil || value.F.Func == nil || value.F.RoutineCall != nil ||
			value.F.AggConfig != nil || len(value.F.ReturnTypes) != 0 || value.F.ValueIndex != 0 {
			return false
		}
		if IsBuiltinFunction(value.F, function.CAST) {
			// The syntax guard rejected authored casts. Check the input's
			// binding here and prove the conversion separately.
			return !value.F.SyntaxExplicitCast && len(value.F.Args) == 2 && value.F.Args[1].GetT() != nil &&
				types.T(expr.Typ.Id).IsInteger() &&
				scalarMaxProductLocalFilter(value.F.Args[0], scan, right)
		}
		if !IsBuiltinFunction(value.F, function.AND, function.EQUAL, function.NOT_EQUAL,
			function.GREAT_THAN, function.GREAT_EQUAL, function.LESS_THAN, function.LESS_EQUAL) {
			return false
		}
		for _, arg := range value.F.Args {
			if !scalarMaxProductLocalFilter(arg, scan, right) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func scalarMaxProductColumn(expr *plan.Expr, scan *plan.Node) bool {
	col := expr.GetCol()
	if col == nil || col.RelPos != scan.BindingTags[0] ||
		col.ColPos < 0 || int(col.ColPos) >= len(scan.TableDef.Cols) {
		return false
	}
	def := scan.TableDef.Cols[col.ColPos]
	return def != nil && !def.Hidden && def.GeneratedCol == nil && isSameColumnType(expr.Typ, def.Typ)
}

func (builder *QueryBuilder) scalarMaxProductOwnsInputs(left, right *BindContext, rightNodes ...*plan.Node) bool {
	owners := make(map[int32]*BindContext, len(rightNodes))
	for _, node := range rightNodes {
		if node != nil {
			owners[node.NodeId] = right.queryBlockOwner
		}
	}
	tags := make(map[int32]struct{})
	for id, count := range builder.nodeUseCounts(builder.qry.Steps) {
		owner := owners[id]
		if owner == nil {
			owner = left.queryBlockOwner
		}
		ctx := builder.ctxByNode[id]
		if count != 1 || ctx == nil || ctx.queryBlockOwner != owner {
			return false
		}
		for _, tag := range builder.qry.Nodes[id].BindingTags {
			if tag < 0 {
				return false
			}
			if _, exists := tags[tag]; exists {
				return false
			}
			tags[tag] = struct{}{}
		}
	}
	return true
}
