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

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	indexplugin "github.com/matrixorigin/matrixone/pkg/indexplugin"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// eliminateSecondaryUniqueLeftJoin runs with original scan columns and before
// an ON predicate can move to a child scan.
func (builder *QueryBuilder) eliminateSecondaryUniqueLeftJoin(rootID int32) {
	stmt := builder.routedRootSelect
	if stmt == nil || builder.qry.StmtType != plan.Query_SELECT || len(builder.qry.Steps) != 1 ||
		builder.qry.Correlation != nil || builder.isForUpdate || builder.sqlCalcFoundRows ||
		builder.persistedViewTarget != "" || builder.zeroScalarPolicy != zeroScalarExecutable {
		return
	}
	if hints := builder.optimizerHints; hints != nil &&
		(hints.removeEffectLessLeftJoins != 0 || hints.determineHashOnPK != 0) {
		return
	}

	nodes := builder.qry.Nodes
	project := nodes[rootID]
	if project.NodeType != plan.Node_PROJECT || len(project.Children) != 1 || len(project.BindingTags) != 1 {
		return
	}
	parent := project
	var agg, filter *plan.Node
	if child := nodes[parent.Children[0]]; child.NodeType == plan.Node_AGG && len(child.Children) == 1 {
		agg, parent = child, child
	}
	if child := nodes[parent.Children[0]]; child.NodeType == plan.Node_FILTER && len(child.Children) == 1 {
		filter, parent = child, child
	}
	join := nodes[parent.Children[0]]
	if join.NodeType != plan.Node_JOIN || join.JoinType != plan.Node_LEFT || len(join.Children) != 2 ||
		len(join.BindingTags) != 0 || len(join.OnList) == 0 {
		return
	}

	owner := builder.ctxByNode[rootID]
	left, right := nodes[join.Children[0]], nodes[join.Children[1]]
	if right.GetTableDef().GetTableType() != catalog.SystemOrdinaryRel || len(right.TableDef.Indexes) == 0 ||
		!secondaryUniqueJoinSyntax(stmt) ||
		!builder.secondaryUniqueJoinScan(left, owner) || !builder.secondaryUniqueJoinScan(right, owner) ||
		slices.ContainsFunc(right.TableDef.Indexes, func(index *plan.IndexDef) bool {
			return index.GetIndexTableName() != "" && indexplugin.IsPluginAlgo(index.GetIndexAlgo())
		}) ||
		!secondaryUniqueJoinConsumers(project, agg, filter, left) ||
		!secondaryUniqueJoinPlainNode(join) ||
		!secondaryUniqueJoinKey(join.OnList, left, right) ||
		!builder.secondaryUniqueJoinOwnsInputs(owner) {
		return
	}

	// The binder recorded the right relation's catalog dependency. Retain
	// its authorization even though the executable graph stops using it.
	builder.appendValidationCarrier(validationPrivilegeCarrier(right))
	parent.Children[0] = left.NodeId
}

func secondaryUniqueJoinSyntax(stmt *tree.Select) bool {
	if stmt.IsPerform || stmt.With != nil || stmt.TimeWindow != nil || len(stmt.OrderBy) != 0 ||
		stmt.Limit != nil || stmt.RankOption != nil || stmt.SelectLockInfo != nil ||
		stmt.Ep != nil && stmt.Ep.Outfile || len(stmt.IntoVars) != 0 {
		return false
	}
	clause, ok := stmt.Select.(*tree.SelectClause)
	if !ok || clause.Distinct || clause.Having != nil || len(clause.Windows) != 0 ||
		len(clause.IntoVars) != 0 || clause.IntoExport != nil && clause.IntoExport.Outfile ||
		clause.From == nil || len(clause.From.Tables) != 1 {
		return false
	}
	if group := clause.GroupBy; group != nil && (group.Rollup || group.Cube || group.GroupingSets) {
		return false
	}
	join, ok := clause.From.Tables[0].(*tree.JoinTableExpr)
	if !ok || join.JoinType != tree.JOIN_TYPE_LEFT ||
		!secondaryUniqueJoinTableSyntax(join.Left) || !secondaryUniqueJoinTableSyntax(join.Right) {
		return false
	}
	on, ok := join.Cond.(*tree.OnJoinCond)
	return ok && secondaryUniqueJoinBareEqualities(on.Expr)
}

func secondaryUniqueJoinTableSyntax(expr tree.TableExpr) bool {
	if alias, ok := expr.(*tree.AliasedTableExpr); ok {
		if len(alias.IndexHints) != 0 {
			return false
		}
		expr = alias.Expr
	}
	table, ok := expr.(*tree.TableName)
	return ok && table.AtTsExpr == nil && table.IcebergRef == nil
}

func secondaryUniqueJoinBareEqualities(expr tree.Expr) bool {
	switch expr := unwrapParenExpr(expr).(type) {
	case *tree.AndExpr:
		return secondaryUniqueJoinBareEqualities(expr.Left) && secondaryUniqueJoinBareEqualities(expr.Right)
	case *tree.ComparisonExpr:
		left, leftOK := unwrapParenExpr(expr.Left).(*tree.UnresolvedName)
		right, rightOK := unwrapParenExpr(expr.Right).(*tree.UnresolvedName)
		return expr.Op == tree.EQUAL && expr.Escape == nil && leftOK && rightOK && !left.Star && !right.Star
	default:
		return false
	}
}

func (builder *QueryBuilder) secondaryUniqueJoinScan(scan *plan.Node, owner *BindContext) bool {
	return ordinaryLocalScan(scan) && builder.isPlainOrdinaryScan(scan.NodeId, owner) &&
		scan.ObjRef.Obj != 0 && uint64(scan.ObjRef.Obj) == scan.TableDef.TblId && scan.TableDef.TblFunc == nil &&
		secondaryUniqueJoinPlainNode(scan)
}

func (builder *QueryBuilder) secondaryUniqueJoinOwnsInputs(owner *BindContext) bool {
	uses := builder.nodeUseCounts(builder.qry.Steps)
	tags := make(map[int32]struct{})
	for id, count := range uses {
		ctx := builder.ctxByNode[id]
		if count != 1 || ctx == nil || ctx.queryBlockOwner != owner.queryBlockOwner {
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

// Check node state and all expression owners. The caller checks the allowed
// expression slots for its node type and proves their bindings.
func secondaryUniqueJoinPlainNode(node *plan.Node) bool {
	plain := *node
	plain.FilterList, plain.OnList = nil, nil
	if !plainUnboundedInputNode(&plain) || len(node.BlockFilterList) != 0 ||
		node.IsRightJoin || node.RollupFilter || len(node.GroupByHashKey) != 0 ||
		node.RowsetData != nil || node.DeleteCtx != nil || node.InsertCtx != nil ||
		node.PreInsertCtx != nil || node.PreInsertUkCtx != nil || node.PreInsertSkCtx != nil ||
		len(node.UpdateCtxList) != 0 || node.PostDmlCtx != nil ||
		node.NodeType != plan.Node_PROJECT && len(node.ProjectList) != 0 ||
		node.NodeType != plan.Node_FILTER && len(node.FilterList) != 0 ||
		node.NodeType != plan.Node_JOIN && len(node.OnList) != 0 ||
		node.NodeType != plan.Node_TABLE_SCAN && (node.TableDef != nil || node.ObjRef != nil || node.ParentObjRef != nil) {
		return false
	}
	plain.FilterList, plain.OnList = node.FilterList, node.OnList
	if node.NodeType == plan.Node_AGG {
		plain.GroupBy, plain.AggList = nil, nil
	}
	return SetMembershipNodeEvaluationIsTotal(&plain)
}

func secondaryUniqueJoinConsumers(project, agg, filter, left *plan.Node) bool {
	if len(project.ProjectList) == 0 || !secondaryUniqueJoinPlainNode(project) {
		return false
	}
	if filter != nil {
		if len(filter.BindingTags) != 0 || len(filter.FilterList) == 0 ||
			!secondaryUniqueJoinPlainNode(filter) {
			return false
		}
		for _, predicate := range filter.FilterList {
			if !secondaryUniqueJoinFilterLocal(predicate, left) {
				return false
			}
		}
	}
	if agg != nil && !secondaryUniqueJoinAggregate(agg, left) {
		return false
	}
	for _, expr := range project.ProjectList {
		if agg == nil {
			if !secondaryUniqueJoinColumn(expr, left) {
				return false
			}
			continue
		}
		if !secondaryUniqueJoinProjectColumn(expr, agg) {
			return false
		}
	}
	return true
}

func secondaryUniqueJoinProjectColumn(expr *plan.Expr, agg *plan.Node) bool {
	col := expr.GetCol()
	if col == nil || expr.AuxId < 0 || expr.PreparedNumeric != nil || col.ColPos < 0 {
		return false
	}
	switch col.RelPos {
	case agg.BindingTags[0]:
		return int(col.ColPos) < len(agg.GroupBy)
	case agg.BindingTags[1]:
		return int(col.ColPos) < len(agg.AggList)
	default:
		return false
	}
}

func secondaryUniqueJoinAggregate(agg, left *plan.Node) bool {
	if len(agg.BindingTags) != 2 || hasInactiveGroupingColumn(agg.GroupingFlag) || !secondaryUniqueJoinPlainNode(agg) {
		return false
	}
	for _, group := range agg.GroupBy {
		if !secondaryUniqueJoinColumn(group, left) || !primaryKeyColumnTypeSupportsSQLEqualityProof(group.Typ) {
			return false
		}
	}
	for _, expr := range agg.AggList {
		if !secondaryUniqueJoinAggregateExpr(expr, left) {
			return false
		}
	}
	return true
}

func secondaryUniqueJoinAggregateExpr(expr *plan.Expr, left *plan.Node) bool {
	fn := expr.GetF()
	if !secondaryUniqueJoinPlainFunction(fn) || len(fn.Args) != 1 || expr.AuxId < 0 ||
		expr.PreparedNumeric != nil || uint64(fn.Func.Obj)&function.Distinct != 0 {
		return false
	}
	if isPlainExistsStarCount(expr) {
		lit := fn.Args[0].GetLit()
		return !lit.Isnull && fn.Args[0].PreparedNumeric == nil
	}
	id, _ := function.DecodeOverloadID(fn.Func.Obj)
	arg := fn.Args[0]
	if !secondaryUniqueJoinColumn(arg, left) {
		return false
	}
	switch id {
	case function.COUNT:
		return true
	case function.SUM, function.MIN, function.MAX:
		return types.T(arg.Typ.Id).IsInteger()
	default:
		return false
	}
}

func secondaryUniqueJoinFilterLocal(expr *plan.Expr, left *plan.Node) bool {
	if expr == nil || expr.AuxId < 0 || expr.PreparedNumeric != nil {
		return false
	}
	if lit := expr.GetLit(); lit != nil {
		return lit.Src == nil
	}
	if fn := expr.GetF(); fn != nil {
		if !secondaryUniqueJoinPlainFunction(fn) {
			return false
		}
		for _, arg := range fn.Args {
			if !secondaryUniqueJoinFilterLocal(arg, left) {
				return false
			}
		}
		return true
	}
	return secondaryUniqueJoinColumn(expr, left)
}

func secondaryUniqueJoinColumn(expr *plan.Expr, scan *plan.Node) bool {
	col := expr.GetCol()
	if col == nil || expr.AuxId < 0 || expr.PreparedNumeric != nil || col.RelPos != scan.BindingTags[0] ||
		col.ColPos < 0 || int(col.ColPos) >= len(scan.TableDef.Cols) {
		return false
	}
	def := scan.TableDef.Cols[col.ColPos]
	return def != nil && !def.Hidden && def.GeneratedCol == nil &&
		sameSemiContainmentType(expr.Typ, def.Typ)
}

func secondaryUniqueJoinKey(on []*plan.Expr, left, right *plan.Node) bool {
	positions := make(map[int32]struct{}, len(on))
	for _, cond := range on {
		leftRef, rightRef := getJoinCondCol(cond, left.BindingTags[0], right.BindingTags[0])
		if leftRef == nil || rightRef == nil || cond.AuxId < 0 || cond.PreparedNumeric != nil ||
			!IsBuiltinFunction(cond.GetF(), function.EQUAL) {
			return false
		}
		fn := cond.GetF()
		if !secondaryUniqueJoinPlainFunction(fn) {
			return false
		}
		a, b := fn.Args[0], fn.Args[1]
		if a.GetCol() != leftRef.Col {
			a, b = b, a
		}
		if !secondaryUniqueJoinColumn(a, left) || !secondaryUniqueJoinColumn(b, right) ||
			!sqlEqualityJoinUsesOneIdentityDomain(a.Typ, b.Typ) ||
			!secondaryUniqueJoinEqualityOverload(fn) {
			return false
		}
		if _, exists := positions[rightRef.Col.ColPos]; exists {
			return false
		}
		positions[rightRef.Col.ColPos] = struct{}{}
	}
	return slices.ContainsFunc(right.TableDef.Indexes, func(index *plan.IndexDef) bool {
		if len(index.GetParts()) != len(positions) {
			return false
		}
		key, ok := sqlEqualityCompatibleNonNullUniqueIndexColumnPositions(right.TableDef, index)
		if !ok {
			return false
		}
		for _, pos := range key {
			if _, ok := positions[pos]; !ok {
				return false
			}
		}
		return true
	})
}

func secondaryUniqueJoinPlainFunction(fn *plan.Function) bool {
	return fn != nil && fn.Func != nil && fn.AggConfig == nil && fn.RoutineCall == nil &&
		len(fn.ReturnTypes) == 0 && fn.ValueIndex == 0
}

func secondaryUniqueJoinEqualityOverload(fn *plan.Function) bool {
	left, leftErr := types.TypeFromPlan(fn.Args[0].Typ)
	right, rightErr := types.TypeFromPlan(fn.Args[1].Typ)
	if leftErr != nil || rightErr != nil {
		return false
	}
	resolved, ok := function.GetFunctionByNameWithoutError("=", []types.Type{left, right})
	_, casts := resolved.ShouldDoImplicitTypeCast()
	return ok && !casts && fn.Func.Obj == resolved.GetEncodedOverloadID()
}
