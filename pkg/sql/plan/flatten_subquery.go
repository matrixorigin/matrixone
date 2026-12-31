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
	"bytes"
	"math"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// newSubqueryBoolConst keeps planner annotations query-local. ReCalcNodeStats
// writes Expr.Ndv, so sharing a package-level literal races across builders.
func newSubqueryBoolConst(value bool) *plan.Expr {
	return makePlan2BoolConstExprWithType(value)
}

func (builder *QueryBuilder) flattenSubqueries(nodeID int32, expr *plan.Expr, ctx *BindContext) (int32, *plan.Expr, error) {
	return builder.flattenSubqueriesWithContext(nodeID, expr, ctx, false)
}

func (builder *QueryBuilder) flattenFilterSubqueries(nodeID int32, expr *plan.Expr, ctx *BindContext) (int32, *plan.Expr, error) {
	return builder.flattenFilterSubqueriesGuarded(nodeID, expr, ctx, false)
}

func (builder *QueryBuilder) flattenFilterSubqueriesGuarded(
	nodeID int32, expr *plan.Expr, ctx *BindContext, guarded bool,
) (int32, *plan.Expr, error) {
	// Only the conjunct itself consumes TRUE. NULL rejection through a scalar
	// function is insufficient (for example NOT(IN) also observes FALSE).
	if sub := expr.GetSub(); sub != nil {
		consumer := existentialFilterTrue
		if sub.Typ == plan.SubqueryRef_NOT_EXISTS {
			consumer = existentialNegatedFilter
		}
		return builder.flattenSubqueriesWithConsumerGuarded(nodeID, expr, ctx, true, consumer, guarded)
	}
	if f := expr.GetF(); f != nil && f.Func.ObjName == "not" && len(f.Args) == 1 {
		if sub := f.Args[0].GetSub(); sub != nil && sub.Typ == plan.SubqueryRef_EXISTS {
			return builder.flattenSubqueriesWithConsumerGuarded(nodeID, expr, ctx, true, existentialNegatedFilter, guarded)
		}
	}
	return builder.flattenSubqueriesWithConsumerGuarded(nodeID, expr, ctx, true, existentialIneligible, guarded)
}

// flattenOuterJoinConditionSubqueries decorrelates each subquery against the
// one JOIN input it references, then leaves the rewritten boolean expression
// in the outer join's OnList.  Decorating an input with SINGLE/LEFT/MARK joins
// is row preserving; applying a FILTER above the outer join is not, because it
// would discard the NULL-extended row when every candidate fails the original
// ON predicate.
//
// A subquery that references both inputs cannot be placed below either input
// without first assigning a stable identity to every candidate pair.  Keep
// rejecting that shape instead of silently changing outer-join semantics.
func (builder *QueryBuilder) flattenOuterJoinConditionSubqueries(
	leftID, rightID int32,
	expr *plan.Expr,
	leftCtx, rightCtx *BindContext,
	leftTags, rightTags map[int32]bool,
	defaultSide int8,
	nullResultRejected, guarded bool,
) (int32, int32, *plan.Expr, error) {
	var err error

	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_F:
		childNullResultRejected := nullResultRejected && nullPropagatesThroughDeepScalarConsumer(exprImpl.F.Func)
		childGuarded := guarded || conditionallyEvaluatesScalarArgument(exprImpl.F.Func)
		for i, arg := range exprImpl.F.Args {
			leftID, rightID, exprImpl.F.Args[i], err = builder.flattenOuterJoinConditionSubqueries(
				leftID, rightID, arg, leftCtx, rightCtx, leftTags, rightTags, defaultSide, childNullResultRejected, childGuarded)
			if err != nil {
				return 0, 0, nil, err
			}
		}

	case *plan.Expr_List:
		for i, item := range exprImpl.List.List {
			leftID, rightID, exprImpl.List.List[i], err = builder.flattenOuterJoinConditionSubqueries(
				leftID, rightID, item, leftCtx, rightCtx, leftTags, rightTags, defaultSide, nullResultRejected, true)
			if err != nil {
				return 0, 0, nil, err
			}
		}

	case *plan.Expr_Sub:
		side := builder.outerJoinSubqueryInputSide(exprImpl.Sub, leftTags, rightTags)
		if side&JoinSideOuter != 0 || side&JoinSideBoth == JoinSideBoth || builder.subqueryNeedsDependent(exprImpl.Sub) {
			bound, bindErr := builder.bindDependentJoinCondition(expr)
			return leftID, rightID, bound, bindErr
		}
		if side&JoinSideOuter != 0 {
			return 0, 0, nil, moerr.NewNYI(
				builder.GetContext(),
				"deeply correlated subquery in outer JOIN condition",
			)
		}
		switch side & JoinSideBoth {
		case JoinSideNone:
			side = defaultSide
		case JoinSideBoth:
			return 0, 0, nil, moerr.NewNYI(
				builder.GetContext(),
				"subquery in outer JOIN condition referencing both join inputs",
			)
		}

		if side&JoinSideLeft != 0 {
			leftID, expr, err = builder.flattenSubqueryWithConsumer(leftID, exprImpl.Sub, leftCtx, nullResultRejected, existentialIneligible, guarded)
		} else {
			rightID, expr, err = builder.flattenSubqueryWithConsumer(rightID, exprImpl.Sub, rightCtx, nullResultRejected, existentialIneligible, guarded)
		}
	}

	return leftID, rightID, expr, err
}

// outerJoinSubqueryInputSide reports which immediate JOIN input supplies the
// values consumed while flattenSubquery executes.  Correlated references live
// in the subquery plan; quantified subqueries also keep their left operand in
// SubqueryRef.Child, where the outer references are ordinary ColRefs.
func (builder *QueryBuilder) outerJoinSubqueryInputSide(
	subquery *plan.SubqueryRef,
	leftTags, rightTags map[int32]bool,
) int8 {
	if subquery == nil {
		return JoinSideBoth
	}

	side := outerJoinExprInputSide(subquery.Child, leftTags, rightTags, true)
	visited := make(map[int32]struct{})

	var visitNode func(int32)
	visitNode = func(nodeID int32) {
		if nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) {
			side |= JoinSideBoth
			return
		}
		if _, ok := visited[nodeID]; ok {
			return
		}
		visited[nodeID] = struct{}{}

		node := builder.qry.Nodes[nodeID]
		for _, childID := range node.Children {
			visitNode(childID)
		}

		visitExpr := func(expr *plan.Expr) {
			side |= outerJoinExprInputSide(expr, leftTags, rightTags, false)
		}
		visitExprList := func(exprs []*plan.Expr) {
			for _, expr := range exprs {
				visitExpr(expr)
			}
		}

		visitExpr(node.Limit)
		visitExpr(node.Offset)
		visitExpr(node.Interval)
		visitExpr(node.Sliding)
		visitExpr(node.Timestamp)
		visitExpr(node.WEnd)
		visitExprList(node.OnList)
		visitExprList(node.FilterList)
		visitExprList(node.ProjectList)
		visitExprList(node.GroupBy)
		visitExprList(node.AggList)
		visitExprList(node.WinSpecList)
		visitExprList(node.TblFuncExprList)
		visitExprList(node.BlockFilterList)
		visitExprList(node.FillVal)
		visitExprList(node.OnUpdateExprs)
		visitExprList(node.TimeWindowPartitionBy)
		for _, orderBy := range node.OrderBy {
			visitExpr(orderBy.Expr)
		}
		if param := node.IndexReaderParam; param != nil {
			visitExpr(param.Limit)
			for _, orderBy := range param.OrderBy {
				visitExpr(orderBy.Expr)
			}
			if param.DistRange != nil {
				visitExpr(param.DistRange.LowerBound)
				visitExpr(param.DistRange.UpperBound)
			}
		}
	}

	visitNode(subquery.NodeId)
	return side
}

func outerJoinExprInputSide(
	expr *plan.Expr,
	leftTags, rightTags map[int32]bool,
	includeCols bool,
) int8 {
	if expr == nil {
		return JoinSideNone
	}

	var side int8
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_Col:
		if includeCols {
			side |= outerJoinTagInputSide(exprImpl.Col.RelPos, leftTags, rightTags)
		}
	case *plan.Expr_Corr:
		if exprImpl.Corr.Depth == 1 {
			side |= outerJoinTagInputSide(exprImpl.Corr.RelPos, leftTags, rightTags)
		} else {
			// The correlation belongs to an enclosing query block, so neither
			// immediate JOIN input can host the decorrelation safely.
			side |= JoinSideOuter
		}
	case *plan.Expr_F:
		for _, arg := range exprImpl.F.Args {
			side |= outerJoinExprInputSide(arg, leftTags, rightTags, includeCols)
		}
	case *plan.Expr_Lit:
		side |= outerJoinExprInputSide(exprImpl.Lit.Src, leftTags, rightTags, includeCols)
	case *plan.Expr_List:
		for _, item := range exprImpl.List.List {
			side |= outerJoinExprInputSide(item, leftTags, rightTags, includeCols)
		}
	case *plan.Expr_Sub:
		if exprImpl.Sub != nil {
			side |= outerJoinExprInputSide(exprImpl.Sub.Child, leftTags, rightTags, includeCols)
		}
	case *plan.Expr_W:
		side |= outerJoinExprInputSide(exprImpl.W.WindowFunc, leftTags, rightTags, includeCols)
		for _, item := range exprImpl.W.PartitionBy {
			side |= outerJoinExprInputSide(item, leftTags, rightTags, includeCols)
		}
		for _, orderBy := range exprImpl.W.OrderBy {
			side |= outerJoinExprInputSide(orderBy.Expr, leftTags, rightTags, includeCols)
		}
		if exprImpl.W.Frame != nil {
			if exprImpl.W.Frame.Start != nil {
				side |= outerJoinExprInputSide(exprImpl.W.Frame.Start.Val, leftTags, rightTags, includeCols)
			}
			if exprImpl.W.Frame.End != nil {
				side |= outerJoinExprInputSide(exprImpl.W.Frame.End.Val, leftTags, rightTags, includeCols)
			}
		}
	}
	return side
}

func outerJoinTagInputSide(tag int32, leftTags, rightTags map[int32]bool) int8 {
	var side int8
	if leftTags[tag] {
		side |= JoinSideLeft
	}
	if rightTags[tag] {
		side |= JoinSideRight
	}
	if side == JoinSideNone {
		// An immediate correlation must resolve to one of the two inputs.
		// Treat an unknown tag conservatively as unplaceable.
		side = JoinSideBoth
	}
	return side
}

func (builder *QueryBuilder) flattenSubqueriesWithContext(
	nodeID int32,
	expr *plan.Expr,
	ctx *BindContext,
	nullResultRejected bool,
) (int32, *plan.Expr, error) {
	return builder.flattenSubqueriesWithConsumer(nodeID, expr, ctx, nullResultRejected, existentialIneligible)
}

func (builder *QueryBuilder) flattenSubqueriesWithConsumer(
	nodeID int32, expr *plan.Expr, ctx *BindContext,
	nullResultRejected bool, consumer existentialConsumer,
) (int32, *plan.Expr, error) {
	return builder.flattenSubqueriesWithConsumerGuarded(nodeID, expr, ctx, nullResultRejected, consumer, false)
}

func (builder *QueryBuilder) flattenSubqueriesWithConsumerGuarded(
	nodeID int32, expr *plan.Expr, ctx *BindContext,
	nullResultRejected bool, consumer existentialConsumer, guarded bool,
) (int32, *plan.Expr, error) {
	guarded = guarded || ctx != nil && ctx.outerPaginationPending
	nodeID, expr, _, err := builder.flattenSubqueriesWithConsumerAndChange(nodeID, expr, ctx, nullResultRejected, consumer, guarded, false)
	return nodeID, expr, err
}

func conditionallyEvaluatesScalarArgument(fn *plan.ObjectRef) bool {
	if fn == nil {
		return false
	}
	switch fn.ObjName {
	case "case", "if", "iff", "ifnull", "coalesce", "nullif", "and", "or":
		return true
	default:
		return false
	}
}

func (builder *QueryBuilder) flattenSubqueriesWithConsumerAndChange(
	nodeID int32, expr *plan.Expr, ctx *BindContext,
	nullResultRejected bool, consumer existentialConsumer, guarded, bitCountSource bool,
) (int32, *plan.Expr, bool, error) {
	memoID := expr.AuxId
	if memoID < 0 && ctx != nil && ctx.flattenedVolatileExprs != nil {
		if flattened, ok := ctx.flattenedVolatileExprs[memoID]; ok {
			copy := DeepCopyExpr(flattened)
			copy.AuxId = memoID
			return nodeID, copy, true, nil
		}
	}
	var err error
	affected := false
	// Flattening a scalar subquery can replace the Expr_Sub node with a
	// projected ColRef. Preserve its sparse prepared-expression provenance so
	// execute-time numeric and string-domain rebinding can still recover the
	// parameter's exact protocol domain.
	preparedNumeric := copyPreparedNumericMetadata(expr.GetPreparedNumeric())

	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_F:
		// Function overloads are bound before subqueries are decorrelated.  A
		// scalar aggregate that becomes the nullable side of a LEFT JOIN keeps
		// its SQL data type but can lose its NOT NULL guarantee.  Refresh every
		// enclosing consumer bottom-up so its result nullability still matches
		// the arguments that will reach execution.
		preserveIfNullContract := isIfNullCase(exprImpl.F)
		var scalarBitCountArg *plan.SubqueryRef
		if exprImpl.F.Func.GetObjName() == "bit_count" && len(exprImpl.F.Args) == 1 {
			scalarBitCountArg = exprImpl.F.Args[0].GetSub()
		}
		if consumer == existentialNegatedFilter && len(builder.pendingExistentials) != 0 {
			// The caller admits only the direct NOT(EXISTS) WHERE conjunct.
			sub := *exprImpl.F.Args[0].GetSub()
			if sc := builder.ctxByNode[sub.NodeId]; sc != nil && builder.pendingExistentials[sc.existentialBlock] != nil {
				sub.Typ = plan.SubqueryRef_NOT_EXISTS
				nodeID, expr, err = builder.flattenSubqueryWithConsumer(nodeID, &sub, ctx, nullResultRejected, consumer, guarded)
				affected = true
				break
			}
			// Without a pending region, retain the legacy recursion and
			// the child's memo/metadata restoration as well as the NOT.
		}
		childNullResultRejected := nullResultRejected && nullPropagatesThroughDeepScalarConsumer(exprImpl.F.Func)
		// Any branch may skip a scalar subquery. Producer replay must be
		// total on rows outside the branch's actual evaluation domain.
		childGuarded := guarded || conditionallyEvaluatesScalarArgument(exprImpl.F.Func)
		forwardBitCountSource := false
		if bitCountSource && len(exprImpl.F.Args) == 1 &&
			releasedBitCountFloatOverload(types.T(expr.Typ.Id)) >= 0 {
			id, _ := function.DecodeOverloadID(exprImpl.F.Func.GetObj())
			forwardBitCountSource = id == function.UNARY_PLUS &&
				exprImpl.F.Args[0].Typ.Id == expr.Typ.Id
		}
		for i, arg := range exprImpl.F.Args {
			var childAffected bool
			nodeID, exprImpl.F.Args[i], childAffected, err = builder.flattenSubqueriesWithConsumerAndChange(
				nodeID, arg, ctx, childNullResultRejected, existentialIneligible, childGuarded,
				i == 0 && (scalarBitCountArg != nil || forwardBitCountSource))
			if err != nil {
				return 0, nil, false, err
			}
			affected = affected || childAffected
		}
		if affected && exprImpl.F.Func != nil {
			var lowered *Expr
			if scalarBitCountArg != nil {
				lowered, err = builder.lowerScalarBitCount(ctx, exprImpl.F, scalarBitCountArg)
				if err != nil {
					return 0, nil, false, err
				}
			}
			if lowered != nil {
				expr = lowered
			} else if preserveIfNullContract {
				if !isIfNullCase(exprImpl.F) {
					return 0, nil, false, moerr.NewInternalError(builder.GetContext(),
						"IFNULL expression changed shape while flattening subquery")
				}
				expr.Typ.NotNullable = exprImpl.F.Args[1].Typ.NotNullable || exprImpl.F.Args[2].Typ.NotNullable
			} else {
				expr.Typ.NotNullable = function.DeduceNotNullable(exprImpl.F.Func.Obj, exprImpl.F.Args)
			}
		}

	case *plan.Expr_W:
		// Window arguments and keys consume values over the same input; they
		// do not inherit a filter's NULL rejection or existential policy.
		w := exprImpl.W
		var childAffected bool
		nodeID, w.WindowFunc, childAffected, err = builder.flattenSubqueriesWithConsumerAndChange(
			nodeID, w.WindowFunc, ctx, false, existentialIneligible, guarded, false)
		if err != nil {
			return 0, nil, false, err
		}
		affected = childAffected
		if childAffected {
			expr.Typ = w.WindowFunc.Typ
		}
		for i, key := range w.PartitionBy {
			nodeID, w.PartitionBy[i], childAffected, err = builder.flattenSubqueriesWithConsumerAndChange(
				nodeID, key, ctx, false, existentialIneligible, guarded, false)
			if err != nil {
				return 0, nil, false, err
			}
			affected = affected || childAffected
		}
		for _, order := range w.OrderBy {
			nodeID, order.Expr, childAffected, err = builder.flattenSubqueriesWithConsumerAndChange(
				nodeID, order.Expr, ctx, false, existentialIneligible, guarded, false)
			if err != nil {
				return 0, nil, false, err
			}
			affected = affected || childAffected
		}
		// Frame bounds retain their bind-time constant/parameter contract.

	case *plan.Expr_List:
		for i, item := range exprImpl.List.List {
			// Tuple comparisons are not strictly null-propagating: an earlier
			// unequal field can decide the result before a later NULL field.
			// Flatten a nested scalar without inheriting the enclosing
			// predicate's null-rejection optimization.
			var childAffected bool
			nodeID, exprImpl.List.List[i], childAffected, err = builder.flattenSubqueriesWithConsumerAndChange(
				nodeID, item, ctx, false, existentialIneligible, true, false)
			if err != nil {
				return 0, nil, false, err
			}
			affected = affected || childAffected
		}

	case *plan.Expr_Sub:
		if bitCountSource {
			if value := builder.inlineDeepTablelessScalar(exprImpl.Sub); value != nil {
				expr = value
				affected = true
				break
			}
		}
		nodeID, expr, err = builder.flattenSubqueryWithConsumer(nodeID, exprImpl.Sub, ctx, nullResultRejected, consumer, guarded)
		affected = true
	}
	if err == nil && memoID < 0 && ctx != nil {
		if preparedNumeric != nil {
			expr.PreparedNumeric = copyPreparedNumericMetadata(preparedNumeric)
		}
		expr.AuxId = memoID
		if ctx.flattenedVolatileExprs == nil {
			ctx.flattenedVolatileExprs = make(map[int32]*plan.Expr)
		}
		ctx.flattenedVolatileExprs[memoID] = DeepCopyExpr(expr)
	}
	if err == nil && preparedNumeric != nil {
		expr.PreparedNumeric = copyPreparedNumericMetadata(preparedNumeric)
	}

	return nodeID, expr, affected, err
}

// tablelessProjection identifies the single input row that the subquery
// flattener can replace with its projected expression.
func (builder *QueryBuilder) tablelessProjection(nodeID int32, allowTrueFilter bool) *plan.Node {
	if builder == nil || builder.qry == nil || nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) {
		return nil
	}
	project := builder.qry.Nodes[nodeID]
	if project.NodeType != plan.Node_PROJECT || len(project.Children) != 1 ||
		project.Limit != nil || project.Offset != nil || project.RankOption != nil {
		return nil
	}
	childID := project.Children[0]
	if childID < 0 || int(childID) >= len(builder.qry.Nodes) {
		return nil
	}
	input := builder.qry.Nodes[childID]
	if input.NodeType == plan.Node_FILTER {
		if !allowTrueFilter || input.FilterIsBarrier || len(input.Children) != 1 ||
			input.Limit != nil || input.Offset != nil || input.RankOption != nil || len(project.ProjectList) != 1 {
			return nil
		}
		if int(nodeID) >= len(builder.ctxByNode) {
			return nil
		}
		scope := builder.ctxByNode[nodeID]
		if scope == nil || scope.hasHaving || !slices.Equal(scope.whereFilters, input.FilterList) {
			return nil
		}
		value := project.ProjectList[0]
		if col := value.GetCorr(); col != nil {
			if col.Depth != 1 {
				return nil
			}
		} else if !canReplaySelectorExpr(builder.GetContext(), value) {
			return nil
		}
		for _, filter := range input.FilterList {
			if filter == nil {
				return nil
			}
			lit := filter.GetLit()
			if filter.Typ.Id != int32(types.T_bool) || lit == nil || lit.Isnull || !lit.GetBval() {
				return nil
			}
		}
		childID = input.Children[0]
		if childID < 0 || int(childID) >= len(builder.qry.Nodes) {
			return nil
		}
		input = builder.qry.Nodes[childID]
	}
	if input.NodeType != plan.Node_VALUE_SCAN || input.TableDef != nil ||
		input.Limit != nil || input.Offset != nil || input.RankOption != nil {
		return nil
	}
	return project
}

// A tableless scalar has exactly one row. Rebase a simple deeply correlated
// projection before choosing the dependent-subquery path so its expression
// stays visible to its consumer. More complex plans keep the existing path.
func (builder *QueryBuilder) inlineDeepTablelessScalar(sub *plan.SubqueryRef) *plan.Expr {
	if sub == nil || sub.Typ != plan.SubqueryRef_SCALAR || sub.Child != nil || sub.RowSize != 1 {
		return nil
	}
	project := builder.tablelessProjection(sub.NodeId, false)
	if project == nil || len(project.ProjectList) != 1 || len(project.FilterList) != 0 ||
		builder.dependentRelations[sub.NodeId] || builder.dependentRelations[project.Children[0]] {
		return nil
	}
	input := builder.qry.Nodes[project.Children[0]]
	if input.RowsetData != nil || len(input.FilterList) != 0 {
		return nil
	}
	value := project.ProjectList[0]
	if value == nil || releasedBitCountFloatOverload(types.T(value.Typ.Id)) < 0 {
		return nil
	}
	deep, safe := false, true
	_ = plan.VisitExprTree(value, func(expr *plan.Expr) error {
		if expr.GetPreparedNumeric().GetStringDomainSource() != nil {
			safe = false
		}
		switch node := expr.Expr.(type) {
		case *plan.Expr_Corr:
			if node.Corr == nil || node.Corr.Depth <= 0 {
				safe = false
			} else if node.Corr.Depth > 1 {
				deep = true
			}
		case *plan.Expr_F:
			if !isProvenPureScalarFunction(node.F) {
				safe = false
			}
		case *plan.Expr_Lit:
			if node.Lit == nil || node.Lit.Src != nil {
				safe = false
			}
		case *plan.Expr_P:
			if node.P == nil || node.P.Pos < 0 {
				safe = false
			}
		case *plan.Expr_T:
		default:
			safe = false
		}
		return nil
	})
	if !safe || !deep || containsVolatileFunction(value) {
		return nil
	}
	value, _ = decreaseDepth(DeepCopyExpr(value))
	return value
}

func allowTablelessTrueFilter(sub *plan.SubqueryRef) bool {
	return sub.RowSize == 1 &&
		(sub.Typ == plan.SubqueryRef_SCALAR && sub.Child == nil ||
			sub.Typ == plan.SubqueryRef_IN || sub.Typ == plan.SubqueryRef_ANY && sub.Op == "=")
}

// A MARK join can pull up a filter, but its right input cannot project a
// value from the left row. A tableless projection can be substituted directly.
func (builder *QueryBuilder) quantifiedProjectionNeedsDependent(sub *plan.SubqueryRef) bool {
	if sub.Child == nil || sub.Typ == plan.SubqueryRef_SCALAR || sub.RowSize != 1 {
		return false
	}
	inner := builder.ctxByNode[sub.NodeId]
	// Keep the existing pagination, HAVING and nested-operand checks.
	if inner == nil || !inner.isCorrelated || inner.hasLimitOrOffset || inner.hasHaving || len(inner.projects) == 0 {
		return false
	}
	// ORDER BY may add hidden columns after the visible result.
	return hasCorrCol(inner.projects[0]) && !hasSubquery(sub.Child) &&
		builder.tablelessProjection(sub.NodeId, allowTablelessTrueFilter(sub)) == nil
}

// Check the ordinary lowering rules before a DML guard defers the call.
// The same rules apply to a nested subquery in the comparison operand.
func (builder *QueryBuilder) subqueryInvocationRequired(
	nodeID int32, subquery *plan.SubqueryRef, ctx *BindContext, nullResultRejected, guarded bool,
) (bool, error) {
	// Preserve the deep-correlation proof. Check other aggregate crossings
	// on the original relation before pull-up can change its groups.
	dependent := builder.subqueryNeedsDependent(subquery)
	if dependent {
		dependent = !builder.legacyDeepScalarAggregateSafe(subquery, nullResultRejected)
	} else {
		dependent = builder.existentialAggregateNeedsDependent(subquery) ||
			builder.rangeScalarNeedsDependent(nodeID, subquery, ctx, guarded) ||
			builder.quantifiedProjectionNeedsDependent(subquery) ||
			builder.prepareCorrelatedAggregate(nodeID, subquery, ctx, guarded)
	}
	if !dependent && (ctx == nil || !ctx.icebergMergeClauseActive) &&
		subquery.Typ != plan.SubqueryRef_SCALAR && subquery.Child != nil && hasSubquery(subquery.Child) {
		return false, moerr.NewNotSupported(builder.GetContext(), "a quantified subquery's left operand can't contain subquery")
	}
	return dependent, nil
}

func (builder *QueryBuilder) flattenSubqueryWithConsumer(
	nodeID int32, subquery *plan.SubqueryRef, ctx *BindContext,
	nullResultRejected bool, consumer existentialConsumer, guarded bool,
) (int32, *plan.Expr, error) {
	// Flattening can rewrite a previously classified CTE subtree.
	builder.stableCTERoots = nil
	if subquery.Typ == plan.SubqueryRef_SCALAR && subquery.Child == nil && subquery.RowSize > 1 {
		return 0, nil, moerr.NewInvalidInput(builder.GetContext(), "subquery should return 1 column")
	}

	mergeClause := ctx != nil && ctx.icebergMergeClauseActive
	if mergeClause {
		// Lowering an EXISTS to a mark join would open its source below
		// the winner instead of under the clause's expression guard.
		consumer = existentialIneligible
	}
	if id, expr, handled, err := builder.tryDeepExistential(nodeID, subquery, ctx, consumer); handled {
		return id, expr, err
	}
	dependent, bindErr := builder.subqueryInvocationRequired(nodeID, subquery, ctx, nullResultRejected, guarded)
	if bindErr != nil {
		return 0, nil, bindErr
	}
	var updateSelector *plan.Expr
	var statementOwner *BindContext
	if !dependent && ctx != nil && ctx.joinedUpdate != nil && ctx.joinedUpdate.current != nil {
		dependent, updateSelector = builder.joinedUpdateSubquery(ctx.joinedUpdate.current, subquery, guarded)
		if dependent {
			// Deferring a SET reader must not move its statement's CTE
			// producer into the invocation. validateCTEInvocation proves
			// ownership of the entire publication before sharing it.
			statementOwner = ctx.queryBlockOwner
		}
	}
	if mergeClause {
		dependent = true
		statementOwner = ctx.queryBlockOwner
	}
	rootZeroDependent := builder.scalarRootZeroNeedsDependent(subquery)
	if rootZeroDependent {
		switch builder.zeroScalarPolicy {
		case zeroScalarExecutable, zeroScalarValidateOnly:
			// Validation needs the full query shape for schema and semantic checks.
			dependent = true
		case zeroScalarRetainOnly:
			// This owner preserves authorization metadata without changing the
			// executable plan. Signal that the source closure must survive an
			// outer expression fold, then let the existing scalar path bind it.
			builder.zeroScalarRetentionGeneration++
			rootZeroDependent = false
		default:
			return 0, nil, moerr.NewNYI(builder.GetContext(),
				"correlated scalar LIMIT 0 in a nested query may lose a table dependency")
		}
	}
	if dependent {
		if rootZeroDependent {
			builder.zeroScalarRewriteGeneration++
		}
		if subquery.Child != nil && hasSubquery(subquery.Child) {
			// The left operand has the same demand as the comparison. Hoisting
			// it into a JOIN would evaluate even an unselected CASE branch.
			// IFNULL tests and returns copies of the same source. Bind it
			// once across the operand, including nested tuples and functions.
			scope := guardedSubqueryScope{memo: make(map[int32]*plan.Expr)}
			if statementOwner != nil && !mergeClause {
				scope.updateCtx, scope.outerID = ctx, nodeID
			}
			var err error
			subquery.Child, err = builder.bindGuardedSubqueries(subquery.Child, true, scope)
			if err != nil {
				return 0, nil, err
			}
		}
		var domain *localCTEDomain
		if !mergeClause && !rootZeroDependent {
			domain = builder.rankingDomain(nodeID, subquery, ctx)
		}
		bound, err := builder.bindDependentSubquery(subquery, statementOwner)
		if err == nil && domain != nil {
			return domain.rankDistinct(bound)
		}
		if err == nil && rootZeroDependent {
			if bound.GetDependent() == nil {
				return 0, nil, moerr.NewInternalError(builder.GetContext(), "missing root-zero dependent program")
			}
			if builder.zeroScalarPrograms == nil {
				builder.zeroScalarPrograms = make(map[uint32]struct{})
			}
			builder.zeroScalarPrograms[bound.GetDependent().ProgramId] = struct{}{}
		}
		return nodeID, bound, err
	}
	if subquery.Child != nil && hasSubquery(subquery.Child) {
		var err error
		nodeID, subquery.Child, err = builder.flattenSubqueriesWithContext(nodeID, subquery.Child, ctx, false)
		if err != nil {
			return 0, nil, err
		}
	}

	subID := subquery.NodeId
	subCtx := builder.ctxByNode[subID]
	var scalarMatches []*plan.Expr
	var scalarOuterResults []*plan.Expr
	var scalarExistential bool
	var scalarPerOuterOrderKey *plan.Expr
	var scalarProjectionStatus scalarProjectionNormalization
	var err error
	subID, err = builder.parameterizeLocalCTEs(nodeID, subID, ctx, subquery.Typ, guarded)
	if err != nil {
		// parameterizeLocalCTEs completes all read-only admission before it
		// rewrites any node. Its rejected replay shapes retain their original
		// lexical plan and can therefore use invocation-local execution.
		if moerr.IsMoErrCode(err, moerr.ErrNYI) {
			bound, bindErr := builder.bindDependentSubquery(subquery)
			return nodeID, bound, bindErr
		}
		return 0, nil, err
	}
	if subquery.Typ != plan.SubqueryRef_SCALAR && builder.hasCorrelatedLocalCTEHaving(subID) {
		return 0, nil, moerr.NewNYI(builder.GetContext(), "correlated local CTE: non-scalar HAVING")
	}
	var localCTEHaving *plan.Expr
	if subquery.Typ == plan.SubqueryRef_SCALAR && subquery.Child == nil {
		if group := builder.singletonScalarTextGroup(subID); group != nil {
			replaceEffectlessAggWithProject(group, group.GroupBy)
		}
		localCTEHaving, err = builder.detachCorrelatedCountHaving(subID, subCtx)
		if err != nil {
			return 0, nil, err
		}
	}

	// A tableless projection can be substituted without changing row count.
	subNode := builder.qry.Nodes[subID]
	if builder.tablelessProjection(subID, allowTablelessTrueFilter(subquery)) != nil {
		switch subquery.Typ {
		case plan.SubqueryRef_SCALAR:
			if subquery.Child != nil {
				newExpr, err := builder.generateRowComparison(subquery.Op, subquery.Child, subCtx, true, true)
				return nodeID, newExpr, err
			}
			newProj, _ := decreaseDepth(subNode.ProjectList[0])
			return nodeID, newProj, nil

		case plan.SubqueryRef_EXISTS:
			return nodeID, newSubqueryBoolConst(true), nil

		case plan.SubqueryRef_NOT_EXISTS:
			return nodeID, newSubqueryBoolConst(false), nil

		case plan.SubqueryRef_IN:
			newExpr, err := builder.generateRowComparison("=", subquery.Child, subCtx, true, false)
			if err != nil {
				return 0, nil, err
			}

			return nodeID, newExpr, nil

		case plan.SubqueryRef_NOT_IN:
			newExpr, err := builder.generateRowComparison("<>", subquery.Child, subCtx, true, false)
			if err != nil {
				return 0, nil, err
			}

			return nodeID, newExpr, nil

		case plan.SubqueryRef_ANY, plan.SubqueryRef_ALL:
			newExpr, err := builder.generateRowComparison(subquery.Op, subquery.Child, subCtx, true, false)
			if err != nil {
				return 0, nil, err
			}

			return nodeID, newExpr, nil

		default:
			return 0, nil, moerr.NewNotSupportedf(builder.GetContext(), "%s subquery not supported", subquery.Typ.String())
		}
	}

	if subquery.Typ == plan.SubqueryRef_SCALAR {
		subID, scalarMatches, scalarOuterResults, scalarExistential, scalarPerOuterOrderKey, scalarProjectionStatus =
			builder.normalizeCorrelatedScalarProjection(subID, subCtx)
		if scalarProjectionStatus == scalarProjectionUnsafe {
			return 0, nil, moerr.NewNYI(builder.GetContext(),
				"wrapped correlated scalar projection cannot be safely decorrelated")
		}
	}
	var aggregateSpine []*plan.Node
	var aggregateSpineCandidate bool
	var preserveAggregateSpine bool
	var aggregateSuppression aggregateSpineSuppression
	var originalEmpty *aggregateSpineEmptyResult
	if subquery.Typ == plan.SubqueryRef_SCALAR {
		aggregateSpine, aggregateSpineCandidate, preserveAggregateSpine, aggregateSuppression, originalEmpty =
			builder.traceCorrelatedAggregateSpine(subID, subCtx)
	}

	// Capture pagination before it is rewritten into a per-identity window.
	aggregateRowUnsafe, aggregateRowDeleted := false, false
	if subquery.Typ == plan.SubqueryRef_SCALAR && len(subCtx.aggregates) > 0 {
		aggregateRowUnsafe, aggregateRowDeleted = builder.scalarAggregatePagination(subID)
	}
	var correlatedHaving []*plan.Expr
	if subquery.Typ == plan.SubqueryRef_SCALAR && subquery.Child != nil {
		correlatedHaving, err = builder.takeCorrelatedScalarAggregateHaving(subID, subCtx)
		if err != nil {
			return 0, nil, err
		}
	}

	// Only aggregates crossed by a pulled correlated predicate own this
	// decorrelation. An independent aggregate elsewhere in the subquery must
	// not turn a previously supported scalar expression into NYI.
	var crossedAggregate bool
	paginationWindowID := int32(-1)
	subID, preds, err := builder.pullupCorrelatedPredicates(
		subID, subCtx, subquery.Typ, true, &crossedAggregate, &paginationWindowID)
	if err != nil {
		return 0, nil, err
	}
	wrappedAggregate := subquery.Typ == plan.SubqueryRef_SCALAR && crossedAggregate &&
		(aggregateSpineCandidate || preserveAggregateSpine || len(subCtx.aggregates) == 0 && aggregateSuppression == aggregateSpineUnsuppressed)
	_, equalityPartition := correlatedPaginationPartitionKeys(preds)
	deepCorrelation := false
	for _, pred := range preds {
		if !allCorrColsAtDepthOne(pred) {
			deepCorrelation = true
			break
		}
	}
	rangePredicate := len(preds) > 0 && !equalityPartition && !deepCorrelation
	// A range predicate cannot define one inner aggregate group per outer row.
	// Reaggregate the raw matching rows instead; never feed its grouped output
	// into the equality empty-row reconstruction.
	if subquery.Typ == plan.SubqueryRef_SCALAR {
		if rangePredicate && localCTEHaving != nil {
			return 0, nil, moerr.NewNYI(builder.GetContext(),
				"correlated local CTE HAVING with non-equality input predicates cannot be safely decorrelated")
		}
		if rangePredicate && crossedAggregate && aggregateSuppression == aggregateSpineGrouped {
			return 0, nil, moerr.NewNYI(builder.GetContext(),
				"non-equality correlated grouped aggregate cannot be safely decorrelated")
		}
		if deepCorrelation && crossedAggregate {
			// A deep scalar may pass its predicate to an enclosing EXISTS. That
			// consumer cannot reaggregate range matches after the inner AGG has
			// already been split by its grouping key. Normalize correlation
			// depths for the proof without erasing predicates on the parent scope.
			// A deeper outer-only predicate adds no aggregate grouping key; an
			// inner-dependent one needs a rewrite beyond this scalar route.
			conjuncts := splitPlanConjunctions(preds)
			partitionPreds := make([]*plan.Expr, len(conjuncts))
			validDepth := true
			for i, pred := range conjuncts {
				innerDependent := exprHasColRef(pred) || containsVolatileFunction(pred)
				partitionPreds[i] = DeepCopyExpr(pred)
				_ = plan.VisitExprTree(partitionPreds[i], func(expr *plan.Expr) error {
					if corr := expr.GetCorr(); corr != nil {
						validDepth = validDepth && corr.Depth >= 1 && (corr.Depth <= 2 || !innerDependent)
						corr.Depth = 1
					}
					return nil
				})
			}
			_, equality := correlatedPaginationPartitionKeys(partitionPreds)
			if !validDepth || !equality {
				return 0, nil, moerr.NewNYI(builder.GetContext(),
					"deep non-equality correlated aggregate cannot be safely decorrelated")
			}
		}
		if rangePredicate && !wrappedAggregate && len(subCtx.aggregates) > 0 {
			if len(correlatedHaving) > 0 {
				return 0, nil, moerr.NewNYI(builder.GetContext(),
					"correlated scalar HAVING with non-equality input predicates cannot be safely decorrelated")
			}
			id, result, err := builder.flattenScalarSubqueryWithNonEqAgg(nodeID, subID, subCtx, preds, ctx, subquery, nil)
			if err == nil && !guarded && subquery.Child == nil && len(ctx.whereFilters) == 0 &&
				result.GetCol() != nil && len(builder.qry.Nodes[id].AggList) == 1 {
				builder.rangeScalarDedupCandidates = append(builder.rangeScalarDedupCandidates, id)
			}
			return id, result, err
		}
		if rangePredicate && wrappedAggregate {
			if len(correlatedHaving) > 0 {
				return 0, nil, moerr.NewNYI(builder.GetContext(),
					"correlated scalar HAVING with non-equality input predicates cannot be safely decorrelated")
			}
			wrappedAgg := scalarAggregateProjectionFromSpine(aggregateSpine, 0)
			if wrappedAgg == nil {
				return 0, nil, moerr.NewNYI(builder.GetContext(),
					"non-equality correlated aggregate behind a non-transparent projection")
			}
			if subquery.Child != nil {
				return 0, nil, moerr.NewNYI(builder.GetContext(),
					"row comparison with a wrapped non-equality correlated aggregate")
			}
			return builder.flattenScalarSubqueryWithNonEqAgg(nodeID, subID, subCtx, preds, ctx, subquery, wrappedAgg)
		}
		if wrappedAggregate && !deepCorrelation && (!equalityPartition || aggregateSpineCandidate && aggregateSpine == nil ||
			!aggregateSpineCandidate && !preserveAggregateSpine) {
			return 0, nil, moerr.NewNYI(builder.GetContext(),
				"correlated aggregate spine cannot preserve empty-input rows")
		}
	}

	filterPreds, joinPreds := decreaseDepthAndDispatch(preds)
	if wrappedAggregate && aggregateSpineCandidate && len(filterPreds) > 0 {
		return 0, nil, moerr.NewNYI(builder.GetContext(),
			"deep correlated aggregate spine cannot preserve empty-input rows")
	}
	if len(correlatedHaving) > 0 {
		if len(filterPreds) > 0 {
			return 0, nil, moerr.NewNYI(builder.GetContext(),
				"correlated scalar HAVING with deep input predicates cannot be safely decorrelated")
		}
		if len(joinPreds) == 0 {
			joinPreds = append(joinPreds, newSubqueryBoolConst(true))
		}
	}
	if subquery.Typ == plan.SubqueryRef_SCALAR && len(subCtx.aggregates) > 0 && !aggregateSpineCandidate {
		builder.pushdownScalarAggregateKeys(subID, joinPreds, ctx)
	}

	if len(filterPreds) > 0 {
		deepScalarAggregate := subquery.Typ == plan.SubqueryRef_SCALAR &&
			subCtx.hasSingleRow && len(subCtx.groups) == 0 && len(subCtx.aggregates) > 0 &&
			scalarAggregateResultReturnsNullOnEmpty(subCtx) && nullResultRejected &&
			builder.scalarAggregatePlanSupportsDeepCorrelation(subID, subCtx.aggregateTag)
		if !deepScalarAggregate && !canPullupDeepCorrelatedPredicates(subquery.Typ) {
			return 0, nil, moerr.NewNYIf(builder.GetContext(), "correlated columns in %s subquery deeper than 1 level will be supported in future version", subquery.Typ.String())
		}
		// MARK JOIN only exposes its marker, so a predicate that still refers
		// to the inner relation cannot be moved above it.  A scalar aggregate
		// is different: pulling the predicate through the aggregate has already
		// turned its inner columns into grouping keys, and LEFT JOIN preserves
		// those keys so the enclosing subquery can pull them up again.
		if !deepScalarAggregate && builder.hasInnerColumnInDeepCorrelatedFilters(subID, filterPreds) {
			return 0, nil, moerr.NewNYIf(builder.GetContext(), "deep correlated predicate containing inner columns cannot be pulled above mark join")
		}
	}

	switch subquery.Typ {
	case plan.SubqueryRef_SCALAR:
		var rewriteCount bool
		// Preserve the legacy COUNT fallback for plan shapes that cannot use the
		// more precise empty-input projection reconstruction below.
		if len(joinPreds) > 0 && !aggregateRowUnsafe && len(subCtx.groups) == 0 && len(subCtx.results) == 1 &&
			builder.findAggrCount(subCtx.aggregates) {
			// An implicit single-group COUNT produces zero on empty input.
			// Follow identity projections through ordering/duplicate wrappers;
			// inspecting only the top tag loses valid COUNT results. Explicit
			// GROUP BY and window results must not inherit the fallback.
			rewriteCount = builder.directScalarCountResult(subID, subCtx.results[0], subCtx.aggregateTag)
		}
		if scalarExistential {
			if len(joinPreds) == 0 {
				joinPreds = append(joinPreds, newSubqueryBoolConst(true))
			}
			var retExpr *plan.Expr
			nodeID, retExpr, err = builder.insertMarkJoin(nodeID, subID, joinPreds, nil, false, ctx)
			if err != nil {
				return 0, nil, err
			}
			if len(filterPreds) > 0 {
				nodeID = builder.appendNode(&plan.Node{
					NodeType:   plan.Node_FILTER,
					Children:   []int32{nodeID},
					FilterList: filterPreds,
				}, ctx)
			}
			if subquery.Child != nil {
				projects, err := builder.finalizeCorrelatedScalarProjections(
					subCtx, scalarMatches, scalarOuterResults, retExpr)
				if err != nil {
					return 0, nil, err
				}
				newExpr, err := builder.generateRowComparisonWithProjects(subquery.Op, subquery.Child, projects, true)
				return nodeID, newExpr, err
			}
			retExpr, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "case", []*plan.Expr{
				retExpr,
				scalarOuterResults[0],
				makePlan2NullConstExprWithType(),
			})
			return nodeID, retExpr, err
		}

		joinType := plan.Node_SINGLE
		var perOuterLimitKey *plan.Expr
		if scalarPerOuterOrderKey != nil {
			if len(filterPreds) > 0 {
				return 0, nil, moerr.NewNYI(builder.GetContext(),
					"wrapped correlated LIMIT with deep correlated predicates")
			}
			perOuterLimitKey = builder.correlatedScalarOuterRowID(nodeID, ctx)
			if perOuterLimitKey == nil {
				return 0, nil, moerr.NewNYI(builder.GetContext(),
					"wrapped correlated LIMIT on an outer input without a stable row identity")
			}
			joinType = plan.Node_LEFT
			if len(joinPreds) == 0 {
				joinPreds = append(joinPreds, newSubqueryBoolConst(true))
			}
		} else if len(aggregateSpine) == 0 &&
			(subCtx.hasSingleRow || aggregateSpineCandidate && len(joinPreds) > 0) {
			joinType = plan.Node_LEFT
		}

		// A rank-filtered aggregate spine can delete the result row.
		// Do not infer an empty-input reconstruction from a successful
		// projection rewrite when the upstream spine proof is incomplete.
		if wrappedAggregate && preserveAggregateSpine && !aggregateSpineCandidate &&
			builder.findAggrCount(subCtx.aggregates) &&
			builder.qry.Nodes[subID].NodeType == plan.Node_WINDOW && len(builder.qry.Nodes[subID].FilterList) > 0 {
			return 0, nil, moerr.NewNYI(builder.GetContext(),
				"correlated aggregate spine cannot preserve empty-input rows")
		}
		var postJoinProjections []*plan.Expr
		var finalizeProjection bool
		if !aggregateRowUnsafe {
			if crossedAggregate && aggregateSpineCandidate && len(aggregateSpine) > 0 && len(joinPreds) > 0 {
				subID, postJoinProjections, err = builder.prepareCorrelatedAggregateSpine(
					aggregateSpine, subCtx.results, joinPreds)
				finalizeProjection = err == nil
			} else if subquery.Child == nil && !(wrappedAggregate && preserveAggregateSpine) {
				var postJoinProjection *plan.Expr
				postJoinProjection, finalizeProjection, err =
					builder.prepareScalarValueAggregateProjection(subID, subCtx, joinPreds)
				if finalizeProjection {
					postJoinProjections = []*plan.Expr{postJoinProjection}
				} else if localCTEHaving == nil {
					// The row-scalar reconstruction also handles a non-correlated
					// HAVING filter; the transparent-wrapper path above does not.
					subID, postJoinProjections, finalizeProjection, err =
						builder.prepareCorrelatedScalarAggregatePostJoinProjection(
							subID, subCtx, joinPreds, nil, false)
				}
			} else {
				subID, postJoinProjections, finalizeProjection, err = builder.prepareCorrelatedScalarAggregatePostJoinProjection(
					subID, subCtx, joinPreds, correlatedHaving, subquery.Child != nil)
			}
		}
		if err != nil {
			return nodeID, nil, err
		}
		// The old plan has no equality group on an empty match. Compare its
		// actual final result with the original scalar, including COUNT's
		// NULL-to-zero fallback, before preserving this plan.
		if preserveAggregateSpine && crossedAggregate && !builder.aggregateSpineLegacyEquivalent(
			originalEmpty, subCtx, rewriteCount, finalizeProjection, postJoinProjections,
			subquery.Child != nil, len(scalarOuterResults) > 0) {
			return 0, nil, moerr.NewNYI(builder.GetContext(),
				"correlated aggregate spine cannot preserve empty-input rows")
		}
		if len(correlatedHaving) > 0 && !finalizeProjection {
			return 0, nil, moerr.NewNYI(builder.GetContext(),
				"correlated scalar HAVING cannot be safely reconstructed after the join")
		}
		if scalarProjectionStatus == scalarProjectionAggregatePending && !finalizeProjection {
			return 0, nil, moerr.NewNYI(builder.GetContext(),
				"wrapped correlated aggregate projection cannot be safely decorrelated")
		}
		if subquery.Child != nil && subCtx.hasSingleRow && len(subCtx.groups) == 0 &&
			len(subCtx.aggregates) > 0 && len(joinPreds) > 0 && !finalizeProjection {
			return 0, nil, moerr.NewNYI(builder.GetContext(),
				"correlated aggregate row result cannot be safely decorrelated")
		}

		if updateSelector != nil && joinType == plan.Node_SINGLE {
			joinPreds = append(joinPreds, DeepCopyExpr(updateSelector))
		}
		nodeID = builder.appendNode(&plan.Node{
			NodeType: plan.Node_JOIN,
			Children: []int32{nodeID, subID},
			JoinType: joinType,
			OnList:   joinPreds,
			SpillMem: builder.joinSpillMem,
		}, ctx)
		if scalarPerOuterOrderKey != nil {
			nodeID, err = builder.appendPerOuterLimitOne(
				nodeID, perOuterLimitKey, scalarPerOuterOrderKey, ctx)
			if err != nil {
				return 0, nil, err
			}
		}

		if len(filterPreds) > 0 {
			nodeID = builder.appendNode(&plan.Node{
				NodeType:   plan.Node_FILTER,
				Children:   []int32{nodeID},
				FilterList: filterPreds,
			}, ctx)
		}
		// Explicit grouping emits no group for a missing match. An implicit
		// aggregate still emits one row over empty input unless pagination
		// removes that row.
		guardPagination := subID == paginationWindowID &&
			(!crossedAggregate || len(subCtx.groups) != 0 || aggregateRowDeleted)
		guardGrouped := len(subCtx.groups) > 0 && len(joinPreds) > 0
		if guardGrouped && subCtx.sampleFunc.hasSampleFunc {
			// SAMPLE has no aggregate slot for MIN(1). Keep computed outputs
			// below the scalar join so a missing sample null-extends them.
			if builder.scalarSampleProjects == nil {
				builder.scalarSampleProjects = make(map[int32]struct{})
			}
			builder.scalarSampleProjects[subCtx.projectTag] = struct{}{}
			guardGrouped = false
		}
		if subquery.Child != nil {
			if finalizeProjection {
				newExpr, err := builder.generateRowComparisonWithProjects(
					subquery.Op, subquery.Child, postJoinProjections, true)
				if err != nil {
					return 0, nil, err
				}
				// This comparison consumes synthesized post-join aggregate values.
				// Keep its tuple conjunction as one predicate so filter pushdown
				// cannot move an individual aggregate comparison below the LEFT
				// join and change the empty-input semantics. Double negation is a
				// three-valued boolean identity and acts only as that boundary.
				newExpr, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "not", []*plan.Expr{newExpr})
				if err != nil {
					return 0, nil, err
				}
				newExpr, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "not", []*plan.Expr{newExpr})
				return nodeID, newExpr, err
			}
			projects, err := builder.finalizeCorrelatedScalarProjections(
				subCtx, scalarMatches, scalarOuterResults, nil)
			if err != nil {
				return 0, nil, err
			}
			if guardPagination || guardGrouped {
				if err = builder.guardCorrelatedScalarResults(subID, subCtx.aggregateTag, projects, joinPreds, guardPagination); err != nil {
					return 0, nil, err
				}
			}
			newExpr, err := builder.generateRowComparisonWithProjects(subquery.Op, subquery.Child, projects, true)
			return nodeID, newExpr, err
		}

		var retExpr *plan.Expr
		if len(scalarMatches) > 0 {
			retExpr = scalarMatches[0]
		}
		if finalizeProjection {
			if len(postJoinProjections) != 1 {
				return 0, nil, moerr.NewInternalError(builder.GetContext(),
					"scalar aggregate projection must return exactly one column")
			}
			retExpr = postJoinProjections[0]
		} else if retExpr == nil {
			retExpr = GetColExpr(subCtx.results[0].Typ, subCtx.topTag(), 0)
			retExpr.Typ.NotNullable = false // the scalar join can have no matching row
			if guardPagination || guardGrouped {
				projects := []*plan.Expr{retExpr}
				if err = builder.guardCorrelatedScalarResults(subID, subCtx.aggregateTag, projects, joinPreds, guardPagination); err != nil {
					return 0, nil, err
				}
				retExpr = projects[0]
			}
		}
		if len(scalarOuterResults) > 0 && scalarOuterResults[0] != nil {
			retExpr, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "case", []*plan.Expr{
				retExpr,
				scalarOuterResults[0],
				makePlan2NullConstExprWithType(),
			})
			if err != nil {
				return 0, nil, err
			}
		}
		if !finalizeProjection && rewriteCount {
			argsType := make([]types.Type, 1)
			argsType[0] = makeTypeByPlan2Expr(retExpr)
			fGet, err := function.GetFunctionByName(builder.GetContext(), "isnull", argsType)
			if err != nil {
				return nodeID, retExpr, err
			}
			funcID, returnType := fGet.GetEncodedOverloadID(), fGet.GetReturnType()
			isNullExpr := &Expr{
				Expr: &plan.Expr_F{
					F: &plan.Function{
						Func: getFunctionObjRef(funcID, "isnull"),
						Args: []*Expr{retExpr},
					},
				},
				Typ: makePlan2Type(&returnType),
			}
			zeroExpr := makePlan2Int64ConstExprWithType(0)
			argsType = make([]types.Type, 3)
			argsType[0] = makeTypeByPlan2Expr(isNullExpr)
			argsType[1] = makeTypeByPlan2Expr(zeroExpr)
			argsType[2] = makeTypeByPlan2Expr(retExpr)
			fGet, err = function.GetFunctionByName(builder.GetContext(), "case", argsType)
			if err != nil {
				return nodeID, retExpr, nil
			}
			funcID, returnType = fGet.GetEncodedOverloadID(), fGet.GetReturnType()
			retExpr = &Expr{
				Expr: &plan.Expr_F{
					F: &plan.Function{
						Func: getFunctionObjRef(funcID, "case"),
						Args: []*Expr{isNullExpr, zeroExpr, DeepCopyExpr(retExpr)},
					},
				},
				Typ: makePlan2Type(&returnType),
			}
		}
		if localCTEHaving != nil && !aggregateRowDeleted {
			if !finalizeProjection && !rewriteCount {
				return 0, nil, moerr.NewNYI(builder.GetContext(),
					"correlated COUNT HAVING without a proven raw COUNT result")
			}
			havingCount := retExpr
			if finalizeProjection {
				if len(subCtx.aggregates) != 1 || subCtx.aggregates[0].GetF() == nil ||
					subCtx.aggregates[0].GetF().Func == nil {
					return 0, nil, moerr.NewNYI(builder.GetContext(), "correlated COUNT HAVING aggregate projection")
				}
				rawCount := GetColExpr(subCtx.aggregates[0].Typ, subCtx.topTag(), 0)
				rawCount.Typ.NotNullable = false
				havingCount, err = builder.restoreAggregateEmptyResult(
					rawCount, subCtx.aggregates[0], subCtx.aggregates[0].GetF().Func.ObjName)
				if err != nil {
					return 0, nil, err
				}
			}
			condition, ok := replaceCountHavingResult(localCTEHaving, subCtx.aggregateTag, havingCount)
			if !ok {
				return 0, nil, moerr.NewNYI(builder.GetContext(), "correlated COUNT HAVING result expression")
			}
			retExpr, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "case", []*plan.Expr{
				condition, retExpr, makePlan2NullConstExprWithType(),
			})
			if err != nil {
				return 0, nil, err
			}
		}
		return nodeID, retExpr, nil

	case plan.SubqueryRef_EXISTS:
		if consumer == existentialFilterTrue && len(preds) == 0 && subID == subquery.NodeId {
			var guaranteedWitness bool
			subID, guaranteedWitness = builder.optimizeUncorrelatedExists(subID)
			if guaranteedWitness {
				return nodeID, newSubqueryBoolConst(true), nil
			}
		}
		// Uncorrelated subquery
		if len(joinPreds) == 0 {
			joinPreds = append(joinPreds, newSubqueryBoolConst(true))
		}

		var markExpr *plan.Expr
		nodeID, markExpr, err = builder.insertMarkJoin(nodeID, subID, joinPreds, nil, false, ctx)
		if err != nil {
			return 0, nil, err
		}
		nodeID = builder.appendDeepCorrelatedFilters(nodeID, filterPreds, ctx)
		return nodeID, markExpr, nil

	case plan.SubqueryRef_NOT_EXISTS:
		// Uncorrelated subquery
		if len(joinPreds) == 0 {
			joinPreds = append(joinPreds, newSubqueryBoolConst(true))
		}

		var markExpr *plan.Expr
		nodeID, markExpr, err = builder.insertMarkJoin(nodeID, subID, joinPreds, nil, true, ctx)
		if err != nil {
			return 0, nil, err
		}
		nodeID = builder.appendDeepCorrelatedFilters(nodeID, filterPreds, ctx)
		return nodeID, markExpr, nil

	case plan.SubqueryRef_IN, plan.SubqueryRef_NOT_IN, plan.SubqueryRef_ANY, plan.SubqueryRef_ALL:
		outerPred, err := builder.quantifiedMarkComparison(subquery, subCtx, subquery.Child)
		if err != nil {
			return 0, nil, err
		}
		negate := subquery.Typ == plan.SubqueryRef_NOT_IN || subquery.Typ == plan.SubqueryRef_ALL
		var markExpr *plan.Expr
		nodeID, markExpr, err = builder.insertMarkJoin(nodeID, subID, joinPreds, outerPred, negate, ctx)
		if err != nil {
			return 0, nil, err
		}
		if subquery.Typ == plan.SubqueryRef_IN && consumer == existentialFilterTrue &&
			subquery.RowSize == 1 && len(preds) == 0 && subID == subquery.NodeId {
			builder.recordInSubquerySort(nodeID, subID, subquery.Child)
		}
		nodeID = builder.appendDeepCorrelatedFilters(nodeID, filterPreds, ctx)
		return nodeID, markExpr, nil

	default:
		return 0, nil, moerr.NewNotSupportedf(builder.GetContext(), "%s subquery not supported", subquery.Typ.String())
	}
}

type scalarProjectionNormalization uint8

const (
	scalarProjectionNotApplicable scalarProjectionNormalization = iota
	scalarProjectionNormalized
	scalarProjectionAggregatePending
	scalarProjectionUnsafe
)

// normalizeCorrelatedScalarProjection lifts a depth-one correlated scalar
// projection above its decorrelation join. The explicit status distinguishes a
// non-target scalar projection from a recognized shape that cannot safely leave
// Corr expressions behind for the executor.
func (builder *QueryBuilder) normalizeCorrelatedScalarProjection(
	subID int32,
	ctx *BindContext,
) (int32, []*plan.Expr, []*plan.Expr, bool, *plan.Expr, scalarProjectionNormalization) {
	resultCount := len(ctx.results)
	if resultCount == 0 || len(ctx.projects) < resultCount {
		return subID, nil, nil, false, nil, scalarProjectionNotApplicable
	}
	hasCorrelatedResult := false
	for i := range resultCount {
		hasCorrelatedResult = hasCorrelatedResult || hasCorrCol(ctx.projects[i])
	}
	if !hasCorrelatedResult {
		return subID, nil, nil, false, nil, scalarProjectionNotApplicable
	}
	unsafe := func() (int32, []*plan.Expr, []*plan.Expr, bool, *plan.Expr, scalarProjectionNormalization) {
		return subID, nil, nil, false, nil, scalarProjectionUnsafe
	}
	if len(ctx.groups) > 0 {
		return unsafe()
	}
	for i := range resultCount {
		if hasCorrCol(ctx.projects[i]) && !allCorrColsAtDepthOne(ctx.projects[i]) {
			return unsafe()
		}
	}
	// Ungrouped scalar aggregates are accepted only if the dedicated post-join
	// reconstruction later proves that their exact plan shape is supported.
	if len(ctx.aggregates) > 0 {
		return subID, nil, nil, false, nil, scalarProjectionAggregatePending
	}

	for i := range resultCount {
		// Lifting any visible volatile result across the join can change both
		// its evaluation count and DISTINCT cardinality.  Keep this shape
		// fail-closed until it can be decorrelated without moving evaluation.
		// CAST9 is a pure, execution-stable conversion even though SQL-mode
		// sensitivity forbids folding. Only this nullable, match-guarded lift
		// may use that proof; diagnostic/unstable inputs remain inadmissible.
		// The same holds for the label display of an outer ENUM/SET column.
		if containsVolatileFunctionImpl(ctx.projects[i], true) ||
			(hasCorrCol(ctx.projects[i]) && !builder.casePreservesType(ctx.projects[i])) {
			return unsafe()
		}
	}

	rowInnerDependent := false
	correlatedInnerDependent := false
	for i := range resultCount {
		rowInnerDependent = rowInnerDependent || exprHasColRef(ctx.projects[i])
		if hasCorrCol(ctx.projects[i]) {
			correlatedInnerDependent = correlatedInnerDependent || exprHasColRef(ctx.projects[i])
		}
	}
	if !rowInnerDependent {
		// Every visible result is reconstructed by a nullable CASE in this
		// branch, including constants without a Corr reference.
		for i := range resultCount {
			if !builder.casePreservesType(ctx.projects[i]) {
				return unsafe()
			}
		}
	}
	nodeID := subID
	limitOne := false
	hasOrdering := false
	hasDistinct := false
	for {
		node := builder.qry.Nodes[nodeID]
		if node.Offset != nil || node.RankOption != nil {
			return unsafe()
		}
		if len(node.OrderBy) > 0 {
			hasOrdering = true
		}
		if node.Limit != nil {
			limit, ok := getLiteralUint64(node.Limit)
			if !ok || limit == 0 {
				return unsafe()
			}
			limitOne = limit == 1
		}

		if node.NodeType == plan.Node_PROJECT && len(node.BindingTags) > 0 && node.BindingTags[0] == ctx.projectTag {
			if len(node.ProjectList) < resultCount {
				return unsafe()
			}
			for i := range resultCount {
				if !exprStructuralEqual(node.ProjectList[i], ctx.projects[i]) ||
					(hasCorrCol(node.ProjectList[i]) && !allCorrColsAtDepthOne(node.ProjectList[i])) {
					return unsafe()
				}
			}
			if correlatedInnerDependent && (nodeID != subID || hasDistinct ||
				(limitOne && (hasOrdering || builder.isPrepareStatement ||
					builder.qry.StmtType != plan.Query_SELECT))) {
				return unsafe()
			}
			var innerOrderSource *plan.Expr
			if rowInnerDependent && limitOne {
				if hasOrdering || hasDistinct {
					return unsafe()
				}
				innerOrderSource = builder.findReachableRowIDColRef(node.Children[0])
				if innerOrderSource == nil {
					return unsafe()
				}
			}

			matches := make([]*plan.Expr, resultCount)
			outerResults := make([]*plan.Expr, resultCount)
			for i := range resultCount {
				if !hasCorrCol(node.ProjectList[i]) {
					continue
				}
				liftedResult := builder.pullupThroughProj(
					ctx, node, ctx.projectTag, DeepCopyExpr(node.ProjectList[i]))
				liftedResult, stillCorrelated := decreaseDepth(liftedResult)
				if stillCorrelated {
					return unsafe()
				}

				marker := newSubqueryBoolConst(true)
				node.ProjectList[i] = marker
				ctx.projects[i] = marker
				matches[i] = GetColExpr(marker.Typ, ctx.projectTag, int32(i))
				outerResults[i] = liftedResult
			}

			if !rowInnerDependent {
				for i := range resultCount {
					if outerResults[i] == nil {
						outerResults[i] = DeepCopyExpr(ctx.projects[i])
					}
				}
				node.Limit = nil
				return nodeID, matches, outerResults, limitOne || hasDistinct, nil, scalarProjectionNormalized
			}
			if limitOne {
				// SQL does not define which matching row an unordered LIMIT 1
				// selects. Use a stable inner Row_ID as an arbitrary ordering key
				// so the post-join per-outer-row take-one stays memory-bounded.
				orderPos := int32(len(node.ProjectList))
				node.ProjectList = append(node.ProjectList, innerOrderSource)
				orderKey := GetColExpr(innerOrderSource.Typ, ctx.projectTag, orderPos)
				node.Limit = nil
				return nodeID, matches, outerResults, false, orderKey, scalarProjectionNormalized
			}
			return subID, matches, outerResults, false, nil, scalarProjectionNormalized
		}

		if len(node.Children) != 1 {
			return unsafe()
		}
		switch node.NodeType {
		case plan.Node_PROJECT, plan.Node_SORT:
		case plan.Node_DISTINCT:
			hasDistinct = true
		default:
			return unsafe()
		}
		nodeID = node.Children[0]
	}
}

func (builder *QueryBuilder) finalizeCorrelatedScalarProjections(
	ctx *BindContext,
	matches, outerResults []*plan.Expr,
	existentialMatch *plan.Expr,
) ([]*plan.Expr, error) {
	sharedMatch := existentialMatch
	if sharedMatch == nil {
		for _, match := range matches {
			if match != nil {
				sharedMatch = match
				break
			}
		}
	}
	projects := make([]*plan.Expr, len(ctx.results))
	for i := range projects {
		if i >= len(outerResults) || outerResults[i] == nil {
			projects[i] = getProjectExpr(i, ctx, false)
			projects[i].Typ.NotNullable = false // the scalar join can have no matching row
			continue
		}
		match := sharedMatch
		// A MARK join replaces the per-project markers.  Those markers are no
		// longer outputs of the join and must not override its existential
		// marker, or the final projection retains a dangling project tag.
		if existentialMatch == nil && i < len(matches) && matches[i] != nil {
			match = matches[i]
		}
		if match == nil {
			return nil, moerr.NewInternalError(builder.GetContext(),
				"correlated scalar projection is missing its match marker")
		}
		var err error
		projects[i], err = BindFuncExprImplByPlanExpr(builder.GetContext(), "case", []*plan.Expr{
			DeepCopyExpr(match),
			outerResults[i],
			makePlan2NullConstExprWithType(),
		})
		if err != nil {
			return nil, err
		}
	}
	return projects, nil
}

func (builder *QueryBuilder) correlatedScalarOuterRowID(nodeID int32, ctx *BindContext) *plan.Expr {
	if ctx == nil || len(ctx.bindings) != 1 {
		return nil
	}
	binding := ctx.bindings[0]
	var rowID *plan.Expr
	for i, col := range binding.cols {
		if col != catalog.Row_ID || i >= len(binding.colIsHidden) || !binding.colIsHidden[i] ||
			i >= len(binding.types) || binding.types[i] == nil {
			continue
		}
		rowID = GetColExpr(*binding.types[i], binding.tag, int32(i))
		break
	}
	if rowID == nil {
		return nil
	}

	// Only transparent unary nodes preserve the base binding unchanged. AGG,
	// PROJECT, JOIN, WINDOW, and other boundaries may retain the BindContext but
	// no longer output its Row_ID, so fail closed instead of emitting an
	// unremappable PARTITION key.
	for nodeID != binding.nodeId {
		if nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) {
			return nil
		}
		node := builder.qry.Nodes[nodeID]
		if len(node.Children) != 1 {
			return nil
		}
		switch node.NodeType {
		case plan.Node_FILTER, plan.Node_SORT:
			nodeID = node.Children[0]
		default:
			return nil
		}
	}
	return rowID
}

func (builder *QueryBuilder) appendPerOuterLimitOne(
	nodeID int32,
	partitionKey, orderKey *plan.Expr,
	ctx *BindContext,
) (int32, error) {
	return builder.appendPartitionRowLimit(nodeID, ctx, []*plan.Expr{partitionKey}, []*plan.OrderBySpec{{
		Expr: DeepCopyExpr(orderKey),
		Flag: plan.OrderBySpec_INTERNAL,
	}}, 1)
}

func (builder *QueryBuilder) appendPartitionRowLimit(nodeID int32, ctx *BindContext, keys []*plan.Expr, order []*plan.OrderBySpec, limit int64) (int32, error) {
	windowTag := builder.genNewBindTag()
	partition := make([]*plan.OrderBySpec, len(keys))
	for i, key := range keys {
		partition[i] = &plan.OrderBySpec{Expr: DeepCopyExpr(key), Flag: plan.OrderBySpec_INTERNAL}
	}
	partitionID := builder.appendNode(&plan.Node{
		NodeType:    plan.Node_PARTITION,
		Children:    []int32{nodeID},
		OrderBy:     partition,
		BindingTags: []int32{windowTag},
	}, ctx)

	rowNumberFunc, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "row_number", nil)
	if err != nil {
		return 0, err
	}
	rowNumberExpr := &plan.Expr{
		Typ: rowNumberFunc.Typ,
		Expr: &plan.Expr_W{W: &plan.WindowSpec{
			WindowFunc:  rowNumberFunc,
			Name:        "row_number",
			PartitionBy: keys,
			OrderBy:     order,
			Frame: &plan.FrameClause{
				Type:  plan.FrameClause_ROWS,
				Start: &plan.FrameBound{Type: plan.FrameBound_PRECEDING, UnBounded: true},
				End:   &plan.FrameBound{Type: plan.FrameBound_FOLLOWING, UnBounded: true},
			},
		}},
	}
	rowFilter, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "<=", []*plan.Expr{
		GetColExpr(rowNumberFunc.Typ, windowTag, 0),
		makePlan2Int64ConstExprWithType(limit),
	})
	if err != nil {
		return 0, err
	}
	windowID := builder.appendNode(&plan.Node{
		NodeType:    plan.Node_WINDOW,
		Children:    []int32{partitionID},
		WinSpecList: []*plan.Expr{rowNumberExpr},
		WindowIdx:   0,
		BindingTags: []int32{windowTag},
		SpillMem:    builder.sortSpillMem,
		FilterList:  []*plan.Expr{rowFilter},
	}, ctx)
	builder.internalTopNWindows[windowID] = struct{}{}
	return windowID, nil
}

func (builder *QueryBuilder) casePreservesType(expr *plan.Expr) bool {
	sourceType := makeTypeByPlan2Expr(expr)
	caseFn, err := function.GetFunctionByName(builder.GetContext(), "case", []types.Type{
		types.T_bool.ToType(),
		sourceType,
		types.T_any.ToType(),
	})
	return err == nil && caseFn.GetReturnType().Eq(sourceType)
}

// A total comparison cast does not prove a column's computed origin total.
// Inspect only referenced origins in the input graph, without expanding or
// mutating expressions. Unknown producers retain the historical IS TRUE barrier.
func (builder *QueryBuilder) existentialJoinPredicatesAreTotal(predicates []*plan.Expr, inputs ...int32) bool {
	legacyProof := areTruncationSafePredicates(predicates)
	origins := make(map[int32]*plan.Node)
	visited := make(map[int32]uint8)
	var collect func(int32) bool
	collect = func(id int32) bool {
		if id < 0 || int(id) >= len(builder.qry.Nodes) || builder.qry.Nodes[id] == nil {
			return false
		}
		if visited[id] != 0 {
			return visited[id] == 2
		}
		visited[id] = 1
		node := builder.qry.Nodes[id]
		switch node.NodeType {
		case plan.Node_PROJECT, plan.Node_TABLE_SCAN:
			if len(node.BindingTags) != 1 {
				return false
			}
			tag := node.BindingTags[0]
			if previous := origins[tag]; previous != nil && previous != node {
				return false
			}
			origins[tag] = node
			if node.NodeType == plan.Node_TABLE_SCAN {
				if node.TableDef == nil || len(node.Children) != 0 {
					return false
				}
				visited[id] = 2
				return true
			}
			if len(node.Children) != 1 {
				return false
			}
		case plan.Node_UNION_ALL:
			if len(node.BindingTags) != 1 || len(node.Children) != 2 {
				return false
			}
			tag := node.BindingTags[0]
			if previous := origins[tag]; previous != nil && previous != node {
				return false
			}
			origins[tag] = node
		case plan.Node_FILTER, plan.Node_SORT, plan.Node_DISTINCT, plan.Node_PARTITION:
			if len(node.Children) != 1 || len(node.BindingTags) != 0 {
				return false
			}
		case plan.Node_JOIN:
			if len(node.Children) != 2 {
				return false
			}
		default:
			// Do not certify columns defined by aggregate, window, CTE or
			// other computed producers merely because their inputs are safe.
			visited[id] = 2
			return true
		}
		for _, child := range node.Children {
			if !collect(child) {
				return false
			}
		}
		visited[id] = 2
		return true
	}
	for _, id := range inputs {
		if !collect(id) {
			return false
		}
	}

	// TEXT width zero also describes some unbounded computed expressions. Only
	// use the ordinary stored TEXT byte limit after following transparent column
	// references to the actual table definition.
	storedTextIsBounded := func(expr *plan.Expr) bool {
		seen := make(map[[2]int32]bool)
		for expr != nil && types.T(expr.Typ.Id) == types.T_text && expr.Typ.Width == 0 {
			col := expr.GetCol()
			if col == nil || col.ColPos < 0 {
				return false
			}
			key := [2]int32{col.RelPos, col.ColPos}
			if seen[key] {
				return false
			}
			seen[key] = true
			node := origins[col.RelPos]
			if node == nil {
				return false
			}
			if node.NodeType == plan.Node_TABLE_SCAN {
				if int(col.ColPos) >= len(node.TableDef.Cols) || node.TableDef.Cols[col.ColPos] == nil {
					return false
				}
				typ := node.TableDef.Cols[col.ColPos].Typ
				return types.T(typ.Id) == types.T_text && typ.Width == 0
			}
			if node.NodeType != plan.Node_PROJECT || int(col.ColPos) >= len(node.ProjectList) {
				return false
			}
			expr = node.ProjectList[col.ColPos]
		}
		return false
	}
	if !legacyProof {
		for _, predicate := range predicates {
			if !builder.existentialPredicateIsTotal(predicate, storedTextIsBounded) {
				return false
			}
		}
	}

	proved := make(map[[2]int32]uint8)
	var inspect func(*plan.Expr) bool
	// inspectOutput checks one output column of a producer. A UNION ALL forwards
	// the same position of both branches, while its own list only names the left
	// one, so it must be followed through its children.
	var inspectOutput func(*plan.Node, int32) bool
	inspectOutput = func(node *plan.Node, pos int32) bool {
		switch node.NodeType {
		case plan.Node_TABLE_SCAN:
			return int(pos) < len(node.TableDef.Cols)
		case plan.Node_UNION_ALL:
			return inspectOutput(builder.qry.Nodes[node.Children[0]], pos) &&
				inspectOutput(builder.qry.Nodes[node.Children[1]], pos)
		case plan.Node_PROJECT:
			if int(pos) >= len(node.ProjectList) {
				return false
			}
			origin := node.ProjectList[pos]
			return (legacyProof && isTruncationSafePredicateValue(origin) ||
				builder.existentialValueIsTotal(origin, storedTextIsBounded)) && inspect(origin)
		}
		return false
	}
	inspect = func(expr *plan.Expr) bool {
		if col := expr.GetCol(); col != nil {
			key := [2]int32{col.RelPos, col.ColPos}
			if proved[key] != 0 {
				return proved[key] == 2
			}
			proved[key] = 1
			node := origins[col.RelPos]
			if node == nil || col.ColPos < 0 || !inspectOutput(node, col.ColPos) {
				return false
			}
			proved[key] = 2
			return true
		}
		if fn := expr.GetF(); fn != nil {
			for _, arg := range fn.Args {
				if !inspect(arg) {
					return false
				}
			}
		}
		if list := expr.GetList(); list != nil {
			for _, item := range list.List {
				if !inspect(item) {
					return false
				}
			}
		}
		return true // Non-column leaves were checked by the totality gate.
	}
	for _, predicate := range predicates {
		if !inspect(predicate) {
			return false
		}
	}
	return true
}

func (builder *QueryBuilder) insertMarkJoin(left, right int32, joinPreds []*plan.Expr, outerPred *plan.Expr, negate bool, ctx *BindContext) (nodeID int32, markExpr *plan.Expr, err error) {
	if outerPred == nil {
		if root, marker, rewritten, rewriteErr := builder.tryExistentialDisjunction(left, right, joinPreds, negate, ctx); rewritten || rewriteErr != nil {
			return root, marker, rewriteErr
		}
	}
	markTag := builder.genNewBindTag()
	existential := outerPred == nil

	// EXISTS only asks whether any predicate evaluates to TRUE.  Keep its raw
	// predicate on the MARK join so an equality remains eligible for HashJoin,
	// then totalize the marker below.  IN/ANY/ALL still need the join predicate's
	// three-valued result, so retain the historical per-predicate IS TRUE there.
	// Exposing a raw existential predicate can expand its evaluation domain
	// during hash-key lowering. Keep the historical IS TRUE wrapper unless the
	// predicate is proven total and side-effect-free.
	keepRawExistential := existential && !builder.subqueryPredicatePlanningDisabled() &&
		builder.existentialJoinPredicatesAreTotal(joinPreds, left, right)
	if !keepRawExistential {
		for i, pred := range joinPreds {
			// Non-nullability does not prove that evaluating a key is total.
			// EXISTS needs this structural barrier whenever its proof fails;
			// retain historical null normalization for IN/ANY/ALL.
			if existential || !pred.Typ.NotNullable {
				joinPreds[i], err = BindFuncExprImplByPlanExpr(builder.GetContext(), "istrue", []*plan.Expr{pred})
				if err != nil {
					return
				}
			}
		}
	}

	if outerPred != nil {
		joinPreds = append(joinPreds, outerPred)
	}
	markNotNullable := outerPred != nil && outerPred.Typ.NotNullable

	nodeID = builder.appendNode(&plan.Node{
		NodeType:          plan.Node_JOIN,
		Children:          []int32{left, right},
		BindingTags:       []int32{markTag},
		JoinType:          plan.Node_MARK,
		MarkExistenceOnly: keepRawExistential,
		OnList:            joinPreds,
		SpillMem:          builder.joinSpillMem,
	}, ctx)

	markExpr = GetColExpr(plan.Type{Id: int32(types.T_bool), NotNullable: markNotNullable}, markTag, 0)

	if existential {
		markExpr, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "istrue", []*plan.Expr{markExpr})
		if err != nil {
			return
		}
	}

	if negate {
		markExpr, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "not", []*plan.Expr{markExpr})
	}

	return
}

func canPullupDeepCorrelatedPredicates(typ plan.SubqueryRef_Type) bool {
	switch typ {
	case plan.SubqueryRef_EXISTS, plan.SubqueryRef_NOT_EXISTS, plan.SubqueryRef_IN, plan.SubqueryRef_NOT_IN,
		plan.SubqueryRef_ANY, plan.SubqueryRef_ALL:
		return true
	default:
		return false
	}
}

func (builder *QueryBuilder) hasInnerColumnInDeepCorrelatedFilters(subID int32, filterPreds []*plan.Expr) bool {
	if len(filterPreds) == 0 {
		return false
	}

	innerTags := builder.collectBindingTags(builder.qry.Nodes[subID])
	for _, pred := range filterPreds {
		for tag := range innerTags {
			if containsTag(pred, tag) {
				return true
			}
		}
	}
	return false
}

func (builder *QueryBuilder) appendDeepCorrelatedFilters(nodeID int32, filterPreds []*plan.Expr, ctx *BindContext) int32 {
	if len(filterPreds) == 0 {
		return nodeID
	}

	return builder.appendNode(&plan.Node{
		NodeType:   plan.Node_FILTER,
		Children:   []int32{nodeID},
		FilterList: filterPreds,
	}, ctx)
}

func getProjectExpr(idx int, ctx *BindContext, strip bool) *plan.Expr {
	if strip {
		newProj, _ := decreaseDepth(ctx.results[idx])
		return newProj
	} else {
		return GetColExpr(ctx.results[idx].Typ, ctx.rootTag(), int32(idx))
	}
}

func (builder *QueryBuilder) quantifiedMarkComparison(sub *plan.SubqueryRef, ctx *BindContext, left *plan.Expr) (*plan.Expr, error) {
	op := sub.Op
	if sub.Typ == plan.SubqueryRef_IN || sub.Typ == plan.SubqueryRef_NOT_IN {
		op = "="
	}
	pred, err := builder.generateRowComparison(op, left, ctx, false, false)
	if err != nil || sub.Typ != plan.SubqueryRef_ALL {
		return pred, err
	}
	return BindFuncExprImplByPlanExpr(builder.GetContext(), "not", []*plan.Expr{pred})
}

func (builder *QueryBuilder) generateRowComparison(op string, child *plan.Expr, ctx *BindContext, strip, guardVolatile bool) (*plan.Expr, error) {
	projects := make([]*plan.Expr, len(ctx.results))
	for i := range projects {
		projects[i] = getProjectExpr(i, ctx, strip)
	}
	return builder.generateRowComparisonWithSource(op, child, projects, guardVolatile, ctx)
}

func (builder *QueryBuilder) generateRowComparisonWithProjects(
	op string,
	child *plan.Expr,
	projects []*plan.Expr,
	guardVolatile bool,
) (*plan.Expr, error) {
	return builder.generateRowComparisonWithSource(op, child, projects, guardVolatile, nil)
}

// checkLabelRowFields admits a row whose fields before the last read an
// ENUM/SET label and are otherwise pure (#35514). A numeric CAST can bind an
// ordinal where a string function should read the label, differently for an
// outer and a correlated copy of the same expression (#35439). Such a row stays
// rejected, whichever field holds the ordinal.
func (builder *QueryBuilder) checkLabelRowFields(fields []*plan.Expr) error {
	if slices.ContainsFunc(fields[:len(fields)-1], func(field *plan.Expr) bool {
		return containsVolatileFunctionAllowing(field, rowOrderingLabel)
	}) {
		return moerr.NewNYI(builder.GetContext(),
			"volatile row ordering comparison requires single evaluation")
	}
	if slices.ContainsFunc(fields, func(field *plan.Expr) bool {
		return readsEnumSetOrdinalAsText(field, true)
	}) {
		return moerr.NewNYI(builder.GetContext(),
			"row ordering comparison with an ENUM or SET ordinal inside a non-numeric expression")
	}
	return nil
}

// readsEnumSetOrdinalAsText reports whether an ENUM/SET operand without its
// label conversion has a consumer other than the row comparison itself,
// arithmetic or a numeric cast under one of these.
func readsEnumSetOrdinalAsText(expr *plan.Expr, numericConsumer bool) bool {
	if expr == nil {
		return false
	}
	if isEnumOrSetPlanType(&expr.Typ) && !numericConsumer {
		return true
	}
	if list := expr.GetList(); list != nil {
		return slices.ContainsFunc(list.List, func(item *plan.Expr) bool {
			return readsEnumSetOrdinalAsText(item, false)
		})
	}
	if dependent := expr.GetDependent(); dependent != nil {
		return slices.ContainsFunc(dependent.Inputs, readsEnumSetOrdinalAsTextInValue) ||
			slices.ContainsFunc(dependent.Lhs, readsEnumSetOrdinalAsTextInValue) ||
			predicateReadsEnumSetOrdinalAsText(dependent.Comparison)
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil || validMySQLSpecialDisplayCall(fn) {
		return false
	}
	args := fn.Args
	switch fn.Func.ObjName {
	case "+", "-", "*", "/", "div", "%", "mod", "unary_minus", "unary_plus", "unary_tilde":
		numericConsumer = true
	case "cast":
		args = args[:min(len(args), 1)] // the second argument only carries the target type
		numericConsumer = numericConsumer && makeTypeByPlan2Expr(expr).IsNumeric()
	default:
		numericConsumer = false
	}
	return slices.ContainsFunc(args, func(arg *plan.Expr) bool {
		return readsEnumSetOrdinalAsText(arg, numericConsumer)
	})
}

// predicateReadsEnumSetOrdinalAsText is the check for a filter or join
// condition. A direct comparison of an ENUM/SET column uses its ordinal
// correctly: the binder converts the other operand to match.
func predicateReadsEnumSetOrdinalAsText(expr *plan.Expr) bool {
	fn := expr.GetF()
	if fn == nil || fn.Func == nil {
		return readsEnumSetOrdinalAsText(expr, true)
	}
	switch fn.Func.ObjName {
	case "and", "or", "xor", "not", "istrue", "isnottrue", "isfalse", "isnotfalse":
		return slices.ContainsFunc(fn.Args, predicateReadsEnumSetOrdinalAsText)
	case "=", "<=>", "<>", "!=", "<", "<=", ">", ">=", "between", "in", "not_in",
		"isnull", "is_null", "isnotnull", "is_not_null":
		return slices.ContainsFunc(fn.Args, func(arg *plan.Expr) bool {
			if list := arg.GetList(); list != nil {
				return slices.ContainsFunc(list.List, readsEnumSetOrdinalAsTextInValue)
			}
			return readsEnumSetOrdinalAsTextInValue(arg)
		})
	default:
		return readsEnumSetOrdinalAsText(expr, true)
	}
}

func readsEnumSetOrdinalAsTextInValue(expr *plan.Expr) bool {
	return readsEnumSetOrdinalAsText(expr, true)
}

// planReadsEnumSetOrdinalAsText applies the check to the plan built so far. A
// compared field can refer to a subquery, a derived table, a set operation, an
// aggregate or a window. Its value depends on what these compute and also on
// the filters, join conditions and sort keys that select and order their rows.
// All of them are plan nodes by now. Tracing one field to its sources is not
// worth the code, so any such ordinal keeps the row rejected.
func (builder *QueryBuilder) planReadsEnumSetOrdinalAsText() bool {
	value := readsEnumSetOrdinalAsTextInValue
	orderReads := func(orderBy *plan.OrderBySpec) bool {
		return value(orderBy.GetExpr())
	}
	argumentReads := func(expr *plan.Expr) bool {
		window := expr.GetW()
		if window == nil {
			return slices.ContainsFunc(expr.GetF().GetArgs(), value)
		}
		return slices.ContainsFunc(window.WindowFunc.GetF().GetArgs(), value) ||
			slices.ContainsFunc(window.PartitionBy, value) || slices.ContainsFunc(window.OrderBy, orderReads)
	}
	return slices.ContainsFunc(builder.qry.Nodes, func(node *plan.Node) bool {
		return slices.ContainsFunc(node.ProjectList, value) || slices.ContainsFunc(node.GroupBy, value) ||
			slices.ContainsFunc(node.TblFuncExprList, value) || slices.ContainsFunc(node.TimeWindowPartitionBy, value) ||
			slices.ContainsFunc(node.OrderBy, orderReads) ||
			slices.ContainsFunc(node.AggList, argumentReads) || slices.ContainsFunc(node.WinSpecList, argumentReads) ||
			slices.ContainsFunc(node.FilterList, predicateReadsEnumSetOrdinalAsText) ||
			slices.ContainsFunc(node.OnList, predicateReadsEnumSetOrdinalAsText)
	})
}

// shareRowFieldOperands makes the strict and the equality comparison of one
// field evaluate each computed operand once. It runs after binding, so the
// implicit conversions of the comparison, which can issue a warning per
// evaluation, are shared as well.
//
// Only corresponding whole operands are paired. An equal expression elsewhere,
// such as in a branch of IF, can hold values for a subset of the rows.
func (builder *QueryBuilder) shareRowFieldOperands(strict, equal *plan.Expr) error {
	strictOperands, equalOperands := comparisonOperandSlots(strict), comparisonOperandSlots(equal)
	if len(strictOperands) != 2 || len(equalOperands) != 2 {
		return moerr.NewNYI(builder.GetContext(),
			"volatile row ordering comparison requires single evaluation")
	}
	for i := range strictOperands {
		left, right := *strictOperands[i], *equalOperands[i]
		// An ENUM column compared with a literal reads its label in the strict
		// comparison and its ordinal in the equality, with nothing to share.
		if left.GetF() == nil || right.GetF() == nil {
			continue
		}
		if !exprStructuralEqual(left, right) {
			return moerr.NewNYI(builder.GetContext(),
				"volatile row ordering comparison requires single evaluation")
		}
		if left.AuxId < 0 {
			continue
		}
		id, err := (&baseBinder{builder: builder, sysCtx: builder.GetContext()}).allocateVolatileExprMemoID()
		if err != nil {
			return err
		}
		for _, slot := range []**plan.Expr{strictOperands[i], equalOperands[i]} {
			memo := **slot
			memo.AuxId = id
			*slot = &memo
		}
	}
	return nil
}

// comparisonOperandSlots returns the operands of a bound comparison, below the
// helpers that compare ENUM text by collation. The helpers evaluate their
// arguments for every row and issue no diagnostics.
func comparisonOperandSlots(comparison *plan.Expr) []**plan.Expr {
	fn := comparison.GetF()
	if fn == nil || len(fn.Args) != 2 {
		return nil
	}
	if compare := fn.Args[0].GetF(); compare != nil && compare.Func.GetObjName() == "_enum_general_ci_compare" {
		fn = compare
	}
	slots := make([]**plan.Expr, len(fn.Args))
	for i := range fn.Args {
		slots[i] = &fn.Args[i]
		if key := fn.Args[i].GetF(); key != nil && key.Func.GetObjName() == "_enum_general_ci_key" {
			slots[i] = &key.Args[0]
		}
	}
	return slots
}

func (builder *QueryBuilder) generateRowComparisonWithSource(
	op string,
	child *plan.Expr,
	projects []*plan.Expr,
	guardVolatile bool,
	source *BindContext,
) (*plan.Expr, error) {
	bindComparison := func(left, right *plan.Expr) (*plan.Expr, error) {
		args, err := rewriteEnumTextPredicate(builder.GetContext(), op, []*plan.Expr{left, right}, source)
		if err != nil {
			return nil, err
		}
		return BindFuncExprImplByPlanExpr(builder.GetContext(), op, args)
	}
	switch childImpl := child.Expr.(type) {
	case *plan.Expr_List:
		childList := childImpl.List.List
		if len(childList) == 0 {
			return nil, moerr.NewInternalError(builder.GetContext(), "row comparison requires at least one column")
		}
		if len(childList) != len(projects) {
			return nil, moerr.NewInternalError(builder.GetContext(), "row comparison column count changed while flattening subquery")
		}
		switch op {
		case "=", "<>", "<=>":
			logicalOp := "and"
			if op == "<>" {
				logicalOp = "or"
			}

			comparisons := make([]*plan.Expr, len(childList))
			for i := range childList {
				comparison, err := bindComparison(childList[i], projects[i])
				if err != nil {
					return nil, err
				}
				comparisons[i] = comparison
			}

			return combinePlanExprsBalanced(builder.GetContext(), logicalOp, comparisons)

		case "<", "<=", ">", ">=":
			// Only reconsider rows the ordinary volatility check rejects (#35514).
			last := len(childList) - 1
			var share func(strict, equal *plan.Expr) error
			if guardVolatile && (slices.ContainsFunc(childList[:last], containsVolatileFunction) ||
				slices.ContainsFunc(projects[:last], containsVolatileFunction)) {
				if err := builder.checkLabelRowFields(childList); err != nil {
					return nil, err
				}
				if err := builder.checkLabelRowFields(projects); err != nil {
					return nil, err
				}
				if builder.planReadsEnumSetOrdinalAsText() {
					return nil, moerr.NewNYI(builder.GetContext(),
						"row ordering comparison with an ENUM or SET ordinal inside a non-numeric expression")
				}
				share = builder.shareRowFieldOperands
			}
			nonEqOp := op[:1] // <= -> <, >= -> >
			return unwindTupleComparison(builder.GetContext(), nonEqOp, op, childList, projects, 0, share)

		default:
			return nil, moerr.NewNotSupported(builder.GetContext(), "row constructor only support comparison operators")
		}

	default:
		if len(projects) != 1 {
			return nil, moerr.NewInternalError(builder.GetContext(), "scalar comparison requires exactly one subquery column")
		}
		return bindComparison(child, projects[0])
	}
}

// takeCorrelatedScalarAggregateHaving keeps HAVING out of pre-aggregate join
// predicates. Once one HAVING conjunct is correlated, all conjuncts must move:
// a filter below the LEFT JOIN could remove a real aggregate row and cause its
// COUNT to be incorrectly restored as zero after null extension.
func (builder *QueryBuilder) takeCorrelatedScalarAggregateHaving(
	subID int32, subCtx *BindContext,
) ([]*plan.Expr, error) {
	if len(subCtx.aggregates) == 0 {
		return nil, nil
	}
	for nodeID := subID; ; {
		node := builder.qry.Nodes[nodeID]
		if node.NodeType == plan.Node_FILTER {
			correlated := false
			for _, cond := range node.FilterList {
				correlated = correlated || hasCorrCol(cond)
			}
			if !correlated {
				if len(node.Children) != 1 {
					return nil, nil
				}
				nodeID = node.Children[0]
				continue
			}
			if len(node.Children) != 1 {
				return nil, moerr.NewNYI(builder.GetContext(),
					"correlated scalar HAVING shape cannot be safely decorrelated")
			}
			agg := builder.qry.Nodes[node.Children[0]]
			if agg.NodeType != plan.Node_AGG || len(agg.BindingTags) < 2 ||
				agg.BindingTags[1] != subCtx.aggregateTag {
				return nil, moerr.NewNYI(builder.GetContext(),
					"correlated scalar HAVING shape cannot be safely decorrelated")
			}
			root := builder.qry.Nodes[subID]
			if !subCtx.hasSingleRow || len(subCtx.groups) != 0 || len(subCtx.results) == 0 ||
				root.NodeType != plan.Node_PROJECT || len(root.Children) != 1 || root.Children[0] != nodeID ||
				len(root.BindingTags) != 1 || len(root.ProjectList) < len(subCtx.results) ||
				root.Limit != nil || root.Offset != nil || root.RankOption != nil || len(root.OrderBy) != 0 ||
				node.Limit != nil || node.Offset != nil || node.RankOption != nil || len(node.OrderBy) != 0 ||
				len(agg.AggList) != len(subCtx.aggregates) {
				return nil, moerr.NewNYI(builder.GetContext(),
					"correlated scalar HAVING shape cannot be safely decorrelated")
			}
			for _, cond := range node.FilterList {
				if containsVolatileFunction(cond) {
					return nil, moerr.NewNYI(builder.GetContext(),
						"volatile correlated scalar HAVING cannot be safely decorrelated")
				}
				if hasCorrCol(cond) && !allCorrColsAtDepthOne(cond) {
					return nil, moerr.NewNYI(builder.GetContext(),
						"deep correlated scalar HAVING cannot be safely decorrelated")
				}
			}
			having := node.FilterList
			node.FilterList = nil
			return having, nil
		}
		if node.NodeType == plan.Node_AGG || len(node.Children) != 1 {
			return nil, nil
		}
		nodeID = node.Children[0]
	}
}

// prepareCorrelatedScalarAggregatePostJoinProjection moves the scalar final
// expression above the LEFT JOIN used to decorrelate an implicit single-group
// aggregate. pullupThroughAgg groups the inner input by the correlation key, so
// a missing key produces no right row. Evaluating COALESCE, arithmetic, or CASE
// below the join would therefore skip the expression for that outer row.
//
// The right projection is rewritten to expose only raw aggregate outputs and
// the correlation keys that pullupThroughProj already appended. Aggregate
// outputs are restored from aggexec's canonical empty-input contract after null
// extension. The saved final expression is then evaluated against those
// post-join values.
//
// This path handles row comparisons with a direct AGG or PROJECT -> [HAVING] -> AGG.
// The scalar-value path preserves transparent wrappers separately.
func (builder *QueryBuilder) prepareCorrelatedScalarAggregatePostJoinProjection(
	subID int32,
	subCtx *BindContext,
	joinPreds []*plan.Expr,
	movedHaving []*plan.Expr,
	directRowComparison bool,
) (int32, []*plan.Expr, bool, error) {
	if !subCtx.hasSingleRow || len(subCtx.groups) != 0 || len(subCtx.aggregates) == 0 || len(joinPreds) == 0 {
		return subID, nil, false, nil
	}

	root := builder.qry.Nodes[subID]
	if root.NodeType == plan.Node_AGG {
		if len(root.BindingTags) < 2 || root.BindingTags[1] != subCtx.aggregateTag ||
			len(root.AggList) != len(subCtx.aggregates) || len(root.AggList) != len(subCtx.results) {
			return subID, nil, false, nil
		}
		postJoinProjections := make([]*plan.Expr, len(root.AggList))
		for i, aggregate := range root.AggList {
			fn := aggregate.GetF()
			if fn == nil || fn.Func == nil {
				return subID, nil, false, nil
			}
			projected := GetColExpr(aggregate.Typ, subCtx.aggregateTag, int32(i))
			projected.Typ.NotNullable = false
			var err error
			postJoinProjections[i], err = builder.restoreAggregateEmptyResult(projected, aggregate, fn.Func.ObjName)
			if err != nil {
				return subID, nil, false, err
			}
		}
		return subID, postJoinProjections, true, nil
	}
	if root.NodeType != plan.Node_PROJECT || len(root.Children) != 1 || len(root.BindingTags) != 1 ||
		len(root.ProjectList) == 0 || root.Limit != nil || root.Offset != nil || root.RankOption != nil ||
		len(root.OrderBy) != 0 {
		return subID, nil, false, nil
	}

	aggID := root.Children[0]
	having := movedHaving
	if child := builder.qry.Nodes[aggID]; child.NodeType == plan.Node_FILTER {
		if len(child.Children) != 1 || child.Limit != nil || child.Offset != nil || child.RankOption != nil ||
			len(child.OrderBy) != 0 {
			return subID, nil, false, nil
		}
		having = append(having, child.FilterList...)
		aggID = child.Children[0]
	}

	agg := builder.qry.Nodes[aggID]
	if agg.NodeType != plan.Node_AGG || len(agg.BindingTags) < 2 || agg.BindingTags[1] != subCtx.aggregateTag ||
		len(agg.AggList) != len(subCtx.aggregates) {
		return subID, nil, false, nil
	}

	resultCount := len(subCtx.results)
	if resultCount == 0 || len(root.ProjectList) < resultCount {
		return subID, nil, false, nil
	}
	projectedAggregates := make([]*plan.Expr, len(agg.AggList))
	for i, aggregate := range agg.AggList {
		fn := aggregate.GetF()
		if fn == nil || fn.Func == nil {
			return subID, nil, false, nil
		}

		projected := GetColExpr(aggregate.Typ, subCtx.aggregateTag, int32(i))
		projected.Typ.NotNullable = false

		var err error
		projectedAggregates[i], err = builder.restoreAggregateEmptyResult(projected, aggregate, fn.Func.ObjName)
		if err != nil {
			return subID, nil, false, err
		}
	}

	postJoinProjections := make([]*plan.Expr, resultCount)
	for i := range postJoinProjections {
		var ok bool
		postJoinProjections[i], ok = replaceAggregateRefsForPostJoin(
			DeepCopyExpr(root.ProjectList[i]), subCtx.aggregateTag, projectedAggregates)
		if !ok {
			return subID, nil, false, nil
		}
		var stillCorrelated bool
		postJoinProjections[i], stillCorrelated = decreaseDepth(postJoinProjections[i])
		if stillCorrelated {
			return subID, nil, false, nil
		}
	}

	if len(having) > 0 {
		postJoinHaving := make([]*plan.Expr, len(having))
		for i := range having {
			if containsVolatileFunction(having[i]) {
				if !directRowComparison {
					return subID, nil, false, nil
				}
				return subID, nil, false, moerr.NewNYI(builder.GetContext(),
					"volatile correlated scalar HAVING cannot be safely decorrelated")
			}
			var ok bool
			postJoinHaving[i], ok = replaceAggregateRefsForPostJoin(
				DeepCopyExpr(having[i]), subCtx.aggregateTag, projectedAggregates)
			if !ok {
				return subID, nil, false, nil
			}
			var stillCorrelated bool
			postJoinHaving[i], stillCorrelated = decreaseDepth(postJoinHaving[i])
			if stillCorrelated {
				return subID, nil, false, nil
			}
		}
		havingMatch, err := combinePlanExprsBalanced(builder.GetContext(), "and", postJoinHaving)
		if err != nil {
			return subID, nil, false, err
		}
		for i := range postJoinProjections {
			postJoinProjections[i], err = BindFuncExprImplByPlanExpr(builder.GetContext(), "case", []*plan.Expr{
				DeepCopyExpr(havingMatch),
				postJoinProjections[i],
				makePlan2NullConstExprWithType(),
			})
			if err != nil {
				return subID, nil, false, err
			}
		}
	}

	// The pulled-up join predicates may still address correlation keys that
	// the top PROJECT appended. Rebind those keys to the AGG outputs before
	// bypassing the PROJECT; otherwise the executor sees a dangling project tag.
	projectTag := root.BindingTags[0]
	for i := range joinPreds {
		joinPreds[i] = replaceGroupTagRefs(joinPreds[i], projectTag, root.ProjectList)
	}
	return aggID, postJoinProjections, true, nil
}

// traceCorrelatedAggregateSpine recognizes CTE projections and nested implicit
// aggregates, including lower nodes that can remove the empty-input row.
// Inspect GroupBy before correlation pullup adds its grouping keys.
type aggregateSpineSuppression uint8

const (
	aggregateSpineUnsuppressed aggregateSpineSuppression = iota
	aggregateSpineZeroLimit
	aggregateSpineGrouped
)

func (builder *QueryBuilder) traceCorrelatedAggregateSpine(subID int32, ctx *BindContext) ([]*plan.Node, bool, bool, aggregateSpineSuppression, *aggregateSpineEmptyResult) {
	first := builder.findAggNodeBelow(subID)
	if first == nil || len(ctx.aggregates) > 0 &&
		(len(first.Children) != 1 || builder.findAggNodeBelow(first.Children[0]) == nil) {
		return nil, false, false, aggregateSpineUnsuppressed, nil
	}
	// A zero-row limit above the first aggregate discards the whole scalar
	// result. A lone explicit GROUP BY has no empty-input row to restore.
	for nodeID := subID; nodeID != first.NodeId; {
		node := builder.qry.Nodes[nodeID]
		if limit, ok := getLiteralUint64(node.Limit); ok && limit == 0 {
			return nil, false, false, aggregateSpineZeroLimit, nil
		}
		if len(node.Children) != 1 {
			break
		}
		nodeID = node.Children[0]
	}
	if len(first.Children) == 1 && builder.findAggNodeBelow(first.Children[0]) == nil {
		if len(first.GroupBy) > 0 {
			return nil, false, false, aggregateSpineGrouped, nil
		}
	}
	originalEmpty := builder.aggregateSpineOriginalEmpty(subID, ctx)
	legacySafe := originalEmpty != nil && originalEmpty.nullEquivalent(len(ctx.results))
	provisionalPreserve := originalEmpty != nil
	var spine []*plan.Node
	for nodeID := subID; len(spine) < 32; {
		node := builder.qry.Nodes[nodeID]
		if len(node.Children) != 1 || node.Limit != nil || node.Offset != nil ||
			node.RankOption != nil || len(node.OrderBy) != 0 || len(node.FilterList) != 0 {
			return nil, !provisionalPreserve, provisionalPreserve, aggregateSpineUnsuppressed, originalEmpty
		}
		switch node.NodeType {
		case plan.Node_PROJECT:
			if len(node.BindingTags) != 1 {
				return nil, !provisionalPreserve, provisionalPreserve, aggregateSpineUnsuppressed, originalEmpty
			}
			for _, expr := range node.ProjectList {
				if containsVolatileFunction(expr) {
					return nil, !provisionalPreserve, provisionalPreserve, aggregateSpineUnsuppressed, originalEmpty
				}
			}
		case plan.Node_AGG:
			if len(node.BindingTags) < 2 || len(node.GroupBy) != 0 {
				return nil, !provisionalPreserve, provisionalPreserve, aggregateSpineUnsuppressed, originalEmpty
			}
			for _, agg := range node.AggList {
				if agg.GetF() == nil {
					return nil, !provisionalPreserve, provisionalPreserve, aggregateSpineUnsuppressed, originalEmpty
				}
				for _, arg := range agg.GetF().Args {
					if containsVolatileFunction(arg) {
						return nil, !legacySafe, legacySafe, aggregateSpineUnsuppressed, originalEmpty
					}
				}
			}
		default:
			return nil, !provisionalPreserve, provisionalPreserve, aggregateSpineUnsuppressed, originalEmpty
		}
		spine = append(spine, node)
		if node.NodeType == plan.Node_AGG && builder.findAggNodeBelow(node.Children[0]) == nil {
			return spine, !legacySafe, legacySafe, aggregateSpineUnsuppressed, originalEmpty
		}
		nodeID = node.Children[0]
	}
	return nil, !provisionalPreserve, provisionalPreserve, aggregateSpineUnsuppressed, originalEmpty
}

type aggregateSpineEmptyResult struct {
	mayBeAbsent   bool
	mayBePresent  bool
	unknownFilter bool
	newProofUsed  bool
	values        []*plan.Expr
}

func (result *aggregateSpineEmptyResult) nullEquivalent(count int) bool {
	if result == nil || !result.mayBePresent {
		return result != nil
	}
	if len(result.values) < count {
		return false
	}
	for _, value := range result.values[:count] {
		if value.GetLit() == nil || !value.GetLit().Isnull {
			return false
		}
	}
	return true
}

// Summarize the original scalar's behavior when the correlated inner input is
// empty. Unknown deterministic filters may retain or remove a singleton;
// upper aggregates must make those possibilities converge before admission.
func (builder *QueryBuilder) aggregateSpineOriginalEmpty(subID int32, ctx *BindContext) *aggregateSpineEmptyResult {
	if builder.compCtx != nil && defines.IsNoEvaluationViewBinding(builder.GetContext()) {
		// The empty-input proof evaluates substituted constant expressions of
		// the stored definition through ConstantFold (foldAggregateSpineLiteral
		// and substituteAggregateSpineEmptyExpr are this file's only fold
		// sites, and every path into them starts here): a correlated CTE
		// projection like (WITH x AS (SELECT COUNT(*) AS c FROM base i WHERE
		// i.id = o.id) SELECT c + CAST(enable_fault_injection() AS SIGNED)
		// FROM x) reaches it during binding - before the marker's build
		// boundary - with complete membership, and an unflagged builtin
		// executes while validation binds. containsVolatileFunction does not
		// exclude unflagged builtins, so the marker must gate the analysis
		// itself. nil is this analysis' pre-existing "cannot prove" outcome:
		// every caller consults the result through nil-safe checks and the
		// restoration machinery declines to restore, so binding remains a
		// pure metadata verdict while the subscriber's ordinary compile
		// answers the same aggregate shape with the full analysis as usual.
		// The marker is only ever carried by a compilation context: a
		// builder assembled for a pure structural walk of qry.Nodes (the
		// direct construction the 29412 proof uses) has no compCtx and so no
		// marker to consult, and the gate must leave that minimal proof's
		// pre-marker behavior - the plain analysis below - unchanged.
		return nil
	}
	var path []*plan.Node
	for nodeID := subID; len(path) < 32; {
		node := builder.qry.Nodes[nodeID]
		if len(node.Children) != 1 {
			return nil
		}
		path = append(path, node)
		if node.NodeType == plan.Node_AGG && builder.findAggNodeBelow(node.Children[0]) == nil {
			break
		}
		nodeID = node.Children[0]
	}
	if len(path) == 0 || path[len(path)-1].NodeType != plan.Node_AGG ||
		len(path[len(path)-1].Children) != 1 || builder.findAggNodeBelow(path[len(path)-1].Children[0]) != nil {
		return nil
	}

	result := &aggregateSpineEmptyResult{mayBeAbsent: true}
	var tag int32
	for i := len(path) - 1; i >= 0; i-- {
		node := path[i]
		switch node.NodeType {
		case plan.Node_AGG:
			if len(node.BindingTags) < 2 || i != len(path)-1 && len(node.GroupBy) > 0 {
				return nil
			}
			// Upper COUNT and newly foldable scalar expressions extend the
			// old NULL-only proof. They cannot skip an unknown filter that may
			// raise an error on the original synthetic row.
			if i != len(path)-1 && builder.findAggrCount(node.AggList) {
				result.newProofUsed = true
			}
			if len(node.GroupBy) == 0 {
				next := make([]*plan.Expr, len(node.AggList))
				for j, agg := range node.AggList {
					fn := agg.GetF()
					if fn == nil || fn.Func == nil {
						return nil
					}
					kind := aggexec.TraitsOf(int64(uint64(fn.Func.Obj) & function.DistinctMask)).EmptyResult
					if kind == aggexec.EmptyResultUnsupported {
						return nil
					}
					if kind == aggexec.EmptyResultNull {
						next[j] = makePlan2NullConstExprWithType()
						next[j].Typ = agg.Typ
						next[j].Typ.NotNullable = false
					} else {
						var err error
						next[j], err = makeAggregateEmptyResultExpr(kind, agg.Typ)
						if err != nil {
							return nil
						}
					}
					if i != len(path)-1 && result.mayBePresent {
						id, _ := function.DecodeOverloadID(fn.Func.Obj & function.DistinctMask)
						var presentValue *plan.Expr
						if id == function.STARCOUNT && fn.AggConfig == nil && len(fn.Args) <= 1 &&
							(len(fn.Args) == 0 || fn.Args[0].GetLit() != nil && !fn.Args[0].GetLit().Isnull) {
							presentValue = makePlan2Int64ConstExprWithType(1)
							presentValue.Typ = agg.Typ
						} else if len(fn.Args) == 1 && fn.AggConfig == nil {
							arg, ok := builder.foldAggregateSpineEmptyExpr(fn.Args[0], tag, result.values, &result.newProofUsed)
							if !ok {
								return nil
							}
							switch id {
							case function.COUNT:
								count := int64(1)
								if arg.GetLit().Isnull {
									count = 0
								}
								presentValue = makePlan2Int64ConstExprWithType(count)
								presentValue.Typ = agg.Typ
							case function.MIN, function.MAX, function.SUM, function.AVG, function.ANY_VALUE:
								if arg.GetLit().Isnull {
									presentValue = next[j]
								}
							}
						}
						if presentValue == nil || result.mayBeAbsent && !exprStructuralEqual(presentValue, next[j]) {
							return nil
						}
						next[j] = presentValue
					}
				}
				result.values, result.mayBePresent, result.mayBeAbsent = next, true, false
			}
			tag = node.BindingTags[1]

		case plan.Node_PROJECT:
			if len(node.BindingTags) != 1 {
				return nil
			}
			if result.mayBePresent {
				next := make([]*plan.Expr, len(node.ProjectList))
				for j, expr := range node.ProjectList {
					var ok bool
					next[j], ok = builder.foldAggregateSpineEmptyExpr(expr, tag, result.values, &result.newProofUsed)
					if !ok {
						return nil
					}
				}
				result.values = next
			}
			tag = node.BindingTags[0]

		case plan.Node_FILTER, plan.Node_SORT:
		default:
			return nil
		}
		if node.RankOption != nil {
			return nil
		}
		if result.mayBePresent {
			for _, filter := range node.FilterList {
				condition, ok := builder.substituteAggregateSpineEmptyExpr(filter, tag, result.values)
				if !ok {
					return nil
				}
				lit := condition.GetLit()
				if lit == nil {
					result.mayBeAbsent = true
					result.unknownFilter = true
					continue
				}
				if lit.Isnull {
					result.mayBePresent, result.mayBeAbsent = false, true
					continue
				}
				value, ok := lit.Value.(*plan.Literal_Bval)
				if !ok {
					return nil
				}
				if !value.Bval {
					result.mayBePresent, result.mayBeAbsent = false, true
				}
			}
			for _, order := range node.OrderBy {
				if _, ok := builder.foldAggregateSpineEmptyExpr(order.Expr, tag, result.values, &result.newProofUsed); !ok {
					return nil
				}
			}
		}
		if node.Limit != nil {
			limit, ok := getLiteralUint64(node.Limit)
			if !ok {
				return nil
			}
			if limit == 0 {
				result.mayBePresent, result.mayBeAbsent = false, true
			}
		}
		if node.Offset != nil {
			offset, ok := getLiteralUint64(node.Offset)
			if !ok {
				return nil
			}
			if offset > 0 {
				result.mayBePresent, result.mayBeAbsent = false, true
			}
		}
	}
	if result.mayBePresent && (len(ctx.results) == 0 || len(result.values) < len(ctx.results)) {
		return nil
	}
	if result.unknownFilter && result.newProofUsed {
		return nil
	}
	return result
}

// A missing equality key leaves no right-side row after correlation pullup,
// including at upper implicit aggregates. Compare the original empty-input
// scalar with the projection that the actual LEFT JOIN path returns.
func (builder *QueryBuilder) aggregateSpineLegacyEquivalent(
	original *aggregateSpineEmptyResult, ctx *BindContext, rewriteCount, finalized bool,
	projections []*plan.Expr, rowComparison, outerProjection bool,
) bool {
	if original == nil || len(ctx.results) == 0 {
		return false
	}
	// The separate tuple and outer-projection finalizers do not use the scalar
	// COUNT fallback. Keep previously proven NULL equivalence on those paths.
	if rowComparison || outerProjection {
		return original.nullEquivalent(len(ctx.results)) && !rewriteCount
	}
	var legacy *plan.Expr
	if finalized {
		if len(projections) != 1 {
			return false
		}
		legacy = DeepCopyExpr(projections[0])
		budget := 4096
		if containsVolatileFunction(legacy) || !aggregateSpineExprWithinBudget(legacy, &budget) {
			return false
		}
		allowed := map[int32]bool{ctx.aggregateTag: true, ctx.topTag(): true}
		if err := plan.VisitExprTree(legacy, func(expr *plan.Expr) error {
			if col := expr.GetCol(); col != nil {
				if !allowed[col.RelPos] {
					return moerr.NewNYI(builder.GetContext(), "aggregate empty-result projection references an outer column")
				}
				typ := expr.Typ
				*expr = *makePlan2NullConstExprWithType()
				expr.Typ = typ
				expr.Typ.NotNullable = false
			}
			return nil
		}); err != nil {
			return false
		}
		var ok bool
		legacy, ok = builder.foldAggregateSpineLiteral(legacy)
		if !ok {
			return false
		}
	} else {
		legacy = makePlan2NullConstExprWithType()
		legacy.Typ = ctx.results[0].Typ
		legacy.Typ.NotNullable = false
		if rewriteCount {
			legacy = makePlan2Int64ConstExprWithType(0)
			legacy.Typ = ctx.results[0].Typ
		}
	}
	legacy.Typ = ctx.results[0].Typ
	if original.mayBeAbsent && !legacy.GetLit().Isnull {
		return false
	}
	if original.mayBePresent {
		if len(original.values) != 1 || original.values[0].GetLit() == nil {
			return false
		}
		value := DeepCopyExpr(original.values[0])
		value.Typ = ctx.results[0].Typ
		return exprStructuralEqual(value, legacy)
	}
	return original.mayBeAbsent
}

func (builder *QueryBuilder) foldAggregateSpineEmptyExpr(expr *plan.Expr, tag int32, values []*plan.Expr, newProofUsed *bool) (*plan.Expr, bool) {
	folded, ok := builder.substituteAggregateSpineEmptyExpr(expr, tag, values)
	if !ok {
		return nil, false
	}
	if folded.GetLit() == nil {
		*newProofUsed = true
	}
	return builder.foldAggregateSpineLiteral(folded)
}

// CASE is intentionally not folded by the general constant folder. For this
// proof, a literal condition selects only one branch; never evaluate the
// unselected branch or assume an unknown condition is true.
func (builder *QueryBuilder) foldAggregateSpineLiteral(expr *plan.Expr) (*plan.Expr, bool) {
	folded, err := ConstantFold(batch.EmptyForConstFoldBatch, expr, builder.compCtx.GetProcess(), false, true)
	if err != nil || folded == nil {
		return nil, false
	}
	if folded.GetLit() != nil {
		return folded, true
	}
	fn := folded.GetF()
	if fn == nil || fn.Func == nil {
		return nil, false
	}
	if fn.Func.ObjName == "cast" && len(fn.Args) >= 1 {
		arg, ok := builder.foldAggregateSpineLiteral(fn.Args[0])
		if ok && arg.GetLit().Isnull {
			null := makePlan2NullConstExprWithType()
			null.Typ = folded.Typ
			null.Typ.NotNullable = false
			return null, true
		}
	}
	if fn.Func.ObjName == "case" {
		if len(fn.Args) != 3 {
			return nil, false
		}
		condition, ok := builder.foldAggregateSpineLiteral(fn.Args[0])
		if !ok {
			return nil, false
		}
		selectTrue := false
		if !condition.GetLit().Isnull {
			value, isBool := condition.GetLit().Value.(*plan.Literal_Bval)
			if !isBool {
				return nil, false
			}
			selectTrue = value.Bval
		}
		branch := fn.Args[2]
		if selectTrue {
			branch = fn.Args[1]
		}
		selected, ok := builder.foldAggregateSpineLiteral(branch)
		if !ok {
			return nil, false
		}
		if !selected.GetLit().Isnull && (selected.Typ.Id != folded.Typ.Id ||
			selected.Typ.Width != folded.Typ.Width || selected.Typ.Scale != folded.Typ.Scale ||
			selected.Typ.Charset != folded.Typ.Charset) {
			return nil, false
		}
		selected.Typ = folded.Typ
		return selected, true
	}
	for i := range fn.Args {
		var ok bool
		fn.Args[i], ok = builder.foldAggregateSpineLiteral(fn.Args[i])
		if !ok {
			return nil, false
		}
	}
	folded, err = ConstantFold(batch.EmptyForConstFoldBatch, folded, builder.compCtx.GetProcess(), false, true)
	if err != nil || folded == nil || folded.GetLit() == nil {
		return nil, false
	}
	return folded, true
}

func (builder *QueryBuilder) substituteAggregateSpineEmptyExpr(expr *plan.Expr, tag int32, values []*plan.Expr) (*plan.Expr, bool) {
	budget := 4096
	if containsVolatileFunction(expr) || !aggregateSpineExprWithinBudget(expr, &budget) {
		return nil, false
	}
	folded, ok := replaceAggregateRefsForPostJoin(DeepCopyExpr(expr), tag, values)
	if !ok {
		return nil, false
	}
	var err error
	folded, err = ConstantFold(batch.EmptyForConstFoldBatch, folded, builder.compCtx.GetProcess(), false, true)
	return folded, err == nil && folded != nil
}

// The upper implicit aggregates in spine operate on a proven singleton. Fold
// them into scalar expressions so the existing empty-input restoration can run
// immediately after joining the lowest aggregate, before any upper consumer.
func (builder *QueryBuilder) prepareCorrelatedAggregateSpine(
	spine []*plan.Node, results []*plan.Expr, joinPreds []*plan.Expr,
) (int32, []*plan.Expr, error) {
	if len(spine) == 0 || len(results) == 0 {
		return 0, nil, moerr.NewNYI(builder.GetContext(), "correlated aggregate spine cannot be reconstructed")
	}
	lowest := spine[len(spine)-1]
	if lowest.NodeType != plan.Node_AGG {
		return 0, nil, moerr.NewNYI(builder.GetContext(), "correlated aggregate spine has no lowest aggregate")
	}
	restored := make([]*plan.Expr, len(lowest.AggList))
	for i, agg := range lowest.AggList {
		col := GetColExpr(agg.Typ, lowest.BindingTags[1], int32(i))
		col.Typ.NotNullable = false
		var err error
		restored[i], err = builder.restoreAggregateEmptyResult(col, agg, agg.GetF().Func.ObjName)
		if err != nil {
			return 0, nil, err
		}
	}

	root := spine[0]
	postJoin := make([]*plan.Expr, len(results))
	for i := range results {
		var expr *plan.Expr
		if root.NodeType == plan.Node_PROJECT && i < len(root.ProjectList) {
			expr = GetColExpr(root.ProjectList[i].Typ, root.BindingTags[0], int32(i))
		} else if root.NodeType == plan.Node_AGG && i < len(root.AggList) {
			expr = GetColExpr(root.AggList[i].Typ, root.BindingTags[1], int32(i))
		} else {
			return 0, nil, moerr.NewNYI(builder.GetContext(), "correlated aggregate spine output cannot be reconstructed")
		}
		budget := 4096
		for _, node := range spine[:len(spine)-1] {
			var err error
			if node.NodeType == plan.Node_PROJECT {
				expr, err = builder.replaceAggregateSpineTag(expr, node.BindingTags[0], node.ProjectList, nil, &budget)
			} else {
				expr, err = builder.replaceAggregateSpineTag(expr, node.BindingTags[1], nil, node.AggList, &budget)
			}
			if err != nil {
				return 0, nil, err
			}
		}
		if !containsTag(expr, lowest.BindingTags[1]) {
			// An upper COUNT(*) does not reference the lower aggregate result.
			// Its elimination must not suppress a fallible lower argument.
			for _, agg := range lowest.AggList {
				for _, arg := range agg.GetF().Args {
					if !isTruncationSafeRowExpr(arg) {
						return 0, nil, moerr.NewNYI(builder.GetContext(),
							"unobserved fallible aggregate in correlated CTE")
					}
				}
			}
		}
		var ok bool
		expr, ok = replaceAggregateRefsForPostJoin(expr, lowest.BindingTags[1], restored)
		if !ok {
			return 0, nil, moerr.NewNYI(builder.GetContext(), "correlated aggregate spine expression cannot be reconstructed")
		}
		var correlated bool
		expr, correlated = decreaseDepth(expr)
		if correlated {
			return 0, nil, moerr.NewNYI(builder.GetContext(), "deep correlated aggregate spine expression")
		}
		refreshExprNullabilityFromInputs(expr)
		resultType := results[i].Typ
		resultType.NotNullable = expr.Typ.NotNullable
		expr.Typ = resultType
		postJoin[i] = expr
	}

	// Pullup appended the correlation key to every PROJECT and upper AGG.
	// Unwind those references before bypassing the upper nodes.
	for _, node := range spine[:len(spine)-1] {
		for i, pred := range joinPreds {
			if node.NodeType == plan.Node_PROJECT {
				joinPreds[i] = replaceGroupTagRefs(pred, node.BindingTags[0], node.ProjectList)
			} else {
				joinPreds[i] = replaceGroupTagRefs(pred, node.BindingTags[0], node.GroupBy)
			}
		}
	}
	return lowest.NodeId, postJoin, nil
}

func (builder *QueryBuilder) replaceAggregateSpineTag(
	expr *plan.Expr, tag int32, projects, aggregates []*plan.Expr, budget *int,
) (*plan.Expr, error) {
	*budget--
	if *budget < 0 {
		return nil, moerr.NewNYI(builder.GetContext(), "correlated aggregate spine expression is too large")
	}
	switch item := expr.Expr.(type) {
	case *plan.Expr_Col:
		if item.Col.RelPos != tag {
			return expr, nil
		}
		pos := int(item.Col.ColPos)
		if projects != nil {
			if pos < 0 || pos >= len(projects) {
				return nil, moerr.NewNYI(builder.GetContext(), "correlated aggregate spine project reference is invalid")
			}
			if !aggregateSpineExprWithinBudget(projects[pos], budget) {
				return nil, moerr.NewNYI(builder.GetContext(), "correlated aggregate spine expression is too large")
			}
			return DeepCopyExpr(projects[pos]), nil
		}
		if pos < 0 || pos >= len(aggregates) {
			return nil, moerr.NewNYI(builder.GetContext(), "correlated aggregate spine aggregate reference is invalid")
		}
		replacement, err := builder.singletonAggregateExpr(aggregates[pos])
		if err != nil {
			return nil, err
		}
		if !aggregateSpineExprWithinBudget(replacement, budget) {
			return nil, moerr.NewNYI(builder.GetContext(), "correlated aggregate spine expression is too large")
		}
		return replacement, nil
	case *plan.Expr_F:
		for i, arg := range item.F.Args {
			var err error
			item.F.Args[i], err = builder.replaceAggregateSpineTag(arg, tag, projects, aggregates, budget)
			if err != nil {
				return nil, err
			}
		}
	case *plan.Expr_List, *plan.Expr_W, *plan.Expr_Sub:
		return nil, moerr.NewNYI(builder.GetContext(), "correlated aggregate spine expression is not scalar")
	}
	return expr, nil
}

func aggregateSpineExprWithinBudget(expr *plan.Expr, budget *int) bool {
	if expr == nil {
		return false
	}
	*budget--
	if *budget < 0 {
		return false
	}
	if fn := expr.GetF(); fn != nil {
		for _, arg := range fn.Args {
			if !aggregateSpineExprWithinBudget(arg, budget) {
				return false
			}
		}
	}
	return true
}

func (builder *QueryBuilder) singletonAggregateExpr(aggregate *plan.Expr) (*plan.Expr, error) {
	fn := aggregate.GetF()
	if fn == nil || fn.Func == nil {
		return nil, moerr.NewNYI(builder.GetContext(), "unsupported singleton aggregate")
	}
	fid, _ := BuiltinFunctionID(fn)
	switch fid {
	case function.STARCOUNT:
		one := makePlan2Int64ConstExprWithType(1)
		one.Typ = aggregate.Typ
		return one, nil
	case function.COUNT:
		if len(fn.Args) == 1 {
			arg := DeepCopyExpr(fn.Args[0])
			isNull, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "isnull", []*plan.Expr{arg})
			if err != nil {
				return nil, err
			}
			zero := makePlan2Int64ConstExprWithType(0)
			one := makePlan2Int64ConstExprWithType(1)
			zero.Typ, one.Typ = aggregate.Typ, aggregate.Typ
			return BindFuncExprImplByPlanExpr(builder.GetContext(), "case", []*plan.Expr{isNull, zero, one})
		}
	case function.MIN, function.MAX:
		if len(fn.Args) == 1 && makeTypeByPlan2Expr(fn.Args[0]).Eq(makeTypeByPlan2Expr(aggregate)) {
			return DeepCopyExpr(fn.Args[0]), nil
		}
	case function.SUM:
		if len(fn.Args) == 1 {
			switch types.T(fn.Args[0].Typ.Id) {
			case types.T_int8, types.T_int16, types.T_int32, types.T_int64,
				types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
				types.T_decimal64, types.T_decimal128, types.T_decimal256:
				resultType := aggregate.Typ
				resultType.NotNullable = false
				return appendCastBeforeExpr(builder.GetContext(), DeepCopyExpr(fn.Args[0]), resultType)
			}
		}
	}
	return nil, moerr.NewNYI(builder.GetContext(), "unsupported singleton aggregate in correlated CTE")
}

func (builder *QueryBuilder) restoreAggregateEmptyResult(
	aggregateExpr *plan.Expr,
	aggregate *plan.Expr,
	aggregateName string,
) (*plan.Expr, error) {
	baseID := int64(uint64(aggregate.GetF().Func.Obj) & function.DistinctMask)
	kind := aggexec.TraitsOf(baseID).EmptyResult
	if kind == aggexec.EmptyResultNull {
		return aggregateExpr, nil
	}
	if kind == aggexec.EmptyResultUnsupported {
		return nil, moerr.NewNYIf(builder.GetContext(),
			"aggregate %s in a correlated scalar projection will be supported in a future version", aggregateName)
	}

	isNullExpr, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "isnull", []*plan.Expr{aggregateExpr})
	if err != nil {
		return nil, err
	}
	emptyExpr, err := makeAggregateEmptyResultExpr(kind, aggregate.Typ)
	if err != nil {
		return nil, err
	}
	return BindFuncExprImplByPlanExpr(builder.GetContext(), "case", []*plan.Expr{
		isNullExpr,
		emptyExpr,
		DeepCopyExpr(aggregateExpr),
	})
}

func makeAggregateEmptyResultExpr(kind aggexec.EmptyResultKind, aggregateType plan.Type) (*plan.Expr, error) {
	var expr *plan.Expr
	switch types.T(aggregateType.Id) {
	case types.T_binary, types.T_varbinary:
		fill := byte(0)
		if kind == aggexec.EmptyResultAllBitsSet {
			fill = 0xff
		}
		expr = makePlan2VarBinaryConstExprWithType(string(bytes.Repeat([]byte{fill}, int(aggregateType.Width))))
	case types.T_uint64:
		value := uint64(0)
		if kind == aggexec.EmptyResultAllBitsSet {
			value = math.MaxUint64
		}
		expr = makePlan2Uint64ConstExprWithType(value)
	default:
		if kind == aggexec.EmptyResultAllBitsSet {
			return nil, moerr.NewInternalErrorNoCtxf("all-bits-set empty aggregate result has unsupported type %s", makeTypeByPlan2Expr(&plan.Expr{Typ: aggregateType}))
		}
		expr = makePlan2Int64ConstExprWithType(0)
	}
	expr.Typ = aggregateType
	expr.Typ.NotNullable = true
	return expr, nil
}

func replaceAggregateRefsForPostJoin(
	expr *plan.Expr,
	aggregateTag int32,
	projectedAggregates []*plan.Expr,
) (*plan.Expr, bool) {
	if expr == nil {
		return nil, false
	}

	switch item := expr.Expr.(type) {
	case *plan.Expr_Col:
		if item.Col.RelPos != aggregateTag {
			return nil, false
		}
		if item.Col.ColPos < 0 || int(item.Col.ColPos) >= len(projectedAggregates) {
			return nil, false
		}
		return DeepCopyExpr(projectedAggregates[item.Col.ColPos]), true
	case *plan.Expr_F:
		for i, arg := range item.F.Args {
			var ok bool
			item.F.Args[i], ok = replaceAggregateRefsForPostJoin(arg, aggregateTag, projectedAggregates)
			if !ok {
				return nil, false
			}
		}
		return expr, true
	case *plan.Expr_List:
		for i, arg := range item.List.List {
			var ok bool
			item.List.List[i], ok = replaceAggregateRefsForPostJoin(arg, aggregateTag, projectedAggregates)
			if !ok {
				return nil, false
			}
		}
		return expr, true
	case *plan.Expr_W, *plan.Expr_Sub:
		return nil, false
	default:
		return expr, true
	}
}

// scalarAggregatePagination checks the original scalar plan before its
// pagination is rewritten into a per-key window. The first return value
// prevents empty-input restoration for any aggregate when the result row may
// be removed. The second proves the row is always removed, so a detached
// COUNT HAVING predicate need not be evaluated above the join.
func (builder *QueryBuilder) scalarAggregatePagination(root int32) (unsafe, deleted bool) {
	for {
		n := builder.qry.Nodes[root]
		if n.Limit != nil {
			lit := n.Limit.GetLit()
			if lit == nil {
				unsafe = true
			} else if lit.GetU64Val() == 0 {
				deleted = true
			}
		}
		if n.Offset != nil {
			lit := n.Offset.GetLit()
			if lit == nil {
				unsafe = true
			} else if lit.GetU64Val() != 0 {
				deleted = true
			}
		}
		if n.NodeType == plan.Node_AGG || len(n.Children) != 1 {
			return unsafe || deleted, deleted
		}
		root = n.Children[0]
	}
}

// directScalarCountResult proves that a scalar output is a direct COUNT slot,
// even when ORDER BY or DISTINCT inserts pass-through projections. The proof
// stops at operators that can change the result expression or cardinality.
func (builder *QueryBuilder) directScalarCountResult(root int32, result *plan.Expr, aggregateTag int32) bool {
	for {
		n := builder.qry.Nodes[root]
		if n.NodeType == plan.Node_AGG {
			col := result.GetCol()
			if col == nil || col.RelPos != aggregateTag || col.ColPos < 0 ||
				int(col.ColPos) >= len(n.AggList) {
				return false
			}
			f := n.AggList[col.ColPos].GetF()
			return IsBuiltinFunction(f, function.COUNT, function.STARCOUNT)
		}
		if len(n.Children) != 1 {
			return false
		}
		switch n.NodeType {
		case plan.Node_PROJECT:
			if col := result.GetCol(); col != nil && len(n.BindingTags) == 1 &&
				col.RelPos == n.BindingTags[0] {
				if col.ColPos < 0 || int(col.ColPos) >= len(n.ProjectList) {
					return false
				}
				result = n.ProjectList[col.ColPos]
			}
		case plan.Node_SORT, plan.Node_DISTINCT, plan.Node_FILTER, plan.Node_PARTITION:
		case plan.Node_WINDOW:
			// A window can be a physical carrier for per-key LIMIT, but its
			// own output is not an aggregate result.
			if col := result.GetCol(); col != nil && len(n.BindingTags) > 0 &&
				col.RelPos == n.BindingTags[0] && col.ColPos == n.GetWindowIdx() {
				return false
			}
		default:
			return false
		}
		root = n.Children[0]
	}
}

func (builder *QueryBuilder) findAggrCount(aggrs []*plan.Expr) bool {
	for _, aggr := range aggrs {
		switch exprImpl := aggr.Expr.(type) {
		case *plan.Expr_F:
			if IsBuiltinFunction(exprImpl.F, function.COUNT, function.STARCOUNT) {
				return true
			}
		}
	}
	return false
}

// allAggregatesReturnNullOnEmpty is deliberately conservative. Pulling a deep
// correlated predicate through an aggregate turns its inner expression into a
// GROUP BY key. If that key has no input rows, the grouped plan has no row and
// the LEFT JOIN exposes NULL. Matching the aggregate's SQL result for empty
// input is necessary but not sufficient: the complete consuming expression
// must also reject that NULL. Unknown and newly added aggregates remain on the
// NYI path until their empty-input contract is verified here.
func allAggregatesReturnNullOnEmpty(aggrs []*plan.Expr) bool {
	if len(aggrs) == 0 {
		return false
	}

	for _, aggr := range aggrs {
		f := aggr.GetF()
		if f == nil || f.Func == nil {
			return false
		}

		fid, _ := function.DecodeOverloadID(f.Func.Obj & function.DistinctMask)
		switch fid {
		case function.MIN, function.MAX, function.SUM, function.AVG, function.ANY_VALUE:
		default:
			return false
		}
	}
	return true
}

// scalarAggregateResultReturnsNullOnEmpty verifies the missing-group contract
// through the scalar subquery's own result projection. It is not enough for
// the underlying aggregates to return NULL: a projection such as
// COALESCE(MAX(...), 0) observes that NULL, while the grouped rewrite has no
// row on which to evaluate the projection at all.
func scalarAggregateResultReturnsNullOnEmpty(ctx *BindContext) bool {
	return len(ctx.projects) > 0 &&
		allAggregatesReturnNullOnEmpty(ctx.aggregates) &&
		nullPropagatesFromAggregate(ctx.projects[0], ctx.aggregateTag)
}

// scalarAggregatePlanSupportsDeepCorrelation verifies the complete path from
// the scalar root to its implicit aggregate. pullupThroughAgg adds the deep
// correlation key to GROUP BY, so row limiting that was once evaluated inside
// each scalar invocation would otherwise become global across all keys.
//
// PROJECT is the only wrapper proven to remain per-key after that rewrite.
// LIMIT, OFFSET, rank, and every other operator stay on the NYI path until they
// are explicitly rewritten or proven partition-local.
func (builder *QueryBuilder) scalarAggregatePlanSupportsDeepCorrelation(nodeID, aggregateTag int32) bool {
	for range builder.qry.Nodes {
		if nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) {
			return false
		}

		node := builder.qry.Nodes[nodeID]
		if node == nil || node.Limit != nil || node.Offset != nil || node.RankOption != nil {
			return false
		}

		switch node.NodeType {
		case plan.Node_PROJECT:
			if len(node.Children) != 1 {
				return false
			}
			nodeID = node.Children[0]

		case plan.Node_AGG:
			return len(node.BindingTags) > 1 && node.BindingTags[1] == aggregateTag

		default:
			return false
		}
	}

	return false
}

func nullPropagatesFromAggregate(expr *plan.Expr, aggregateTag int32) bool {
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_Col:
		return exprImpl.Col.RelPos == aggregateTag

	case *plan.Expr_F:
		if !nullPropagatesThroughDeepScalarConsumer(exprImpl.F.Func) {
			return false
		}
		for _, arg := range exprImpl.F.Args {
			if nullPropagatesFromAggregate(arg, aggregateTag) {
				return true
			}
		}
	}

	return false
}

// nullPropagatesThroughDeepScalarConsumer identifies the deliberately narrow
// set of scalar functions through which a missing deep scalar result can be
// proven to remain NULL. Combined with a FILTER root, that means both the SQL
// expression and the decorrelated plan discard the enclosing input row.
//
// Keep this list conservative. In particular, COALESCE/CASE can observe NULL,
// and logical AND is not NULL-propagating for every input combination.
func nullPropagatesThroughDeepScalarConsumer(fn *plan.ObjectRef) bool {
	if fn == nil {
		return false
	}

	fid, _ := function.DecodeOverloadID(fn.Obj)
	switch fid {
	case function.EQUAL, function.NOT_EQUAL,
		function.GREAT_THAN, function.GREAT_EQUAL,
		function.LESS_THAN, function.LESS_EQUAL,
		function.NOT, function.CAST, function.CAST_STRICT,
		// The affine SUM-family rewrite materializes omitted aggregate
		// results with these registered STRICT operators.  Preserve the
		// NULL-on-empty proof through that derived expression; accepting a
		// broader function class here would also widen deep decorrelation to
		// consumers whose evaluation contract has not been audited.
		function.PLUS, function.MINUS, function.MULTI:
		return true
	default:
		return false
	}
}

// pushdownScalarAggregateKeys limits a decorrelated scalar aggregate to keys
// that can actually occur in the outer relation. Decorrelating
//
//	... where inner.key = outer.key
//
// currently adds inner.key to the aggregate GROUP BY, but leaves the
// aggregate input independent of the filtered outer relation. A SEMI join
// provides the missing dependency without duplicating rows (which an ordinary
// INNER JOIN would do when the outer relation has duplicate keys).
//
// This is deliberately conservative: the correlation must be direct equality
// on pulled-up group keys, all outer keys must come from one base-table
// binding, and that table must have a deterministic local WHERE predicate.
// Copying only that predicate domain is safe because it is a superset of the
// outer rows that survive the complete query. Volatile, computed-key,
// multi-table, derived, and unfiltered shapes retain the existing
// decorrelation plan.
func (builder *QueryBuilder) pushdownScalarAggregateKeys(subID int32, preds []*plan.Expr, ctx *BindContext) {
	aggNode := builder.findAggNodeBelow(subID)
	if aggNode == nil || len(aggNode.Children) != 1 || len(aggNode.BindingTags) == 0 {
		return
	}

	pairs := make([]scalarAggregateKeyPair, 0, len(preds))
	outerTag := int32(-1)

	for _, pred := range splitPlanConjunctions(preds) {
		f := pred.GetF()
		if f == nil || f.Func == nil {
			return
		}
		if f.Func.ObjName == "istrue" && len(f.Args) == 1 {
			f = f.Args[0].GetF()
			if f == nil || f.Func == nil {
				return
			}
		}
		if len(f.Args) != 2 || (f.Func.ObjName != "=" && !IsEqualFunc(f.Func.GetObj())) || isJSONNumericComparisonArgs(f.Args) {
			return
		}

		left := f.Args[0].GetCol()
		right := f.Args[1].GetCol()
		if left == nil || right == nil {
			return
		}

		leftGroupPos, leftIsGroup := builder.scalarAggregateGroupPos(subID, aggNode, left)
		rightGroupPos, rightIsGroup := builder.scalarAggregateGroupPos(subID, aggNode, right)
		var outer *plan.ColRef
		var groupPos int32
		switch {
		case leftIsGroup && !rightIsGroup:
			groupPos, outer = leftGroupPos, right
		case rightIsGroup && !leftIsGroup:
			groupPos, outer = rightGroupPos, left
		default:
			return
		}
		if groupPos < 0 || int(groupPos) >= len(aggNode.GroupBy) ||
			ctx == nil || ctx.bindingByTag[outer.RelPos] == nil {
			return
		}
		// pullupThroughAgg can add an arbitrary inner expression to GROUP BY.
		// Referencing that expression from both the aggregate and the new SEMI
		// predicate would evaluate it twice. Restrict this rewrite to direct
		// columns so volatile, stateful, or merely expensive computed keys keep
		// their original single-evaluation semantics.
		if aggNode.GroupBy[groupPos].GetCol() == nil {
			return
		}
		if outerTag >= 0 && outerTag != outer.RelPos {
			return
		}
		outerTag = outer.RelPos
		pairs = append(pairs, scalarAggregateKeyPair{
			outerPos: outer.ColPos,
			groupPos: groupPos,
		})
	}
	if len(pairs) == 0 {
		return
	}

	outerBinding := ctx.bindingByTag[outerTag]
	if outerBinding == nil || outerBinding.nodeId < 0 || int(outerBinding.nodeId) >= len(builder.qry.Nodes) {
		return
	}
	outerScan := builder.qry.Nodes[outerBinding.nodeId]
	if outerScan.NodeType != plan.Node_TABLE_SCAN || len(outerScan.Children) != 0 ||
		len(outerScan.BindingTags) == 0 || outerScan.BindingTags[0] != outerTag {
		return
	}

	outerTags := map[int32]bool{outerTag: true}
	domainFilters := make([]*plan.Expr, 0, len(ctx.whereFilters))
	for _, filter := range splitPlanConjunctions(ctx.whereFilters) {
		if !hasSubquery(filter) && !scalarAggregateDomainContainsVolatile(filter) &&
			containsTag(filter, outerTag) && containsOnlyTags(filter, outerTags) {
			domainFilters = append(domainFilters, DeepCopyExpr(filter))
		}
	}
	if len(domainFilters) == 0 {
		return
	}

	for _, pair := range pairs {
		if pair.outerPos < 0 || int(pair.outerPos) >= len(outerBinding.types) {
			return
		}
	}
	domainScan := DeepCopyNode(outerScan)
	domainScan.ScanSnapshot = DeepCopySnapshot(outerScan.ScanSnapshot)
	for _, filter := range domainFilters {
		domainScan.FilterList = append(domainScan.FilterList, DeepCopyExpr(filter))
	}
	builder.rebindScanNode(domainScan)
	domainTag := domainScan.BindingTags[0]
	joinPreds := make([]*plan.Expr, len(pairs))
	for i, pair := range pairs {
		innerKey := DeepCopyExpr(aggNode.GroupBy[pair.groupPos])
		domainKey := GetColExpr(*outerBinding.types[pair.outerPos], domainTag, pair.outerPos)
		cond, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*plan.Expr{innerKey, domainKey})
		if err != nil {
			return
		}
		joinPreds[i] = cond
	}
	// The key-domain join is logically sufficient, and preserves the existing
	// SEMI optimization for selective non-point domains. For a complete
	// primary-key point domain, the regular index pass only sees filters on a
	// scan; it does not necessarily turn this newly-created join into an index
	// join. Copy the proven point filters to the aggregate input after all join
	// predicates have been built. Unsupported aggregate input shapes retain the
	// existing SEMI plan without the scan-level copy.
	if scalarAggregateDomainHasPrimaryKeyPointFilter(outerBinding, outerScan, domainFilters) {
		builder.pushScalarAggregatePointFilters(
			aggNode, aggNode.Children[0], outerBinding, outerScan, pairs, domainFilters)
	}

	domainID := builder.appendNode(domainScan, ctx)
	joinID := builder.appendNode(&plan.Node{
		NodeType: plan.Node_JOIN,
		Children: []int32{aggNode.Children[0], domainID},
		JoinType: plan.Node_SEMI,
		OnList:   joinPreds,
		SpillMem: builder.joinSpillMem,
	}, ctx)
	aggNode.Children[0] = joinID
	if builder.scalarAggregateKeyDomains == nil {
		builder.scalarAggregateKeyDomains = make(map[int32]struct{})
	}
	builder.scalarAggregateKeyDomains[joinID] = struct{}{}
}

type scalarAggregateKeyPair struct {
	outerPos int32
	groupPos int32
}

func scalarAggregatePrimaryKeyPositions(binding *Binding, scan *plan.Node) ([]int32, bool) {
	if binding == nil || scan == nil || scan.TableDef == nil || scan.TableDef.Pkey == nil {
		return nil, false
	}
	pkeyNames := make([]string, 0, len(scan.TableDef.Pkey.Names))
	for _, name := range scan.TableDef.Pkey.Names {
		// Some older/synthetic TableDef producers leave empty padding entries
		// in Names.  They do not describe a key column and must not make an
		// otherwise valid composite-key proof fail closed.
		if catalog.ToLower(name) != "" {
			pkeyNames = append(pkeyNames, name)
		}
	}
	if len(pkeyNames) == 0 && scan.TableDef.Pkey.PkeyColName != "" {
		pkeyNames = []string{scan.TableDef.Pkey.PkeyColName}
	}
	if len(pkeyNames) == 0 {
		return nil, false
	}

	positions := make([]int32, 0, len(pkeyNames))
	seen := make(map[int32]struct{}, len(pkeyNames))
	for _, name := range pkeyNames {
		pos, ok := binding.colIdByName[catalog.ToLower(name)]
		if !ok || pos < 0 || int(pos) >= len(binding.cols) {
			return nil, false
		}
		if _, ok := seen[pos]; ok {
			continue
		}
		seen[pos] = struct{}{}
		positions = append(positions, pos)
	}
	return positions, len(positions) > 0
}

// scalarAggregateDomainHasPrimaryKeyPointFilter is a cost guard for
// scan-level point pushdown. A point domain is cheap to materialize and gives
// the optimizer a bounded input for the aggregate scan. For a broad
// predicate, keep the existing decorrelation plan without forcing a second
// wide key-domain scan or many index probes.
func scalarAggregateDomainHasPrimaryKeyPointFilter(
	binding *Binding,
	scan *plan.Node,
	filters []*plan.Expr,
) bool {
	pkeyPositions, ok := scalarAggregatePrimaryKeyPositions(binding, scan)
	if !ok {
		return false
	}
	required := make(map[int32]struct{}, len(pkeyPositions))
	for _, pos := range pkeyPositions {
		required[pos] = struct{}{}
	}
	matched := make(map[int32]struct{}, len(required))
	for _, filter := range splitPlanConjunctions(filters) {
		f := filter.GetF()
		if f == nil || f.Func == nil || f.Func.ObjName == "" {
			continue
		}
		if f.Func.ObjName == "istrue" && len(f.Args) == 1 {
			f = f.Args[0].GetF()
			if f == nil || f.Func == nil {
				continue
			}
		}
		if f.Func.ObjName != "=" || len(f.Args) != 2 {
			continue
		}

		var col *plan.ColRef
		var value *plan.Expr
		if left := f.Args[0].GetCol(); left != nil && left.RelPos == binding.tag {
			col, value = left, f.Args[1]
		} else if right := f.Args[1].GetCol(); right != nil && right.RelPos == binding.tag {
			col, value = right, f.Args[0]
		}
		if col == nil || !isRuntimeConstExpr(value) {
			continue
		}
		if _, ok := required[col.ColPos]; ok {
			matched[col.ColPos] = struct{}{}
		}
	}
	return len(matched) == len(required)
}

// pushScalarAggregatePointFilters copies a complete primary-key point domain
// from the outer table to the aggregate input.  The copy is valid only when
// every correlation key is the corresponding base-table column: for any
// surviving outer row, outer.pk = const and inner.pk = outer.pk imply
// inner.pk = const.  Keeping this as a separate proof also prevents a filter
// on a projection, cast, OR arm, or non-key column from being pushed into the
// aggregate by accident.
func (builder *QueryBuilder) pushScalarAggregatePointFilters(
	aggNode *plan.Node,
	aggInputID int32,
	binding *Binding,
	outerScan *plan.Node,
	pairs []scalarAggregateKeyPair,
	filters []*plan.Expr,
) bool {
	if aggNode == nil || binding == nil || outerScan == nil ||
		aggInputID < 0 || int(aggInputID) >= len(builder.qry.Nodes) {
		return false
	}
	aggInput := builder.qry.Nodes[aggInputID]
	for aggInput != nil && aggInput.NodeType == plan.Node_FILTER && len(aggInput.Children) == 1 {
		aggInput = builder.qry.Nodes[aggInput.Children[0]]
	}
	if aggInput == nil || aggInput.NodeType != plan.Node_TABLE_SCAN || len(aggInput.BindingTags) == 0 {
		return false
	}

	groupPosByOuterPos := make(map[int32]int32, len(pairs))
	for _, pair := range pairs {
		if pair.outerPos < 0 || pair.groupPos < 0 ||
			int(pair.groupPos) >= len(aggNode.GroupBy) {
			return false
		}
		groupExpr := aggNode.GroupBy[pair.groupPos]
		groupCol := groupExpr.GetCol()
		if groupCol == nil || groupCol.RelPos != aggInput.BindingTags[0] {
			return false
		}
		groupPosByOuterPos[pair.outerPos] = pair.groupPos
	}

	pkeyPositions, ok := scalarAggregatePrimaryKeyPositions(binding, outerScan)
	if !ok {
		return false
	}
	matched := make(map[int32]struct{}, len(pkeyPositions))
	newFilters := make([]*plan.Expr, 0, len(pkeyPositions))
	for _, filter := range splitPlanConjunctions(filters) {
		f := filter.GetF()
		if f == nil || f.Func == nil {
			continue
		}
		if f.Func.ObjName == "istrue" && len(f.Args) == 1 {
			f = f.Args[0].GetF()
			if f == nil || f.Func == nil {
				continue
			}
		}
		if f.Func.ObjName != "=" || len(f.Args) != 2 {
			continue
		}

		var outerCol *plan.ColRef
		var value *plan.Expr
		if left := f.Args[0].GetCol(); left != nil && left.RelPos == binding.tag {
			outerCol, value = left, f.Args[1]
		} else if right := f.Args[1].GetCol(); right != nil && right.RelPos == binding.tag {
			outerCol, value = right, f.Args[0]
		}
		if outerCol == nil || !isRuntimeConstExpr(value) {
			continue
		}
		groupPos, ok := groupPosByOuterPos[outerCol.ColPos]
		if !ok {
			continue
		}
		isPrimaryKeyPart := false
		for _, pkeyPos := range pkeyPositions {
			if pkeyPos == outerCol.ColPos {
				isPrimaryKeyPart = true
				break
			}
		}
		if !isPrimaryKeyPart {
			continue
		}
		if _, ok := matched[outerCol.ColPos]; ok {
			continue
		}

		pushed, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*plan.Expr{
			DeepCopyExpr(aggNode.GroupBy[groupPos]),
			DeepCopyExpr(value),
		})
		if err != nil {
			return false
		}
		newFilters = append(newFilters, pushed)
		matched[outerCol.ColPos] = struct{}{}
	}
	if len(matched) != len(pkeyPositions) {
		return false
	}
	aggInput.FilterList = append(aggInput.FilterList, newFilters...)
	return true
}

// scalarAggregateGroupPos resolves a pulled-up predicate column through the
// transparent unary projections above aggNode. It returns an AGG group-output
// position, never an aggregate-output position.
func (builder *QueryBuilder) scalarAggregateGroupPos(
	nodeID int32,
	aggNode *plan.Node,
	col *plan.ColRef,
) (int32, bool) {
	if col == nil || aggNode == nil || len(aggNode.BindingTags) == 0 {
		return 0, false
	}
	ref := *col
	for nodeID != aggNode.NodeId {
		if nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) {
			return 0, false
		}
		node := builder.qry.Nodes[nodeID]
		if node.NodeType == plan.Node_PROJECT && len(node.BindingTags) > 0 && ref.RelPos == node.BindingTags[0] {
			if ref.ColPos < 0 || int(ref.ColPos) >= len(node.ProjectList) {
				return 0, false
			}
			projected := node.ProjectList[ref.ColPos].GetCol()
			if projected == nil {
				return 0, false
			}
			ref = *projected
		}
		if len(node.Children) != 1 {
			return 0, false
		}
		nodeID = node.Children[0]
	}
	if ref.RelPos != aggNode.BindingTags[0] || ref.ColPos < 0 || int(ref.ColPos) >= len(aggNode.GroupBy) {
		return 0, false
	}
	return ref.ColPos, true
}

// scalarAggregateDomainContainsVolatile reports whether evaluating expr more than once can
// change its value. A copied predicate is evaluated by both the original
// outer scan and the aggregate-domain scan, so volatile or unknown functions
// must never be copied into the latter.
func scalarAggregateDomainContainsVolatile(expr *plan.Expr) bool {
	if expr == nil {
		return true
	}

	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_Sub:
		return true
	case *plan.Expr_F:
		if exprImpl.F == nil || exprImpl.F.Func == nil {
			return true
		}
		overload, ok := function.GetFunctionByIdWithoutError(exprImpl.F.Func.Obj)
		if !ok || overload.CannotFold() {
			return true
		}
		for _, arg := range exprImpl.F.Args {
			if scalarAggregateDomainContainsVolatile(arg) {
				return true
			}
		}
	case *plan.Expr_List:
		if exprImpl.List == nil {
			return true
		}
		for _, item := range exprImpl.List.List {
			if scalarAggregateDomainContainsVolatile(item) {
				return true
			}
		}
	}

	return false
}

// scalarAggregateProjectionPath identifies a scalar output that passes only
// through projections to an ungrouped aggregate. The output position is
// resolved before correlation pullup appends grouping keys and projections.
type scalarAggregateProjectionPath struct {
	aggNode      *plan.Node
	projects     []*plan.Node // outermost first
	aggregatePos int32
}

type scalarReaggAlias struct {
	ref      [2]int32
	groupPos int32
}

type scalarOuterOutput struct {
	ref     [2]int32
	typ     plan.Type
	aliases [][2]int32
}

// scalarProjectionAliases records pure column forwarding through transparent
// projections and filters down to the output owner. Projection cleanup may
// use any of these column tags for the same value.
func (builder *QueryBuilder) scalarProjectionAliases(childID int32, expr *plan.Expr) [][2]int32 {
	var aliases [][2]int32
	for i := 0; i < len(builder.qry.Nodes); i++ {
		col := expr.GetCol()
		if col == nil || childID < 0 || int(childID) >= len(builder.qry.Nodes) {
			break
		}
		child := builder.qry.Nodes[childID]
		switch child.NodeType {
		case plan.Node_PROJECT:
			if len(child.BindingTags) != 1 || col.RelPos != child.BindingTags[0] ||
				col.ColPos < 0 || int(col.ColPos) >= len(child.ProjectList) || len(child.Children) != 1 {
				return aliases
			}
			aliases = append(aliases, [2]int32{col.RelPos, col.ColPos})
			expr = child.ProjectList[col.ColPos]
			childID = child.Children[0]
		case plan.Node_AGG:
			if len(child.BindingTags) >= 2 &&
				((col.RelPos == child.BindingTags[0] && col.ColPos >= 0 && int(col.ColPos) < len(child.GroupBy)) ||
					(col.RelPos == child.BindingTags[1] && col.ColPos >= 0 && int(col.ColPos) < len(child.AggList))) {
				aliases = append(aliases, [2]int32{col.RelPos, col.ColPos})
			}
			return aliases
		case plan.Node_FILTER, plan.Node_SORT:
			if len(child.Children) != 1 {
				return aliases
			}
			childID = child.Children[0]
		case plan.Node_TABLE_SCAN, plan.Node_MATERIAL_SCAN:
			if len(child.BindingTags) == 1 && child.TableDef != nil &&
				col.RelPos == child.BindingTags[0] && col.ColPos >= 0 &&
				int(col.ColPos) < len(child.TableDef.Cols) {
				aliases = append(aliases, [2]int32{col.RelPos, col.ColPos})
			}
			return aliases
		default:
			return aliases
		}
	}
	return aliases
}

// collectScalarOuterOutputs walks only output boundaries. Descending through
// an AGG or PROJECT would admit columns that the next JOIN cannot read.
func (builder *QueryBuilder) collectScalarOuterOutputs(nodeID, outerTag, baseCols int32, ctx *BindContext) ([]scalarOuterOutput, bool) {
	var outputs []scalarOuterOutput
	seen := make(map[[2]int32]bool)
	neededByProjection := make(map[[2]int32]int)
	for _, expr := range ctx.projects {
		increaseRefCnt(expr, 1, neededByProjection)
	}
	for _, expr := range ctx.results {
		increaseRefCnt(expr, 1, neededByProjection)
	}
	add := func(ref [2]int32, typ plan.Type, aliases ...[2]int32) {
		if !seen[ref] {
			seen[ref] = true
			outputs = append(outputs, scalarOuterOutput{ref: ref, typ: typ, aliases: aliases})
		}
	}
	var visit func(int32) bool
	visit = func(id int32) bool {
		if id < 0 || int(id) >= len(builder.qry.Nodes) {
			return false
		}
		node := builder.qry.Nodes[id]
		switch node.NodeType {
		case plan.Node_TABLE_SCAN, plan.Node_MATERIAL_SCAN:
			if len(node.BindingTags) != 1 || node.TableDef == nil {
				return false
			}
			for i, col := range node.TableDef.Cols {
				add([2]int32{node.BindingTags[0], int32(i)}, col.Typ)
			}
			return true
		case plan.Node_PROJECT:
			if len(node.BindingTags) != 1 || len(node.Children) != 1 {
				return false
			}
			for i, expr := range node.ProjectList {
				add([2]int32{node.BindingTags[0], int32(i)}, expr.Typ,
					builder.scalarProjectionAliases(node.Children[0], expr)...)
			}
			return true
		case plan.Node_AGG:
			if len(node.BindingTags) < 2 {
				return false
			}
			groupCount := len(node.GroupBy)
			if aliases, synthetic := builder.scalarReaggAliases[id]; synthetic {
				if node.BindingTags[0] != outerTag || groupCount < int(baseCols) {
					return false
				}
				groupCount = int(baseCols)
				for i := 0; i < groupCount; i++ {
					add([2]int32{outerTag, int32(i)}, node.GroupBy[i].Typ)
				}
				for _, alias := range aliases {
					if alias.groupPos < 0 || int(alias.groupPos) >= len(node.GroupBy) {
						return false
					}
					add(alias.ref, node.GroupBy[alias.groupPos].Typ)
				}
			} else {
				for i, expr := range node.GroupBy {
					add([2]int32{node.BindingTags[0], int32(i)}, expr.Typ)
				}
			}
			for i, expr := range node.AggList {
				add([2]int32{node.BindingTags[1], int32(i)}, expr.Typ)
			}
			return true
		case plan.Node_JOIN:
			if len(node.Children) != 2 || !visit(node.Children[0]) {
				return false
			}
			switch node.JoinType {
			case plan.Node_LEFT, plan.Node_SINGLE, plan.Node_INNER:
				return visit(node.Children[1])
			case plan.Node_SEMI, plan.Node_ANTI:
				return true
			case plan.Node_MARK:
				if len(node.BindingTags) != 1 {
					return false
				}
				marker := [2]int32{node.BindingTags[0], 0}
				if neededByProjection[marker] > 0 || scalarMarkerNeededByWhere(ctx.whereFilters, marker) {
					add(marker, plan.Type{Id: int32(types.T_bool)})
				}
				return true
			default:
				return false
			}
		case plan.Node_FILTER, plan.Node_SORT:
			return len(node.Children) == 1 && visit(node.Children[0])
		default:
			return false
		}
	}
	if !visit(nodeID) {
		return nil, false
	}
	for i := int32(0); i < baseCols; i++ {
		if !seen[[2]int32{outerTag, i}] {
			return nil, false
		}
	}
	return outputs, true
}

// A stand-alone EXISTS filter may become a SEMI/ANTI join and no longer
// expose its marker. Composite WHERE expressions retain the marker value.
func scalarMarkerNeededByWhere(filters []*plan.Expr, marker [2]int32) bool {
	for _, filter := range filters {
		if !containsTag(filter, marker[0]) {
			continue
		}
		for expr := filter; expr != nil; {
			if col := expr.GetCol(); col != nil {
				if col.RelPos == marker[0] && col.ColPos == marker[1] {
					break
				}
				return true
			}
			fn := expr.GetF()
			if fn == nil || fn.Func == nil || len(fn.Args) != 1 ||
				(fn.Func.ObjName != "istrue" && fn.Func.ObjName != "not") {
				return true
			}
			expr = fn.Args[0]
		}
	}
	return false
}

func scalarAggregateProjectionFromSpine(spine []*plan.Node, outputPos int32) *scalarAggregateProjectionPath {
	path := &scalarAggregateProjectionPath{}
	for i, node := range spine {
		if node.NodeType == plan.Node_AGG {
			if len(node.Children) != 1 || len(node.BindingTags) < 2 ||
				outputPos < 0 || int(outputPos) >= len(node.AggList) {
				return nil
			}
			path.aggNode = node
			path.aggregatePos = outputPos
			return path
		}
		if node.NodeType != plan.Node_PROJECT || len(node.Children) != 1 ||
			len(node.BindingTags) != 1 || node.Limit != nil || node.Offset != nil ||
			len(node.OrderBy) != 0 || node.RankOption != nil ||
			outputPos < 0 || int(outputPos) >= len(node.ProjectList) || i+1 >= len(spine) {
			return nil
		}
		child := spine[i+1]
		selected := node.ProjectList[outputPos].GetCol()
		if selected == nil || selected.ColPos < 0 ||
			(child.NodeType == plan.Node_AGG && (len(child.BindingTags) < 2 || selected.RelPos != child.BindingTags[1])) ||
			(child.NodeType == plan.Node_PROJECT && (len(child.BindingTags) != 1 || selected.RelPos != child.BindingTags[0])) {
			return nil
		}
		path.projects = append(path.projects, node)
		outputPos = selected.ColPos
	}
	return nil
}

// A raw inner column becomes NULL on the unmatched side of a LEFT JOIN, so
// these aggregates see the same empty input they saw before decorrelation.
// COUNT(*) is handled separately by counting the reachable inner Row_ID.
func scalarWrappedAggregateArgIsNullOnNoMatch(agg *plan.Expr) bool {
	f := agg.GetF()
	fid, ok := BuiltinFunctionID(f)
	if !ok {
		return false
	}
	switch fid {
	case function.STARCOUNT:
		return true
	case function.MIN, function.MAX, function.SUM, function.COUNT, function.AVG:
		return len(f.Args) == 1 && f.Args[0].GetCol() != nil
	default:
		return false
	}
}

// flattenScalarSubqueryWithNonEqAgg handles scalar subqueries that have
// aggregation with non-equality correlated predicates.
//
// After pullupThroughAgg, inner expressions from non-eq predicates are added
// to GROUP BY, causing the AGG to produce multiple rows per outer row.
// Instead of using SINGLE JOIN (which would fail), we:
//  1. Bypass the inner AGG node
//  2. Use LEFT JOIN with all predicates applied directly
//  3. Add a new AGG on top that groups by outer columns
//
// This way the aggregate function operates on all matching raw rows,
// producing the correct result.
func (builder *QueryBuilder) flattenScalarSubqueryWithNonEqAgg(
	nodeID, subID int32, subCtx *BindContext, preds []*plan.Expr, ctx *BindContext,
	subquery *plan.SubqueryRef,
	wrappedAgg *scalarAggregateProjectionPath,
) (int32, *plan.Expr, error) {
	// Find the AGG node in the subquery plan
	aggNode := builder.findAggNodeBelow(subID)
	if wrappedAgg != nil {
		aggNode = wrappedAgg.aggNode
	}
	if aggNode == nil {
		return 0, nil, moerr.NewNYIf(builder.GetContext(),
			"aggregation with non equal predicate in scalar subquery will be supported in future version")
	}

	// This rewrite bypasses nodes above AGG by joining directly against the
	// AGG input. Only allow the simple scalar aggregate shape:
	//   AGG(...)
	// or:
	//   PROJECT(agg_col) -> AGG(...)
	// A pure aggregate-result expression can be rebuilt above the new AGG.
	// Other shapes (user GROUP BY keys, HAVING/FILTER, and wrapped computed
	// projections) need different rewrites to preserve scalar semantics.
	//
	// Note: pullupThroughAgg may have appended inner expressions of the
	// correlated predicates to aggNode.GroupBy.  Those entries do not affect
	// our rewrite because we bypass the inner AGG entirely, so we must not
	// inspect aggNode.GroupBy here.  Instead, use subCtx.groups, which holds
	// only the GROUP BY explicitly written by the user and is not mutated by
	// the pullup.
	if len(aggNode.BindingTags) == 0 || len(aggNode.Children) != 1 ||
		(wrappedAgg == nil && len(subCtx.groups) > 0) {
		return 0, nil, moerr.NewNYIf(builder.GetContext(),
			"aggregation with non equal predicate in scalar subquery will be supported in future version")
	}
	subRoot := builder.qry.Nodes[subID]
	if subRoot.Limit != nil || subRoot.Offset != nil || subRoot.RankOption != nil ||
		aggNode.Limit != nil || aggNode.Offset != nil || aggNode.RankOption != nil {
		return 0, nil, moerr.NewNYI(builder.GetContext(),
			"pagination in non-equality correlated aggregate is not supported")
	}
	if subquery.Child != nil && wrappedAgg == nil && subRoot == aggNode && len(subCtx.results) != len(aggNode.AggList) {
		return 0, nil, moerr.NewNYIf(builder.GetContext(),
			"aggregation with non equal predicate in scalar subquery will be supported in future version")
	}
	if wrappedAgg == nil && subRoot != aggNode {
		if subRoot.NodeType != plan.Node_PROJECT ||
			len(subRoot.Children) != 1 ||
			builder.qry.Nodes[subRoot.Children[0]] != aggNode ||
			len(subRoot.BindingTags) == 0 ||
			len(subRoot.ProjectList) == 0 {
			return 0, nil, moerr.NewNYIf(builder.GetContext(),
				"aggregation with non equal predicate in scalar subquery will be supported in future version")
		}

		resultCount := 1
		if subquery.Child != nil {
			resultCount = len(subCtx.results)
		}
		if len(subRoot.ProjectList) < resultCount {
			return 0, nil, moerr.NewNYIf(builder.GetContext(),
				"aggregation with non equal predicate in scalar subquery will be supported in future version")
		}
		for i := range resultCount {
			if subquery.Child == nil && rangeScalarResultSupported(subRoot.ProjectList[i], subCtx.aggregateTag, len(aggNode.AggList)) {
				continue
			}
			col, ok := subRoot.ProjectList[i].Expr.(*plan.Expr_Col)
			if !ok || col.Col == nil || col.Col.RelPos != subCtx.aggregateTag ||
				col.Col.ColPos < 0 || int(col.Col.ColPos) >= len(aggNode.AggList) {
				return 0, nil, moerr.NewNYIf(builder.GetContext(),
					"aggregation with non equal predicate in scalar subquery will be supported in future version")
			}
		}
	}

	groupTag := aggNode.BindingTags[0]
	innerID := aggNode.Children[0]
	// The raw-row rewrite removes only this aggregate. A lower aggregate
	// would still be grouped by the pulled-up correlation key and change
	// the input seen by the selected aggregate (for example SUM(MAX(x))).
	if builder.subtreeContainsAggregate(innerID) {
		return 0, nil, moerr.NewNYI(builder.GetContext(),
			"nested non-equality correlated aggregate cannot be safely decorrelated")
	}

	// pullupThroughProj may have rewritten predicates to reference the
	// PROJECT tag.  Unwind PROJECT first, then AGG, so that predicates
	// end up referencing columns from the scan below AGG.
	if wrappedAgg != nil {
		for _, projNode := range wrappedAgg.projects {
			for i, pred := range preds {
				preds[i] = replaceGroupTagRefs(pred, projNode.BindingTags[0], projNode.ProjectList)
			}
		}
	} else if subRoot.NodeType == plan.Node_PROJECT && len(subRoot.BindingTags) > 0 {
		for i, pred := range preds {
			preds[i] = replaceGroupTagRefs(pred, subRoot.BindingTags[0], subRoot.ProjectList)
		}
	}

	// Replace groupTag column refs in predicates with the actual GroupBy
	// expressions so they reference columns below the AGG (the scan).
	for i, pred := range preds {
		preds[i] = replaceGroupTagRefs(pred, groupTag, aggNode.GroupBy)
	}

	filterPreds, joinPreds := decreaseDepthAndDispatch(preds)
	if len(filterPreds) > 0 {
		return 0, nil, moerr.NewNYIf(builder.GetContext(),
			"correlated columns in scalar subquery deeper than 1 level will be supported in future version")
	}

	// Collect outer columns for GROUP BY.
	// Reuse the outer binding tag as the AGG's group tag so that existing
	// column references to the outer table remain valid after the AGG.
	//
	// Restrictions (avoid known correctness traps):
	//  1. Exactly one outer binding.  Multiple bindings would force us to
	//     pick a single tag for the AGG, dropping access to the others.
	//  2. Native row identity must survive the outer stream. Transparent inline
	//     CTEs can forward it privately; unknown output changes stay rejected.
	outerSource, outerOutputs, err := builder.rangeScalarOuterSource(nodeID, ctx, subquery.Child != nil)
	if err != nil {
		return 0, nil, err
	}
	outerBinding := ctx.bindings[0]
	if outerSource != nil {
		marker := outerSource.marker.GetCol()
		found := false
		for _, output := range outerOutputs {
			found = found || output.ref == [2]int32{marker.RelPos, marker.ColPos}
		}
		if !found {
			// The first private group slot precedes any earlier scalar/MARK
			// outputs, keeping identity stable across consecutive aggregates.
			outerOutputs = append([]scalarOuterOutput{{
				ref: [2]int32{marker.RelPos, marker.ColPos}, typ: outerSource.marker.Typ, aliases: outerSource.aliases,
			}}, outerOutputs...)
		}
	}
	outerGroupBy := make([]*plan.Expr, 0, len(outerBinding.cols))
	for i := range outerBinding.cols {
		outerGroupBy = append(outerGroupBy, GetColExpr(*outerBinding.types[i], outerBinding.tag, int32(i)))
	}
	passthrough := make([]scalarReaggAlias, 0, len(outerOutputs))
	aliased := make(map[[2]int32]bool)
	for _, output := range outerOutputs {
		if output.ref[0] == outerBinding.tag && output.ref[1] < int32(len(outerBinding.cols)) {
			if outerSource != nil {
				// Projection elimination can expose the source tag above this
				// aggregate. Keep its proven aliases at the same visible slot.
				for _, alias := range output.aliases {
					if alias != output.ref && !aliased[alias] {
						passthrough = append(passthrough, scalarReaggAlias{ref: alias, groupPos: output.ref[1]})
						aliased[alias] = true
					}
				}
			}
			continue
		}
		groupPos := int32(len(outerGroupBy))
		passthrough = append(passthrough, scalarReaggAlias{ref: output.ref, groupPos: groupPos})
		aliased[output.ref] = true
		for _, alias := range output.aliases {
			if !aliased[alias] {
				passthrough = append(passthrough, scalarReaggAlias{ref: alias, groupPos: groupPos})
				aliased[alias] = true
			}
		}
		outerGroupBy = append(outerGroupBy, GetColExpr(output.typ, output.ref[0], output.ref[1]))
	}
	// Reuse the outer binding tag as groupTag so outer column refs
	// (RelPos == outerBinding.tag) resolve through the AGG node directly.
	reuseGroupTag := outerBinding.tag

	// Build the aggregate expressions — deep copy so we don't mutate the
	// original AGG node.
	var aggExprs []*plan.Expr
	if wrappedAgg != nil {
		if wrappedAgg.aggregatePos < 0 || int(wrappedAgg.aggregatePos) >= len(aggNode.AggList) {
			return 0, nil, moerr.NewNYI(builder.GetContext(), "correlated aggregate output is unavailable")
		}
		aggExprs = []*plan.Expr{DeepCopyExpr(aggNode.AggList[wrappedAgg.aggregatePos])}
		if !scalarWrappedAggregateArgIsNullOnNoMatch(aggExprs[0]) {
			return 0, nil, moerr.NewNYI(builder.GetContext(),
				"non-equality correlated aggregate argument cannot be safely evaluated on an unmatched row")
		}
	} else {
		aggExprs = make([]*plan.Expr, len(aggNode.AggList))
		for i, agg := range aggNode.AggList {
			aggExprs[i] = DeepCopyExpr(agg)
		}
	}

	// A LEFT JOIN creates one synthetic row for an unmatched outer row.
	// Only the inner scan's accessible Row_ID distinguishes it from real input.
	markerCol, innerSource, innerColCount, err := builder.rangeScalarInnerSource(innerID)
	if err != nil {
		return 0, nil, err
	}
	markerCol.Typ.NotNullable = false // nullable after the LEFT JOIN
	markerTag := markerCol.GetCol().RelPos
	markerIsNull, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "isnull", []*plan.Expr{markerCol})
	if err != nil {
		return 0, nil, err
	}
	for _, agg := range aggExprs {
		f := agg.GetF()
		if !rangeScalarAggregateInputSupported(agg, markerTag, innerColCount, innerSource) {
			return 0, nil, moerr.NewNYI(builder.GetContext(),
				"unsupported non-equality correlated aggregate input")
		}
		fid, _ := function.DecodeOverloadID(f.Func.Obj & function.DistinctMask)
		if fid == function.STARCOUNT {
			fGet, err := function.GetFunctionByName(builder.GetContext(), "count", []types.Type{makeTypeByPlan2Expr(markerCol)})
			if err != nil {
				return 0, nil, err
			}
			f.Func.ObjName = "count"
			f.Func.Obj = fGet.GetEncodedOverloadID()
			f.Args = []*plan.Expr{DeepCopyExpr(markerCol)}
			retType := fGet.GetReturnType()
			agg.Typ = makePlan2Type(&retType)
			agg.Typ.NotNullable = true
			continue
		}
		for i, arg := range f.Args {
			masked, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "case", []*plan.Expr{
				DeepCopyExpr(markerIsNull), makePlan2NullConstExprWithType(), arg,
			})
			if err != nil {
				return 0, nil, err
			}
			masked.Typ.NotNullable = false
			f.Args[i] = masked
		}
		// The synthetic unmatched row is masked to NULL. COUNT still yields
		// zero, while the other admitted aggregates can return NULL.
		agg.Typ.NotNullable = fid == function.COUNT
	}

	outerSource.publish()
	innerSource.publish()

	// LEFT JOIN outer with inner scan, all predicates as join conditions
	nodeID = builder.appendNode(&plan.Node{
		NodeType: plan.Node_JOIN,
		Children: []int32{nodeID, innerID},
		JoinType: plan.Node_LEFT,
		OnList:   joinPreds,
		SpillMem: builder.joinSpillMem,
	}, ctx)

	// New AGG: group by outer columns, compute aggregates on raw inner rows
	newAggTag := builder.genNewBindTag()
	nodeID = builder.appendNode(&plan.Node{
		NodeType:    plan.Node_AGG,
		Children:    []int32{nodeID},
		GroupBy:     outerGroupBy,
		AggList:     aggExprs,
		BindingTags: []int32{reuseGroupTag, newAggTag},
		SpillMem:    builder.aggSpillMem,
	}, ctx)
	if builder.scalarReaggAliases == nil {
		builder.scalarReaggAliases = make(map[int32][]scalarReaggAlias)
	}
	builder.scalarReaggAliases[nodeID] = passthrough

	if subquery.Child != nil {
		projects := make([]*plan.Expr, len(subCtx.results))
		for i := range subCtx.results {
			aggregatePos := int32(i)
			if subRoot != aggNode {
				aggregatePos = subRoot.ProjectList[i].GetCol().ColPos
			}
			projects[i] = GetColExpr(aggExprs[aggregatePos].Typ, newAggTag, aggregatePos)
		}
		retExpr, err := builder.generateRowComparisonWithProjects(subquery.Op, subquery.Child, projects, true)
		return nodeID, retExpr, err
	}

	if wrappedAgg == nil && subRoot != aggNode {
		if col := subRoot.ProjectList[0].GetCol(); col != nil {
			return nodeID, GetColExpr(aggExprs[col.ColPos].Typ, newAggTag, col.ColPos), nil
		}
		projects := make([]*plan.Expr, len(aggExprs))
		for i, agg := range aggExprs {
			projects[i] = GetColExpr(agg.Typ, newAggTag, int32(i))
		}
		retExpr, ok := replaceAggregateRefsForPostJoin(DeepCopyExpr(subRoot.ProjectList[0]), subCtx.aggregateTag, projects)
		if !ok {
			return 0, nil, moerr.NewNYI(builder.GetContext(), "non-equality aggregate result cannot be reprojected")
		}
		return nodeID, retExpr, nil
	}
	return nodeID, GetColExpr(aggExprs[0].Typ, newAggTag, 0), nil
}

// subtreeContainsAggregate checks every reachable child, including JOIN
// branches. An invalid node reference cannot prove the raw-row precondition.
func (builder *QueryBuilder) subtreeContainsAggregate(root int32) bool {
	seen := make(map[int32]struct{})
	pending := []int32{root}
	for len(pending) > 0 {
		id := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		if id < 0 || int(id) >= len(builder.qry.Nodes) || builder.qry.Nodes[id] == nil {
			return true
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		node := builder.qry.Nodes[id]
		if node.NodeType == plan.Node_AGG {
			return true
		}
		pending = append(pending, node.Children...)
	}
	return false
}

// findAggNodeBelow walks down from nodeID through single-child nodes to find
// the first AGG node.
func (builder *QueryBuilder) findAggNodeBelow(nodeID int32) *plan.Node {
	for {
		node := builder.qry.Nodes[nodeID]
		if node.NodeType == plan.Node_AGG {
			return node
		}
		if len(node.Children) != 1 {
			return nil
		}
		nodeID = node.Children[0]
	}
}

// findReachableRowIDColRef returns a Row_ID only when the current subtree
// demonstrably outputs the base-table binding unchanged. Projection, aggregate,
// distinct, window, and join boundaries do not preserve that guarantee.
func (builder *QueryBuilder) findReachableRowIDColRef(nodeID int32) *plan.Expr {
	for {
		if nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) {
			return nil
		}
		node := builder.qry.Nodes[nodeID]
		if node.NodeType == plan.Node_TABLE_SCAN {
			return builder.findRowIDColRef(nodeID)
		}
		if len(node.Children) != 1 {
			return nil
		}
		switch node.NodeType {
		case plan.Node_FILTER, plan.Node_SORT:
			nodeID = node.Children[0]
		default:
			return nil
		}
	}
}

// findPreservedOuterRowIDColRef also accepts joins that emit at most one row
// per left row and reaggregations built by this rewrite.
func (builder *QueryBuilder) findPreservedOuterRowIDColRef(nodeID int32) *plan.Expr {
	if marker := builder.findReachableRowIDColRef(nodeID); marker != nil {
		return marker
	}
	if nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) {
		return nil
	}
	node := builder.qry.Nodes[nodeID]
	switch node.NodeType {
	case plan.Node_JOIN:
		if len(node.Children) == 2 && (node.JoinType == plan.Node_SINGLE ||
			node.JoinType == plan.Node_SEMI || node.JoinType == plan.Node_ANTI ||
			node.JoinType == plan.Node_MARK) {
			return builder.findPreservedOuterRowIDColRef(node.Children[0])
		}
	case plan.Node_AGG:
		if _, synthetic := builder.scalarReaggAliases[nodeID]; !synthetic || len(node.Children) != 1 {
			return nil
		}
		join := builder.qry.Nodes[node.Children[0]]
		if join.NodeType != plan.Node_JOIN || join.JoinType != plan.Node_LEFT || len(join.Children) != 2 {
			return nil
		}
		marker := builder.findPreservedOuterRowIDColRef(join.Children[0])
		if marker == nil || marker.GetCol() == nil {
			return nil
		}
		pos := marker.GetCol().ColPos
		if pos < 0 || int(pos) >= len(node.GroupBy) ||
			node.GroupBy[pos].GetCol() == nil ||
			node.GroupBy[pos].GetCol().RelPos != marker.GetCol().RelPos ||
			node.GroupBy[pos].GetCol().ColPos != pos {
			return nil
		}
		return marker
	case plan.Node_FILTER, plan.Node_SORT:
		if len(node.Children) == 1 {
			return builder.findPreservedOuterRowIDColRef(node.Children[0])
		}
	}
	return nil
}

// findRowIDColRef walks down from nodeID through single-child nodes to find
// a TABLE_SCAN, and returns a column reference to its Row_ID column.
//
// Row_ID is always present and NotNullable on a base TABLE_SCAN, so it
// makes a safe "match marker": after a LEFT JOIN, Row_ID is non-null on
// matched rows and NULL on non-matched rows, which is exactly what
// count(marker) needs to distinguish "no inner row" from "matched zero
// inner rows".
//
// Returns nil if the walk hits a multi-child node, a non-TABLE_SCAN leaf,
// or a TABLE_SCAN whose TableDef does not expose Row_ID.
func (builder *QueryBuilder) findRowIDColRef(nodeID int32) *plan.Expr {
	for {
		node := builder.qry.Nodes[nodeID]
		if node.NodeType == plan.Node_TABLE_SCAN {
			if node.TableDef == nil || node.TableDef.Name2ColIndex == nil {
				return nil
			}
			idx, ok := node.TableDef.Name2ColIndex[catalog.Row_ID]
			if !ok || int(idx) >= len(node.TableDef.Cols) {
				return nil
			}
			col := node.TableDef.Cols[idx]
			typ := col.Typ
			typ.NotNullable = true
			return GetColExpr(typ, node.BindingTags[0], idx)
		}
		if len(node.Children) != 1 {
			return nil
		}
		nodeID = node.Children[0]
	}
}

// replaceGroupTagRefs replaces column references with RelPos == groupTag
// with the corresponding GroupBy expression (deep-copied).
func replaceGroupTagRefs(expr *plan.Expr, groupTag int32, groupBy []*plan.Expr) *plan.Expr {
	switch e := expr.Expr.(type) {
	case *plan.Expr_Col:
		if e.Col.RelPos == groupTag && int(e.Col.ColPos) < len(groupBy) {
			return DeepCopyExpr(groupBy[e.Col.ColPos])
		}
	case *plan.Expr_F:
		for i, arg := range e.F.Args {
			e.F.Args[i] = replaceGroupTagRefs(arg, groupTag, groupBy)
		}
	}
	return expr
}

// Defer a scalar COUNT HAVING predicate until after the missing-group COUNT
// fallback. Applying it inside AGG loses the distinction between a filtered
// aggregate row and an empty aggregate group.
func (builder *QueryBuilder) correlatedLocalCTEInBranch(root int32) bool {
	var visit func(int32) bool
	visit = func(id int32) bool {
		n := builder.qry.Nodes[id]
		if builder.localCTERoots[id] || (n.NodeType == plan.Node_FILTER && len(n.Children) == 1 &&
			builder.localCTERoots[n.Children[0]]) {
			for _, e := range localCTENodeExprs(n) {
				if hasCorrCol(e) {
					return true
				}
			}
		}
		for _, child := range n.Children {
			if visit(child) {
				return true
			}
		}
		return false
	}
	return visit(root)
}

func (builder *QueryBuilder) hasCorrelatedLocalCTEHaving(root int32) bool {
	id := root
	for {
		n := builder.qry.Nodes[id]
		var agg *plan.Node
		if n.NodeType == plan.Node_AGG {
			agg = n
		} else if n.NodeType == plan.Node_FILTER && len(n.Children) == 1 &&
			builder.qry.Nodes[n.Children[0]].NodeType == plan.Node_AGG {
			agg = builder.qry.Nodes[n.Children[0]]
		}
		if agg != nil && len(n.FilterList) > 0 && len(agg.Children) == 1 &&
			builder.correlatedLocalCTEInBranch(agg.Children[0]) {
			return true
		}
		if len(n.Children) != 1 {
			return false
		}
		id = n.Children[0]
	}
}

func (builder *QueryBuilder) hasCorrelatedConsumerInput(root int32) bool {
	if builder.correlatedLocalCTEInBranch(root) {
		return true
	}
	var visit func(int32) bool
	visit = func(id int32) bool {
		n := builder.qry.Nodes[id]
		for _, expr := range localCTENodeExprs(n) {
			if hasCorrCol(expr) {
				return true
			}
		}
		for _, child := range n.Children {
			if visit(child) {
				return true
			}
		}
		return false
	}
	return visit(root)
}

// Prove the scalar expression depends only on this COUNT and constants.
// Transparent ORDER BY/DISTINCT projections may change its visible tag.
func (builder *QueryBuilder) scalarCountHavingProjection(root int32, result *plan.Expr, aggregateTag int32) bool {
	for {
		n := builder.qry.Nodes[root]
		if n.NodeType == plan.Node_AGG {
			if len(n.AggList) != 1 || len(n.BindingTags) < 2 || n.BindingTags[1] != aggregateTag {
				return false
			}
			_, ok := replaceAggregateRefsForPostJoin(DeepCopyExpr(result), aggregateTag,
				[]*plan.Expr{GetColExpr(n.AggList[0].Typ, aggregateTag, 0)})
			return ok
		}
		if len(n.Children) != 1 {
			return false
		}
		switch n.NodeType {
		case plan.Node_PROJECT:
			if col := result.GetCol(); col != nil && len(n.BindingTags) == 1 &&
				col.RelPos == n.BindingTags[0] {
				if col.ColPos < 0 || int(col.ColPos) >= len(n.ProjectList) {
					return false
				}
				result = n.ProjectList[col.ColPos]
			}
		case plan.Node_SORT, plan.Node_DISTINCT, plan.Node_FILTER:
		default:
			return false
		}
		root = n.Children[0]
	}
}

func (builder *QueryBuilder) detachCorrelatedCountHaving(root int32, ctx *BindContext) (*plan.Expr, error) {
	id := root
	parentID := int32(-1)
	for {
		n := builder.qry.Nodes[id]
		var agg *plan.Node
		if n.NodeType == plan.Node_AGG {
			agg = n
		} else if n.NodeType == plan.Node_FILTER && len(n.Children) == 1 &&
			builder.qry.Nodes[n.Children[0]].NodeType == plan.Node_AGG {
			agg = builder.qry.Nodes[n.Children[0]]
		}
		if agg != nil && len(n.FilterList) != 0 &&
			len(agg.Children) == 1 && builder.hasCorrelatedConsumerInput(agg.Children[0]) {
			if len(agg.AggList) != 1 ||
				!IsBuiltinFunction(agg.AggList[0].GetF(), function.COUNT, function.STARCOUNT) {
				// Leave other aggregate HAVING paths on their existing route.
				return nil, nil
			}
			if len(agg.GroupBy) != 0 || len(ctx.groups) != 0 {
				// An explicit group has no synthetic empty-input row; the
				// existing grouped HAVING path already preserves that contract.
				return nil, nil
			}
			if len(ctx.results) != 1 ||
				!builder.scalarCountHavingProjection(root, ctx.results[0], ctx.aggregateTag) {
				// A CTE aggregate behind an outer consumer is not the
				// scalar result. Leave its HAVING attached; the aggregate
				// spine must prove any row-removal reconstruction instead.
				return nil, nil
			}
			// Validate every conjunct before detaching any filter: both ordinary
			// scalar queries and local CTE consumers can carry a bound IN list.
			for _, cond := range n.FilterList {
				if _, ok := replaceCountHavingResult(cond, ctx.aggregateTag,
					GetColExpr(agg.AggList[0].Typ, ctx.aggregateTag, 0)); !ok {
					return nil, moerr.NewNYI(builder.GetContext(), "correlated COUNT HAVING condition cannot be restored")
				}
			}
			having, err := combinePlanExprsBalanced(builder.GetContext(), "and", n.FilterList)
			if err != nil {
				return nil, err
			}
			n.FilterList = nil
			if n.NodeType == plan.Node_FILTER && parentID >= 0 {
				builder.qry.Nodes[parentID].Children[0] = n.Children[0]
			}
			return having, nil
		}
		if len(n.Children) != 1 {
			return nil, nil
		}
		parentID = id
		id = n.Children[0]
	}
}

func replaceCountHavingResult(expr *plan.Expr, aggregateTag int32, result *plan.Expr) (*plan.Expr, bool) {
	if col := expr.GetCol(); col != nil {
		if col.RelPos != aggregateTag || col.ColPos != 0 {
			return nil, false
		}
		return DeepCopyExpr(result), true
	}
	if corr := expr.GetCorr(); corr != nil {
		// HAVING now runs above the join: its immediate outer reference
		// belongs to this query block, including when nested in an IN list.
		if corr.Depth != 1 {
			return nil, false
		}
		return GetColExpr(expr.Typ, corr.RelPos, corr.ColPos), true
	}
	copy := DeepCopyExpr(expr)
	if f := copy.GetF(); f != nil {
		for i, arg := range f.Args {
			var ok bool
			f.Args[i], ok = replaceCountHavingResult(arg, aggregateTag, result)
			if !ok {
				return nil, false
			}
		}
		return copy, true
	}
	if list := copy.GetList(); list != nil {
		for i, item := range list.List {
			var ok bool
			list.List[i], ok = replaceCountHavingResult(item, aggregateTag, result)
			if !ok {
				return nil, false
			}
		}
		return copy, true
	}
	switch copy.Expr.(type) {
	case *plan.Expr_Lit, *plan.Expr_P, *plan.Expr_V, *plan.Expr_T:
		return copy, true
	default:
		return nil, false
	}
}

func correlatedIdentityOuterKey(expr *plan.Expr) (*plan.CorrColRef, bool) {
	f := expr.GetF()
	if f == nil || f.Func == nil || f.Func.ObjName != "=" || len(f.Args) != 2 || isJSONNumericComparisonArgs(f.Args) {
		return nil, false
	}
	if c := f.Args[0].GetCorr(); c != nil && c.Depth == 1 && f.Args[1].GetCol() != nil {
		return c, true
	}
	if c := f.Args[1].GetCorr(); c != nil && c.Depth == 1 && f.Args[0].GetCol() != nil {
		return c, true
	}
	return nil, false
}

func correlatedWindowIdentityKey(expr *plan.Expr) (*plan.Expr, bool) {
	f := expr.GetF()
	if f == nil || f.Func == nil || f.Func.ObjName != "=" || len(f.Args) != 2 || isJSONNumericComparisonArgs(f.Args) {
		return nil, false
	}
	if f.Args[0].GetCorr() != nil && f.Args[0].GetCorr().Depth == 1 && f.Args[1].GetCol() != nil {
		return f.Args[1], true
	}
	if f.Args[1].GetCorr() != nil && f.Args[1].GetCorr().Depth == 1 && f.Args[0].GetCol() != nil {
		return f.Args[0], true
	}
	return nil, false
}

// An unpaginated unary PROJECT or SORT is transparent to root pagination.
func isTransparentSubqueryRoot(node *plan.Node) bool {
	return len(node.Children) == 1 && node.Limit == nil && node.Offset == nil &&
		(node.NodeType == plan.Node_PROJECT || node.NodeType == plan.Node_SORT)
}

func (builder *QueryBuilder) pullupCorrelatedPredicates(
	nodeID int32,
	ctx *BindContext,
	subqueryType plan.SubqueryRef_Type,
	isSubqueryRoot bool,
	crossedAggregate *bool,
	paginationWindowID *int32,
) (int32, []*plan.Expr, error) {
	node := builder.qry.Nodes[nodeID]

	var preds []*plan.Expr
	var err error

	var subPreds []*plan.Expr
	childIsSubqueryRoot := isSubqueryRoot && isTransparentSubqueryRoot(node)
	for i, childID := range node.Children {
		node.Children[i], subPreds, err = builder.pullupCorrelatedPredicates(
			childID, ctx, subqueryType, childIsSubqueryRoot, crossedAggregate, paginationWindowID)
		if err != nil {
			return 0, nil, err
		}

		preds = append(preds, subPreds...)
	}

	switch node.NodeType {
	case plan.Node_AGG:
		if len(preds) > 0 {
			*crossedAggregate = true
		}
		groupTag := node.BindingTags[0]
		for _, pred := range preds {
			builder.pullupThroughAgg(ctx, node, groupTag, pred)
		}

	case plan.Node_PROJECT:
		projectTag := node.BindingTags[0]
		for _, pred := range preds {
			builder.pullupThroughProj(ctx, node, projectTag, pred)
		}

	case plan.Node_WINDOW:
		// A window is evaluated independently for every correlated input
		// row. The partition operator, as well as the window specification,
		// must receive the identity key so the physical input is grouped.
		for _, pred := range preds {
			innerKey, ok := correlatedWindowIdentityKey(pred)
			if !ok {
				return 0, nil, moerr.NewNYI(builder.GetContext(), "correlated filter cannot cross window")
			}
			for _, spec := range node.WinSpecList {
				if w := spec.GetW(); w != nil {
					w.PartitionBy = append(w.PartitionBy, DeepCopyExpr(innerKey))
				}
			}
			if child := builder.qry.Nodes[node.Children[0]]; child.NodeType == plan.Node_PARTITION {
				child.OrderBy = append(child.OrderBy, &plan.OrderBySpec{Expr: DeepCopyExpr(innerKey), Flag: plan.OrderBySpec_INTERNAL})
			} else {
				partition := builder.appendNode(&plan.Node{
					NodeType: plan.Node_PARTITION, Children: []int32{node.Children[0]},
					OrderBy:     []*plan.OrderBySpec{{Expr: DeepCopyExpr(innerKey), Flag: plan.OrderBySpec_INTERNAL}},
					BindingTags: node.BindingTags,
				}, ctx)
				node.Children[0] = partition
			}
		}

	case plan.Node_UNION_ALL:
		left := builder.qry.Nodes[node.Children[0]]
		right := builder.qry.Nodes[node.Children[1]]
		pos := int32(len(node.ProjectList))
		if len(left.ProjectList) == int(pos) && len(right.ProjectList) == int(pos) {
			break
		}
		// The two arms must export the same hidden identity slot as well as
		// their user columns. Collapse their matching correlation predicates
		// into a single predicate on the union's new output slot.
		if len(node.Children) != 2 || len(preds) != 2 || len(node.BindingTags) != 1 {
			return 0, nil, moerr.NewNYI(builder.GetContext(), "correlated local CTE: UNION ALL without matching row identities")
		}
		leftKey, leftOK := correlatedWindowIdentityKey(preds[0])
		rightKey, rightOK := correlatedWindowIdentityKey(preds[1])
		leftCorr, leftCorrOK := correlatedIdentityOuterKey(preds[0])
		rightCorr, rightCorrOK := correlatedIdentityOuterKey(preds[1])
		if !leftOK || !rightOK || !leftCorrOK || !rightCorrOK ||
			leftCorr.RelPos != rightCorr.RelPos || leftCorr.ColPos != rightCorr.ColPos ||
			leftKey.GetCol() == nil || rightKey.GetCol() == nil ||
			int(leftKey.GetCol().ColPos) != int(pos) || int(rightKey.GetCol().ColPos) != int(pos) ||
			len(left.ProjectList) != int(pos)+1 || len(right.ProjectList) != int(pos)+1 ||
			!isSameColumnType(leftKey.Typ, rightKey.Typ) {
			return 0, nil, moerr.NewNYI(builder.GetContext(), "correlated local CTE: UNION ALL branch identities differ")
		}
		node.ProjectList = append(node.ProjectList, GetColExpr(leftKey.Typ, left.BindingTags[0], pos))
		key := GetColExpr(leftKey.Typ, node.BindingTags[0], pos)
		pred := DeepCopyExpr(preds[0])
		for _, arg := range pred.GetF().Args {
			if arg.GetCol() != nil {
				*arg = *key
			}
		}
		preds = []*plan.Expr{pred}

	case plan.Node_FILTER:
		var newFilterList []*plan.Expr
		for _, cond := range node.FilterList {
			if hasCorrCol(cond) {
				//cond, err = bindFuncExprImplByPlanExpr("is", []*plan.Expr{cond, newSubqueryBoolConst(true)})
				if err != nil {
					return 0, nil, err
				}
				preds = append(preds, cond)
			} else {
				newFilterList = append(newFilterList, cond)
			}
		}

		if len(newFilterList) == 0 {
			nodeID = node.Children[0]
		} else {
			node.FilterList = newFilterList
		}
	}

	if len(preds) > 0 && (node.Limit != nil || node.Offset != nil) {
		originalID := nodeID
		nodeID, err = builder.rewriteCorrelatedPagination(
			nodeID, node, preds, ctx, subqueryType, isSubqueryRoot)
		if err != nil {
			return 0, nil, err
		}
		if subqueryType == plan.SubqueryRef_SCALAR && isSubqueryRoot && nodeID != originalID &&
			builder.qry.Nodes[nodeID].NodeType == plan.Node_WINDOW {
			*paginationWindowID = nodeID
		}
	}

	return nodeID, preds, err
}

// Projection removal may move a computed scalar above the SINGLE join. Keep
// the computation lazy, but only run it for an actual right-hand row. A NULL
// aggregate value alone cannot distinguish an absent group from a real one.
func (builder *QueryBuilder) guardCorrelatedScalarResults(
	subID, aggregateTag int32, results, joinPreds []*plan.Expr, paginated bool,
) error {
	var marker *plan.Expr
	for i, result := range results {
		if result.GetCol() == nil {
			continue // A lifted projection already has its own match guard.
		}
		expr, inputs := result, []int32{subID}
		for expr.GetCol() != nil {
			projected, children, ok := builder.findProjectedExpr(inputs, expr.GetCol())
			if !ok {
				break
			}
			expr, inputs = projected, children
		}
		if expr.GetCol() != nil || expr.GetLit().GetIsnull() || !exprCanRemoveProject(expr) {
			continue
		}

		if marker == nil {
			if paginated {
				window := builder.qry.Nodes[subID]
				// The row number survives projection removal even when the computation
				// is still hidden behind a column reference during filter pushdown.
				if builder.guardedPaginationTags == nil {
					builder.guardedPaginationTags = make(map[int32]bool)
				}
				builder.guardedPaginationTags[window.BindingTags[0]] = true
				marker = GetColExpr(window.WinSpecList[0].Typ, window.BindingTags[0], window.WindowIdx)
			} else {
				var err error
				marker, err = builder.groupedScalarMarker(subID, aggregateTag, joinPreds)
				if err != nil {
					return err
				}
			}
			marker.Typ.NotNullable = false
		}
		noMatch, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "isnull", []*plan.Expr{DeepCopyExpr(marker)})
		if err != nil {
			return err
		}
		// Both arms have the scalar's storage type. Bind the lazy selector
		// directly to avoid SQL conditional coercion (e.g. CHAR to VARCHAR).
		nullResult := plan.NewLiteralExpr(result.Typ, &plan.Literal{Isnull: true})
		results[i] = plan.NewFunctionExpr(result.Typ,
			getFunctionObjRef(function.EncodeOverloadID(function.IFF, 0), "if"),
			[]*plan.Expr{noMatch, nullResult, result})
	}
	return nil
}

func (builder *QueryBuilder) groupedScalarMarker(subID, aggregateTag int32, joinPreds []*plan.Expr) (*plan.Expr, error) {
	// HAVING subqueries attach their plans on the right of a join. Follow
	// the grouped input and verify its identity before exporting a marker.
	agg := builder.qry.Nodes[subID]
	for agg.NodeType != plan.Node_AGG && (len(agg.Children) == 1 ||
		(agg.NodeType == plan.Node_JOIN && len(agg.Children) == 2)) {
		agg = builder.qry.Nodes[agg.Children[0]]
	}
	if agg.NodeType != plan.Node_AGG || len(agg.BindingTags) < 2 || agg.BindingTags[1] != aggregateTag {
		return nil, moerr.NewInternalError(builder.GetContext(), "missing grouped scalar aggregate")
	}
	// An ordinary equality proves that the matching group key is non-NULL.
	// Require a direct path to a group slot so inlining cannot recompute it.
	for _, pred := range splitPlanConjunctions(joinPreds) {
		fn := pred.GetF()
		if !IsBuiltinFunction(fn, function.EQUAL) {
			continue
		}
		for _, arg := range fn.Args {
			if _, ok := builder.scalarAggregateGroupPos(subID, agg, arg.GetCol()); ok {
				return DeepCopyExpr(arg), nil
			}
		}
	}

	// A null-safe equality can match a NULL key, and an outer-only predicate
	// has no inner key. MIN(1) is non-NULL and identical on every actual
	// group, so exporting it cannot split equal rows under DISTINCT. A plain
	// projected literal could itself be inlined above the join.
	one, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "min", []*plan.Expr{makePlan2Int64ConstExprWithType(1)})
	if err != nil {
		return nil, err
	}
	marker := GetColExpr(one.Typ, agg.BindingTags[1], int32(len(agg.AggList)))
	agg.AggList = append(agg.AggList, one)
	var projects []*plan.Node
	for id := subID; id != agg.NodeId; {
		node := builder.qry.Nodes[id]
		if node.NodeType == plan.Node_PROJECT {
			projects = append(projects, node)
		}
		id = node.Children[0]
	}
	for i := len(projects) - 1; i >= 0; i-- {
		project := projects[i]
		pos := int32(len(project.ProjectList))
		project.ProjectList = append(project.ProjectList, marker)
		marker = GetColExpr(marker.Typ, project.BindingTags[0], pos)
	}
	return marker, nil
}

// rewriteCorrelatedPagination preserves the evaluation boundary of LIMIT and
// OFFSET while decorrelating an equality-correlated subquery. Before predicate
// pull-up, pagination runs once for every outer correlation key. After pull-up,
// a plain LIMIT on the right input would run once globally and silently remove
// rows belonging to other keys.
//
// Rewrite the pagination as ROW_NUMBER over the inner equality keys, then keep
// the requested row-number interval. Predicates that cannot define stable
// inner partitions are rejected instead of being executed with global limit
// semantics. In particular, a non-equality predicate may select a different
// set for two outer rows that share every equality key.
func (builder *QueryBuilder) rewriteCorrelatedPagination(
	nodeID int32,
	node *plan.Node,
	preds []*plan.Expr,
	ctx *BindContext,
	subqueryType plan.SubqueryRef_Type,
	isSubqueryRoot bool,
) (int32, error) {
	limit, literal := getLiteralUint64(node.Limit)
	if !literal {
		return 0, moerr.NewNYI(builder.GetContext(), "dynamic LIMIT in correlated subquery")
	}
	if limit == 0 {
		// An empty right input is empty for every correlation key, so the global
		// zero-row plan already has the same scalar and existential semantics.
		return nodeID, nil
	}

	offset := uint64(0)
	if node.Offset != nil {
		var ok bool
		offset, ok = getLiteralUint64(node.Offset)
		if !ok {
			return 0, moerr.NewNYI(builder.GetContext(), "dynamic OFFSET in correlated subquery")
		}
	}
	if offset > math.MaxInt64 || limit > uint64(math.MaxInt64)-offset {
		return 0, moerr.NewNYI(builder.GetContext(), "correlated LIMIT or OFFSET larger than INT64_MAX")
	}
	if node.RankOption != nil {
		return 0, moerr.NewNYI(builder.GetContext(), "correlated LIMIT with BY RANK")
	}
	if offset == 0 && isSubqueryRoot {
		switch subqueryType {
		case plan.SubqueryRef_EXISTS, plan.SubqueryRef_NOT_EXISTS:
			// A positive LIMIT and its ordering cannot change whether the
			// complete existential input is empty.  The semantic root can be
			// below transparent PROJECT/SORT wrappers, so remove the complete
			// pagination boundary before validating or copying its ORDER BY.
			node.Limit = nil
			node.Offset = nil
			if node.NodeType == plan.Node_SORT {
				if len(node.Children) != 1 {
					return 0, moerr.NewInternalError(builder.GetContext(), "correlated LIMIT sort must have one child")
				}
				return node.Children[0], nil
			}
			node.OrderBy = nil
			return nodeID, nil
		}
	}
	for _, orderBy := range node.OrderBy {
		if orderBy != nil && builder.hasCorrColThroughProjection(orderBy.Expr, node.Children) {
			return 0, moerr.NewNYI(builder.GetContext(), "correlated columns in ORDER BY with LIMIT")
		}
	}
	for _, pred := range preds {
		if !allCorrColsAtDepthOne(pred) {
			if subqueryType == plan.SubqueryRef_SCALAR {
				// Preserve the established deep-scalar rejection below, including
				// its public diagnostic, instead of partially rewriting its limit.
				return nodeID, nil
			}
			return 0, moerr.NewNYI(builder.GetContext(), "deeply correlated LIMIT")
		}
	}

	partitionBy, ok := correlatedPaginationPartitionKeys(preds)
	if !ok {
		return 0, moerr.NewNYI(builder.GetContext(), "correlated LIMIT with non-equality predicates")
	}
	if len(partitionBy) == 0 {
		// Correlated predicates depending only on the outer row do not change
		// the right-side set, so its pagination is legitimately global.
		return nodeID, nil
	}
	for _, key := range partitionBy {
		if !correlatedPaginationPartitionTypeSupported(types.T(key.Typ.Id)) {
			return 0, moerr.NewNYIf(builder.GetContext(),
				"correlated LIMIT partition key type %s", makeTypeByPlan2Expr(key))
		}
	}

	inputID := nodeID
	if node.NodeType == plan.Node_SORT {
		if len(node.Children) != 1 {
			return 0, moerr.NewInternalError(builder.GetContext(), "correlated LIMIT sort must have one child")
		}
		inputID = node.Children[0]
	}
	orderBy := DeepCopyOrderBySpecList(node.OrderBy)
	node.Limit = nil
	node.Offset = nil

	windowTag := builder.genNewBindTag()
	partitionOrder := make([]*plan.OrderBySpec, len(partitionBy))
	for i, key := range partitionBy {
		partitionOrder[i] = &plan.OrderBySpec{
			Expr: DeepCopyExpr(key),
			Flag: plan.OrderBySpec_INTERNAL,
		}
	}
	partitionID := builder.appendNode(&plan.Node{
		NodeType:    plan.Node_PARTITION,
		Children:    []int32{inputID},
		OrderBy:     partitionOrder,
		BindingTags: []int32{windowTag},
	}, ctx)

	rowNumberFunc, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "row_number", nil)
	if err != nil {
		return 0, err
	}
	rowNumberExpr := &plan.Expr{
		Typ: rowNumberFunc.Typ,
		Expr: &plan.Expr_W{W: &plan.WindowSpec{
			WindowFunc:  rowNumberFunc,
			Name:        "row_number",
			PartitionBy: DeepCopyExprList(partitionBy),
			OrderBy:     orderBy,
			Frame: &plan.FrameClause{
				Type: plan.FrameClause_ROWS,
				Start: &plan.FrameBound{
					Type:      plan.FrameBound_PRECEDING,
					UnBounded: true,
				},
				End: &plan.FrameBound{
					Type:      plan.FrameBound_FOLLOWING,
					UnBounded: true,
				},
			},
		}},
	}
	rowNumberCol := GetColExpr(rowNumberFunc.Typ, windowTag, 0)
	upperBound := MakePlan2Uint64ConstExprWithType(offset + limit)
	rowFilter, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "<=", []*plan.Expr{
		DeepCopyExpr(rowNumberCol),
		upperBound,
	})
	if err != nil {
		return 0, err
	}
	if offset > 0 {
		lowerBound := MakePlan2Uint64ConstExprWithType(offset)
		afterOffset, bindErr := BindFuncExprImplByPlanExpr(builder.GetContext(), ">", []*plan.Expr{
			DeepCopyExpr(rowNumberCol),
			lowerBound,
		})
		if bindErr != nil {
			return 0, bindErr
		}
		rowFilter, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "and", []*plan.Expr{
			afterOffset,
			rowFilter,
		})
		if err != nil {
			return 0, err
		}
	}

	return builder.appendNode(&plan.Node{
		NodeType:    plan.Node_WINDOW,
		Children:    []int32{partitionID},
		WinSpecList: []*plan.Expr{rowNumberExpr},
		WindowIdx:   0,
		BindingTags: []int32{windowTag},
		SpillMem:    builder.sortSpillMem,
		FilterList:  []*plan.Expr{rowFilter},
	}, ctx), nil
}

func (builder *QueryBuilder) hasCorrColThroughProjection(expr *plan.Expr, inputIDs []int32) bool {
	return builder.hasCorrColThroughProjectionImpl(expr, inputIDs, make(map[[2]int32]bool))
}

func (builder *QueryBuilder) hasCorrColThroughProjectionImpl(
	expr *plan.Expr,
	inputIDs []int32,
	resolving map[[2]int32]bool,
) bool {
	if expr == nil {
		return false
	}

	switch item := expr.Expr.(type) {
	case *plan.Expr_Corr:
		return true
	case *plan.Expr_Col:
		if item.Col == nil {
			return false
		}
		key := [2]int32{item.Col.RelPos, item.Col.ColPos}
		if resolving[key] {
			return false
		}
		projected, children, ok := builder.findProjectedExpr(inputIDs, item.Col)
		if !ok {
			return false
		}
		resolving[key] = true
		hasCorr := builder.hasCorrColThroughProjectionImpl(projected, children, resolving)
		delete(resolving, key)
		return hasCorr
	case *plan.Expr_F:
		for _, arg := range item.F.Args {
			if builder.hasCorrColThroughProjectionImpl(arg, inputIDs, resolving) {
				return true
			}
		}
	case *plan.Expr_List:
		for _, arg := range item.List.List {
			if builder.hasCorrColThroughProjectionImpl(arg, inputIDs, resolving) {
				return true
			}
		}
	case *plan.Expr_W:
		if item.W == nil {
			return false
		}
		if builder.hasCorrColThroughProjectionImpl(item.W.WindowFunc, inputIDs, resolving) {
			return true
		}
		for _, partitionBy := range item.W.PartitionBy {
			if builder.hasCorrColThroughProjectionImpl(partitionBy, inputIDs, resolving) {
				return true
			}
		}
		for _, orderBy := range item.W.OrderBy {
			if orderBy != nil && builder.hasCorrColThroughProjectionImpl(orderBy.Expr, inputIDs, resolving) {
				return true
			}
		}
	}
	return false
}

func (builder *QueryBuilder) findProjectedExpr(
	inputIDs []int32,
	col *plan.ColRef,
) (*plan.Expr, []int32, bool) {
	visited := make(map[int32]bool)
	var find func(int32) (*plan.Expr, []int32, bool)
	find = func(nodeID int32) (*plan.Expr, []int32, bool) {
		if nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) || visited[nodeID] {
			return nil, nil, false
		}
		visited[nodeID] = true
		node := builder.qry.Nodes[nodeID]
		if node.NodeType == plan.Node_PROJECT && len(node.BindingTags) > 0 &&
			node.BindingTags[0] == col.RelPos {
			if col.ColPos < 0 || int(col.ColPos) >= len(node.ProjectList) {
				return nil, nil, false
			}
			return node.ProjectList[col.ColPos], node.Children, true
		}
		for _, childID := range node.Children {
			if expr, children, ok := find(childID); ok {
				return expr, children, true
			}
		}
		return nil, nil, false
	}
	for _, inputID := range inputIDs {
		if expr, children, ok := find(inputID); ok {
			return expr, children, true
		}
	}
	return nil, nil, false
}

func correlatedPaginationPartitionKeys(preds []*plan.Expr) ([]*plan.Expr, bool) {
	keys := make([]*plan.Expr, 0, len(preds))
	for _, pred := range preds {
		if !collectCorrelatedPaginationPartitionKeys(pred, &keys) {
			return nil, false
		}
	}
	return keys, true
}

func collectCorrelatedPaginationPartitionKeys(expr *plan.Expr, keys *[]*plan.Expr) bool {
	if expr == nil || !hasCorrCol(expr) {
		return true
	}

	fn := expr.GetF()
	if fn != nil && fn.Func != nil && fn.Func.ObjName == "and" {
		for _, arg := range fn.Args {
			if !collectCorrelatedPaginationPartitionKeys(arg, keys) {
				return false
			}
		}
		return true
	}

	// A single caller value must select at most one partition of the bound
	// inner key. Ordinary coercions already appear as casts in the operands.
	// Mixed comparisons left by the binder can collapse distinct keys, e.g.
	// nonzero JSON numbers compared with TRUE or DATETIME values compared
	// at the TIMESTAMP operand's fractional precision.
	inner, outer := correlatedPaginationEqualityOperands(fn)
	if inner != nil && sameCorrelationPartitionDomain(inner.Typ, outer.Typ) {
		if exprHasColRef(outer) || !allCorrColsAtDepthOne(outer) {
			return false
		}
		if keys != nil && exprHasColRef(inner) {
			*keys = append(*keys, DeepCopyExpr(inner))
		}
		return true
	}

	// A predicate depending only on outer columns does not change which inner
	// rows belong to an equality partition; the eventual join still applies it.
	return !exprHasColRef(expr) && allCorrColsAtDepthOne(expr)
}

func hasMixedCorrelationPartitionEquality(expr *plan.Expr) bool {
	fn := expr.GetF()
	if fn != nil && fn.Func != nil && fn.Func.ObjName == "and" {
		for _, arg := range fn.Args {
			if hasMixedCorrelationPartitionEquality(arg) {
				return true
			}
		}
		return false
	}
	inner, outer := correlatedPaginationEqualityOperands(fn)
	return inner != nil && !sameCorrelationPartitionDomain(inner.Typ, outer.Typ) &&
		exprHasColRef(inner) && !exprHasColRef(outer) && allCorrColsAtDepthOne(outer)
}

// correlatedPaginationEqualityOperands identifies an equality with exactly one
// correlated operand. Callers check its scope and bound comparison domain.
func correlatedPaginationEqualityOperands(fn *plan.Function) (inner, outer *plan.Expr) {
	if fn == nil || fn.Func == nil || (fn.Func.ObjName != "=" && fn.Func.ObjName != "<=>") || len(fn.Args) != 2 {
		return nil, nil
	}
	left, right := fn.Args[0], fn.Args[1]
	leftCorr, rightCorr := hasCorrCol(left), hasCorrCol(right)
	if leftCorr == rightCorr {
		return nil, nil
	}
	if leftCorr {
		return right, left
	}
	return left, right
}

func sameCorrelationPartitionDomain(left, right plan.Type) bool {
	if left.Id != right.Id {
		return false
	}
	// A Unicode comparison uses the first operand's collation. Both keys
	// must have that same identity to use it for grouping and partitioning.
	if types.IsUnicodeCollation(uint8(left.Charset)) || types.IsUnicodeCollation(uint8(right.Charset)) {
		return left.Charset == right.Charset && left.CollationVersion == right.CollationVersion
	}
	return true
}

func exprHasColRef(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	switch item := expr.Expr.(type) {
	case *plan.Expr_Col:
		return true
	case *plan.Expr_F:
		for _, arg := range item.F.Args {
			if exprHasColRef(arg) {
				return true
			}
		}
	case *plan.Expr_List:
		for _, arg := range item.List.List {
			if exprHasColRef(arg) {
				return true
			}
		}
	}
	return false
}

func allCorrColsAtDepthOne(expr *plan.Expr) bool {
	if expr == nil {
		return true
	}
	switch item := expr.Expr.(type) {
	case *plan.Expr_Corr:
		return item.Corr != nil && item.Corr.Depth == 1
	case *plan.Expr_F:
		for _, arg := range item.F.Args {
			if !allCorrColsAtDepthOne(arg) {
				return false
			}
		}
	case *plan.Expr_List:
		for _, arg := range item.List.List {
			if !allCorrColsAtDepthOne(arg) {
				return false
			}
		}
	}
	return true
}

// correlatedPaginationPartitionTypeSupported reports whether Node_PARTITION can
// compare a key of type typ.
func correlatedPaginationPartitionTypeSupported(typ types.T) bool {
	return vector.SupportsSQLCompare(typ)
}

func (builder *QueryBuilder) pullupThroughAgg(ctx *BindContext, node *plan.Node, tag int32, expr *plan.Expr) *plan.Expr {
	if !hasCorrCol(expr) {
		switch expr.Expr.(type) {
		case *plan.Expr_F:
			// A foldable scalar needs no inner row. Exporting it would create
			// an artificial dependency inside the outer correlated expression.
			if function.IsConstant(expr, false) {
				return expr
			}
		case *plan.Expr_Col:
			break

		default:
			return expr
		}

		colPos := int32(len(node.GroupBy))
		// The new correlated key was not part of the earlier primary-key FD
		// proof. Keep the logical rewrite correct by dropping the physical hint.
		node.GroupByHashKey = nil
		node.GroupBy = append(node.GroupBy, expr)

		if colRef, ok := expr.Expr.(*plan.Expr_Col); ok {
			oldMapId := [2]int32{colRef.Col.RelPos, colRef.Col.ColPos}
			newMapId := [2]int32{tag, colPos}

			builder.nameByColRef[newMapId] = builder.nameByColRef[oldMapId]
		}

		return GetColExpr(expr.Typ, tag, colPos)
	}

	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_F:
		for i, arg := range exprImpl.F.Args {
			exprImpl.F.Args[i] = builder.pullupThroughAgg(ctx, node, tag, arg)
		}
	}

	return expr
}

func (builder *QueryBuilder) pullupThroughProj(ctx *BindContext, node *plan.Node, tag int32, expr *plan.Expr) *plan.Expr {
	if !hasCorrCol(expr) {
		switch expr.Expr.(type) {
		case *plan.Expr_F:
			// A foldable scalar needs no inner row. Exporting it would create
			// an artificial dependency inside the outer correlated expression.
			if function.IsConstant(expr, false) {
				return expr
			}
		case *plan.Expr_Col:
			break

		default:
			return expr
		}

		colPos := int32(len(node.ProjectList))
		node.ProjectList = append(node.ProjectList, expr)

		if colRef, ok := expr.Expr.(*plan.Expr_Col); ok {
			oldMapId := [2]int32{colRef.Col.RelPos, colRef.Col.ColPos}
			newMapId := [2]int32{tag, colPos}

			builder.nameByColRef[newMapId] = builder.nameByColRef[oldMapId]
		}

		return GetColExpr(expr.Typ, tag, colPos)
	}

	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_F:
		for i, arg := range exprImpl.F.Args {
			exprImpl.F.Args[i] = builder.pullupThroughProj(ctx, node, tag, arg)
		}
	}

	return expr
}
