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

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

var (
	constTrue = &plan.Expr{
		Expr: &plan.Expr_Lit{
			Lit: &plan.Literal{
				Value: &plan.Literal_Bval{
					Bval: true,
				},
			},
		},
		Typ: plan.Type{
			Id:          int32(types.T_bool),
			NotNullable: true,
		},
	}

	constFalse = &plan.Expr{
		Expr: &plan.Expr_Lit{
			Lit: &plan.Literal{
				Value: &plan.Literal_Bval{
					Bval: false,
				},
			},
		},
		Typ: plan.Type{
			Id:          int32(types.T_bool),
			NotNullable: true,
		},
	}
)

type flattenedScalarSubquery struct {
	expr               *plan.Expr
	ctx                *BindContext
	nullResultRejected bool
	selective          bool
	rowSize            int32
	op                 string
	generation         uint64
	visibleAtNodeID    int32
}

type subqueryFlattenScope struct {
	scalars             map[int32]flattenedScalarSubquery
	generation          uint64
	lastSubqueryNodeID  int32
	hasLastSubqueryNode bool
	where               bool
	windowInput         bool
}

// A lowered correlated set owns its input nodes. Its total and repeatable
// result can be reused while it remains visible in the same evaluation scope.
type flattenedCorrelatedSet struct {
	ref                *plan.SubqueryRef
	expr               *plan.Expr
	demand             *plan.Expr
	ctx                *BindContext
	scope              *subqueryFlattenScope
	generation         uint64
	visibleAt          int32
	nullResultRejected bool
}

func (builder *QueryBuilder) rememberCorrelatedSet(
	ref *plan.SubqueryRef, expr *plan.Expr, ctx *BindContext, scope *subqueryFlattenScope,
	visibleAt int32, nullResultRejected bool, demand *plan.Expr,
) {
	if builder.flattenedCorrelatedSets == nil {
		builder.flattenedCorrelatedSets = make(map[int32]flattenedCorrelatedSet)
	}
	entry := flattenedCorrelatedSet{
		ref:                proto.Clone(ref).(*plan.SubqueryRef),
		expr:               DeepCopyExpr(expr),
		demand:             DeepCopyExpr(demand),
		ctx:                ctx,
		scope:              scope,
		visibleAt:          visibleAt,
		nullResultRejected: nullResultRejected,
	}
	if scope != nil {
		entry.generation = scope.generation
	}
	builder.flattenedCorrelatedSets[ref.NodeId] = entry
}

// A result computed for a demand is available whenever every conjunct of
// that demand is also required by the later consumer.
func correlatedDemandCovers(later, computed *plan.Expr) bool {
	if computed == nil {
		return true
	}
	if later == nil {
		return false
	}
	available := splitPlanConjunctions([]*plan.Expr{later})
	for _, required := range splitPlanConjunctions([]*plan.Expr{computed}) {
		found := false
		for _, condition := range available {
			if proto.Equal(required, condition) {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func (builder *QueryBuilder) flattenSubqueries(nodeID int32, expr *plan.Expr, ctx *BindContext) (int32, *plan.Expr, error) {
	scope := &subqueryFlattenScope{}
	return builder.flattenSubqueriesWithContext(nodeID, expr, ctx, false, false, false, nil, scope)
}

func (builder *QueryBuilder) flattenSubqueriesWithDemand(nodeID int32, expr *plan.Expr, ctx *BindContext, allowDemand bool) (int32, *plan.Expr, error) {
	scope := &subqueryFlattenScope{}
	return builder.flattenSubqueriesWithContext(nodeID, expr, ctx, false, false, allowDemand, nil, scope)
}

func (builder *QueryBuilder) flattenFilterSubqueries(nodeID int32, expr *plan.Expr, ctx *BindContext) (int32, *plan.Expr, error) {
	scope := &subqueryFlattenScope{}
	return builder.flattenSubqueriesWithContext(nodeID, expr, ctx, true, false, false, nil, scope)
}

func (builder *QueryBuilder) flattenWhereSubqueries(nodeID int32, expr *plan.Expr, ctx *BindContext) (int32, *plan.Expr, error) {
	scope := &subqueryFlattenScope{where: true}
	return builder.flattenSubqueriesWithContext(nodeID, expr, ctx, true, false, false, nil, scope)
}

func (builder *QueryBuilder) hasDeferredSetSubquery(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	if sub := expr.GetSub(); sub != nil {
		if sub.NodeId >= 0 && int(sub.NodeId) < len(builder.ctxByNode) &&
			builder.ctxByNode[sub.NodeId] != nil && builder.ctxByNode[sub.NodeId].isCorrelated {
			if sub.Typ == plan.SubqueryRef_SCALAR && builder.subtreeContainsSet(sub.NodeId) {
				return true
			}
			if builder.isPrepareStatement && builder.isExistentialSetPage(sub.NodeId, sub.Typ) &&
				builder.subtreeContains(sub.NodeId, func(n *plan.Node) bool {
					return slices.ContainsFunc(n.FilterList, func(filter *Expr) bool {
						return containsDynamicParam(filter) && hasCorrCol(filter) && !correlatedSetExpressionSafe(filter)
					})
				}) {
				return true
			}
		}
		return builder.hasDeferredSetSubquery(sub.Child)
	}
	for _, child := range scalarExprChildren(expr) {
		if builder.hasDeferredSetSubquery(child) {
			return true
		}
	}
	return false
}

func isCharacterPlanOID(oid types.T) bool {
	return oid == types.T_char || oid == types.T_varchar || oid == types.T_text
}

func fitsVarcharOrderTarget(typ plan.Type, destWidth int32) bool {
	switch types.T(typ.Id) {
	case types.T_char:
		return typ.Width >= 0 && typ.Width <= types.MaxCharLen &&
			destWidth >= types.MaxCharLen && destWidth >= typ.Width
	case types.T_varchar:
		return typ.Width >= 0 && typ.Width <= types.MaxVarcharLen &&
			destWidth >= types.MaxVarcharLen && destWidth >= typ.Width
	default:
		return false
	}
}

// provenCharacterSourceType traces a projected column reference back through
// forwarding projections to a base TABLE_SCAN character column. When
// requireNonBinary is true, every hop and the stored column must also carry a
// non-binary charset so runtime vectors cannot carry IsBin or CharsetBinary
// into a UTF-8-validating cast.
func (builder *QueryBuilder) provenCharacterSourceType(expr *plan.Expr, requireNonBinary bool) (plan.Type, bool) {
	if builder == nil || expr == nil {
		return plan.Type{}, false
	}
	seen := make(map[[2]int32]bool)
	cur := expr
	for {
		col := cur.GetCol()
		if col == nil || !isCharacterPlanOID(types.T(cur.Typ.Id)) ||
			(requireNonBinary && cur.Typ.EnumEncoding == uint32(types.CharsetBinary)) {
			return plan.Type{}, false
		}
		key := [2]int32{col.RelPos, col.ColPos}
		if seen[key] {
			return plan.Type{}, false
		}
		seen[key] = true

		nodeID, ok := builder.tag2NodeID[col.RelPos]
		if !ok || nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) {
			return plan.Type{}, false
		}
		node := builder.qry.Nodes[nodeID]
		if node == nil || len(node.BindingTags) != 1 || node.BindingTags[0] != col.RelPos {
			return plan.Type{}, false
		}
		switch node.NodeType {
		case plan.Node_TABLE_SCAN:
			if node.TableDef == nil || len(node.ProjectList) != 0 ||
				col.ColPos < 0 || int(col.ColPos) >= len(node.TableDef.Cols) {
				return plan.Type{}, false
			}
			colTyp := node.TableDef.Cols[col.ColPos].Typ
			if !isCharacterPlanOID(types.T(colTyp.Id)) ||
				(requireNonBinary && colTyp.EnumEncoding == uint32(types.CharsetBinary)) {
				return plan.Type{}, false
			}
			return colTyp, true
		case plan.Node_PROJECT:
			if col.ColPos < 0 || int(col.ColPos) >= len(node.ProjectList) {
				return plan.Type{}, false
			}
			cur = node.ProjectList[col.ColPos]
		default:
			return plan.Type{}, false
		}
	}
}

func (builder *QueryBuilder) isSafePreProjectionCollatedOrderKey(expr *plan.Expr, ctx *BindContext) (*plan.ColRef, bool, bool) {
	fn := expr.GetF()
	if fn == nil || fn.Func == nil || len(fn.Args) == 0 {
		return nil, false, false
	}
	projectSource := func(arg *plan.Expr) (*plan.ColRef, *plan.Expr, bool) {
		col := arg.GetCol()
		if col == nil || col.RelPos != ctx.projectTag || col.ColPos < 0 || int(col.ColPos) >= len(ctx.projects) {
			return nil, nil, false
		}
		src := ctx.projects[col.ColPos]
		if src.GetCol() == nil || !isCharacterPlanOID(types.T(src.Typ.Id)) {
			return nil, nil, false
		}
		return col, src, true
	}

	switch fn.Func.ObjName {
	case "cast":
		if len(fn.Args) != 2 || fn.Args[1].GetT() == nil || types.T(fn.Args[1].Typ.Id) != types.T_text {
			return nil, false, false
		}
		col, src, ok := projectSource(fn.Args[0])
		if !ok {
			return nil, false, false
		}
		switch fn.Args[1].Typ.EnumEncoding {
		case uint32(types.CharsetBinary):
			return col, false, true
		case uint32(types.CharsetUTF8), uint32(types.CharsetUTF8MB4Bin):
			if _, ok := builder.provenCharacterSourceType(src, true); !ok {
				return nil, false, false
			}
			return col, false, true
		default:
			return nil, false, false
		}
	case "_uca0900_ai_ci_key", "_unicode_ci_order_key":
		if len(fn.Args) != 1 && !(fn.Func.ObjName == "_uca0900_ai_ci_key" && len(fn.Args) == 2 && fn.Args[1].GetLit() != nil) {
			return nil, false, false
		}
		if col, src, ok := projectSource(fn.Args[0]); ok {
			if _, ok := builder.provenCharacterSourceType(src, true); !ok {
				return nil, false, false
			}
			return col, false, true
		}
		castFn := fn.Args[0].GetF()
		if castFn == nil || castFn.Func == nil || castFn.Func.ObjName != "cast" ||
			castFn.SyntaxExplicitCast || len(castFn.Args) != 2 || castFn.Args[1].GetT() == nil {
			return nil, false, false
		}
		col, src, ok := projectSource(castFn.Args[0])
		if !ok {
			return nil, false, false
		}
		targetTyp := castFn.Args[1].Typ
		if types.T(targetTyp.Id) != types.T_varchar || targetTyp.EnumEncoding != 0 {
			return nil, false, false
		}
		provenTyp, ok := builder.provenCharacterSourceType(src, true)
		if !ok {
			return nil, false, false
		}
		if !fitsVarcharOrderTarget(src.Typ, targetTyp.Width) || !fitsVarcharOrderTarget(provenTyp, targetTyp.Width) {
			return nil, false, false
		}
		return col, true, true
	default:
		return nil, false, false
	}
}

func (builder *QueryBuilder) canDeferCorrelatedSetProjection(
	ctx *BindContext,
	nodeID int32,
	resultLen int,
	hasHaving bool,
	orderBys []*plan.OrderBySpec,
	sortKeys []bool,
	rankOption *plan.RankOption,
) ([]*plan.OrderBySpec, bool) {
	if ctx == nil || nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) ||
		builder.qry.StmtType != plan.Query_SELECT || builder.isForUpdate ||
		ctx.isDistinct || ctx.normalizeGroupingSetDistinct || len(ctx.groups) != 0 ||
		len(ctx.aggregates) != 0 || len(ctx.windows) != 0 ||
		len(ctx.times) != 0 || ctx.sampleFunc.hasSampleFunc || hasHaving || rankOption != nil ||
		resultLen < 0 || resultLen > len(ctx.projects) {
		return nil, false
	}

	inputTags := builder.collectBindingTags(builder.qry.Nodes[nodeID])
	preProjectionOrderBys := make([]*plan.OrderBySpec, len(orderBys))
	for i, orderBy := range orderBys {
		// A derived key reads the materialized projection. It cannot be
		// evaluated on its input, even when binding folded it to a literal,
		// except for a total collated sort key over a direct character column.
		expr := orderBy.GetExpr()
		col := expr.GetCol()
		var derivedWrap *plan.Expr
		var unwrapCast bool
		if col == nil {
			var ok bool
			if col, unwrapCast, ok = builder.isSafePreProjectionCollatedOrderKey(expr, ctx); !ok {
				return nil, false
			}
			derivedWrap = expr
		}
		if col.RelPos == ctx.projectTag {
			if col.ColPos < 0 || int(col.ColPos) >= len(ctx.projects) {
				return nil, false
			}
			expr = ctx.projects[col.ColPos]
			if expr.GetCol() == nil {
				// Only the order is needed before pagination. Retain the
				// original expression and type in the visible projection.
				if column := integerSourceColumn(expr, true); column != nil {
					expr = column
				} else if int(col.ColPos) < resultLen {
					return nil, false
				}
			}
		}
		if hasSubquery(expr) || !containsOnlyTags(expr, inputTags) || exprMayChangeWhenRepeated(expr) {
			return nil, false
		}
		preExpr := DeepCopyExpr(expr)
		if derivedWrap != nil {
			sanitizePlannerCollationType(&preExpr.Typ, false)
			wrapped := DeepCopyExpr(derivedWrap)
			if unwrapCast {
				wrapped.GetF().Args[0].GetF().Args[0] = preExpr
			} else {
				wrapped.GetF().Args[0] = preExpr
			}
			preExpr = wrapped
		}
		preProjectionOrderBys[i] = DeepCopyOrderBySpec(orderBy)
		preProjectionOrderBys[i].Expr = preExpr
	}
	for i := resultLen; i < len(ctx.projects); i++ {
		if !sortKeys[i] {
			return nil, false
		}
	}
	return preProjectionOrderBys, true
}

func hasSelectiveArgs(id int32) bool {
	return id == function.IFF || id == function.CASE || id == function.COALESCE || id == function.IFNULL
}

// selectiveSubqueryDemand describes the rows on which a conditional argument
// is evaluated. A nil result means that the demand cannot be proved here.
func (builder *QueryBuilder) selectiveSubqueryDemand(functionID int32, args []*plan.Expr, index int, parent *plan.Expr) (*plan.Expr, error) {
	demand := DeepCopyExpr(parent)
	add := func(value *plan.Expr, operation string) (bool, error) {
		if value == nil || operation != "isnull" && types.T(value.Typ.Id) != types.T_bool ||
			scalarResultMayChangeWhenRepeated(value) {
			return false, nil
		}
		// A join or filter already rejects NULL. Only the opposite branch
		// needs an explicit truth test so it accepts FALSE as well as NULL.
		predicate := DeepCopyExpr(value)
		var err error
		if operation != "istrue" {
			predicate, err = BindFuncExprImplByPlanExpr(builder.GetContext(), operation, []*plan.Expr{predicate})
			if err != nil {
				return false, err
			}
		}
		if demand == nil {
			demand = predicate
		} else if correlatedSetExpressionSafe(value) {
			demand, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "and", []*plan.Expr{demand, predicate})
		} else {
			// A later prefix may itself fail. Evaluate it only when its
			// enclosing branch is selected, just as in the original expression.
			demand, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "case", []*plan.Expr{demand, predicate, DeepCopyExpr(constFalse)})
		}
		return true, err
	}
	switch functionID {
	case function.IFF, function.CASE:
		if len(args) < 3 || len(args)%2 == 0 || index <= 0 || index >= len(args) {
			return nil, nil
		}
		for i := 0; i < index; i += 2 {
			op := "isnottrue"
			if i == index-1 {
				op = "istrue"
			}
			ok, err := add(args[i], op)
			if !ok || err != nil {
				return nil, err
			}
		}
	case function.COALESCE, function.IFNULL:
		for i := 0; i < index; i++ {
			ok, err := add(args[i], "isnull")
			if !ok || err != nil {
				return nil, err
			}
		}
	default:
		return nil, nil
	}
	return demand, nil
}

func (builder *QueryBuilder) flattenSubqueriesWithContext(
	nodeID int32,
	expr *plan.Expr,
	ctx *BindContext,
	nullResultRejected bool,
	selective bool,
	allowDemand bool,
	demand *plan.Expr,
	scope *subqueryFlattenScope,
) (int32, *plan.Expr, error) {
	if expr == nil {
		return nodeID, nil, nil
	}
	if builder.odkuValidationParams != nil {
		return nodeID, expr, nil
	}
	var err error

	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_F:
		childNullResultRejected := nullResultRejected && nullPropagatesThroughDeepScalarConsumer(exprImpl.F.Func)
		functionID, _ := function.DecodeOverloadID(exprImpl.F.Func.Obj)
		for i, arg := range exprImpl.F.Args {
			conditional := i > 0 && hasSelectiveArgs(functionID)
			childSelective := selective || conditional
			childDemand := demand
			// Even a plain scalar can raise a cardinality error. Its demand
			// depends on control flow, not on the operator below the scalar.
			if conditional && arg != nil && hasSubquery(arg) {
				if selective && demand == nil {
					childDemand = nil
				} else {
					childDemand, err = builder.selectiveSubqueryDemand(functionID, exprImpl.F.Args, i, demand)
					if err != nil {
						return 0, nil, err
					}
				}
			}
			nodeID, exprImpl.F.Args[i], err = builder.flattenSubqueriesWithContext(nodeID, arg, ctx, childNullResultRejected, childSelective, allowDemand, childDemand, scope)
			if err != nil {
				return 0, nil, err
			}
		}

	case *plan.Expr_Sub:
		ref := exprImpl.Sub
		entryGeneration := uint64(0)
		if scope != nil {
			if scope.hasLastSubqueryNode && scope.lastSubqueryNodeID != ref.NodeId {
				scope.generation++
			}
			scope.lastSubqueryNodeID = ref.NodeId
			scope.hasLastSubqueryNode = true
			entryGeneration = scope.generation
		}
		if cached, ok := builder.flattenedCorrelatedSets[ref.NodeId]; ok {
			if cached.expr == nil || cached.ctx != ctx || cached.scope != scope || cached.nullResultRejected != nullResultRejected ||
				cached.generation != entryGeneration || cached.visibleAt != nodeID || !proto.Equal(cached.ref, ref) ||
				!correlatedDemandCovers(demand, cached.demand) {
				return 0, nil, moerr.NewNYI(builder.GetContext(), "repeated correlated set subquery in incompatible evaluation contexts")
			}
			return nodeID, DeepCopyExpr(cached.expr), nil
		}
		if ref.Typ == plan.SubqueryRef_SCALAR && ref.Child == nil && scope != nil {
			if cached, ok := scope.scalars[ref.NodeId]; ok {
				if cached.expr == nil || cached.ctx != ctx || cached.nullResultRejected != nullResultRejected ||
					cached.selective || selective || cached.rowSize != ref.RowSize || cached.op != ref.Op ||
					cached.generation != entryGeneration || cached.visibleAtNodeID != nodeID {
					return 0, nil, moerr.NewNYI(builder.GetContext(), "repeated scalar subquery in incompatible evaluation contexts")
				}
				result := DeepCopyExpr(cached.expr)
				ctx.inheritTextCollation(result, expr, ctx)
				return nodeID, result, nil
			}
		}

		// Inlining can reference the same subquery more than once. Set, window
		// and aggregate lowering mutate its input, so claim the plan once.
		subCtx := builder.ctxByNode[ref.NodeId]
		correlated := ref.Typ != plan.SubqueryRef_SCALAR && subCtx.isCorrelated
		ownsWindow := correlated && len(subCtx.windows) > 0
		ownsSet := correlated && builder.subtreeContainsSet(ref.NodeId)
		reboundInput := subCtx.aggregateInputRebound
		ownsPartition := correlated && reboundInput && quantifiedAggregate(ref, subCtx)
		allowDeepGate := scope != nil && scope.where && !selective &&
			(ref.Typ == plan.SubqueryRef_EXISTS || ref.Typ == plan.SubqueryRef_NOT_EXISTS)
		canReuseSet := false
		var existenceProof *correlatedExistenceProof
		if ownsSet && (!selective || demand != nil || !builder.hasCorrelatedSet) {
			inputs, preferMark, commonKeys := builder.correlatedExistenceInputs(ref.NodeId, plan.SubqueryRef_EXISTS, distinctExistence, allowDeepGate)
			canReuseSet = len(inputs) > 0 && ref.Child == nil
			if canReuseSet && (ref.Typ == plan.SubqueryRef_EXISTS || ref.Typ == plan.SubqueryRef_NOT_EXISTS) {
				existenceProof = &correlatedExistenceProof{inputs, preferMark, commonKeys}
			}
			if len(inputs) > 0 && ref.Child != nil && !hasCorrCol(ref.Child) &&
				repeatableUnionExpr(ref.Child) && paginationExpressionSafeWithLiteralCasts(ref.Child, true) {
				op := "="
				if ref.Typ == plan.SubqueryRef_ANY || ref.Typ == plan.SubqueryRef_ALL {
					op = ref.Op
				}
				comparison, compareErr := builder.generateRowComparison(op, subCtx.copyComparisonExpr(ref.Child), subCtx, false)
				canReuseSet = compareErr == nil && paginationExpressionSafeWithLiteralCasts(comparison, true) &&
					!unsafeCorrelatedSetMembership(comparison)
			}
		}
		unmaskedSet := false
		// LIMIT and OFFSET apply to completed groups. An aggregate input
		// still consumes every filtered row, subject to its CASE guard.
		canEvaluateAllRows := allowDemand || scope != nil && scope.where || reboundInput
		source := expr
		nodeID, expr, err = builder.flattenSubquery(nodeID, ref, ctx, nullResultRejected, selective, scope, allowDeepGate, canEvaluateAllRows, demand, &unmaskedSet, existenceProof)
		if err == nil && ref.Typ == plan.SubqueryRef_SCALAR {
			ctx.inheritTextCollation(expr, source, ctx)
		}
		if err == nil && (ownsSet || ownsWindow || ownsPartition) {
			var reusable *plan.Expr
			var resultDemand *plan.Expr
			canReuseWindow := ownsWindow && !selective && (ref.Child == nil || repeatableUnionExpr(ref.Child))
			if unmaskedSet || canReuseSet || canReuseWindow {
				reusable = expr
				if !unmaskedSet && selective && builder.hasCorrelatedSet {
					resultDemand = demand
				}
			}
			builder.rememberCorrelatedSet(ref, reusable, ctx, scope, nodeID, nullResultRejected, resultDemand)
		}
		if err == nil && expr != nil && ref.Typ == plan.SubqueryRef_SCALAR && ref.Child == nil && scope != nil {
			if scope.scalars == nil {
				scope.scalars = make(map[int32]flattenedScalarSubquery)
			}
			entry := flattenedScalarSubquery{
				ctx:                ctx,
				nullResultRejected: nullResultRejected,
				selective:          selective,
				rowSize:            ref.RowSize,
				op:                 ref.Op,
				generation:         entryGeneration,
				visibleAtNodeID:    nodeID,
			}
			if !selective && !scalarResultMayChangeWhenRepeated(expr) {
				entry.expr = DeepCopyExpr(expr)
			}
			scope.scalars[ref.NodeId] = entry
		}
	}

	return nodeID, expr, err
}

// expressionHasVaryingScalarSubquery checks scalar shapes that an expression
// expander binds more than once. It shares the correlated projection
// normalizer's eligibility proof and fails closed when the relevant plan can
// select a different result on each binding.
func (builder *QueryBuilder) expressionHasVaryingScalarSubquery(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	var visit func(*plan.Expr) bool
	visit = func(current *plan.Expr) bool {
		if current == nil {
			return false
		}
		switch item := current.Expr.(type) {
		case *plan.Expr_Sub:
			if item.Sub == nil || item.Sub.Typ != plan.SubqueryRef_SCALAR || item.Sub.Child != nil {
				return false
			}
			subID := item.Sub.NodeId
			if builder.qry == nil || subID < 0 || int(subID) >= len(builder.qry.Nodes) ||
				int(subID) >= len(builder.ctxByNode) || builder.ctxByNode[subID] == nil {
				return true
			}
			ctx := builder.ctxByNode[subID]
			if !ctx.isCorrelated || builder.noFromSubqueryProject(subID) != nil {
				return false
			}
			candidate := builder.analyzeCorrelatedScalarProjection(subID, ctx, false)
			if candidate == nil || candidate.direct || !candidate.mixed {
				return false
			}
			return builder.scalarSubqueryPlanMayVary(subID)
		case *plan.Expr_F:
			if item.F == nil {
				return true
			}
			for _, arg := range item.F.Args {
				if visit(arg) {
					return true
				}
			}
		case *plan.Expr_Lit:
			return item.Lit != nil && visit(item.Lit.Src)
		case *plan.Expr_List:
			if item.List == nil {
				return true
			}
			for _, arg := range item.List.List {
				if visit(arg) {
					return true
				}
			}
		case *plan.Expr_W:
			return true
		}
		return false
	}
	return visit(expr)
}

// scalarResultMayChangeWhenRepeated reports whether evaluating the same row
// again could change the result or repeat a side effect.
func scalarResultMayChangeWhenRepeated(expr *plan.Expr) bool {
	return scalarResultMayVary(expr, false)
}

func scalarResultMayVary(expr *plan.Expr, stableSequenceReads bool) bool {
	if expr == nil {
		return true
	}
	switch item := expr.Expr.(type) {
	case *plan.Expr_Col:
		return item.Col == nil
	case *plan.Expr_Corr:
		return item.Corr == nil
	case *plan.Expr_Raw:
		return item.Raw == nil
	case *plan.Expr_P:
		return item.P == nil
	case *plan.Expr_T:
		return item.T == nil
	case *plan.Expr_Lit:
		return item.Lit == nil || (item.Lit.Src != nil && scalarResultMayVary(item.Lit.Src, stableSequenceReads))
	case *plan.Expr_Vec:
		// Constant IN lists can be encoded as an immutable literal vector.
		return item.Vec == nil
	case *plan.Expr_List:
		if item.List == nil {
			return true
		}
		for _, arg := range item.List.List {
			if scalarResultMayVary(arg, stableSequenceReads) {
				return true
			}
		}
		return false
	case *plan.Expr_F:
		// The binder's fixed-domain ENUM/SET display wrapper is deterministic
		// for the same stored column, even though its overload cannot be folded.
		if mysqlSpecialDisplayColumn(expr) != nil {
			return false
		}
		// CannotFold covers per-evaluation changes. IsRealTimeRelated only
		// prevents PREPARE-time folding; statement-stable results such as NOW()
		// remain reusable for the same row within the statement.
		if item.F == nil || item.F.Func == nil {
			return true
		}
		overload, ok := function.GetFunctionByIdWithoutError(item.F.Func.Obj)
		if !ok {
			return true
		}
		functionID, _ := function.DecodeOverloadID(item.F.Func.Obj)
		read := stableSequenceReads && (functionID == function.CURRVAL || functionID == function.LASTVAL)
		if !read && (overload.CannotFold() || overload.HasRowScopedDiagnostics() || function.HasExecutionSideEffects(functionID)) {
			return true
		}
		for _, arg := range item.F.Args {
			if scalarResultMayVary(arg, stableSequenceReads) {
				return true
			}
		}
		return false
	default:
		// Subqueries, variables, windows and unknown plan forms need
		// an explicit evaluation contract before they can be reused.
		return true
	}
}

func (builder *QueryBuilder) scalarSubqueryPlanMayVary(rootID int32) bool {
	if builder.qry == nil {
		return true
	}
	visited := make(map[int32]struct{})
	var visit func(int32) bool
	visit = func(nodeID int32) bool {
		if nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) {
			return true
		}
		if _, ok := visited[nodeID]; ok {
			return false
		}
		visited[nodeID] = struct{}{}
		node := builder.qry.Nodes[nodeID]
		if node == nil || node.RankOption != nil || node.Offset != nil || node.SampleFunc != nil || node.ExternScan != nil {
			return true
		}
		if node.Limit != nil {
			limit, ok := getLiteralUint64(node.Limit)
			if !ok || limit == 1 {
				return true
			}
		}
		switch node.NodeType {
		case plan.Node_VALUE_SCAN, plan.Node_TABLE_SCAN, plan.Node_PROJECT, plan.Node_FILTER,
			plan.Node_JOIN, plan.Node_SORT, plan.Node_DISTINCT, plan.Node_UNION, plan.Node_UNION_ALL:
		default:
			// Aggregates, windows, table functions and future node kinds need an
			// explicit proof before this expanded scalar can be rebound.
			return true
		}

		for _, exprs := range [][]*plan.Expr{
			node.ProjectList, node.FilterList, node.OnList, node.GroupBy, node.AggList,
			node.WinSpecList, node.TblFuncExprList, node.BlockFilterList, node.FillVal,
			node.TimeWindowPartitionBy,
			{node.Limit, node.Offset, node.Interval, node.Sliding, node.Timestamp, node.WEnd},
		} {
			for _, expr := range exprs {
				if expr != nil && scalarResultMayChangeWhenRepeated(expr) {
					return true
				}
			}
		}
		for _, order := range node.OrderBy {
			if order == nil || scalarResultMayChangeWhenRepeated(order.Expr) {
				return true
			}
		}
		if node.IndexReaderParam != nil {
			if node.IndexReaderParam.Limit != nil {
				return true
			}
			for _, order := range node.IndexReaderParam.OrderBy {
				if order == nil || scalarResultMayChangeWhenRepeated(order.Expr) {
					return true
				}
			}
		}
		for _, filter := range node.RuntimeFilterProbeList {
			if filter == nil || scalarResultMayChangeWhenRepeated(filter.Expr) {
				return true
			}
		}
		for _, filter := range node.RuntimeFilterBuildList {
			if filter == nil || scalarResultMayChangeWhenRepeated(filter.Expr) || scalarResultMayChangeWhenRepeated(filter.BuildExpr) {
				return true
			}
		}
		for _, childID := range node.Children {
			if visit(childID) {
				return true
			}
		}
		for _, sourceID := range node.SourceStep {
			if visit(sourceID) {
				return true
			}
		}
		return false
	}
	return visit(rootID)
}

func quantifiedAggregate(ref *plan.SubqueryRef, ctx *BindContext) bool {
	return ref.Child != nil && len(ctx.aggregates) > 0 && len(ctx.windows) == 0
}

// The binder promotes integer operands for comparisons with AVG, wide
// DECIMAL aggregates and unsigned lengths. Neither conversion can overflow.
func integerComparisonPromotion(expr *Expr) bool {
	fn := expr.GetF()
	if fn.GetFunc().GetObjName() != "cast" || !hasNonNilFunctionArgs(fn, 2) ||
		fn.Args[1].GetT() == nil || !types.T(fn.Args[0].Typ.Id).IsInteger() {
		return false
	}
	target := types.T(expr.Typ.Id)
	return target == types.T_float64 || target == types.T_decimal128 && expr.Typ.Scale >= 0 && expr.Typ.Width-expr.Typ.Scale >= 20
}

// A conditional comparison can run on a skipped row. Keep the original
// comparison, including its rounding, when promoting an integer.
func argumentComparisonSafe(expr *Expr) bool {
	if paginationExpressionSafeWithLiteralCasts(expr, true) {
		return true
	}
	fn := expr.GetF()
	if fn.GetFunc() == nil {
		return false
	}
	if integerComparisonPromotion(expr) {
		return paginationExpressionSafeWithLiteralCasts(fn.Args[0], true)
	}
	if !paginationBooleanOperator(fn.Func.ObjName) {
		return false
	}
	for _, arg := range fn.Args {
		if !argumentComparisonSafe(arg) {
			return false
		}
	}
	return true
}

func (builder *QueryBuilder) flattenSubquery(
	nodeID int32,
	subquery *plan.SubqueryRef,
	ctx *BindContext,
	nullResultRejected bool,
	selective bool,
	scope *subqueryFlattenScope,
	allowDeepGate bool,
	canEvaluateAllRows bool,
	demand *plan.Expr,
	unmaskedSet *bool,
	existenceProof *correlatedExistenceProof,
) (int32, *plan.Expr, error) {
	if subquery.Typ == plan.SubqueryRef_SCALAR && subquery.Child == nil && subquery.RowSize > 1 {
		return 0, nil, moerr.NewInvalidInput(builder.GetContext(), "subquery should return 1 column")
	}
	if subquery.Child != nil && hasSubquery(subquery.Child) {
		return 0, nil, moerr.NewNotSupported(builder.GetContext(), "a quantified subquery's left operand can't contain subquery")
	}

	subID := subquery.NodeId
	subCtx := builder.ctxByNode[subID]
	var scalarMatch *plan.Expr
	var scalarOuterResult *plan.Expr
	var scalarExistential bool
	var scalarMixed bool
	var err error

	rootLimitIsZero := builder.subqueryRootLimitIsZero(subID)
	if rootLimitIsZero && (subquery.Typ == plan.SubqueryRef_IN || subquery.Typ == plan.SubqueryRef_NOT_IN ||
		subquery.Typ == plan.SubqueryRef_ANY || subquery.Typ == plan.SubqueryRef_ALL) &&
		!paginationExpressionSafe(subquery.Child) {
		return 0, nil, moerr.NewNYI(builder.GetContext(), "empty quantified subquery with an unsafe left operand")
	}
	if rootLimitIsZero && builder.isPrepareStatement && subCtx.isCorrelated &&
		subquery.Typ != plan.SubqueryRef_EXISTS && subquery.Typ != plan.SubqueryRef_NOT_EXISTS {
		// Pulling predicates out of an empty input can remove their parameters
		// from the reachable plan used for prepared-statement metadata.
		return 0, nil, moerr.NewNYI(builder.GetContext(), "prepared correlated subquery with LIMIT 0")
	}
	if rootLimitIsZero && subquery.Typ == plan.SubqueryRef_SCALAR {
		if scan, ok := builder.emptyCorrelatedScalarScan(subID, subquery, subCtx); ok {
			if builder.zeroScalarRootCtx == nil {
				return 0, nil, moerr.NewNYI(builder.GetContext(),
					"correlated scalar LIMIT 0 in a nested query may lose a table dependency")
			}
			id, result := builder.flattenEmptyCorrelatedScalar(nodeID, scan, subCtx, ctx)
			return id, result, nil
		}
	}

	// Strip unnecessary subqueries which have no FROM clause
	subNode := builder.noFromSubqueryProject(subID)
	// The no-FROM scalar shortcut returns only the first projection. Keep
	// row comparisons on the scalar join path, including LIMIT 0 and OFFSET.
	rowComparison := subquery.Typ == plan.SubqueryRef_SCALAR && subquery.Child != nil && subquery.RowSize > 1
	if !rowComparison && subNode != nil && subNode.RankOption == nil {
		// A SELECT without FROM produces one row before pagination. Do not
		// replace it with that row when LIMIT/OFFSET make the result empty.
		empty, knownBounds := false, true
		if subNode.Limit != nil {
			limit, ok := getLiteralUint64(subNode.Limit)
			if !ok {
				knownBounds = false
			} else {
				empty = limit == 0
			}
		}
		if empty && subNode.Offset != nil {
			if _, ok := getLiteralUint64(subNode.Offset); !ok {
				return 0, nil, moerr.NewNYI(builder.GetContext(), "empty subquery with a dynamic OFFSET")
			}
		}
		if !empty && subNode.Offset != nil {
			offset, ok := getLiteralUint64(subNode.Offset)
			if !ok {
				knownBounds = false
			} else {
				empty = offset > 0
			}
		}
		if empty {
			if builder.isPrepareStatement {
				return 0, nil, moerr.NewNYI(builder.GetContext(), "prepared empty subquery without FROM")
			}
			return builder.emptySubqueryResult(nodeID, subCtx, subquery)
		}
		if knownBounds {
			switch subquery.Typ {
			case plan.SubqueryRef_SCALAR:
				newProj, _ := decreaseDepth(subNode.ProjectList[0])
				return nodeID, newProj, nil

			case plan.SubqueryRef_EXISTS:
				return nodeID, constTrue, nil

			case plan.SubqueryRef_NOT_EXISTS:
				return nodeID, constFalse, nil

			case plan.SubqueryRef_IN:
				newExpr, err := builder.generateRowComparison("=", subquery.Child, subCtx, true)
				if err != nil {
					return 0, nil, err
				}

				return nodeID, newExpr, nil

			case plan.SubqueryRef_NOT_IN:
				newExpr, err := builder.generateRowComparison("<>", subquery.Child, subCtx, true)
				if err != nil {
					return 0, nil, err
				}

				return nodeID, newExpr, nil

			case plan.SubqueryRef_ANY, plan.SubqueryRef_ALL:
				newExpr, err := builder.generateRowComparison(subquery.Op, subquery.Child, subCtx, true)
				if err != nil {
					return 0, nil, err
				}

				return nodeID, newExpr, nil

			default:
				return 0, nil, moerr.NewNotSupportedf(builder.GetContext(), "%s subquery not supported", subquery.Typ.String())
			}
		}
	}

	if subquery.Typ == plan.SubqueryRef_SCALAR {
		windowInput := scope != nil && scope.windowInput
		if len(subCtx.projects) > 0 && subCtx.projects[0].GetCorr() == nil && hasCorrCol(subCtx.projects[0]) {
			scalarMixed = exprHasColRef(subCtx.projects[0])
		}
		subID, scalarMatch, scalarOuterResult, scalarExistential, err =
			builder.normalizeCorrelatedScalarProjection(subID, subCtx, selective && (subCtx.isCorrelated || windowInput))
		if err != nil {
			return 0, nil, err
		}
		if windowInput && selective && !subCtx.isCorrelated && !rootLimitIsZero &&
			!builder.scalarProjectionInputSafe(subID, subCtx.projectTag, true) {
			// A join predicate cannot guard the build side. Check every remaining
			// input, including filters, nested projections and aggregate arguments.
			return 0, nil, moerr.NewNYI(builder.GetContext(), "conditional window scalar with an unsafe input")
		}
	}

	legacyGroupedExists, groupedExistsSet := false, false
	if (subquery.Typ == plan.SubqueryRef_EXISTS || subquery.Typ == plan.SubqueryRef_NOT_EXISTS) &&
		builder.existsCorrelationCrossesAggregate(subID) {
		// Keep a literal zero limit on the original right subtree. Compile
		// skips that subtree, while the bound plan retains its dependencies.
		legacyGroupedExists = rootLimitIsZero
		if !legacyGroupedExists {
			groupingSafe, errorFree, repeatable := builder.aggregatePullupSafety(subID, subquery.Typ, selective)
			// A nil demand can also mean an opaque guard. Only error-free
			// expressions may be evaluated eagerly under such a guard.
			// For range predicates that can split groups, 4.2 requires a
			// repeatable domain, as with scalar aggregates and pagination.
			allowLegacy := groupingSafe && (errorFree || !selective && repeatable)
			groupedExistsSet = !groupingSafe && builder.hasCorrelatedSet && builder.subtreeContainsSet(subID)
			if !groupedExistsSet && !(groupingSafe && errorFree) {
				root, result, err := builder.flattenCorrelatedAggregate(nodeID, subID, ctx,
					subquery, selective, canEvaluateAllRows, allowLegacy, demand)
				if result != nil || err != nil {
					return root, result, err
				}
			}
			legacyGroupedExists = allowLegacy
		}
	}

	// HAVING may discard the implicit group and GROUP BY may produce
	// multiple rows. Preserve those rows per outer tuple before testing
	// membership when pulling up predicates would change the groups.
	if subquery.Child != nil && subCtx.isCorrelated && len(subCtx.aggregates) > 0 &&
		!rootLimitIsZero && (subCtx.aggregateInputRebound && len(subCtx.windows) == 0 ||
		builder.aggregateNeedsDomain(subID, subquery.Typ, false) &&
			!builder.tryPullupAggregateHaving(subID, subCtx, subquery.Typ)) {
		return builder.flattenCorrelatedAggregate(nodeID, subID, ctx, subquery,
			selective, canEvaluateAllRows, false, demand)
	}

	var emptyScalarMarker *plan.Expr
	if rootLimitIsZero && subquery.Typ == plan.SubqueryRef_SCALAR {
		// A computed right-hand projection may be inlined above the join. Keep
		// an actual right-side column so NULL extension cannot turn an empty
		// subquery into a non-NULL scalar result.
		if builder.paginationSubtreeExpressionsSafe(subID, true) {
			emptyScalarMarker = builder.scalarSubqueryMarker(subID, subCtx, false)
		}
		if emptyScalarMarker == nil && subCtx.isCorrelated {
			return 0, nil, moerr.NewNYI(builder.GetContext(), "empty scalar subquery without a right-side marker")
		}
	}

	mayDiscardScalarRow, hasScalarPagination := false, false
	if subquery.Typ == plan.SubqueryRef_SCALAR && len(subCtx.aggregates) > 0 {
		if subCtx.aggregateInputRebound && subCtx.isCorrelated {
			builder.removeRedundantScalarAggregateLimit(subID, subCtx)
		}
		mayDiscardScalarRow, hasScalarPagination = builder.scalarPaginationProperties(subID)
	}
	// Restore an implicit group before applying its own LIMIT or OFFSET.
	// Pagination over the input rows cannot recover the empty aggregate.
	if subCtx.aggregateInputRebound && hasScalarPagination && subCtx.isCorrelated &&
		!rootLimitIsZero && len(subCtx.groups) == 0 && len(subCtx.windows) == 0 &&
		builder.aggregateNeedsDomain(subID, subquery.Typ, selective) {
		return builder.flattenCorrelatedAggregate(nodeID, subID, ctx, subquery,
			selective, canEvaluateAllRows, false, demand)
	}
	var pagination *postJoinPagination
	byteKeyBoundary, preserveBoundary := int32(-1), int32(-1)
	// For EXISTS, prove cardinality directly when possible. Otherwise
	// paginate the complete set using its common key or outer domain.
	setPage := subCtx.isCorrelated && builder.hasCorrelatedSet && builder.isExistentialSetPage(subID, subquery.Typ)
	if setPage && !legacyGroupedExists && builder.qry.StmtType == plan.Query_SELECT && !builder.isForUpdate {
		if root, result, applied, err := builder.flattenExistentialSetPage(nodeID, subID, subquery.Typ, ctx); applied || err != nil {
			return root, result, err
		}
	}
	if !legacyGroupedExists && !setPage {
		pagination, byteKeyBoundary, preserveBoundary, err = builder.prepareCorrelatedPagination(nodeID, subID, subCtx, subquery.Typ)
		if err != nil {
			return 0, nil, err
		}
	}
	if pagination != nil && scalarMixed && scalarOuterResult != nil {
		// The normalized root projection already supplies a non-NULL match
		// marker. Avoid exporting a second physical Row_ID through the join.
		pagination.marker = nil
	}
	if subquery.Typ == plan.SubqueryRef_SCALAR && byteKeyBoundary < 0 && preserveBoundary < 0 {
		rewritten, err := builder.rewriteScalarPaginationExtremum(nodeID, subID, ctx, subCtx, pagination != nil)
		if err != nil {
			return 0, nil, err
		}
		if rewritten {
			pagination = nil
		}
	}
	var preds []*plan.Expr
	var singleDistinctKey *Expr
	partitionedSet := false
	commonSetInput := false
	guardedPartition := false
	totalExistence := false
	// Keep the set-domain owner for grouped set operands. Require its
	// domain or exact common keys before allowing aggregate pull-up.
	strictSetKeys := setPage || groupedExistsSet || !legacyGroupedExists && len(builder.correlatedDerivedSetBoundary) > 0 && builder.hasCorrelatedDerivedSetBoundary(subID)
	scalarDistinct := subquery.Typ == plan.SubqueryRef_SCALAR && subCtx.isDistinct
	if !legacyGroupedExists && (builder.hasCorrelatedSet || scalarDistinct || len(subCtx.windows) > 0) && subCtx.isCorrelated && pagination == nil && !hasScalarPagination {
		if root, result, ok, decomposeErr := builder.flattenCorrelatedUnionMembership(nodeID, subID, subquery, subCtx, ctx); ok || decomposeErr != nil {
			if ok && decomposeErr == nil {
				*unmaskedSet = true
			}
			return root, result, decomposeErr
		}
		var existenceInputs []int32
		var preferMark, commonKeys bool
		if existenceProof != nil {
			// The proof admits no pagination, scalar projection, or other node
			// that can be rewritten before this point, so its inputs remain valid.
			existenceInputs, preferMark, commonKeys = existenceProof.inputs, existenceProof.preferMark, existenceProof.commonKeys
		} else {
			existenceInputs, preferMark, commonKeys = builder.correlatedUnionExistenceInputs(subID, subquery.Typ, allowDeepGate)
		}
		totalExistence = len(existenceInputs) > 0
		if preferMark {
			root, result, err := builder.flattenCorrelatedSetExists(nodeID, existenceInputs, subquery.Typ, ctx)
			if err == nil {
				*unmaskedSet = true
			}
			return root, result, err
		}
		var probe scalarDistinctProbeInput
		if !strictSetKeys && (!selective || demand != nil) && subquery.Typ == plan.SubqueryRef_SCALAR &&
			!subCtx.hasSingleRow && scalarMatch == nil && builder.qry.StmtType == plan.Query_SELECT && !builder.isForUpdate {
			probe = builder.scalarDistinctProbe(subID)
		}
		pagedInput := probe.project != nil && builder.subtreeContains(nodeID, func(node *plan.Node) bool {
			return node.Limit != nil || node.Offset != nil
		})
		if probe.project != nil && (pagedInput || builder.distinctProbeNeedsActualInput(nodeID, ctx)) {
			singleDistinctKey, err = builder.appendScalarDistinctProbeKey(probe)
			if err != nil {
				return 0, nil, err
			}
			probe = scalarDistinctProbeInput{}
		}
		var identity *plan.Expr
		if singleDistinctKey == nil {
			subID, identity, guardedPartition, commonSetInput, err = builder.partitionCorrelatedInput(
				nodeID, subID, subquery.Typ, ctx, selective && !totalExistence, demand, strictSetKeys, canEvaluateAllRows,
			)
			if err != nil {
				return 0, nil, err
			}
			if identity == nil && !commonSetInput && probe.project != nil {
				singleDistinctKey, err = builder.appendScalarDistinctProbeKey(probe)
				if err != nil {
					return 0, nil, err
				}
			}
		}
		if identity != nil {
			preds = []*plan.Expr{identity}
			partitionedSet = true
		} else if totalExistence && !commonKeys {
			root, result, err := builder.flattenCorrelatedSetExists(nodeID, existenceInputs, subquery.Typ, ctx)
			if err == nil {
				*unmaskedSet = true
			}
			return root, result, err
		}
		if guardedPartition && subquery.Child != nil && !paginationExpressionSafeWithLiteralCasts(subquery.Child, true) {
			return 0, nil, moerr.NewNYI(builder.GetContext(), "conditional correlated set with an unsafe comparison")
		}
	}
	if strictSetKeys && !partitionedSet && !commonSetInput {
		return 0, nil, moerr.NewNYI(builder.GetContext(), "correlated set without a safe evaluation boundary")
	}
	scalarAggregate := subquery.Typ == plan.SubqueryRef_SCALAR && len(subCtx.aggregates) > 0
	// Decide before pull-up changes GROUP BY and hides the original HAVING.
	if scalarAggregate && subCtx.isCorrelated && !rootLimitIsZero && pagination == nil &&
		!partitionedSet && builder.aggregateNeedsDomain(subID, subquery.Typ, selective) &&
		!builder.tryPullupAggregateHaving(subID, subCtx, subquery.Typ) {
		return builder.flattenCorrelatedAggregate(nodeID, subID, ctx, subquery,
			selective, canEvaluateAllRows, false, demand)
	}
	// Never extend the legacy lookup to rebound inputs or an opaque guard.
	eagerLookup := selective && demand != nil && !subCtx.aggregateInputRebound &&
		canEvaluateAllRows && subCtx.unpagedQuantifiedSingleton && !partitionedSet &&
		pagination == nil && builder.eagerQuantifiedLookup(subID)
	// A direct SINGLE sees the actual outer rows, including any page.
	// Only an unconditional projection can evaluate a fallible outer operand
	// there without speculating on rows outside the subquery's demand.
	scalarSet := builder.hasCorrelatedSet && subCtx.isCorrelated && subquery.Typ == plan.SubqueryRef_SCALAR
	unionLookup := scalarSet && !partitionedSet && !commonSetInput && scalarMatch == nil && !rootLimitIsZero
	var directProbe *plan.Node
	if len(preds) == 0 {
		if unionLookup && !subCtx.hasSingleRow && !selective && canEvaluateAllRows &&
			pagination == nil && (scope == nil || !scope.where) {
			directProbe = builder.directScalarUnionProbe(subID)
		}
		options := predicatePullup{
			directProbe:   directProbe,
			empty:         rootLimitIsZero,
			safeUngrouped: scalarSet && builder.scalarSetHasSharedAggregateInput(subID),
			demandUnmet:   selective && !guardedPartition && !totalExistence && strictSetKeys,
			pagination:    pagination, byteKeyBoundary: byteKeyBoundary, preserveBoundary: preserveBoundary,
		}
		subID, preds, err = builder.pullupCorrelatedPredicates(subID, subCtx, subquery.Typ, true, options)
		if err != nil {
			return 0, nil, err
		}
	}
	if pagination != nil {
		var lifted *plan.Expr
		if scalarMixed && scalarOuterResult != nil {
			pagination.marker = scalarMatch
			lifted = scalarOuterResult
		}
		return builder.flattenPostJoinPagination(nodeID, subID, subCtx, preds, ctx, pagination, lifted)
	}

	filterPreds, joinPreds := decreaseDepthAndDispatch(preds)
	// Even an uncorrelated scalar can raise a cardinality error in an unused arm.
	conditionalScalar := selective && subquery.Typ == plan.SubqueryRef_SCALAR && (subCtx.isCorrelated || !subCtx.hasSingleRow)
	if scalarAggregate {
		// Pull-up groups all inner keys, even those absent from the outer
		// input. A fallible aggregate must see only keys requested by an
		// actual input row and, for a conditional expression, its branch.
		if subCtx.isCorrelated && (selective || subCtx.aggregateInputRebound) &&
			!guardedPartition && !rootLimitIsZero && !builder.scalarAggregatePlanTotal(subID, joinPreds) {
			input := builder.aggregateDomainInput(nodeID, ctx, demand)
			guarded := canEvaluateAllRows && len(filterPreds) == 0 &&
				builder.guardScalarAggregateInput(input, subID, ctx, joinPreds, selective, demand)
			// A retained marker controls which keys are evaluated. If it
			// cannot be copied safely, an eager lookup would lose the guard.
			if !guarded && (!eagerLookup || builder.qry.Nodes[input].JoinType == plan.Node_MARK ||
				len(filterPreds) != 0 || len(joinPreds) == 0) {
				return 0, nil, moerr.NewNYI(builder.GetContext(), "scalar aggregate without a safe input domain")
			}
		} else {
			builder.pushdownScalarAggregateKeys(subID, joinPreds, ctx)
		}
	}
	keyCount := len(joinPreds)
	// An ungrouped aggregate already produces at most one row per key.
	// Its input is guarded above and the original expression selects its
	// value. Rechecking the condition per join match would be redundant.
	if guardedPartition || conditionalScalar && !(scalarAggregate && subCtx.hasSingleRow) {
		if guardedPartition || builder.scalarDemandAvailable(nodeID, demand) {
			joinPreds = append(joinPreds, DeepCopyExpr(demand))
		} else if !subCtx.hasSingleRow && !builder.safeScalarLookup(nodeID, subID, joinPreds) {
			return 0, nil, moerr.NewNYI(builder.GetContext(), "conditional scalar subquery without a repeatable branch condition")
		}
	}

	gateResult := false
	if allowDeepGate && len(filterPreds) > 0 {
		gateResult = builder.totalExistenceInput(subID, ctx.witnessJoin && subquery.Typ == plan.SubqueryRef_EXISTS)
		for _, list := range [][]*Expr{filterPreds, joinPreds} {
			for _, pred := range list {
				gateResult = gateResult && correlatedSetExpressionSafe(pred)
			}
		}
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
			lifted := false
			if gateResult {
				nodeID, subID, filterPreds, joinPreds, lifted = builder.liftIndependentExistenceMarks(nodeID, subID, filterPreds, joinPreds, ctx)
			}
			if !lifted && gateResult && ctx.witnessJoin && ctx.whereFilters[0].GetSub() == subquery {
				// The ancestor predicates need the witness columns. When they
				// need nothing from this level, a reverse SEMI avoids building
				// the product of all matching rows across intermediate scopes.
				join := &plan.Node{NodeType: plan.Node_JOIN, JoinType: plan.Node_SEMI,
					Children: []int32{subID, nodeID}, OnList: joinPreds}
				if builder.hasInnerColumnInDeepCorrelatedFilters(nodeID, filterPreds) {
					join.JoinType = plan.Node_INNER
				}
				joined := builder.appendNode(join, ctx)
				return builder.appendDeepCorrelatedFilters(joined, filterPreds, ctx), DeepCopyExpr(constTrue), nil
			}
			if !lifted {
				return 0, nil, moerr.NewNYIf(builder.GetContext(), "deep correlated predicate containing inner columns cannot be pulled above mark join")
			}
		}
	}

	switch subquery.Typ {
	case plan.SubqueryRef_SCALAR:
		var rewriteCount bool
		var groupedMarker *plan.Expr

		// Only an implicit group produces COUNT = 0 on empty input.
		// A missing explicit group gives a NULL scalar, even if COUNT
		// appears in HAVING and the projection is a window result.
		if !partitionedSet && len(joinPreds) > 0 && len(subCtx.groups) == 0 &&
			!mayDiscardScalarRow && builder.findAggrCount(subCtx.aggregates) {
			rewriteCount = true
		}
		if hasScalarPagination && emptyScalarMarker == nil && len(joinPreds) > 0 && len(subCtx.groups) > 0 &&
			builder.findAggrCount(subCtx.aggregates) && len(subCtx.projects) > 0 &&
			!nullPropagatesFromAggregate(subCtx.projects[0], subCtx.aggregateTag) {
			if paginationExpressionSafe(subCtx.projects[0]) {
				groupedMarker = builder.scalarSubqueryMarker(subID, subCtx, true)
			}
			if groupedMarker == nil {
				return 0, nil, moerr.NewNYI(builder.GetContext(), "grouped scalar aggregate without a safe row marker")
			}
		}

		if scalarExistential {
			if len(joinPreds) == 0 {
				joinPreds = append(joinPreds, constTrue)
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
			retExpr, err = builder.guardScalarValue(retExpr, scalarOuterResult)
			return nodeID, retExpr, err
		}

		joinType := plan.Node_SINGLE
		if subCtx.hasSingleRow {
			joinType = plan.Node_LEFT
		}

		postJoinProjection, finalizeProjection, err :=
			builder.prepareCorrelatedScalarAggregatePostJoinProjection(subID, subCtx, joinPreds)
		if err != nil {
			return nodeID, nil, err
		}

		join := &plan.Node{
			NodeType:              plan.Node_JOIN,
			Children:              []int32{nodeID, subID},
			JoinType:              joinType,
			OnList:                joinPreds,
			SingleJoinDistinctKey: singleDistinctKey,
			SpillMem:              builder.joinSpillMem,
		}
		// The domain proof can stop before inspecting every arm. Validate
		// the final lookup, including filters left behind by pull-up.
		if unionLookup && !finalizeProjection && keyCount > 0 {
			postJoinProjection, err = builder.prepareScalarUnionLookup(join, subCtx, keyCount, directProbe)
			if err != nil {
				return nodeID, nil, err
			}
			finalizeProjection = postJoinProjection != nil
		}
		nodeID = builder.appendNode(join, ctx)

		if len(filterPreds) > 0 {
			nodeID = builder.appendNode(&plan.Node{
				NodeType:   plan.Node_FILTER,
				Children:   []int32{nodeID},
				FilterList: filterPreds,
			}, ctx)
		}

		// Compare after the scalar join so an empty input yields a NULL
		// row and multiple rows still trigger the SINGLE join error.
		if rowComparison {
			comparison, err := builder.generateRowComparison(subquery.Op, subquery.Child, subCtx, false)
			return nodeID, comparison, err
		}

		retExpr := scalarMatch
		if finalizeProjection {
			retExpr = postJoinProjection
		} else if retExpr == nil {
			retExpr = &plan.Expr{
				Typ: subCtx.results[0].Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: subCtx.topTag(),
						ColPos: 0,
					},
				},
			}
		}
		if scalarOuterResult != nil {
			retExpr, err = builder.guardScalarValue(retExpr, scalarOuterResult)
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
		if groupedMarker != nil {
			emptyScalarMarker = groupedMarker
		}
		if emptyScalarMarker != nil {
			retExpr, err = builder.nullExtendScalarValue(emptyScalarMarker, retExpr)
			if err != nil {
				return 0, nil, err
			}
		}
		return nodeID, retExpr, nil

	case plan.SubqueryRef_EXISTS, plan.SubqueryRef_NOT_EXISTS:
		if len(joinPreds) == 0 {
			joinPreds = append(joinPreds, constTrue)
		}
		negated := subquery.Typ == plan.SubqueryRef_NOT_EXISTS
		var mark *plan.Expr
		nodeID, mark, err = builder.insertMarkJoin(nodeID, subID, joinPreds, nil, negated && !gateResult, ctx)
		if err != nil {
			return 0, nil, err
		}
		if gateResult {
			result, err := builder.applyExistenceGates(mark, filterPreds, negated)
			return nodeID, result, err
		}
		return builder.appendDeepCorrelatedFilters(nodeID, filterPreds, ctx), mark, nil

	case plan.SubqueryRef_IN, plan.SubqueryRef_NOT_IN, plan.SubqueryRef_ANY, plan.SubqueryRef_ALL:
		outerPred, err := builder.quantifiedMarkPredicate(subquery, subCtx)
		if err != nil {
			return 0, nil, err
		}
		if subCtx.aggregateInputRebound && partitionedSet && len(subCtx.windows) > 0 && !strictSetKeys {
			outerPred, err = builder.argumentMarkPredicate(outerPred, selective)
			if err != nil {
				return 0, nil, err
			}
		} else {
			if (partitionedSet || strictSetKeys) && unsafeCorrelatedSetMembership(outerPred) {
				return 0, nil, moerr.NewNYI(builder.GetContext(), "correlated set membership without a safe equality key")
			}
			if guardedPartition && !paginationExpressionSafeWithLiteralCasts(outerPred, true) {
				return 0, nil, moerr.NewNYI(builder.GetContext(), "conditional correlated set with an unsafe comparison")
			}
		}

		var markExpr *plan.Expr
		negated := subquery.Typ == plan.SubqueryRef_NOT_IN || subquery.Typ == plan.SubqueryRef_ALL
		nodeID, markExpr, err = builder.insertMarkJoin(nodeID, subID, joinPreds, outerPred, negated, ctx)
		if err != nil {
			return 0, nil, err
		}
		nodeID = builder.appendDeepCorrelatedFilters(nodeID, filterPreds, ctx)
		return nodeID, markExpr, nil

	default:
		return 0, nil, moerr.NewNotSupportedf(builder.GetContext(), "%s subquery not supported", subquery.Typ.String())
	}
}

// ALL is the negation of a mark over the negated comparison.
func (builder *QueryBuilder) quantifiedMarkPredicate(subquery *plan.SubqueryRef, subCtx *BindContext) (*Expr, error) {
	op := "="
	if subquery.Typ == plan.SubqueryRef_ANY || subquery.Typ == plan.SubqueryRef_ALL {
		op = subquery.Op
	}
	pred, err := builder.generateRowComparison(op, subquery.Child, subCtx, false)
	if err != nil || subquery.Typ != plan.SubqueryRef_ALL {
		return pred, err
	}
	return BindFuncExprImplByPlanExpr(builder.GetContext(), "not", []*Expr{pred})
}

// The parameter key is exact, but the SQL comparison (e.g. AVG) may
// not be. COALESCE with NULL keeps it a residual MARK predicate without
// converting UNKNOWN into FALSE or evaluating either operand twice.
func (builder *QueryBuilder) argumentMarkPredicate(pred *Expr, selective bool) (*Expr, error) {
	if selective && !argumentComparisonSafe(pred) {
		return nil, moerr.NewNYI(builder.GetContext(), "conditional correlated set with an unsafe comparison")
	}
	if unsafeCorrelatedSetMembership(pred) {
		return BindFuncExprImplByPlanExpr(builder.GetContext(), "coalesce", []*Expr{pred, makePlan2NullConstExprWithType()})
	}
	return pred, nil
}

// noFromSubqueryProject identifies the singleton input used by SELECT without
// a table. Callers must separately check row-changing operators and SQL context.
func (builder *QueryBuilder) noFromSubqueryProject(nodeID int32) *plan.Node {
	if nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) {
		return nil
	}
	node := builder.qry.Nodes[nodeID]
	if node == nil || node.NodeType != plan.Node_PROJECT || len(node.Children) != 1 {
		return nil
	}
	childID := node.Children[0]
	if childID < 0 || int(childID) >= len(builder.qry.Nodes) {
		return nil
	}
	child := builder.qry.Nodes[childID]
	if child == nil || child.NodeType != plan.Node_VALUE_SCAN || child.TableDef != nil {
		return nil
	}
	return node
}

type correlatedScalarProjection struct {
	nodeID      int32
	project     *plan.Expr
	direct      bool
	mixed       bool
	existential bool
	keepPage    bool
}

// Lifting a scalar value leaves its input on the build side of a join.
// That input can run even when no outer row consumes the result.
func (builder *QueryBuilder) scalarProjectionInputSafe(root, projectTag int32, independent bool) bool {
	safe := func(expr *plan.Expr) bool {
		return (!independent || !paginationHasCorrCol(expr)) && scalarPredicateSafe(expr, false)
	}
	return !builder.subtreeContains(root, func(node *plan.Node) bool {
		switch node.NodeType {
		case plan.Node_TABLE_SCAN, plan.Node_PROJECT, plan.Node_FILTER, plan.Node_SORT, plan.Node_DISTINCT, plan.Node_AGG:
		case plan.Node_VALUE_SCAN:
			if node.RowsetData != nil {
				return true
			}
		case plan.Node_JOIN:
			if node.JoinType != plan.Node_INNER && node.JoinType != plan.Node_LEFT && node.JoinType != plan.Node_RIGHT {
				return true
			}
		default:
			return true
		}
		// The build side can run once even when the outer input is empty.
		// Its page bounds must be constant for this execution.
		limitOK, _ := paginationPreservableBound(node.Limit)
		offsetOK, _ := paginationPreservableBound(node.Offset)
		if !limitOK || !offsetOK {
			return true
		}
		for _, agg := range node.AggList {
			if !aggregateHasSafeInputs(agg, safe) {
				return true
			}
		}
		// An alias used only in WHERE does not move the SELECT value
		// above the join. Its evaluation must be safe on the build side.
		lifted := node.NodeType == plan.Node_PROJECT && len(node.BindingTags) == 1 &&
			node.BindingTags[0] == projectTag && len(node.ProjectList) > 0 &&
			hasCorrCol(node.ProjectList[0]) && scalarProjectionLiftable(node.ProjectList[0])
		if lifted && scalarResultMayChangeWhenRepeated(node.ProjectList[0]) {
			return true
		}
		return node.SampleFunc != nil || node.RankOption != nil || node.ExternScan != nil ||
			!paginationNodeExpressionsSafe(node, lifted, safe)
	})
}

// analyzeCorrelatedScalarProjection performs the normalizer's eligibility
// checks without changing the query. Expansion owners use the same decision.
func (builder *QueryBuilder) analyzeCorrelatedScalarProjection(subID int32, ctx *BindContext, selective bool) *correlatedScalarProjection {
	if len(ctx.results) != 1 || len(ctx.projects) == 0 {
		return nil
	}

	project := ctx.projects[0]
	projectCorr := directScalarProjectionCorr(project)
	direct := projectCorr != nil
	// A join guard controls matches, not the evaluation of its build side.
	// Export inner leaves and evaluate a conditional scalar value only after
	// a match, using the same marker as an outer-dependent projection.
	deferValue := selective && project.GetF() != nil &&
		!hasCorrCol(project) && exprHasColRef(project) && mysqlSpecialDisplayColumn(project) == nil
	if direct {
		if projectCorr.Depth != 1 {
			return nil
		}
	} else if (!deferValue && !hasCorrCol(project)) ||
		len(ctx.aggregates) != 0 || !scalarProjectionLiftable(project) {
		return nil
	}
	mixed := !direct && exprHasColRef(project)
	if !builder.casePreservesType(ctx.projects[0]) {
		return nil
	}

	if !ctx.isCorrelated && deferValue {
		// The inner query owns its LIMIT/OFFSET. Keep that boundary and
		// project only a match marker and the leaves needed by the CASE arm.
		node := builder.qry.Nodes[subID]
		if node.NodeType != plan.Node_PROJECT || len(node.BindingTags) != 1 ||
			node.BindingTags[0] != ctx.projectTag || len(node.ProjectList) != 1 ||
			!proto.Equal(node.ProjectList[0], project) || ctx.isDistinct || len(ctx.groups) != 0 {
			return nil
		}
		return &correlatedScalarProjection{nodeID: subID, project: project, mixed: true, keepPage: true}
	}

	nodeID := subID
	existential := false
	removesBoundary := false
	hasOffset := false
	for {
		node := builder.qry.Nodes[nodeID]
		if node.RankOption != nil || (node.Offset != nil && node.Limit == nil) {
			return nil
		}
		hasOffset = hasOffset || node.Offset != nil
		if node.Limit != nil {
			removesBoundary = true
			limit, ok := getLiteralUint64(node.Limit)
			if !ok || limit == 0 {
				return nil
			}
			if limit == 1 {
				existential = true
			}
		}

		if node.NodeType == plan.Node_PROJECT && len(node.BindingTags) > 0 && node.BindingTags[0] == ctx.projectTag {
			// An aggregate may produce a row for empty input; do not turn
			// such a subtree into an ordinary inner-row existence check.
			if len(node.ProjectList) == 0 {
				return nil
			}
			if project.GetCorr() != nil {
				corr := node.ProjectList[0].GetCorr()
				if corr == nil || corr.RelPos != projectCorr.RelPos || corr.ColPos != projectCorr.ColPos || corr.Depth != projectCorr.Depth {
					return nil
				}
			} else if !proto.Equal(node.ProjectList[0], project) {
				return nil
			}
			candidate := &correlatedScalarProjection{
				nodeID: nodeID, project: project, direct: direct, mixed: mixed, existential: existential,
			}
			// If only the value depends on the outer row, the inner query can
			// select its own page. A bare DISTINCT only needs an existence test.
			if !mixed && (existential || nodeID == subID && (hasOffset || len(ctx.groups) > 0)) &&
				builder.scalarProjectionInputSafe(subID, ctx.projectTag, true) {
				candidate.keepPage = hasOffset || !ctx.isDistinct
				return candidate
			}
			if hasOffset || !direct && len(ctx.groups) != 0 {
				return nil
			}
			if mixed {
				// Until inner-dependent ordering and DISTINCT have a separate
				// proof, preserve only an unwrapped, unordered root LIMIT 1.
				if nodeID != subID || len(node.OrderBy) != 0 ||
					(node.Limit != nil && (!existential || builder.isPrepareStatement || builder.qry.StmtType != plan.Query_SELECT)) ||
					(node.Limit == nil && !deferValue && !paginationExpressionSafeWithLiteralCasts(project, true)) {
					return nil
				}
			} else if removesBoundary {
				var safe bool
				if direct {
					safe = builder.paginationSubtreeExpressionsSafe(subID, false)
				} else {
					// The wrapped projection is evaluated after the join, so it is
					// not among the expressions discarded with this boundary.
					safe = builder.paginationSubtreeExpressionsSafeExceptProjection(subID, false, nodeID)
				}
				if !safe {
					return nil
				}
			}

			return candidate
		}

		if len(node.Children) != 1 {
			return nil
		}
		switch node.NodeType {
		case plan.Node_PROJECT:
		case plan.Node_SORT:
			removesBoundary = true
		case plan.Node_DISTINCT:
			existential = true
			removesBoundary = true
		default:
			return nil
		}
		nodeID = node.Children[0]
	}
}

// normalizeCorrelatedScalarProjection moves a proven scalar projection above
// its decorrelation join. The marker distinguishes an absent inner row.
func (builder *QueryBuilder) normalizeCorrelatedScalarProjection(
	subID int32,
	ctx *BindContext,
	selective bool,
) (int32, *plan.Expr, *plan.Expr, bool, error) {
	candidate := builder.analyzeCorrelatedScalarProjection(subID, ctx, selective)
	if candidate == nil {
		return subID, nil, nil, false, nil
	}
	if selective && !candidate.direct && hasCorrCol(candidate.project) {
		return subID, nil, nil, false, moerr.NewNYI(builder.GetContext(), "conditional correlated scalar projection")
	}
	node := builder.qry.Nodes[candidate.nodeID]
	// DISTINCT may group on the displayed label but return the stored
	// value. Lifting bypasses the result projection, so lift its domain too.
	project := candidate.project
	if raw := mysqlSpecialDisplayColumn(project); raw != nil && mysqlSpecialOrderTypesCompatible(&raw.Typ, &ctx.results[0].Typ) {
		project = raw
	}
	outerResult := builder.liftCorrelatedScalarProjection(ctx, node, project)
	if candidate.keepPage && candidate.existential {
		// MARK only observes row presence. Keep the type of the unused
		// value so ORDER BY and the result projection remain well typed.
		unused := makePlan2NullConstExprWithType()
		unused.Typ = candidate.project.Typ
		unused.Typ.NotNullable = false
		node.ProjectList[0], ctx.projects[0] = unused, unused
		return subID, nil, outerResult, true, nil
	}
	marker := DeepCopyExpr(constTrue)
	node.ProjectList[0] = marker
	ctx.projects[0] = marker
	if !candidate.mixed && !candidate.keepPage {
		node.Limit = nil
	}
	return candidate.nodeID, GetColExpr(marker.Typ, ctx.projectTag, 0), outerResult, candidate.existential && !candidate.mixed, nil
}

// liftCorrelatedScalarProjection exports only inner column leaves. Evaluating
// an inner function below the join could raise an error for a row that was not
// selected by the correlated subquery.
func (builder *QueryBuilder) liftCorrelatedScalarProjection(ctx *BindContext, node *plan.Node, expr *plan.Expr) *plan.Expr {
	lift := scalarLeafLifter(func(col *Expr) *Expr {
		return builder.pullupThroughProj(ctx, node, ctx.projectTag, col)
	})
	return lift(expr)
}

// Reuse the same exported column across expressions in one arm.
func scalarLeafLifter(export func(*Expr) *Expr) func(*Expr) *Expr {
	var originals, projected []*plan.Expr
	var lift func(*plan.Expr) *plan.Expr
	lift = func(value *plan.Expr) *plan.Expr {
		switch item := value.Expr.(type) {
		case *plan.Expr_Corr:
			value.Expr = &plan.Expr_Col{Col: &plan.ColRef{RelPos: item.Corr.RelPos, ColPos: item.Corr.ColPos}}
		case *plan.Expr_Col:
			for i, original := range originals {
				if proto.Equal(value, original) {
					return DeepCopyExpr(projected[i])
				}
			}
			originals = append(originals, DeepCopyExpr(value))
			column := export(value)
			projected = append(projected, column)
			return DeepCopyExpr(column)
		case *plan.Expr_F:
			for i, arg := range item.F.Args {
				item.F.Args[i] = lift(arg)
			}
		}
		return value
	}
	return func(expr *Expr) *Expr { return lift(DeepCopyExpr(expr)) }
}

// A display with a fixed domain reads the same outer row as its stored
// value. Preserve that direct reference for conditional and empty scalars.
func directScalarProjectionCorr(expr *plan.Expr) *plan.CorrColRef {
	if corr := expr.GetCorr(); corr != nil {
		return corr
	}
	if corr := mysqlSpecialDisplayColumn(expr).GetCorr(); corr != nil && corr.Depth == 1 {
		return corr
	}
	return nil
}

// scalarProjectionLiftable accepts only expression variants that the existing
// depth rewrite traverses and whose value is stable across repeated evaluation.
func scalarProjectionLiftable(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	switch item := expr.Expr.(type) {
	case *plan.Expr_Corr:
		return item.Corr != nil && item.Corr.Depth == 1
	case *plan.Expr_Col:
		return item.Col != nil
	case *plan.Expr_Lit:
		return item.Lit != nil && item.Lit.Src == nil
	case *plan.Expr_P:
		return item.P != nil
	case *plan.Expr_T:
		return item.T != nil
	case *plan.Expr_F:
		if item.F == nil || item.F.Func == nil {
			return false
		}
		id, overloadIndex := function.DecodeOverloadID(item.F.Func.Obj)
		overload, ok := function.GetFunctionByIdWithoutError(item.F.Func.Obj)
		if !ok || (overload.CannotFold() || overload.IsRealTimeRelated()) && !scalarSpecialValueConversion(expr, id, overloadIndex) {
			return false
		}
		for _, arg := range item.F.Args {
			if !scalarProjectionLiftable(arg) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

// A literal domain and the statement's IGNORE mode remain fixed across the
// join. The scalar match marker still guards evaluation of the conversion.
func scalarSpecialValueConversion(expr *plan.Expr, id, overloadIndex int32) bool {
	f := expr.GetF()
	if id == function.CAST_INDEX_TO_VALUE {
		return enumDisplayColumn(expr) != nil
	}
	if f == nil || len(f.Args) < 2 || f.Args[0] == nil || f.Args[1] == nil ||
		types.T(f.Args[0].Typ.Id) != types.T_varchar || types.T(f.Args[1].Typ.Id) != types.T_varchar {
		return false
	}
	domain := f.Args[0].GetLit()
	if domain == nil || domain.Isnull || domain.Src != nil {
		return false
	}
	value, ok := domain.Value.(*plan.Literal_Sval)
	if !ok {
		return false
	}
	switch id {
	case function.ENUM_DISPLAY_TO_INDEX:
		if overloadIndex != 0 || len(f.Args) != 3 || !isEnumPlanType(&expr.Typ) || expr.Typ.Enumvalues != value.Sval {
			return false
		}
		encoding := f.Args[2]
		if encoding == nil || types.T(encoding.Typ.Id) != types.T_int64 {
			return false
		}
		tag := encoding.GetLit()
		if tag == nil || tag.Isnull || tag.Src != nil {
			return false
		}
		v, ok := tag.Value.(*plan.Literal_I64Val)
		return ok && v.I64Val == int64(expr.Typ.EnumEncoding) && mysqlSpecialOrderTypeReversible(&expr.Typ)
	case function.CAST_VALUE_TO_INDEX:
		if !isEnumPlanType(&expr.Typ) || expr.Typ.Enumvalues != value.Sval {
			return false
		}
		expected := enumValueToIndexArgs(&expr.Typ, f.Args[1])
		// The ENUM cast overloads append encoding for framed domains and
		// encoding plus collation for explicitly collated domains.
		if len(f.Args) != len(expected) || overloadIndex != int32(len(expected)-2) {
			return false
		}
		for i := 2; i < len(f.Args); i++ {
			arg := f.Args[i]
			if arg == nil || types.T(arg.Typ.Id) != types.T_int64 {
				return false
			}
			tag := arg.GetLit()
			if tag == nil || tag.Isnull || tag.Src != nil {
				return false
			}
			v, ok := tag.Value.(*plan.Literal_I64Val)
			if !ok || v.I64Val != expected[i].GetLit().GetI64Val() {
				return false
			}
		}
		return mysqlSpecialOrderTypeReversible(&expr.Typ)
	case function.CAST_SET_VALUE_TO_INDEX:
		if types.T(expr.Typ.Id) != types.T_uint64 || expr.Typ.Enumvalues != "" ||
			expr.Typ.EnumEncoding != 0 || expr.Typ.EnumCollation != 0 {
			return false
		}
		domainType := plan.Type{Id: int32(types.T_uint64), Enumvalues: value.Sval}
		switch {
		case overloadIndex == 0 && len(f.Args) == 2:
		case overloadIndex == 1 && len(f.Args) == 3 && f.Args[2] != nil:
			arg := f.Args[2]
			tag := arg.GetLit()
			if types.T(arg.Typ.Id) != types.T_int64 || tag == nil || tag.Isnull || tag.Src != nil {
				return false
			}
			identity, ok := tag.Value.(*plan.Literal_I64Val)
			if !ok || identity.I64Val < 0 || identity.I64Val > int64(^uint32(0)) {
				return false
			}
			domainType.EnumCollation = uint32(identity.I64Val)
			if types.ValidateEnumCollation(domainType.EnumCollation) != nil {
				return false
			}
		default:
			return false
		}
		return mysqlSpecialOrderTypeReversible(&domainType)
	default:
		return false
	}
}

// Give the missing row the member domain only when the scalar carries
// one. Other types keep the ordinary CASE promotion and lifting rules.
func scalarMissingType(value *plan.Expr) plan.Type {
	if !isEnumOrSetPlanType(&value.Typ) {
		return plan.Type{Id: int32(types.T_any)}
	}
	typ := value.Typ
	typ.NotNullable = false
	return typ
}

func (builder *QueryBuilder) guardScalarValue(match, value *plan.Expr) (*plan.Expr, error) {
	missing := makePlan2NullConstExprWithType()
	missing.Typ = scalarMissingType(value)
	result, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "case", []*plan.Expr{match, value, missing})
	if err != nil {
		return nil, err
	}
	if !makeTypeByPlan2Expr(result).Eq(makeTypeByPlan2Expr(value)) {
		return nil, moerr.NewNYI(builder.GetContext(), "correlated scalar result type")
	}
	result.Typ = value.Typ
	result.Typ.NotNullable = false
	return result, nil
}

func (builder *QueryBuilder) casePreservesType(expr *plan.Expr) bool {
	sourceType := makeTypeByPlan2Expr(expr)
	caseFn, err := function.GetFunctionByName(builder.GetContext(), "case", []types.Type{
		types.T_bool.ToType(),
		sourceType,
		makeTypeByPlan2Type(scalarMissingType(expr)),
	})
	return err == nil && caseFn.GetReturnType().Eq(sourceType)
}

func (builder *QueryBuilder) insertMarkJoin(left, right int32, joinPreds []*plan.Expr, outerPred *plan.Expr, negate bool, ctx *BindContext) (nodeID int32, markExpr *plan.Expr, err error) {
	return builder.insertMarkJoinWithNullablePredicates(left, right, joinPreds, outerPred, negate, false, ctx)
}

// When preserveNullablePredicates is true, the caller must qualify nullable ON
// predicates and normalize the returned marker. EXISTS uses this to keep exact
// hash equalities in the join key.
func (builder *QueryBuilder) insertMarkJoinWithNullablePredicates(
	left, right int32,
	joinPreds []*plan.Expr,
	outerPred *plan.Expr,
	negate, preserveNullablePredicates bool,
	ctx *BindContext,
) (nodeID int32, markExpr *plan.Expr, err error) {
	markTag := builder.genNewBindTag()

	if !preserveNullablePredicates {
		for i, pred := range joinPreds {
			if !pred.Typ.NotNullable {
				joinPreds[i], err = BindFuncExprImplByPlanExpr(builder.GetContext(), "istrue", []*plan.Expr{pred})
				if err != nil {
					return
				}
			}
		}
	}

	notNull := !preserveNullablePredicates

	if outerPred != nil {
		joinPreds = append(joinPreds, outerPred)
		notNull = outerPred.Typ.NotNullable
		if negate && !notNull {
			notNull = builder.markPredicatesNeverUnknown(left, right, joinPreds)
		}
	}

	nodeID = builder.appendNode(&plan.Node{
		NodeType:    plan.Node_JOIN,
		Children:    []int32{left, right},
		BindingTags: []int32{markTag},
		JoinType:    plan.Node_MARK,
		OnList:      joinPreds,
		SpillMem:    builder.joinSpillMem,
	}, ctx)

	markExpr = &plan.Expr{
		Typ: plan.Type{
			Id:          int32(types.T_bool),
			NotNullable: notNull,
		},
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				RelPos: markTag,
				ColPos: 0,
			},
		},
	}

	if negate {
		markExpr, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "not", []*plan.Expr{markExpr})
	}

	return
}

// A total lookup on a complete unique key cannot fail even if the enclosing
// branch is skipped. Leave the volatile condition solely in its original CASE.
func (builder *QueryBuilder) safeScalarLookup(outerID, subID int32, predicates []*Expr) bool {
	if !builder.totalExistenceInput(subID, false) {
		return false
	}
	keys := DeepCopyExprList(predicates)
	node := builder.unwindScalarPredicates(subID, keys)
	if node == nil || node.NodeType != plan.Node_TABLE_SCAN {
		return false
	}
	// Correlated equalities were lifted into the join. Local equalities
	// still on the input can fix the remaining parts of a composite key.
	for input := builder.qry.Nodes[subID]; ; input = builder.qry.Nodes[input.Children[0]] {
		keys = append(keys, input.FilterList...)
		if input == node {
			break
		}
	}
	outer := builder.collectBindingTags(builder.qry.Nodes[outerID])
	fixed := make(map[int32]bool)
	for _, key := range splitPlanConjunctions(keys) {
		if !correlatedSetExpressionSafe(key) {
			return false
		}
		f := key.GetF()
		if f.GetFunc().GetObjName() == "istrue" && len(f.Args) == 1 {
			f = f.Args[0].GetF()
		}
		if f.GetFunc().GetObjName() != "=" || len(f.Args) != 2 {
			continue
		}
		for i, arg := range f.Args {
			if col := arg.GetCol(); col != nil && col.RelPos == node.BindingTags[0] && containsOnlyTags(f.Args[1-i], outer) {
				fixed[col.ColPos] = true
			}
		}
	}
	return coversUniqueKey(node.TableDef, func(pos int32) bool { return fixed[pos] })
}

func (builder *QueryBuilder) scalarDemandAvailable(nodeID int32, demand *Expr) bool {
	return demand != nil &&
		containsOnlyTags(demand, builder.collectBindingTags(builder.qry.Nodes[nodeID]))
}

// Only a positive WHERE conjunct can expose its matching rows. Evaluate
// independent local filters first so a semi join can discard this block's
// columns without duplicating the matching rows.
func splitExistenceConjunct(filters []*Expr) (*Expr, []*Expr) {
	var exists *Expr
	local := make([]*Expr, 0, len(filters))
	for _, filter := range filters {
		if sub := filter.GetSub(); sub != nil && sub.Typ == plan.SubqueryRef_EXISTS && exists == nil {
			exists = filter
		} else if hasCorrCol(filter) || !correlatedSetExpressionSafe(filter) {
			return nil, nil
		} else {
			local = append(local, filter)
		}
	}
	return exists, local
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

func (builder *QueryBuilder) generateRowComparison(op string, child *plan.Expr, ctx *BindContext, strip bool) (*plan.Expr, error) {
	var adjuster correlationDepthAdjuster
	getProjectExpr := func(idx int) *plan.Expr {
		if strip {
			project, _ := adjuster.decreaseDepth(ctx.results[idx])
			return project
		}
		return &plan.Expr{
			// Preserve the source's coercibility before it becomes a join
			// column. A projected literal must not override a column's collation.
			Typ: *projectedColumnType(ctx.results[idx]),
			Expr: &plan.Expr_Col{Col: &plan.ColRef{
				RelPos: ctx.rootTag(),
				ColPos: int32(idx),
			}},
		}
	}
	switch childImpl := child.Expr.(type) {
	case *plan.Expr_List:
		childList := childImpl.List.List
		if len(childList) == 0 {
			return nil, moerr.NewInternalError(builder.GetContext(), "row comparison requires at least one column")
		}
		switch op {
		case "=", "<>":
			logicalOp := "and"
			if op == "<>" {
				logicalOp = "or"
			}

			comparisons := make([]*plan.Expr, len(childList))
			for i := range childList {
				comparison, err := builder.bindSubqueryComparison(op, childList[i], getProjectExpr(i), ctx)
				if err != nil {
					return nil, err
				}
				comparisons[i] = comparison
			}

			return combinePlanExprsBalanced(builder.GetContext(), logicalOp, comparisons)

		case "<", "<=", ">", ">=":
			projList := make([]*plan.Expr, len(childList))
			for i := range projList {
				projList[i] = getProjectExpr(i)

			}

			nonEqOp := op[:1] // <= -> <, >= -> >
			return builder.unwindTupleComparison(nonEqOp, op, childList, projList, 0, ctx)

		default:
			return nil, moerr.NewNotSupported(builder.GetContext(), "row constructor only support comparison operators")
		}

	default:
		return builder.bindSubqueryComparison(op, child, getProjectExpr(0), ctx)
	}
}

func (builder *QueryBuilder) bindSubqueryComparison(op string, left, right *plan.Expr, ctx *BindContext) (*plan.Expr, error) {
	args, err := rewriteEnumTextComparison(builder.GetContext(), op, []*plan.Expr{left, right}, ctx, builder)
	if err != nil {
		return nil, err
	}
	return BindFuncExprImplByPlanExpr(builder.GetContext(), op, args)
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
// This is intentionally limited to a direct AGG or the ordinary PROJECT -> AGG
// shape. Wrappers that can remove or reorder the aggregate row (for example
// HAVING, DISTINCT, SORT, or LIMIT) keep the legacy path.
func (builder *QueryBuilder) prepareCorrelatedScalarAggregatePostJoinProjection(
	subID int32,
	subCtx *BindContext,
	joinPreds []*plan.Expr,
) (*plan.Expr, bool, error) {
	if !subCtx.hasSingleRow || len(subCtx.groups) != 0 || len(subCtx.aggregates) == 0 || len(joinPreds) == 0 {
		return nil, false, nil
	}

	project := builder.qry.Nodes[subID]
	if project.NodeType == plan.Node_AGG {
		if len(project.BindingTags) < 2 || project.BindingTags[1] != subCtx.aggregateTag ||
			len(project.AggList) != 1 || len(subCtx.aggregates) != 1 || len(subCtx.results) != 1 {
			return nil, false, nil
		}
		aggregate := project.AggList[0]
		fn := aggregate.GetF()
		if fn == nil || fn.Func == nil {
			return nil, false, nil
		}
		projected := GetColExpr(aggregate.Typ, subCtx.aggregateTag, 0)
		projected.Typ.NotNullable = false
		postJoinProjection, err := builder.restoreAggregateEmptyResult(projected, aggregate, fn.Func.ObjName)
		return postJoinProjection, err == nil, err
	}
	if project.NodeType != plan.Node_PROJECT || len(project.Children) != 1 || len(project.BindingTags) != 1 ||
		len(project.ProjectList) == 0 || project.Limit != nil || project.Offset != nil || project.RankOption != nil {
		return nil, false, nil
	}

	agg := builder.qry.Nodes[project.Children[0]]
	if agg.NodeType != plan.Node_AGG || len(agg.BindingTags) < 2 || agg.BindingTags[1] != subCtx.aggregateTag ||
		len(agg.AggList) != len(subCtx.aggregates) {
		return nil, false, nil
	}

	projectTag := project.BindingTags[0]
	projectedAggregates := make([]*plan.Expr, len(agg.AggList))
	rawAggregates := make([]*plan.Expr, len(agg.AggList))
	firstAppendedPos := int32(len(project.ProjectList))
	for i, aggregate := range agg.AggList {
		fn := aggregate.GetF()
		if fn == nil || fn.Func == nil {
			return nil, false, nil
		}

		projectPos := int32(0)
		if i > 0 {
			projectPos = firstAppendedPos + int32(i-1)
		}
		rawAggregates[i] = GetColExpr(aggregate.Typ, subCtx.aggregateTag, int32(i))
		projected := GetColExpr(aggregate.Typ, projectTag, projectPos)
		projected.Typ.NotNullable = false

		var err error
		projectedAggregates[i], err = builder.restoreAggregateEmptyResult(projected, aggregate, fn.Func.ObjName)
		if err != nil {
			return nil, false, err
		}
	}

	postJoinProjection, ok := replaceAggregateRefs(
		DeepCopyExpr(project.ProjectList[0]), subCtx.aggregateTag, projectedAggregates)
	if !ok {
		return nil, false, nil
	}
	postJoinProjection, stillCorrelated := decreaseDepth(postJoinProjection)
	if stillCorrelated {
		return nil, false, nil
	}

	newProjectList := make([]*plan.Expr, len(project.ProjectList), len(project.ProjectList)+len(rawAggregates)-1)
	copy(newProjectList, project.ProjectList)
	newProjectList[0] = rawAggregates[0]
	newProjectList = append(newProjectList, rawAggregates[1:]...)
	project.ProjectList = newProjectList
	return postJoinProjection, true, nil
}

func (builder *QueryBuilder) restoreAggregateEmptyResult(
	aggregateExpr *plan.Expr,
	aggregate *plan.Expr,
	aggregateName string,
) (*plan.Expr, error) {
	kind := aggexec.GetEmptyResultKind(aggregate.GetF().Func.Obj & function.DistinctMask)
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

// Fold a copy against the executor's empty-input values. If no conjunct
// provably rejects the row, the plan must preserve it for HAVING.
func (builder *QueryBuilder) havingRejectsEmptyGroup(agg *plan.Node, filters []*Expr) bool {
	empty := make([]*Expr, len(agg.AggList))
	for i, expr := range agg.AggList {
		result := aggexec.GetEmptyResultKind(expr.GetF().Func.Obj & function.DistinctMask)
		if result == aggexec.EmptyResultUnsupported {
			return false
		}
		value, err := makeAggregateEmptyResultExpr(result, expr.Typ)
		if err != nil {
			return false
		}
		empty[i] = value
	}
	for _, filter := range filters {
		pred, ok := replaceAggregateRefs(DeepCopyExpr(filter), agg.BindingTags[1], empty)
		if ok && filterFoldsToFalseOrNull(pred, builder.compCtx.GetProcess()) {
			return true
		}
	}
	return false
}

func makeAggregateEmptyResultExpr(kind aggexec.EmptyResultKind, aggregateType plan.Type) (*plan.Expr, error) {
	if kind == aggexec.EmptyResultNull {
		expr := makePlan2NullConstExprWithType()
		expr.Typ = aggregateType
		expr.Typ.NotNullable = false
		return expr, nil
	}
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

func replaceAggregateRefs(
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
	case *plan.Expr_F, *plan.Expr_List:
		args := scalarExprChildren(expr)
		for i, arg := range args {
			var ok bool
			args[i], ok = replaceAggregateRefs(arg, aggregateTag, projectedAggregates)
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

func (builder *QueryBuilder) findAggrCount(aggrs []*plan.Expr) bool {
	for _, aggr := range aggrs {
		switch exprImpl := aggr.Expr.(type) {
		case *plan.Expr_F:
			if exprImpl.F.Func.ObjName == "count" || exprImpl.F.Func.ObjName == "starcount" {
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
		function.NOT, function.CAST, function.CAST_STRICT:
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
// aggregate input independent of the filtered outer relation. For a complete
// primary-key point domain, a SEMI join provides the missing dependency
// without duplicating rows. If the aggregate input is a direct base-table
// scan, the same constants are also copied to that scan so the regular index
// pass can bound the physical read.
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
		if len(f.Args) != 2 || (f.Func.ObjName != "=" && !IsEqualFunc(f.Func.GetObj())) {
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
		if !hasSubquery(filter) && !exprMayChangeWhenRepeated(filter) &&
			containsTag(filter, outerTag) && containsOnlyTags(filter, outerTags) {
			domainFilters = append(domainFilters, DeepCopyExpr(filter))
		}
	}
	if len(domainFilters) == 0 {
		return
	}
	// The general SEMI shape adds a second domain scan. Keep this rewrite
	// limited to point lookups, where the copied primary-key constants also
	// bound the aggregate input and pay for that extra scan. Broad/range and
	// non-key domains retain the existing plan until a cost-based admission
	// rule is available.
	if !scalarAggregateDomainHasPrimaryKeyPointFilter(outerBinding, outerScan, domainFilters) {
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
		domainKey := &plan.Expr{
			Typ: *outerBinding.types[pair.outerPos],
			Expr: &plan.Expr_Col{Col: &plan.ColRef{
				RelPos: domainTag,
				ColPos: pair.outerPos,
			}},
		}
		cond, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*plan.Expr{innerKey, domainKey})
		if err != nil {
			return
		}
		joinPreds[i] = cond
	}
	// The key-domain join is logically sufficient, but the regular index pass
	// only sees filters on a scan; it does not necessarily turn this newly-
	// created join into an index join. Copy the proven point filters to the
	// aggregate input after all join predicates have been built. If the
	// aggregate input is not a plain scan with direct group-key columns, the
	// helper leaves it unchanged and the duplicate-safe SEMI shape still
	// applies.
	builder.pushScalarAggregatePointFilters(
		aggNode, aggNode.Children[0], outerBinding, outerScan, pairs, domainFilters)

	domainID := builder.appendNode(domainScan, ctx)
	joinID := builder.appendNode(&plan.Node{
		NodeType: plan.Node_JOIN,
		Children: []int32{aggNode.Children[0], domainID},
		JoinType: plan.Node_SEMI,
		OnList:   joinPreds,
		SpillMem: builder.joinSpillMem,
	}, ctx)
	aggNode.Children[0] = joinID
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

// exprMayChangeWhenRepeated conservatively identifies expressions that cannot
// be copied or shared between independent evaluations.
func exprMayChangeWhenRepeated(expr *plan.Expr) bool {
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
		if !ok || overload.CannotFold() || overload.HasRowScopedDiagnostics() {
			return true
		}
		for _, arg := range exprImpl.F.Args {
			if exprMayChangeWhenRepeated(arg) {
				return true
			}
		}
	case *plan.Expr_List:
		if exprImpl.List == nil {
			return true
		}
		for _, item := range exprImpl.List.List {
			if exprMayChangeWhenRepeated(item) {
				return true
			}
		}
	}

	return false
}

func isNonEqComparison(name string) bool {
	switch name {
	case "<", "<=", ">", ">=", "<>", "!=":
		return true
	default:
		return false
	}
}

// A correlated comparison remains visible through logical ancestors during
// pull-up; an uncorrelated subtree can instead be materialized as a column.
func containsCorrelatedNonEqComparison(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	f := expr.GetF()
	if f == nil || f.Func == nil {
		return false
	}
	switch f.Func.ObjName {
	case "and", "or", "not":
		for _, arg := range f.Args {
			if containsCorrelatedNonEqComparison(arg) {
				return true
			}
		}
		return false
	default:
		return isNonEqComparison(f.Func.ObjName) && hasCorrCol(expr)
	}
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
			return &plan.Expr{
				Typ:  typ,
				Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: node.BindingTags[0], ColPos: idx}},
			}
		}
		if len(node.Children) != 1 {
			return nil
		}
		nodeID = node.Children[0]
	}
}

// Undo predicate pull-up through projections and grouping. The caller owns
// predicates and must copy them when the original join also needs them.
func (builder *QueryBuilder) unwindScalarPredicates(id int32, predicates []*Expr) *plan.Node {
	for {
		node := builder.qry.Nodes[id]
		var columns []*Expr
		switch node.NodeType {
		case plan.Node_FILTER:
		case plan.Node_PROJECT:
			columns = node.ProjectList
		case plan.Node_AGG:
			columns = node.GroupBy
		default:
			return node
		}
		if len(node.Children) != 1 {
			return nil
		}
		if node.NodeType != plan.Node_FILTER {
			if len(node.BindingTags) == 0 {
				return nil
			}
			for i, pred := range predicates {
				predicates[i] = replaceColRefs(pred, node.BindingTags[0], columns)
			}
		}
		if node.NodeType == plan.Node_AGG {
			return node
		}
		id = node.Children[0]
	}
}

// A filter accepts only TRUE. Separate total correlated conjunctions so
// pull-up leaves the local terms at their original binding boundary.
func splitTotalCorrelatedConjunctions(predicates []*Expr) []*Expr {
	var split []*Expr
	for i, pred := range predicates {
		if pred.GetF().GetFunc().GetObjName() == "and" && hasCorrCol(pred) && correlatedSetExpressionSafe(pred) {
			if split == nil {
				split = slices.Clone(predicates[:i])
			}
			split = append(split, splitPlanConjunction(pred)...)
		} else if split != nil {
			split = append(split, pred)
		}
	}
	if split == nil {
		return predicates
	}
	return split
}

// These properties belong to the subquery as a whole and stay fixed while
// predicates are lifted from its children.
type predicatePullup struct {
	directProbe                       *plan.Node
	empty, safeUngrouped, demandUnmet bool
	pagination                        *postJoinPagination
	byteKeyBoundary, preserveBoundary int32
}

func (builder *QueryBuilder) pullupCorrelatedPredicates(
	nodeID int32, ctx *BindContext, subqueryType plan.SubqueryRef_Type, isSubqueryRoot bool, opts predicatePullup,
) (int32, []*plan.Expr, error) {
	pagination := opts.pagination
	currentID := nodeID
	node := builder.qry.Nodes[nodeID]
	_, rowBoundFilter := builder.rowBoundFilters[currentID]
	if node.NodeType == plan.Node_FILTER && !node.IsEnd && !node.RollupFilter && !rowBoundFilter && len(node.Children) == 1 {
		childID := node.Children[0]
		child := builder.qry.Nodes[childID]
		if child != nil && child.NodeType == plan.Node_JOIN && child.JoinType == plan.Node_LEFT &&
			child.Limit == nil && child.Offset == nil && len(child.Children) == 2 &&
			builder.subtreeContainsCorrelation(child.Children[1]) {
			leftTags, rightTags := make(map[int32]bool), make(map[int32]bool)
			for _, tag := range builder.enumerateTags(child.Children[0]) {
				leftTags[tag] = true
			}
			for _, tag := range builder.enumerateTags(child.Children[1]) {
				rightTags[tag] = true
			}
			publicationScope := builder.queryPublicationBoundaryBelow(childID)
			for _, filter := range splitPlanConjunctions(node.FilterList) {
				if builder.rejectsNullExtendedRightSide(child, filter, leftTags, rightTags, true, publicationScope) {
					child.JoinType = plan.Node_INNER
					break
				}
			}
		}
	}

	var preds []*plan.Expr
	var err error

	isUnion := node.NodeType == plan.Node_UNION || node.NodeType == plan.Node_UNION_ALL
	isSet := isSetOperation(node.NodeType)
	var unionPreds [][]*plan.Expr
	var ungroupedAggregate bool
	if isSet {
		unionPreds = make([][]*plan.Expr, len(node.Children))
		if isUnion && ctx != nil && ctx.isCorrelated {
			for _, childID := range node.Children {
				if !builder.hasUngroupedAggregate(childID) {
					continue
				}
				// Missing branches can collapse to a single NULL only when all
				// branches have the same input and become empty together.
				ungroupedAggregate = ungroupedAggregate || !opts.safeUngrouped
			}
		}
	}
	var subPreds []*plan.Expr
	for i, childID := range node.Children {
		childIsSubqueryRoot := isSubqueryRoot && len(node.Children) == 1 &&
			node.Limit == nil && node.Offset == nil &&
			(node.NodeType == plan.Node_PROJECT || node.NodeType == plan.Node_SORT)
		node.Children[i], subPreds, err = builder.pullupCorrelatedPredicates(childID, ctx, subqueryType, childIsSubqueryRoot, opts)
		if err != nil {
			return 0, nil, err
		}

		if isSet {
			unionPreds[i] = subPreds
		} else {
			if len(subPreds) > 0 && nodeNullExtendsChild(node, i) {
				// Applying the filter after the join cannot recreate a row that
				// the filter would have removed before null extension.
				return 0, nil, moerr.NewNYI(builder.GetContext(), "correlated predicate below a null-extending join")
			}
			preds = append(preds, subPreds...)
		}
	}
	if isUnion {
		preds, err = builder.pullupThroughUnion(node, unionPreds, ungroupedAggregate, opts)
		if err != nil {
			return 0, nil, err
		}
	} else if isSet {
		for _, branch := range unionPreds {
			if len(branch) != 0 {
				return 0, nil, moerr.NewNYI(builder.GetContext(), "correlated set operation without a safe outer domain")
			}
		}
	}

	switch node.NodeType {
	case plan.Node_WINDOW:
		if len(preds) > 0 && !opts.empty {
			// Only predicates fixed by an entire partition can cross the
			// window. Range predicates must already have been evaluated
			// against the outer parameter domain below it.
			keys, ok := correlatedWindowKeys(preds)
			if _, total := windowInputSafety(node); !ok || !total {
				return 0, nil, moerr.NewNYI(builder.GetContext(), "correlated window without a safe partition")
			}
			builder.addWindowPartitionKeys(node, keys, ctx)
		}
	case plan.Node_DISTINCT:
		if _, admitted := builder.correlatedDerivedSetBoundary[currentID]; admitted && len(preds) > 0 {
			if ctx == nil || len(ctx.aggregates) > 0 || !builder.correlatedSetValuesHaveExactKeys(node) ||
				!builder.paginationSubtreeExpressionsSafe(nodeID, false) {
				return 0, nil, moerr.NewNYI(builder.GetContext(), "correlated DISTINCT without a safe input")
			}
			for _, pred := range preds {
				if !correlatedSetEquality(pred) || unsafeCorrelatedSetEquality(pred) {
					return 0, nil, moerr.NewNYI(builder.GetContext(), "correlated DISTINCT without a safe equality key")
				}
			}
		}

	case plan.Node_AGG:
		if len(preds) > 0 && !opts.empty && len(node.GroupBy) == 0 && len(ctx.windows) > 0 {
			return 0, nil, moerr.NewNYI(builder.GetContext(), "correlated window without the implicit aggregate row")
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
		if pagination != nil {
			if pagination.marker != nil {
				pagination.marker = builder.pullupThroughProj(ctx, node, projectTag, pagination.marker)
			}
			if pagination.crossed {
				for _, order := range pagination.orderBy {
					order.Expr = builder.pullupThroughProj(ctx, node, projectTag, order.Expr)
				}
			}
		}

	case plan.Node_FILTER:
		var newFilterList []*plan.Expr
		for _, cond := range splitTotalCorrelatedConjunctions(node.FilterList) {
			if hasCorrCol(cond) {
				// A root LIMIT 0 makes every arm empty as observed by EXISTS.
				// Keep the bound scans, but do not export unreachable join keys.
				if opts.empty && (subqueryType == plan.SubqueryRef_EXISTS || subqueryType == plan.SubqueryRef_NOT_EXISTS) {
					// PREPARE collects parameter positions from reachable expressions.
					// Keep the predicate local with typed NULLs for unreachable outer values.
					if builder.isPrepareStatement {
						hasParam := false
						local := DeepCopyExpr(cond)
						if err := visitPlanExprTree(local, func(e *Expr) error {
							hasParam = hasParam || e.GetP() != nil
							if e.GetCorr() != nil {
								e.Expr = makePlan2NullConstExprWithType().Expr
								e.Typ.NotNullable = false
							}
							return nil
						}); err != nil {
							return 0, nil, err
						}
						if hasParam {
							newFilterList = append(newFilterList, local)
						}
					}
					continue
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

	if pagination != nil && currentID == pagination.boundary {
		pagination.orderBy = DeepCopyOrderBySpecList(node.OrderBy)
		pagination.crossed = true
		node.Limit, node.Offset = nil, nil
		if node.NodeType == plan.Node_SORT {
			nodeID = node.Children[0]
		}
	} else if currentID != opts.preserveBoundary && len(preds) > 0 && (node.Limit != nil || node.Offset != nil) {
		nodeID, err = builder.rewriteCorrelatedPagination(nodeID, node, preds, ctx, subqueryType, isSubqueryRoot, currentID == opts.byteKeyBoundary)
		if err != nil {
			return 0, nil, err
		}
	}

	return nodeID, preds, err
}

func (builder *QueryBuilder) hasUngroupedAggregate(nodeID int32) bool {
	node := builder.qry.Nodes[nodeID]
	if node.NodeType == plan.Node_AGG && len(node.GroupBy) == 0 {
		return true
	}
	for _, child := range node.Children {
		if builder.hasUngroupedAggregate(child) {
			return true
		}
	}
	return false
}

// pullupThroughUnion carries correlation keys through both inputs. Comparing
// the remapped predicates proves that one join condition applies to both while
// keeping the operands, their values, and their evaluation independent.
func (builder *QueryBuilder) pullupThroughUnion(node *plan.Node, inputs [][]*plan.Expr, ungroupedAggregate bool, opts predicatePullup) ([]*plan.Expr, error) {
	if len(inputs) == 2 && len(inputs[0]) == 0 && len(inputs[1]) == 0 {
		return nil, nil
	}
	unsupported := func() error {
		return moerr.NewNYI(builder.GetContext(), "correlated UNION with incompatible predicates or keys")
	}
	if len(node.Children) != 2 || len(node.BindingTags) != 1 || len(inputs) != 2 ||
		len(inputs[0]) == 0 || len(inputs[0]) != len(inputs[1]) || ungroupedAggregate || opts.demandUnmet {
		return nil, unsupported()
	}
	left, right := builder.qry.Nodes[node.Children[0]], builder.qry.Nodes[node.Children[1]]
	baseWidth := len(node.ProjectList)
	if len(left.BindingTags) == 0 || len(right.BindingTags) == 0 ||
		len(left.ProjectList) != len(right.ProjectList) || len(left.ProjectList) <= baseWidth {
		return nil, unsupported()
	}
	for i := baseWidth; i < len(left.ProjectList); i++ {
		// A hidden key binds to the set output. Retain its complete type
		// contract, but not the producing table's name.
		l, r := left.ProjectList[i].Typ, right.ProjectList[i].Typ
		l.Table, r.Table = "", ""
		if !hashEqualityKeySupported(&l) || !equalPlanType(&l, &r) {
			return nil, unsupported()
		}
	}
	used := make(map[int32]struct{}, len(left.ProjectList)-baseWidth)
	remap := func(expr *plan.Expr, inputTag int32) (*plan.Expr, bool) {
		return normalizeCorrelatedSetFilter(expr, node == opts.directProbe, func(col *plan.ColRef) bool {
			if col.RelPos != inputTag || col.ColPos < int32(baseWidth) || int(col.ColPos) >= len(left.ProjectList) {
				return false
			}
			used[col.ColPos] = struct{}{}
			col.RelPos = node.BindingTags[0]
			return true
		})
	}
	common := make([]*plan.Expr, len(inputs[0]))
	for i := range common {
		leftPred, leftOK := remap(inputs[0][i], left.BindingTags[0])
		rightPred, rightOK := remap(inputs[1][i], right.BindingTags[0])
		if !leftOK || !rightOK || !proto.Equal(leftPred, rightPred) {
			return nil, unsupported()
		}
		common[i] = leftPred
	}
	if len(used) != len(left.ProjectList)-baseWidth {
		return nil, unsupported()
	}
	for i := baseWidth; i < len(left.ProjectList); i++ {
		typ := setOperationOutputType(node.NodeType, left.ProjectList[i].Typ, right.ProjectList[i].Typ)
		node.ProjectList = append(node.ProjectList, GetColExpr(typ, left.BindingTags[0], int32(i)))
	}
	return common, nil
}

func correlatedSetEquality(expr *plan.Expr) bool {
	inner, nullSafe := correlatedEqualityOperand(expr)
	return !nullSafe && inner.GetCol() != nil && allCorrColsAtDepthOne(expr)
}

// An equality fixes the complete inner operand that pullupThroughAgg
// groups by. NULL-safe equality also fixes one group, but set rewrites
// require ordinary equality on a bare column.
func correlatedEqualityOperand(expr *Expr) (inner *Expr, nullSafe bool) {
	return correlatedComparisonOperand(expr, false)
}

func correlatedComparisonOperand(expr *Expr, allowRange bool) (inner *Expr, nullSafe bool) {
	if scalarResultMayChangeWhenRepeated(expr) {
		return nil, false
	}
	fn := expr.GetF()
	if fn.GetFunc().GetObjName() == "istrue" && len(fn.Args) == 1 {
		fn = fn.Args[0].GetF()
	}
	if fn.GetFunc() == nil || len(fn.Args) != 2 {
		return nil, false
	}
	nullSafe = fn.Func.ObjName == "<=>"
	if !nullSafe && fn.Func.ObjName != "=" && !IsEqualFunc(fn.Func.Obj) {
		// A range is a residual on the actual probe, never a grouping key.
		if !allowRange || fn != expr.GetF() || !isNonEqComparison(fn.Func.ObjName) || !allCorrColsAtDepthOne(expr) {
			return nil, false
		}
	}
	outer, inner := fn.Args[0], fn.Args[1]
	if hasCorrCol(inner) {
		outer, inner = inner, outer
	}
	if !hasCorrCol(outer) || exprHasColRef(outer) || hasCorrCol(inner) || !hashJoinEncodingCompatible(outer, inner) {
		return nil, false
	}
	return inner, nullSafe
}

func (builder *QueryBuilder) pullupThroughAgg(ctx *BindContext, node *plan.Node, tag int32, expr *plan.Expr) *plan.Expr {
	if expr.GetList() != nil {
		children := scalarExprChildren(expr)
		for i, arg := range children {
			// Keep row-independent list items at their original evaluation
			// boundary; only references need to cross the aggregate.
			if hasCorrCol(arg) || exprHasColRef(arg) {
				children[i] = builder.pullupThroughAgg(ctx, node, tag, arg)
			}
		}
		return expr
	}
	if !hasCorrCol(expr) {
		if col := expr.GetCol(); col != nil && col.RelPos == tag {
			return expr
		}
		switch expr.Expr.(type) {
		case *plan.Expr_Col, *plan.Expr_F:
			break

		default:
			return expr
		}

		colPos := int32(len(node.GroupBy))
		if len(node.GroupByHashKey) > 0 {
			// The pulled-up value is a new independent grouping component.
			node.GroupByHashKey = append(node.GroupByHashKey, colPos)
		}
		if len(node.GroupingFlag) > 0 {
			node.GroupingFlag = append(node.GroupingFlag, true)
		}
		node.GroupBy = append(node.GroupBy, expr)

		if colRef, ok := expr.Expr.(*plan.Expr_Col); ok {
			oldMapId := [2]int32{colRef.Col.RelPos, colRef.Col.ColPos}
			newMapId := [2]int32{tag, colPos}

			builder.nameByColRef[newMapId] = builder.nameByColRef[oldMapId]
		}

		return &plan.Expr{
			Typ: expr.Typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: tag,
					ColPos: colPos,
				},
			},
		}
	}

	children := scalarExprChildren(expr)
	for i, arg := range children {
		children[i] = builder.pullupThroughAgg(ctx, node, tag, arg)
	}

	return expr
}

func (builder *QueryBuilder) pullupThroughProj(ctx *BindContext, node *plan.Node, tag int32, expr *plan.Expr) *plan.Expr {
	if expr.GetList() != nil {
		children := scalarExprChildren(expr)
		for i, arg := range children {
			if hasCorrCol(arg) || exprHasColRef(arg) {
				children[i] = builder.pullupThroughProj(ctx, node, tag, arg)
			}
		}
		return expr
	}
	if !hasCorrCol(expr) {
		if col := expr.GetCol(); col != nil && col.RelPos == tag {
			return expr
		}
		switch expr.Expr.(type) {
		case *plan.Expr_Col, *plan.Expr_F:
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

		return &plan.Expr{
			Typ: expr.Typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: tag,
					ColPos: colPos,
				},
			},
		}
	}

	id, _ := function.DecodeOverloadID(expr.GetF().GetFunc().GetObj())
	children := scalarExprChildren(expr)
	for i, arg := range children {
		if i > 0 && hasSelectiveArgs(id) {
			children[i] = builder.pullupBranchInputs(ctx, node, tag, arg)
		} else {
			children[i] = builder.pullupThroughProj(ctx, node, tag, arg)
		}
	}

	return expr
}

// Project maximal safe inner expressions once per inner row. Descend through
// guarded operations without moving them out of the branch that selects them.
func (builder *QueryBuilder) pullupBranchInputs(ctx *BindContext, node *plan.Node, tag int32, expr *plan.Expr) *plan.Expr {
	if expr.GetCol() != nil || (expr.GetF() != nil && !hasCorrCol(expr) &&
		exprHasColRef(expr) && scalarPredicateSafe(expr, false)) {
		return builder.pullupThroughProj(ctx, node, tag, expr)
	}
	children := scalarExprChildren(expr)
	for i, arg := range children {
		children[i] = builder.pullupBranchInputs(ctx, node, tag, arg)
	}

	return expr
}
