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
	"context"
	"encoding/binary"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	mosort "github.com/matrixorigin/matrixone/pkg/sort"
	"github.com/matrixorigin/matrixone/pkg/sql/jsonvalue"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

func NewHavingBinder(builder *QueryBuilder, ctx *BindContext) *HavingBinder {
	b := &HavingBinder{
		insideAgg: false,
	}
	b.sysCtx = builder.GetContext()
	b.builder = builder
	b.ctx = ctx
	b.impl = b

	return b
}

func (b *HavingBinder) BindExpr(astExpr tree.Expr, depth int32, isRoot bool) (*plan.Expr, error) {
	if aliasExpr, projectPos, ok := b.ctx.isAliasExpansion(astExpr); ok {
		if projectPos >= 0 && int(projectPos) < len(b.ctx.projects) {
			if !aliasProjectionNeedsRebind(b.ctx.projects[projectPos]) {
				return DeepCopyExpr(b.ctx.projects[projectPos]), nil
			}
			aliasExpr = &tree.ParenExpr{Expr: cloneTreeExpr(aliasExpr.Expr)}
		}
		previous := b.bindingProjectedAlias
		b.bindingProjectedAlias = true
		defer func() { b.bindingProjectedAlias = previous }()
		return b.BindExpr(aliasExpr.Expr, depth, isRoot)
	}
	astStr := windowExprAstKey(astExpr)

	if !b.insideAgg {
		if colPos, ok := b.lookupGroupByExpr(astExpr, astStr); ok {
			return &plan.Expr{
				Typ: b.ctx.groupOutputType(colPos),
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: b.ctx.groupTag,
						ColPos: colPos,
					},
				},
			}, nil
		}
	}

	// Reuse time-window and aggregate results only outside aggregate arguments.
	// Nested aggregate calls must reach BindAggFunc for the standard rejection.
	if !b.insideAgg {
		if colPos, ok := b.ctx.timeByAst[astStr]; ok {
			if astStr != TimeWindowEnd && astStr != TimeWindowStart {
				b.ctx.timeAsts = append(b.ctx.timeAsts, astExpr)
			}
			return makeTimeWindowProjectionExpr(b.GetContext(), b.ctx, astExpr, colPos)
		}
	}

	if !b.insideAgg {
		if colPos, ok := b.ctx.groupConcatAggregatePosition(astExpr); ok {
			return &plan.Expr{
				Typ: b.ctx.aggregates[colPos].Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: b.ctx.aggregateTag,
						ColPos: colPos,
					},
				},
			}, nil
		}
	}

	if colPos, ok := b.ctx.aggregateByAst[astStr]; ok &&
		!isGroupConcatAggregateExpr(astExpr) {
		if !b.insideAgg {
			return &plan.Expr{
				Typ: b.ctx.aggregates[colPos].Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: b.ctx.aggregateTag,
						ColPos: colPos,
					},
				},
			}, nil
		}
	}

	if colPos, ok := b.ctx.sampleByAst[astStr]; ok {
		return &plan.Expr{
			Typ: b.ctx.sampleFunc.columns[colPos].Typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: b.ctx.sampleTag,
					ColPos: colPos,
				},
			},
		}, nil
	}

	if colPos, ok := b.ctx.windowByAst[astStr]; ok {
		return &plan.Expr{
			Typ: b.ctx.windows[colPos].Typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: b.ctx.windowTag,
					ColPos: colPos,
				},
			},
		}, nil
	}

	return b.baseBindExpr(astExpr, depth, isRoot)
}

func (b *HavingBinder) resolvesAggregateAliases() bool {
	return b.ctx.aggregateQueryForFullGroupBy() &&
		(b.builder.mysqlFullGroupByCompat || b.builder.mysqlCompatible)
}

// walkGroupingSetOrderByExpr visits the expression-bearing fields used by
// generated grouping-set ORDER BY branches. Keep this wrapper separate so the
// HAVING binder can stop at a subquery or aggregate without duplicating the
// reflection-based AST traversal.
func walkGroupingSetOrderByExpr(expr tree.Expr, visit func(tree.Expr) bool) {
	walkASTExpressions(expr, visit)
}

// Alias deferral leaves bare names intact until HAVING can choose between a
// group and a projected alias. A FULL JOIN USING name represents COALESCE of
// both inputs, including when it is part of a larger grouping expression.
func (b *HavingBinder) lookupGroupByExpr(astExpr tree.Expr, astStr string) (int32, bool) {
	if len(b.ctx.outerUsingCols) == 0 || len(b.ctx.groupByAst) == 0 || !b.resolvesAggregateAliases() {
		return lookupGroupByAst(b.ctx, astExpr, astStr)
	}
	mergedAlias := false
	walkGroupingSetOrderByExpr(astExpr, func(expr tree.Expr) bool {
		if mergedAlias {
			return false
		}
		switch node := expr.(type) {
		case *tree.Subquery:
			return false // A child query owns its own name resolution.
		case *tree.FuncExpr:
			name, _ := node.Func.FunctionReference.(*tree.UnresolvedName)
			if node.WindowSpec != nil || name != nil && function.GetFunctionIsAggregateByName(strings.ToLower(name.ColName())) {
				return false // Aggregate/window arguments already use source scope.
			}
		case *tree.UnresolvedName:
			if !node.Star && node.NumParts == 1 && len(b.ctx.outerUsingCols[node.ColName()]) >= 2 {
				_, mergedAlias = b.ctx.aliasMap[node.ColName()]
			}
		}
		return true
	})
	if mergedAlias {
		qualified, err := b.ctx.qualifyColumnNames(cloneTreeExpr(astExpr), NoAlias)
		if err != nil {
			return 0, false // Let ordinary alias/source binding report the error.
		}
		// Do not fall back to the bare key: it can identify just one join arm.
		return lookupGroupByAst(b.ctx, qualified, windowExprAstKey(qualified))
	}
	return lookupGroupByAst(b.ctx, astExpr, astStr)
}

func (b *HavingBinder) BindColRef(astExpr *tree.UnresolvedName, depth int32, isRoot bool) (*plan.Expr, error) {
	aggregateQuery := b.ctx.aggregateQueryForFullGroupBy()
	if !b.insideAgg && !b.bindingProjectedAlias && b.ctx != nil && !astExpr.Star &&
		(depth == 0 && b.resolvesAggregateAliases() || b.builder.mysqlFullGroupByCompat && !aggregateQuery) {
		var projected tree.Expr
		var found, ambiguous bool
		if astExpr.NumParts == 1 {
			projected, found, ambiguous = b.ctx.havingOutputExpr(astExpr.ColName())
			if !found && !ambiguous && !aggregateQuery {
				// MySQL also keeps the unqualified source spelling visible when
				// the source column is directly projected under a different alias
				// (for example SELECT a AS x ... HAVING a). Resolve this only after
				// output-name lookup so aliases still have precedence and duplicate
				// output names remain ambiguous.
				projected, found, ambiguous = b.ctx.havingProjectedColumnExpr(astExpr)
			}
		} else if !aggregateQuery {
			projected, found, ambiguous = b.ctx.havingProjectedColumnExpr(astExpr)
		}
		if ambiguous {
			return nil, ambiguousHavingColumn(b.GetContext(), astExpr.ColName())
		}
		if found {
			// Bind the expression represented by the visible output name while
			// suppressing ONLY_FULL_GROUP_BY checks for its source columns. The
			// flag is scoped to this recursive bind so an anonymous expression
			// written directly in HAVING still follows normal visibility rules.
			if projectPos := b.ctx.projectedExprPosition(projected); projectPos >= 0 {
				projected = b.ctx.wrapAliasExpansion(projected, projectPos)
			}
			previous := b.bindingProjectedAlias
			b.bindingProjectedAlias = true
			expr, err := b.BindExpr(projected, depth, isRoot)
			b.bindingProjectedAlias = previous
			return expr, err
		}
	}

	if b.insideAgg || b.bindingProjectedAlias {
		expr, err := b.baseBindColRef(astExpr, depth, isRoot)
		if err != nil {
			return nil, err
		}

		corrRef := expr.GetCorr()
		if corrRef == nil {
			// ENUM/SET keys bind to a display wrapper whose wrapped reference
			// is the only column link (#31568). Without reading it here, a
			// correlated outer key reaches an ordinary aggregate's arguments
			// intact and group argument evaluation cannot construct its
			// expression executor, so run the same admission checks on the
			// wrapped reference as on a bare correlated column.
			corrRef = displayWrappedCorrColRef(expr)
		}
		if corrRef != nil {
			if depth > 0 && b.subqueryInAggregateInput {
				// This lookup comes from the subquery used as an aggregate
				// argument. Its ancestor reference belongs to that subquery,
				// not to a direct outer-column aggregate in this query block.
				return expr, nil
			}
			// A rebound SELECT alias already passed projection validation. Its
			// scalar child may capture this query's input without turning that
			// capture into a new correlated aggregate argument.
			if (b.builder.mysqlFullGroupByCompat || b.bindingProjectedAlias && !b.insideAgg) &&
				b.corrColRefTargetsCurrentQueryInput(corrRef) {
				return expr, nil
			}
			if b.bindingHaving && depth > 0 && b.builder.mysqlFullGroupByCompat &&
				(b.corrColRefTargetsCurrentGroup(corrRef) ||
					b.corrColRefAllowedByCurrentQuery(corrRef) ||
					b.corrColRefTargetsGroup(corrRef) ||
					b.corrColRefAllowedByTargetQuery(corrRef)) {
				return expr, nil
			}
			return nil, moerr.NewNYI(b.GetContext(), "correlated columns in aggregate function")
		}

		return expr, nil
	} else if b.builder.mysqlCompatible {
		boundBefore := len(b.boundCols)
		expr, err := b.baseBindColRef(astExpr, depth, isRoot)
		if err != nil {
			return nil, err
		}

		if _, ok := expr.Expr.(*plan.Expr_Corr); ok {
			return nil, moerr.NewNYI(b.GetContext(), "correlated columns in aggregate function")
		}
		if displayWrappedCorrColRef(expr) != nil {
			// ENUM/SET keys bind to a display wrapper whose final argument is
			// the only column link (#31568). Wrapping such a reference in
			// any_value would leak a correlated expression into the aggregate
			// list and break plan remapping downstream, so reject it here with
			// the same error a bare correlated column gets in this mode.
			return nil, moerr.NewNYI(b.GetContext(), "correlated columns in aggregate function")
		}
		newExpr, _ := BindFuncExprImplByPlanExpr(b.builder.compCtx.GetContext(), "any_value", []*plan.Expr{expr})
		colPos := len(b.ctx.aggregates)
		b.ctx.aggregates = append(b.ctx.aggregates, newExpr)
		// The aggregate slot survives alias expansion and BETWEEN's clones.
		// The source binding is recorded before display or virtual reads wrap it.
		if depth == 0 && len(b.boundCols) > boundBefore && b.ctx.bindingByTag[b.boundCols[boundBefore].relation] != nil &&
			function.SerialTypeSupported(types.T(expr.Typ.Id)) && canShareGroupedBitCountRow(b.ctx) {
			if b.ctx.implicitGroupHaving == nil {
				b.ctx.implicitGroupHaving = make(map[int32]*Expr)
			}
			b.ctx.implicitGroupHaving[int32(colPos)] = expr
		}
		return &plan.Expr{
			Typ: b.ctx.aggregates[colPos].Typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: b.ctx.aggregateTag,
					ColPos: int32(colPos),
				},
			},
		}, nil
	} else if b.builder.mysqlFullGroupByCompat {
		expr, err := b.baseBindColRef(astExpr, depth, isRoot)
		if err != nil {
			return nil, err
		}

		corrRef := expr.GetCorr()
		if corrRef == nil {
			// ENUM/SET keys bind to a display wrapper whose wrapped reference
			// is the only column link (#31568): a correlated outer key stays
			// nested there, so it must pass the same target-scope checks as a
			// bare correlated reference in HAVING.
			corrRef = displayWrappedCorrColRef(expr)
		}
		if corrRef != nil {
			if b.corrColRefTargetsCurrentGroup(corrRef) ||
				b.corrColRefTargetsAggregateInputParent(corrRef) ||
				b.corrColRefAllowedByCurrentQuery(corrRef) ||
				b.corrColRefTargetsGroup(corrRef) ||
				b.corrColRefAllowedByTargetQuery(corrRef) {
				return expr, nil
			}
			return nil, b.newGroupByColumnError(astExpr)
		}
		if !b.builder.mysqlFullGroupByAllowsColRef(b.ctx, expr) {
			return nil, b.newGroupByColumnError(astExpr)
		}

		newExpr, _ := BindFuncExprImplByPlanExpr(b.builder.compCtx.GetContext(), "any_value", []*plan.Expr{expr})
		colPos := len(b.ctx.aggregates)
		b.ctx.aggregates = append(b.ctx.aggregates, newExpr)
		return &plan.Expr{
			Typ: b.ctx.aggregates[colPos].Typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: b.ctx.aggregateTag,
					ColPos: int32(colPos),
				},
			},
		}, nil
	} else {
		if expr, err := b.baseBindColRef(astExpr, depth, isRoot); err == nil {
			if corr, ok := expr.Expr.(*plan.Expr_Corr); ok &&
				(b.corrColRefTargetsCurrentGroup(corr.Corr) || b.corrColRefTargetsGroup(corr.Corr)) {
				return expr, nil
			}
		}
		return nil, b.newGroupByColumnError(astExpr)
	}
}

func ambiguousHavingColumn(sysCtx context.Context, name string) error {
	return moerr.NewInvalidInputf(sysCtx, "Column '%s' in having clause is ambiguous", name)
}

func (b *HavingBinder) newGroupByColumnError(astExpr *tree.UnresolvedName) error {
	return moerr.NewSyntaxErrorf(b.GetContext(), "column %q must appear in the GROUP BY clause or be used in an aggregate function", tree.String(astExpr, dialect.MYSQL))
}

// validateCountArgs validates COUNT function arguments against MySQL semantics.
//   - COUNT(*), COUNT(expr): always valid
//   - COUNT(expr1, expr2, ...): only valid with DISTINCT
//   - COUNT((expr1, expr2, ...)): only valid with DISTINCT
//
// Call this from every binder path that constructs a COUNT aggregate or window
// function (HavingBinder.BindAggFunc, bindWindowFuncExpr) before the call to
// bindFuncExprImplByAstExpr.
func validateCountArgs(ctx context.Context, funcName string, astExpr *tree.FuncExpr) error {
	if funcName != "count" {
		return nil
	}
	if len(astExpr.Exprs) == 0 {
		// COUNT(*)
		return nil
	}
	// COUNT((a, b, ...)) — tuple-as-single-arg, only valid with DISTINCT.
	if len(astExpr.Exprs) == 1 {
		if _, ok := astExpr.Exprs[0].(*tree.Tuple); ok && astExpr.Type != tree.FUNC_TYPE_DISTINCT {
			return moerr.NewSyntaxErrorf(ctx, "Incorrect arguments to COUNT")
		}
		return nil
	}
	// COUNT(a, b, ...) — multiple separate args, only valid with DISTINCT.
	if astExpr.Type != tree.FUNC_TYPE_DISTINCT {
		return moerr.NewSyntaxErrorf(ctx, "Incorrect arguments to COUNT")
	}
	return nil
}

type orderedSetAggregateSpec struct {
	directArgumentCount       int
	directArgumentName        string
	directionMatters          bool
	useStoredNumericContract  bool
	rejectInTimeWindowContext bool
}

// orderedSetAggregateSpecFor centralizes the ordered-set aggregates whose
// WITHIN GROUP input can be lowered to an existing aggregate overload. Exact
// percentiles are returned even when WITHIN GROUP is absent so the binder can
// keep their required-clause diagnostic. MEDIAN and APPROX_PERCENTILE retain
// their established ordinary aggregate forms when the marker is absent.
func orderedSetAggregateSpecFor(
	funcName string,
	withinGroup bool,
) (orderedSetAggregateSpec, bool) {
	switch strings.ToLower(funcName) {
	case NameMedian:
		return orderedSetAggregateSpec{
			directArgumentCount:      0,
			useStoredNumericContract: true,
		}, withinGroup
	case NameApproxPercentile:
		return orderedSetAggregateSpec{
			directArgumentCount:      1,
			directArgumentName:       "percentile",
			directionMatters:         true,
			useStoredNumericContract: true,
		}, withinGroup
	case NamePercentileCont, NamePercentileDisc:
		return orderedSetAggregateSpec{
			directArgumentCount:       1,
			directArgumentName:        "percentile",
			directionMatters:          true,
			rejectInTimeWindowContext: true,
		}, true
	default:
		return orderedSetAggregateSpec{}, false
	}
}

func (b *HavingBinder) BindAggFunc(funcName string, astExpr *tree.FuncExpr, depth int32, isRoot bool) (*plan.Expr, error) {
	if b.insideAgg {
		return nil, moerr.NewSyntaxErrorf(b.GetContext(), "aggregate function %s calls cannot be nested", funcName)
	}

	if err := validateCountArgs(b.GetContext(), funcName, astExpr); err != nil {
		return nil, err
	}

	// Exact weighted percentiles are rejected in time-window contexts, the
	// same contract the ordered-set percentile aggregates keep (decision D9
	// of the exact weighted percentile design).
	if b.ctx != nil && b.ctx.timeTag > 0 &&
		strings.EqualFold(funcName, NameQuantileExactWeighted) {
		return nil, moerr.NewNotSupported(b.GetContext(),
			"exact weighted percentile aggregates in time windows")
	}

	b.insideAgg = true
	var expr *plan.Expr
	var err error
	if spec, ok := orderedSetAggregateSpecFor(funcName, astExpr.WithinGroup); ok {
		expr, err = b.bindOrderedSetAggregate(funcName, astExpr, spec, depth, isRoot)
	} else {
		expr, err = b.bindPreparedNumericFuncExpr(funcName, astExpr.Exprs, depth)
	}
	if err != nil {
		b.insideAgg = false
		return nil, err
	}

	// Normalize COUNT(DISTINCT (a, b)) → COUNT(DISTINCT a, b) by expanding
	// the tuple arg into separate args. This must happen for every aggregate
	// expression (not just inside optimizeDistinctAgg), otherwise the executor
	// cannot build a correct multi-column distinct key from a single T_tuple vector.
	//
	// Only an AST tuple binds to Expr_List and can be expanded. A multi-column
	// row subquery — e.g. COUNT(DISTINCT (SELECT a, b ...)) — also carries
	// Typ.Id == T_tuple but is an Expr_Sub: GetList() is nil there, and leaving
	// it unexpanded would let downstream either nil-deref, error as NYI, or
	// silently collapse to the subquery's first column. Reject it explicitly.
	f := expr.GetF()
	if funcName == "count" && astExpr.Type == tree.FUNC_TYPE_DISTINCT &&
		len(f.Args) == 1 && f.Args[0].Typ.Id == int32(types.T_tuple) {
		list := f.Args[0].GetList()
		if list == nil {
			return nil, moerr.NewNotSupported(b.GetContext(),
				"COUNT(DISTINCT ...) with a multi-column subquery argument")
		}
		f.Args = list.List
	}

	if astExpr.Type == tree.FUNC_TYPE_DISTINCT {
		if funcName != "max" && funcName != "min" && funcName != "any_value" {
			expr.GetF().Func.Obj = int64(uint64(expr.GetF().Func.Obj) | function.Distinct)
		}
		// Single-argument COUNT/SUM/AVG is rewritten into a GROUP BY later. That
		// path already carries a separate physical key and must retain the
		// visible aggregate argument. The remaining DISTINCT aggregates hash
		// their arguments directly (for example COUNT(DISTINCT a, b) and
		// GROUP_CONCAT), so give those hash inputs the promoted-CHAR PAD SPACE
		// canonical form locally.
		canRewriteDistinctArgument :=
			(funcName == "count" || funcName == "sum" || funcName == "avg") &&
				len(expr.GetF().Args) == 1 &&
				expr.GetF().Args[0].Typ.Id != int32(types.T_tuple)
		if uint64(f.Func.Obj)&function.Distinct != 0 && !canRewriteDistinctArgument {
			for i := range expr.GetF().Args {
				expr.GetF().Args[i], err = appendPadSpaceComparisonCastIfNeeded(
					b.GetContext(), expr.GetF().Args[i])
				if err != nil {
					b.insideAgg = false
					return nil, err
				}
			}
		}
	}
	if funcName == NameGroupConcat {
		if err := b.bindGroupConcatOrderBy(astExpr, expr, depth, isRoot); err != nil {
			b.insideAgg = false
			return nil, err
		}
	}
	b.insideAgg = false

	if b.ctx.timeTag > 0 && b.ctx.sliding {
		expr, err = b.remapAggToTimeWindowCacheAgg(expr)
		if err != nil {
			return nil, err
		}
	}

	colPos := int32(len(b.ctx.aggregates))
	astStr := semanticAstKey(astExpr)
	b.ctx.aggregateByAst[astStr] = colPos
	b.ctx.aggregates = append(b.ctx.aggregates, expr)
	if funcName == NameGroupConcat {
		if b.ctx.groupConcatByExpr == nil {
			b.ctx.groupConcatByExpr = make(map[*tree.FuncExpr]int32)
		}
		b.ctx.groupConcatByExpr[astExpr] = colPos
	}

	return &plan.Expr{
		Typ: expr.Typ,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				RelPos: b.ctx.aggregateTag,
				ColPos: colPos,
			},
		},
	}, nil
}

// bindOrderedSetAggregate lowers an ordered-set call to the existing aggregate
// overload shape: the single WITHIN GROUP ORDER BY expression becomes the
// first executor argument, followed by any direct arguments. Aggregate-specific
// execution remains unchanged.
func validateOrderedSetAggregateShape(
	ctx context.Context,
	funcName string,
	astExpr *tree.FuncExpr,
	spec orderedSetAggregateSpec,
) (*tree.Order, error) {
	if !astExpr.WithinGroup {
		return nil, moerr.NewSyntaxErrorf(ctx,
			"%s requires WITHIN GROUP (ORDER BY ...)", funcName)
	}
	if len(astExpr.Exprs) != spec.directArgumentCount {
		if spec.directArgumentCount == 0 {
			return nil, moerr.NewSyntaxErrorf(ctx,
				"%s WITHIN GROUP does not accept a direct argument", funcName)
		}
		return nil, moerr.NewSyntaxErrorf(ctx,
			"%s requires exactly one %s argument", funcName, spec.directArgumentName)
	}
	if len(astExpr.OrderBy) != 1 {
		return nil, moerr.NewSyntaxErrorf(ctx,
			"%s requires exactly one WITHIN GROUP ORDER BY expression", funcName)
	}

	orderExpr := astExpr.OrderBy[0]
	if orderExpr == nil || orderExpr.Expr == nil {
		return nil, moerr.NewSyntaxErrorf(ctx,
			"%s requires an ORDER BY expression", funcName)
	}
	return orderExpr, nil
}

func applyOrderedSetAggregateDirection(
	ctx context.Context,
	expr *plan.Expr,
	spec orderedSetAggregateSpec,
	orderExpr *tree.Order,
) error {
	if !spec.directionMatters {
		return nil
	}
	fn := expr.GetF()
	if fn == nil {
		return moerr.NewInternalError(ctx,
			"invalid ordered-set aggregate expression")
	}
	if orderExpr.Direction == tree.Descending {
		fn.AggConfig = []byte{1}
	} else {
		fn.AggConfig = []byte{0}
	}
	fn.AggConfigType = plan.AggregateConfigType_AGG_CONFIG_NONE
	return nil
}

func (b *HavingBinder) bindOrderedSetAggregate(
	funcName string,
	astExpr *tree.FuncExpr,
	spec orderedSetAggregateSpec,
	depth int32,
	isRoot bool,
) (*plan.Expr, error) {
	if spec.rejectInTimeWindowContext && b.ctx != nil && b.ctx.timeTag > 0 {
		return nil, moerr.NewNotSupported(b.GetContext(),
			"ordered-set percentile aggregates in time windows")
	}
	orderExpr, err := validateOrderedSetAggregateShape(
		b.GetContext(), funcName, astExpr, spec)
	if err != nil {
		return nil, err
	}
	value, err := b.BindExpr(orderExpr.Expr, depth, isRoot)
	if err != nil {
		return nil, err
	}
	args := make([]*plan.Expr, 1, 1+spec.directArgumentCount)
	args[0] = value
	for _, directArg := range astExpr.Exprs {
		bound, bindErr := b.BindExpr(directArg, depth, false)
		if bindErr != nil {
			return nil, bindErr
		}
		args = append(args, bound)
	}
	if spec.useStoredNumericContract {
		args, err = b.useStoredMySQLSpecialTypesForNumericContractWithProvenance(
			b.GetContext(), funcName, args)
		if err != nil {
			return nil, err
		}
	}

	var expr *plan.Expr
	if b.builder == nil || b.builder.compCtx == nil {
		expr, err = BindFuncExprImplByPlanExpr(b.GetContext(), funcName, args)
	} else {
		expr, err = bindFuncExprAndConstFold(
			b.GetContext(), b.builder.compCtx.GetProcess(), funcName,
			args,
		)
	}
	if err != nil {
		return nil, err
	}
	if err = applyOrderedSetAggregateDirection(
		b.GetContext(), expr, spec, orderExpr); err != nil {
		return nil, err
	}
	return expr, nil
}

func (b *HavingBinder) remapAggToTimeWindowCacheAgg(expr *Expr) (*Expr, error) {
	f := expr.Expr.(*plan.Expr_F).F

	funcId, _ := function.DecodeOverloadID(f.Func.Obj)
	switch funcId {
	case function.AVG:
		typ := makeTypeByPlan2Type(f.Args[0].Typ)
		fGet, err := function.GetFunctionByName(b.GetContext(), "avg_tw_cache", []types.Type{typ})
		if err != nil {
			return nil, err
		}
		f.Func.Obj = fGet.GetEncodedOverloadID()
		f.Func.ObjName = "avg_tw_cache"
		expr.Typ.Id = int32(fGet.GetReturnType().Oid)
		expr.Typ.Width = fGet.GetReturnType().Width
		expr.Typ.Scale = fGet.GetReturnType().Scale
	case function.JSON_ARRAYAGG, function.JSON_OBJECTAGG:
		// The second stage receives a complete child JSON document, which
		// cannot be fed back as an opaque input or a key/value pair.
		if jsonvalue.IsOpaqueAggregateType(types.T(f.Args[len(f.Args)-1].Typ.Id)) {
			return nil, moerr.NewNotSupported(b.GetContext(), "opaque JSON aggregates in sliding or GAPFILL time windows")
		}
	case function.MAX_BY, function.MAX_BY_NON_NULL:
		if b.ctx == nil || !b.ctx.explicitSliding {
			return expr, nil
		}
		// A sliding window combines winners from several child buckets. The
		// value alone is not a mergeable max_by state because its order/tie
		// columns have already been consumed by the child aggregate. Refuse the
		// query until a typed cache/result pair (like AVG_TW_*) is available.
		return nil, moerr.NewNotSupported(b.GetContext(), "max_by aggregates in a sliding time window")
	}
	return expr, nil
}

func (b *HavingBinder) remapAggToTimeWindowResultAgg(expr *Expr) (*Expr, error) {
	obj := expr.Expr.(*plan.Expr_F).F.Func

	funcId, _ := function.DecodeOverloadID(obj.Obj)
	switch funcId {
	case function.SUM:
		arg := expr.GetF().Args[0]
		typ := makeTypeByPlan2Type(arg.Typ)
		fGet, err := function.GetFunctionByName(b.GetContext(), "sum", []types.Type{typ})
		if err != nil {
			return nil, err
		}
		obj.Obj = fGet.GetEncodedOverloadID()
		obj.ObjName = "sum"
		expr.Typ.Id = int32(fGet.GetReturnType().Oid)
		expr.Typ.Width = fGet.GetReturnType().Width
		expr.Typ.Scale = fGet.GetReturnType().Scale
	case function.COUNT, function.STARCOUNT:
		// COUNT(*) is bound as STARCOUNT in the child Aggregate.  A GAPFILL
		// tumbling window consumes one partial row per existing bucket, so the
		// second stage must merge that partial count instead of counting the
		// partial row itself (which would return 1 for every non-empty bucket).
		fGet, err := function.GetFunctionByName(b.GetContext(), "sum", []types.Type{types.T_int64.ToType()})
		if err != nil {
			return nil, err
		}
		obj.Obj = fGet.GetEncodedOverloadID()
		obj.ObjName = "sum"
		expr.Typ.Id = int32(fGet.GetReturnType().Oid)
		expr.Typ.Width = fGet.GetReturnType().Width
		expr.Typ.Scale = fGet.GetReturnType().Scale
	case function.AVG_TW_CACHE:
		typ := makeTypeByPlan2Type(expr.Typ)
		fGet, err := function.GetFunctionByName(b.GetContext(), "avg_tw_result", []types.Type{typ})
		if err != nil {
			return nil, err
		}
		obj.Obj = fGet.GetEncodedOverloadID()
		obj.ObjName = "avg_tw_result"
		expr.Typ.Id = int32(fGet.GetReturnType().Oid)
		expr.Typ.Width = fGet.GetReturnType().Width
		expr.Typ.Scale = fGet.GetReturnType().Scale
	case function.JSON_OBJECTAGG:
		if b.ctx.sliding {
			return expr, nil
		}
		fallthrough
	case function.MAX_BY, function.MAX_BY_NON_NULL:
		// For a tumbling window the child Aggregate has already produced exactly
		// one fully merged result for each (partition, bucket). TimeWin either
		// forwards that row or runs the GAPFILL state machine over that one row,
		// so the outer aggregate is an identity operation. Retaining the
		// original multi-argument aggregate would fail during Prepare.
		arg := expr.GetF().Args[0]
		typ := makeTypeByPlan2Type(arg.Typ)
		fGet, err := function.GetFunctionByName(b.GetContext(), "any_value", []types.Type{typ})
		if err != nil {
			return nil, err
		}
		obj.Obj = fGet.GetEncodedOverloadID()
		obj.ObjName = "any_value"
		expr.Typ.Id = int32(fGet.GetReturnType().Oid)
		expr.Typ.Width = fGet.GetReturnType().Width
		expr.Typ.Scale = fGet.GetReturnType().Scale
	}
	return expr, nil
}

func needsTimeWindowResultAggRemap(expr *Expr) bool {
	if expr == nil || expr.GetF() == nil || expr.GetF().Func == nil {
		return false
	}
	funcId, _ := function.DecodeOverloadID(expr.GetF().Func.Obj)
	switch funcId {
	case function.MAX_BY, function.MAX_BY_NON_NULL:
		return true
	case function.JSON_OBJECTAGG:
		return jsonvalue.IsOpaqueAggregateType(types.T(expr.GetF().Args[1].Typ.Id))
	default:
		return false
	}
}

func makeTimeWindowProjectionExpr(ctx context.Context, bindCtx *BindContext, astExpr tree.Expr, colPos int32) (*plan.Expr, error) {
	name := ""
	if colPos >= 0 && int(colPos) < len(bindCtx.times) {
		if col := bindCtx.times[colPos].GetCol(); col != nil {
			name = col.Name
		}
	}
	expr := &plan.Expr{
		Typ: bindCtx.times[colPos].Typ,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				RelPos: bindCtx.timeTag,
				ColPos: colPos,
				Name:   name,
			},
		},
	}
	if bindCtx.sliding && isCountFuncExpr(astExpr) && types.T(expr.Typ.Id) != types.T_int64 {
		int64Type := types.T_int64.ToType()
		return appendCastBeforeExpr(ctx, expr, makePlan2Type(&int64Type))
	}
	return expr, nil
}

func isCountFuncExpr(astExpr tree.Expr) bool {
	funcExpr, ok := astExpr.(*tree.FuncExpr)
	if !ok {
		return false
	}
	funcRef, ok := funcExpr.Func.FunctionReference.(*tree.UnresolvedName)
	return ok && strings.EqualFold(funcRef.ColName(), "count")
}

const groupConcatOrderConfigVersion = byte(2)

func (b *HavingBinder) bindGroupConcatOrderBy(
	astExpr *tree.FuncExpr,
	expr *plan.Expr,
	depth int32,
	isRoot bool,
) error {
	if len(astExpr.OrderBy) < 1 {
		return nil
	}

	fn := expr.GetF()
	if fn == nil {
		return moerr.NewInternalError(b.GetContext(), "invalid group_concat expression")
	}
	concatArgCount := len(fn.Args) - 1
	if concatArgCount < 1 {
		return moerr.NewSyntaxError(b.GetContext(), "group_concat requires arguments")
	}
	separatorLiteral := fn.Args[concatArgCount].GetLit()
	separator := ""
	if separatorLiteral != nil {
		separator = separatorLiteral.GetSval()
	} else if value, ok := astExpr.Exprs[len(astExpr.Exprs)-1].(*tree.NumVal); !ok || (value.ValType != tree.P_null && value.ValType != tree.P_nulltext) {
		return moerr.NewInternalError(b.GetContext(), "invalid group_concat separator")
	}

	orderExprs := make([]*plan.Expr, 0, len(astExpr.OrderBy))
	orderFlags := make([]byte, 0, len(astExpr.OrderBy))
	orderArgIndexes := make([]uint32, 0, len(astExpr.OrderBy))
	for _, order := range astExpr.OrderBy {
		orderExpr := order.Expr
		orderArgIndex := -1
		if numVal, ok := order.Expr.(*tree.NumVal); ok {
			switch numVal.Kind() {
			case tree.Int:
				if numVal.Negative() {
					break
				}
				colPos, ok := numVal.Uint64()
				if !ok {
					break
				}
				if colPos < 1 || colPos > uint64(concatArgCount) {
					return moerr.NewSyntaxErrorf(b.GetContext(), "ORDER BY position %v is not in group_concat arguments", colPos)
				}
				orderExpr = astExpr.Exprs[colPos-1]
				orderArgIndex = int(colPos - 1)
			}
		}

		// Keep scalar subqueries as aggregate arguments here. QueryBuilder
		// flattens every aggregate argument before constructing the AGG node,
		// including the hidden arguments used as GROUP_CONCAT order keys.
		var boundExpr *plan.Expr
		if orderArgIndex >= 0 {
			// Reuse the already-bound aggregate argument. Rebinding an ordinal
			// expression such as RAND() would evaluate it a second time and sort
			// by values different from those being concatenated.
			boundExpr = fn.Args[orderArgIndex]
		} else {
			oldInsideAgg := b.insideAgg
			b.insideAgg = true
			var err error
			boundExpr, err = b.BindExpr(orderExpr, depth, isRoot)
			b.insideAgg = oldInsideAgg
			if err != nil {
				return err
			}
		}
		// A literal key is equal for every input row and has no effect on the
		// ordering. Do not expose it as an executor key (NULL has type ANY).
		if boundExpr.GetLit() != nil {
			continue
		}
		// ENUM/SET values are exposed through display conversion functions, but
		// ORDER BY must use their internal ordinal/bitmap representation.
		orderKey, err := b.groupConcatOrderKey(boundExpr)
		if err != nil {
			return err
		}
		// A RuneX key sorts as the CHAR / VARCHAR it stands for, under that
		// type's collation, as ORDER BY sorts it.
		if types.T(orderKey.Typ.Id).IsRune() {
			if orderKey, err = runeAsString(b.GetContext(), orderKey); err != nil {
				return err
			}
		}
		if orderKey != boundExpr {
			// ENUM/SET display arguments cannot be reused because their ORDER
			// BY semantics use the internal index/bitmap value.
			orderArgIndex = -1
		}
		boundExpr = orderKey
		if !mosort.IsSupportedType(types.T(boundExpr.Typ.Id)) {
			return moerr.NewNotSupportedf(
				b.GetContext(),
				"group_concat ORDER BY type %s",
				types.T(boundExpr.Typ.Id).String(),
			)
		}

		orderBy := plan.OrderBySpec{
			Flag: plan.OrderBySpec_INTERNAL,
		}
		switch order.Direction {
		case tree.Ascending:
			orderBy.Flag |= plan.OrderBySpec_ASC
		case tree.Descending:
			orderBy.Flag |= plan.OrderBySpec_DESC
		}

		switch order.NullsPosition {
		case tree.NullsFirst:
			orderBy.Flag |= plan.OrderBySpec_NULLS_FIRST
		case tree.NullsLast:
			orderBy.Flag |= plan.OrderBySpec_NULLS_LAST
		}

		orderFlags = append(orderFlags, byte(orderBy.Flag))
		if orderArgIndex < 0 {
			orderExprs = append(orderExprs, boundExpr)
			orderArgIndex = concatArgCount + len(orderExprs) - 1
		}
		orderArgIndexes = append(orderArgIndexes, uint32(orderArgIndex))
	}
	if len(orderFlags) == 0 {
		return nil
	}

	config := encodeGroupConcatOrderConfig(
		concatArgCount,
		orderFlags,
		orderArgIndexes,
		separator,
	)
	args := make([]*plan.Expr, 0, concatArgCount+len(orderExprs))
	args = append(args, fn.Args[:concatArgCount]...)
	args = append(args, orderExprs...)
	fn.Args = args
	fn.AggConfig = config
	fn.AggConfigType = plan.AggregateConfigType_AGG_CONFIG_GROUP_CONCAT_ORDER
	return nil
}

func (b *HavingBinder) groupConcatOrderKey(expr *plan.Expr) (*plan.Expr, error) {
	if isEnumOrSetDisplayValueExpr(expr) {
		fn := expr.GetF()
		if validMySQLSpecialDisplayCall(fn) {
			return fn.Args[1], nil
		}
	}
	if storageType := b.ctx.mysqlSpecialOrderTypeForExpr(expr); storageType != nil {
		return b.builder.mysqlSpecialOrderKey(b.ctx, expr, storageType)
	}
	return expr, nil
}

func encodeGroupConcatOrderConfig(
	concatArgCount int,
	orderFlags []byte,
	orderArgIndexes []uint32,
	separator string,
) []byte {
	separatorBytes := []byte(separator)
	config := make([]byte, 0, 13+len(orderFlags)+4*len(orderArgIndexes)+len(separatorBytes))
	config = append(config, groupConcatOrderConfigVersion)

	var encodedUint32 [4]byte
	binary.BigEndian.PutUint32(encodedUint32[:], uint32(concatArgCount))
	config = append(config, encodedUint32[:]...)
	binary.BigEndian.PutUint32(encodedUint32[:], uint32(len(orderFlags)))
	config = append(config, encodedUint32[:]...)
	config = append(config, orderFlags...)
	for _, index := range orderArgIndexes {
		binary.BigEndian.PutUint32(encodedUint32[:], index)
		config = append(config, encodedUint32[:]...)
	}
	binary.BigEndian.PutUint32(encodedUint32[:], uint32(len(separatorBytes)))
	config = append(config, encodedUint32[:]...)
	config = append(config, separatorBytes...)
	return config
}

func (b *HavingBinder) BindWinFunc(funcName string, astExpr *tree.FuncExpr, depth int32, isRoot bool) (*plan.Expr, error) {
	if b.insideAgg {
		return nil, moerr.NewSyntaxError(b.GetContext(), "aggregate function calls cannot contain window function calls")
	}
	return bindWindowFuncExpr(b, b.ctx, funcName, astExpr, depth, isRoot)
}

func (b *HavingBinder) BindSubquery(astExpr *tree.Subquery, isRoot bool) (*plan.Expr, error) {
	prevSubqueryInAggregateInput := b.subqueryInAggregateInput
	b.subqueryInAggregateInput = b.insideAgg
	defer func() {
		b.subqueryInAggregateInput = prevSubqueryInAggregateInput
	}()
	return b.baseBindSubquery(astExpr, isRoot)
}

func (b *HavingBinder) makeFrameConstValue(expr tree.Expr, typ *plan.Type) (*plan.Expr, error) {
	return makeWindowFrameConstValue(b.baseBindExpr, b.builder.compCtx.GetProcess(), b.GetContext(), expr, typ)
}

func (b *HavingBinder) BindTimeWindowFunc(funcName string, astExpr *tree.FuncExpr, depth int32, isRoot bool) (*plan.Expr, error) {
	if astExpr.Type == tree.FUNC_TYPE_DISTINCT {
		return nil, moerr.NewNotSupported(b.GetContext(), "DISTINCT in time window")
	}
	if strings.EqualFold(funcName, NameGroupConcat) && len(astExpr.OrderBy) > 0 && b.ctx.sliding {
		return nil, moerr.NewNotSupported(
			b.GetContext(),
			"ordered group_concat in sliding time window",
		)
	}
	var err error

	forgeColCnt := int32(0)
	for _, expr := range b.ctx.times {
		if e, ok := expr.Expr.(*plan.Expr_Col); ok {
			if e.Col.Name == TimeWindowStart {
				forgeColCnt++
			}
			if e.Col.Name == TimeWindowEnd {
				forgeColCnt++
			}
		}
	}

	colPos := int32(len(b.ctx.times))
	aggColPos := colPos - forgeColCnt

	expr := DeepCopyExpr(b.ctx.aggregates[aggColPos])
	remapResult := b.ctx.sliding || needsTimeWindowResultAggRemap(expr)
	outerFn := expr.Expr.(*plan.Expr_F).F
	outerFn.Args = []*plan.Expr{
		{
			Typ: b.ctx.aggregates[aggColPos].Typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: b.ctx.aggregateTag,
					ColPos: aggColPos,
				},
			},
		},
	}
	// The outer time-window aggregate consumes the inner aggregate result, so
	// argument-layout-dependent configuration from the inner aggregate cannot
	// be reused.
	outerFn.AggConfig = nil
	outerFn.AggConfigType = plan.AggregateConfigType_AGG_CONFIG_NONE
	if remapResult {
		expr, err = b.remapAggToTimeWindowResultAgg(expr)
		if err != nil {
			return nil, err
		}
	}
	b.ctx.times = append(b.ctx.times, expr)

	astStr := semanticAstKey(astExpr)
	b.ctx.timeByAst[astStr] = colPos
	b.ctx.timeAsts = append(b.ctx.timeAsts, astExpr)

	return makeTimeWindowProjectionExpr(b.GetContext(), b.ctx, astExpr, colPos)
}
