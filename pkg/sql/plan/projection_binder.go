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
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func NewProjectionBinder(builder *QueryBuilder, ctx *BindContext, havingBinder *HavingBinder) *ProjectionBinder {
	b := &ProjectionBinder{
		havingBinder: havingBinder,
	}
	b.sysCtx = builder.GetContext()
	b.builder = builder
	b.ctx = ctx
	b.impl = b

	return b
}

func (b *ProjectionBinder) BindExpr(astExpr tree.Expr, depth int32, isRoot bool) (*plan.Expr, error) {
	if aliasExpr, projectPos, ok := b.ctx.isAliasExpansion(astExpr); ok {
		if projectPos >= 0 && int(projectPos) < len(b.ctx.projects) {
			if !aliasProjectionNeedsRebind(b.ctx.projects[projectPos]) {
				return DeepCopyExpr(b.ctx.projects[projectPos]), nil
			}
			aliasExpr = &tree.ParenExpr{Expr: cloneTreeExpr(aliasExpr.Expr)}
		}
		if b.havingBinder != nil {
			previousHaving := b.havingBinder.bindingProjectedAlias
			b.havingBinder.bindingProjectedAlias = true
			defer func() { b.havingBinder.bindingProjectedAlias = previousHaving }()
		}
		return b.BindExpr(aliasExpr.Expr, depth, isRoot)
	}
	astStr := windowExprAstKey(astExpr)

	if colPos, ok := b.ctx.timeByAst[astStr]; ok {
		if astStr != TimeWindowEnd && astStr != TimeWindowStart {
			b.ctx.timeAsts = append(b.ctx.timeAsts, astExpr)
		}
		return makeTimeWindowProjectionExpr(b.GetContext(), b.ctx, astExpr, colPos)
	}

	if colPos, ok := lookupGroupByAst(b.ctx, astExpr, astStr); ok {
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

	if colPos, ok := b.ctx.aggregateByAst[astStr]; ok &&
		(!isGroupConcatAggregateExpr(astExpr) || b.allowGroupConcatReuse) {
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

	// A numeric assignment target only shapes an expression that is bound fresh
	// here. Group-by / aggregate / window / time-window / sample projections
	// resolve to an already-computed column above, so the numeric context must
	// be checked after those lookups to avoid re-binding a grouped expression
	// against the raw scan columns.
	if b.numericTargetType != nil {
		target := b.numericTargetType
		b.numericTargetType = nil
		defer func() { b.numericTargetType = target }()
		if types.T(target.Id) == types.T_bit && isPreparedAssignmentParam(b.builder, astExpr) {
			// The marker is the assignment source, not an arithmetic expression.
			// BIT assignments distinguish string bytes from numeric values.
			// Preserve that source until the final assignment cast. Numeric
			// function and aggregate inputs still require their target context.
			return b.baseBindExpr(astExpr, depth, isRoot)
		}
		unwrapped := unwrapParenExpr(astExpr)
		_, isBareColumn := unwrapped.(*tree.UnresolvedName)
		defVal, isDefaultFunc := unwrapped.(*tree.DefaultVal)
		isDefaultFunc = isDefaultFunc && defVal.Expr != nil
		if isDefaultFunc {
			isBareColumn = true
		}
		if isBareColumn && isEnumOrSetPlanType(target) && !(isEnumPlanType(target) && b.ctx.isDistinct) {
			previousTarget := b.mysqlSpecialTargetType
			b.mysqlSpecialTargetType = target
			defer func() { b.mysqlSpecialTargetType = previousTarget }()
		}
		if isDefaultFunc && !isEnumOrSetPlanType(target) && isNumericAssignmentTarget(*target) {
			return b.bindWithRawMySQLSpecialTypes(func() (*plan.Expr, error) {
				return b.baseBindExpr(astExpr, depth, isRoot)
			})
		}
		if isEnumPlanType(target) {
			return b.baseBindExpr(astExpr, depth, isRoot)
		}
		if subquery, ok := scalarSubqueryExpr(astExpr); ok && !subquery.Exists {
			previousSubqueryTarget := b.numericSubqueryTarget
			b.numericSubqueryTarget = target
			defer func() { b.numericSubqueryTarget = previousSubqueryTarget }()
			return b.baseBindExpr(astExpr, depth, isRoot)
		}
		return b.bindNumericExprWithContext(astExpr, depth, target)
	}

	return b.baseBindExpr(astExpr, depth, isRoot)
}

func (b *ProjectionBinder) BindColRef(astExpr *tree.UnresolvedName, depth int32, isRoot bool) (*plan.Expr, error) {
	boundColCount := len(b.boundCols)
	expr, err := b.baseBindColRef(astExpr, depth, isRoot)
	if depth > 0 && b.havingBinder != nil && b.havingBinder.insideAgg {
		// A correlated reference from a scalar subquery used as an aggregate
		// argument belongs to that aggregate input. Do not classify it as a
		// bare projection column for ONLY_FULL_GROUP_BY validation.
		b.boundCols = b.boundCols[:boundColCount]
	}
	return expr, err
}

func (b *ProjectionBinder) BindAggFunc(funcName string, astExpr *tree.FuncExpr, depth int32, isRoot bool) (*plan.Expr, error) {
	return b.havingBinder.BindAggFunc(funcName, astExpr, depth, isRoot)
}

func (b *ProjectionBinder) BindWinFunc(funcName string, astExpr *tree.FuncExpr, depth int32, isRoot bool) (*plan.Expr, error) {
	return bindWindowFuncExpr(b, b.ctx, funcName, astExpr, depth, isRoot)
}

func isNRange(f *tree.FrameClause) bool {
	if f.Start.Expr == nil && f.End.Expr == nil {
		return false
	}
	return true
}

func (b *ProjectionBinder) makeFrameConstValue(expr tree.Expr, typ *plan.Type) (*plan.Expr, error) {
	return makeWindowFrameConstValue(b.baseBindExpr, b.builder.compCtx.GetProcess(), b.GetContext(), expr, typ)
}

func (b *ProjectionBinder) resetInterval(e *Expr) (*Expr, error) {
	return resetWindowIntervalExpr(b.GetContext(), b.builder.compCtx.GetProcess(), e)
}

func (b *ProjectionBinder) BindSubquery(astExpr *tree.Subquery, isRoot bool) (*plan.Expr, error) {
	return b.baseBindSubquery(astExpr, isRoot)
}

func (b *ProjectionBinder) BindTimeWindowFunc(funcName string, astExpr *tree.FuncExpr, depth int32, isRoot bool) (*plan.Expr, error) {
	return b.havingBinder.BindTimeWindowFunc(funcName, astExpr, depth, isRoot)
}
