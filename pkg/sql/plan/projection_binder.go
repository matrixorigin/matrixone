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
	astStr := windowExprAstKey(astExpr)

	if colPos, ok := b.ctx.timeByAst[astStr]; ok {
		expr, err := makeTimeWindowProjectionExpr(b.GetContext(), b.ctx, astExpr, colPos)
		if err == nil {
			appendJSONMergeWarningsInExpr(b.GetContext(), astExpr)
		}
		return expr, err
	}

	if colPos, ok := b.ctx.groupByAst[astStr]; ok {
		expr, err := b.bindGroupedProjection(colPos)
		if err == nil {
			appendJSONMergeWarningsInExpr(b.GetContext(), astExpr)
		}
		return expr, err
	}

	colPos, found := b.ctx.aggregatePosition(astExpr, astStr)
	// Alias expansion already identifies a specific slot. Only a fresh
	// scalar ORDER BY call may fall back to the first equivalent SELECT slot.
	if !found && b.orderAggregates != nil {
		if fn, ok := groupConcatCall(astExpr); ok {
			for selected, pos := range b.orderAggregates {
				if (!found || pos < colPos) && orderExprEqual(fn, selected) {
					colPos, found = pos, true
				}
			}
		}
	}
	if found {
		appendJSONMergeWarningsInExpr(b.GetContext(), astExpr)
		return b.resultColumn(GetColExpr(b.ctx.aggregates[colPos].Typ, b.ctx.aggregateTag, colPos), nil)
	}

	if colPos, ok := b.ctx.windowByAst[astStr]; ok {
		appendJSONMergeWarningsInExpr(b.GetContext(), astExpr)
		return b.resultColumn(GetColExpr(b.ctx.windows[colPos].Typ, b.ctx.windowTag, colPos), nil)
	}

	if colPos, ok := b.ctx.sampleByAst[astStr]; ok {
		appendJSONMergeWarningsInExpr(b.GetContext(), astExpr)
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
		if target.Id == int32(types.T_year) {
			return b.bindWithRawMySQLSpecialTypes(func() (*plan.Expr, error) {
				return b.baseBindExpr(astExpr, depth, isRoot)
			})
		}
		if subquery, ok := scalarSubqueryExpr(astExpr); ok && !subquery.Exists {
			previousSubqueryTarget := b.numericSubqueryTarget
			b.numericSubqueryTarget = target
			defer func() { b.numericSubqueryTarget = previousSubqueryTarget }()
			return b.baseBindExpr(astExpr, depth, isRoot)
		}
		// A direct prepared parameter must reach the assignment cast
		// with its original numeric text, including values wider than
		// the destination. Arithmetic operands still use numeric inference.
		if _, bareParam := unwrapParenExpr(astExpr).(*tree.ParamExpr); bareParam &&
			(types.T(target.Id).IsInteger() || b.builder.hasBoundIntegerAssignmentSourceParams()) &&
			(b.builder.qry.StmtType == plan.Query_INSERT || b.builder.qry.StmtType == plan.Query_UPDATE) {
			param, err := b.baseBindExpr(astExpr, depth, isRoot)
			if err != nil {
				return nil, err
			}
			return b.builder.bindIntegerAssignmentSourceParam(param)
		}
		// The SELECT block owns assignment precision. A type hint also
		// reaches UNION arms for parameter inference, not for rounding.
		return b.bindNumericExprWithContextMode(astExpr, depth, target, true)
	}

	return b.baseBindExpr(astExpr, depth, isRoot)
}

func (b *ProjectionBinder) bindGroupedProjection(colPos int32) (*plan.Expr, error) {
	value, err := b.groupedColumnRef(colPos, 0)
	if err != nil || b.numericTargetType == nil {
		return value, err
	}
	typ := b.ctx.mysqlSpecialNumericTypeForExpr(value)
	if typ == nil || (b.numericTargetType.Id != int32(types.T_year) && !isEnumPlanType(typ)) {
		return value, nil
	}
	if isSetPlanType(typ) {
		// YEAR consumes a number before the final result projection.
		// Use the grouped label even when a representative bitmap exists.
		raw, err := b.builder.materializedSetBitmap(value, *typ)
		if err != nil {
			return nil, err
		}
		raw.Typ.Enumvalues = ""
		raw.Typ.EnumEncoding = 0
		raw.Typ.EnumCollation = 0
		return raw, nil
	}
	if raw, ok, err := b.builder.storedMySQLSpecialNumericExpr(b.GetContext(), b.ctx, value); err != nil || ok {
		return raw, err
	}
	return nil, newNonReversibleMySQLSpecialOrderError(b.GetContext())
}

func (b *ProjectionBinder) BindColRef(astExpr *tree.UnresolvedName, depth int32, isRoot bool) (*plan.Expr, error) {
	if depth > 0 && b.havingBinder != nil && b.havingBinder.insideAgg {
		return b.resolveColRef(astExpr, depth, isRoot, b.ctx.bindingSubquery)
	}
	return b.baseBindColRef(astExpr, depth, isRoot)
}

func (b *ProjectionBinder) BindAggFunc(funcName string, astExpr *tree.FuncExpr, depth int32, isRoot bool) (*plan.Expr, error) {
	role := b.ctx.repeatedUpdateRole
	if role != nil {
		b.ctx.repeatedUpdateRole = nil
		defer func() { b.ctx.repeatedUpdateRole = role }()
	}
	return b.havingBinder.BindAggFunc(funcName, astExpr, depth, isRoot)
}

func (b *ProjectionBinder) BindWinFunc(funcName string, astExpr *tree.FuncExpr, depth int32, isRoot bool) (*plan.Expr, error) {
	role := b.ctx.repeatedUpdateRole
	if role != nil {
		b.ctx.repeatedUpdateRole = nil
		defer func() { b.ctx.repeatedUpdateRole = role }()
	}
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
