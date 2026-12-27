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
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func NewLimitBinder(builder *QueryBuilder, ctx *BindContext, isOffset bool) *LimitBinder {
	lb := &LimitBinder{}
	lb.sysCtx = builder.GetContext()
	lb.builder = builder
	lb.ctx = ctx
	lb.impl = lb
	lb.isOffset = isOffset
	return lb
}

func (b *LimitBinder) BindExpr(astExpr tree.Expr, depth int32, isRoot bool) (*plan.Expr, error) {
	switch astExpr.(type) {
	case *tree.UnqualifiedStar:
		return nil, moerr.NewSyntaxError(b.GetContext(), "unsupported expr in limit clause")
	}

	// Handle LIMIT -N / OFFSET -N: unary minus applied to a numeric literal.
	// The parser produces tree.UnaryExpr{UNARY_MINUS, NumVal}, and baseBindExpr
	// does not fold this into a negative literal, so we must intercept it here.
	if unary, ok := astExpr.(*tree.UnaryExpr); ok && unary.Op == tree.UNARY_MINUS {
		if _, ok := unary.Expr.(*tree.NumVal); ok {
			clause := "LIMIT"
			if b.isOffset {
				clause = "OFFSET"
			}
			return nil, moerr.NewSyntaxErrorf(b.GetContext(),
				"%s must be a non-negative integer", clause)
		}
	}

	expr, err := b.baseBindExpr(astExpr, depth, isRoot)
	if err != nil {
		return nil, err
	}
	if isRoot && expr.GetLit() != nil && expr.GetLit().Isnull && preparedSourceBindings(b.GetContext()) != nil {
		if param, ok := unwrapParenExpr(astExpr).(*tree.ParamExpr); ok {
			// Prepared NULL pagination is evaluated at execution (NULL LIMIT
			// yields no rows; NULL OFFSET is zero). Ordinary literal NULL below
			// remains a syntax error.
			binding, bindErr := preparedSourceBindingAt(b.GetContext(), param.Offset)
			if bindErr != nil {
				return nil, bindErr
			}
			expr = &plan.Expr{
				Typ:  makePlan2Type(&binding.Type),
				Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: binding.Position}},
			}
		}
	}

	// NULL check: reject NULL in LIMIT/OFFSET with a clear message.
	if cExpr, ok := expr.Expr.(*plan.Expr_Lit); ok && cExpr.Lit != nil && cExpr.Lit.GetIsnull() {
		clause := "LIMIT"
		if b.isOffset {
			clause = "OFFSET"
		}
		return nil, moerr.NewSyntaxErrorf(b.GetContext(), "%s cannot be NULL", clause)
	}

	// Only the clause's result has the pagination type. Nested arguments keep
	// their own binding semantics; restrictions such as BindColRef still apply.
	if !isRoot {
		return expr, nil
	}

	if expr.Typ.Id != int32(types.T_uint64) {
		if expr.Typ.Id == int32(types.T_int64) {
			if cExpr, ok := expr.Expr.(*plan.Expr_Lit); ok {
				if c, ok := cExpr.Lit.Value.(*plan.Literal_I64Val); ok {
					if c.I64Val < 0 {
						clause := "LIMIT"
						if b.isOffset {
							clause = "OFFSET"
						}
						return nil, moerr.NewSyntaxErrorf(b.GetContext(),
							"%s must be a non-negative integer", clause)
					}
					// convert to uint64 instead of CAST
					expr = makePlan2Uint64ConstExprWithType(uint64(c.I64Val))
					return b.foldConstant(expr)
				}
			}
		}
		// limit '10' / offset '2'
		// the valid string should be cast to int64
		if expr.Typ.Id == int32(types.T_varchar) || expr.Typ.Id == int32(types.T_int64) {
			targetType := types.T_uint64.ToType()
			planTargetType := makePlan2Type(&targetType)
			var err error
			expr, err = appendCastBeforeExpr(b.GetContext(), expr, planTargetType)
			if err != nil {
				return nil, err
			}
		} else if expr.GetP() != nil {
			targetType := types.T_uint64.ToType()
			planTargetType := makePlan2Type(&targetType)
			expr, err = appendCastBeforeExpr(b.GetContext(), expr, planTargetType)
			if err != nil {
				return nil, err
			}
		} else if expr.GetV() != nil {
			// SELECT IFNULL(CAST(@var AS BIGINT), 1) => CASE( ISNULL(@var), 1, CAST(@var AS BIGINT))
			arg0, err := BindFuncExprImplByPlanExpr(b.GetContext(), "isnull", []*plan.Expr{
				expr,
			})
			if err != nil {
				return nil, err
			}

			arg1 := makePlan2Uint64ConstExprWithType(1)

			targetType := types.T_uint64.ToType()
			planTargetType := makePlan2Type(&targetType)
			arg2, err := appendCastBeforeExpr(b.GetContext(), expr, planTargetType)
			if err != nil {
				return nil, err
			}

			expr, err = BindFuncExprImplByPlanExpr(b.GetContext(), "case", []*plan.Expr{
				arg0,
				arg1,
				arg2,
			})
			if err != nil {
				return nil, err
			}
		} else {
			clause := "LIMIT"
			if b.isOffset {
				clause = "OFFSET"
			}
			return nil, moerr.NewSyntaxErrorf(b.GetContext(),
				"only uint64 support in %s clause", clause)
		}
	}

	return b.foldConstant(expr)
}

func (b *LimitBinder) foldConstant(expr *plan.Expr) (*plan.Expr, error) {
	proc := b.builder.compCtx.GetProcess()
	if proc == nil || expr == nil || expr.GetF() == nil || containsDynamicParam(expr) {
		return expr, nil
	}
	if defines.IsNoEvaluationViewBinding(b.GetContext()) {
		// Publication scope validation (#27767) binds the LIMIT/OFFSET of a
		// stored definition without evaluating it: folding here would execute
		// every function of the bound expression during validation. The
		// bound expression itself proves the clause binds, the marker keeps
		// the optimizer's rewrite pipeline from running at all, and the
		// subscriber's own compile folds as usual. A literal LIMIT - the
		// probe's own shape - never reaches the executor fold below.
		return expr, nil
	}
	folded, err := ConstantFold(batch.EmptyForConstFoldBatch, DeepCopyExpr(expr), proc, false, true)
	if err != nil {
		return nil, err
	}
	if folded == nil {
		return nil, moerr.NewInvalidInput(b.GetContext(), "invalid LIMIT/OFFSET expression")
	}
	return folded, nil
}

func (b *LimitBinder) BindColRef(astExpr *tree.UnresolvedName, depth int32, isRoot bool) (*plan.Expr, error) {
	return nil, moerr.NewSyntaxError(b.GetContext(), "column not allowed in limit clause")
}

func (b *LimitBinder) BindAggFunc(funcName string, astExpr *tree.FuncExpr, depth int32, isRoot bool) (*plan.Expr, error) {
	return nil, moerr.NewSyntaxError(b.GetContext(), "aggregate function not allowed in limit clause")
}

func (b *LimitBinder) BindWinFunc(funcName string, astExpr *tree.FuncExpr, depth int32, isRoot bool) (*plan.Expr, error) {
	return nil, moerr.NewSyntaxError(b.GetContext(), "window function not allowed in limit clause")
}

func (b *LimitBinder) BindSubquery(astExpr *tree.Subquery, isRoot bool) (*plan.Expr, error) {
	return nil, moerr.NewSyntaxError(b.GetContext(), "subquery not allowed in limit clause")
}

func (b *LimitBinder) BindTimeWindowFunc(funcName string, astExpr *tree.FuncExpr, depth int32, isRoot bool) (*plan.Expr, error) {
	return nil, moerr.NewInvalidInputf(b.GetContext(), "cannot bind time window functions '%s'", funcName)
}
