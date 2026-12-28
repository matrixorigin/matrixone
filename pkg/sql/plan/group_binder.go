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
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func NewGroupBinder(builder *QueryBuilder, ctx *BindContext, selectList tree.SelectExprs) *GroupBinder {
	b := &GroupBinder{}
	b.sysCtx = builder.GetContext()
	b.builder = builder
	b.ctx = ctx
	b.impl = b
	b.selectList = selectList
	b.projectionExprPos = -1

	return b
}

func (b *GroupBinder) BindExpr(astExpr tree.Expr, depth int32, isRoot bool) (*plan.Expr, error) {
	var numericTarget *plan.Type
	reusesProjection := false
	if isRoot && b.projectionExprPos >= 0 {
		pos := b.projectionExprPos
		astExpr = b.selectList[pos].Expr
		reusesProjection = true
		if int(pos) < len(b.ctx.numericProjectionTypes) {
			target := b.ctx.numericProjectionTypes[pos]
			if target.Id != 0 {
				numericTarget = &target
			}
		}
	}
	// An alias has already selected its projection. Its value is not
	// a new ordinal or a bare constant written in GROUP BY.
	if isRoot && !reusesProjection {
		if numVal, ok := astExpr.(*tree.NumVal); ok {
			switch numVal.Kind() {
			case tree.Int:
				reusesProjection = true
				colPos, _ := numVal.Int64()
				if colPos < 1 || int(colPos) > len(b.selectList) {
					return nil, moerr.WithMySQLDiagnostic(moerr.NewSyntaxErrorf(b.GetContext(), "GROUP BY position %v is not in select list", colPos), moerr.ER_BAD_FIELD_ERROR, "42S22")
				}

				b.groupByOrdinal = true
				defer func() { b.groupByOrdinal = false }()
				astExpr = b.selectList[colPos-1].Expr
				if int(colPos) <= len(b.ctx.numericProjectionTypes) {
					target := b.ctx.numericProjectionTypes[colPos-1]
					if target.Id != 0 {
						numericTarget = &target
					}
				}

			case tree.Unknown:
				if numVal.ValType != tree.P_null {
					return nil, moerr.NewSyntaxError(b.GetContext(), "non-integer constant in GROUP BY")
				}

			default:
				return nil, moerr.NewSyntaxError(b.GetContext(), "non-integer constant in GROUP BY")
			}
		}
	}

	var expr *plan.Expr
	var err error
	if numericTarget != nil {
		if numericTarget.Id == int32(types.T_year) {
			expr, err = b.bindWithRawMySQLSpecialTypes(func() (*plan.Expr, error) {
				return b.baseBindExpr(astExpr, depth, isRoot)
			})
		} else {
			expr, err = b.bindNumericExprWithContext(astExpr, depth, numericTarget)
		}
	} else {
		expr, err = b.baseBindExpr(astExpr, depth, isRoot)
	}
	if err != nil {
		return nil, err
	}

	if isRoot && !b.ctx.isGroupingSet {
		astStr := semanticAstKey(astExpr)
		// Independently written prepared expressions have different parameter
		// identities even when their formatted SQL is identical. Ordinal and alias
		// GROUP BY references are guaranteed to reuse the SELECT expression itself.
		hasParam := containsDynamicParam(expr)
		registerAst := reusesProjection || !hasParam
		if registerAst {
			if _, ok := b.ctx.groupByAst[astStr]; ok {
				return nil, nil
			}
			pos := int32(len(b.ctx.groups))
			b.ctx.groupByAst[astStr] = pos
			if b.ctx.groupAstByPos == nil {
				b.ctx.groupAstByPos = make(map[int32]tree.Expr)
			}
			b.ctx.groupAstByPos[pos] = astExpr
		}
		if hasParam {
			key := parameterizedGroupByKey(astStr, expr)
			if _, ok := b.ctx.groupByParamAst[key]; ok {
				return nil, nil
			}
			b.ctx.groupByParamAst[key] = int32(len(b.ctx.groups))
		}
		if _, bare := unwrapParenExpr(astExpr).(*tree.UnresolvedName); bare {
			raw := mysqlSpecialDisplayColumn(expr)
			if raw.GetCol() != nil && !mysqlSpecialOrderTypeReversible(&raw.Typ) {
				// Preserve an actual ordinal or bitmap when a label cannot identify
				// one. The aggregate separately chooses its physical equality key.
				if b.ctx.memberStorageGroups == nil {
					b.ctx.memberStorageGroups = make(map[int32]bool)
				}
				b.ctx.memberStorageGroups[int32(len(b.ctx.groups))] = true
				expr = raw
			}
		}
		b.ctx.groups = append(b.ctx.groups, expr)
		if !registerAst {
			return nil, nil
		}
	}

	if isRoot && b.ctx.isGroupingSet {
		astStr := semanticAstKey(astExpr)
		pos, ok := b.ctx.groupByAst[astStr]
		if containsDynamicParam(expr) {
			pos, ok = b.ctx.groupByParamAst[parameterizedGroupByKey(astStr, expr)]
		}
		if !ok || int(pos) >= len(b.ctx.groupingFlag) {
			return nil, moerr.NewInternalErrorf(b.GetContext(), "grouping expression position not found: %s", astStr)
		}
		b.ctx.groupingFlag[pos] = true
	}

	return expr, err
}

// groupedColumnRef binds the visible value to the aggregate output, including
// an outer aggregate referenced by a correlated subquery.
func (b *baseBinder) groupedColumnRef(pos, depth int32) (*plan.Expr, error) {
	// A grouping key can be a literal selected by ordinal. Preserve its
	// coercibility before both local and correlated references lose that shape.
	typ := *projectedColumnType(b.ctx.groups[pos])
	display := b.ctx.memberStorageGroups[pos]
	tag := b.ctx.groupTag
	var ref *plan.Expr
	if depth == 0 {
		ref = GetColExpr(typ, tag, pos)
	} else {
		if role := b.ctx.repeatedUpdateRole; role != nil {
			tag, pos = role.capture(tag, pos, typ)
		}
		ref = &plan.Expr{Typ: typ, Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{RelPos: tag, ColPos: pos, Depth: depth}}}
	}
	if display {
		return makeEnumOrSetDisplayValue(b.GetContext(), ref)
	}
	return ref, nil
}

func parameterizedGroupByKey(ast string, expr *plan.Expr) string {
	positions := make([]int32, 0, 2)
	collectGroupByParamPositions(expr, &positions)
	var key strings.Builder
	key.WriteString(ast)
	for _, pos := range positions {
		key.WriteByte('#')
		key.WriteString(strconv.FormatInt(int64(pos), 10))
	}
	return key.String()
}

func collectGroupByParamPositions(expr *plan.Expr, positions *[]int32) {
	if expr == nil {
		return
	}
	switch item := expr.Expr.(type) {
	case *plan.Expr_P:
		*positions = append(*positions, item.P.Pos)
	case *plan.Expr_F:
		for _, arg := range item.F.Args {
			collectGroupByParamPositions(arg, positions)
		}
	}
}

func (b *GroupBinder) BindProjectionExpr(pos int32) (*plan.Expr, error) {
	b.projectionExprPos = pos
	defer func() { b.projectionExprPos = -1 }()
	return b.BindExpr(b.selectList[pos].Expr, 0, true)
}

func (b *GroupBinder) BindColRef(astExpr *tree.UnresolvedName, depth int32, isRoot bool) (*plan.Expr, error) {
	expr, err := b.baseBindColRef(astExpr, depth, isRoot)
	if err != nil {
		return nil, err
	}

	if hasCorrCol(expr) {
		return nil, moerr.NewNYI(b.GetContext(), "correlated columns in GROUP BY clause")
	}

	return expr, nil
}

func (b *GroupBinder) BindAggFunc(funcName string, astExpr *tree.FuncExpr, depth int32, isRoot bool) (*plan.Expr, error) {
	err := moerr.NewInvalidInput(b.GetContext(), "GROUP BY clause cannot contain aggregate functions")
	if b.groupByOrdinal {
		return nil, moerr.WithMySQLDiagnostic(err, moerr.ER_WRONG_GROUP_FIELD, "42000")
	}
	return nil, err
}

func (b *GroupBinder) BindWinFunc(funcName string, astExpr *tree.FuncExpr, depth int32, isRoot bool) (*plan.Expr, error) {
	return nil, moerr.NewInvalidInput(b.GetContext(), "GROUP BY clause cannot contain window functions")
}

func (b *GroupBinder) BindSubquery(astExpr *tree.Subquery, isRoot bool) (*plan.Expr, error) {
	return nil, moerr.NewNYI(b.GetContext(), "subquery in GROUP BY clause")
}

func (b *GroupBinder) BindTimeWindowFunc(funcName string, astExpr *tree.FuncExpr, depth int32, isRoot bool) (*plan.Expr, error) {
	return nil, moerr.NewInvalidInputf(b.GetContext(), "cannot bind time window functions '%s'", funcName)
}
