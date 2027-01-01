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
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

const (
	NotSampleByRows     = -1
	NotSampleByPercents = -1.0
)

type SampleFuncCtx struct {
	hasSampleFunc bool
	direction     tree.Direction

	sRows    bool // if true, sample rows.
	rows     int32
	percents float64
	columns  []*plan.Expr

	// sampleUsingRow will scan all the blocks to avoid the centroids skewed.
	// but this may cost much time.
	sampleUsingRow bool
	// start and offset in the select clause.
	start  int
	offset int
}

func (s *SampleFuncCtx) GenerateSampleFunc(se *tree.SampleExpr) error {
	if err := se.Valid(); err != nil {
		return err
	}

	if s.hasSampleFunc {
		return moerr.NewSyntaxErrorNoCtx("cannot use more than one sample function at select clause.")
	}
	s.hasSampleFunc = true
	s.direction = se.Direction
	s.sRows, s.sampleUsingRow, s.rows, s.percents = se.GetSampleDetail()

	return nil
}

func (s *SampleFuncCtx) BindSampleColumn(ctx *BindContext, binder *ProjectionBinder, sampleList tree.SelectExprs) ([]*plan.Expr, error) {
	s.columns = make([]*plan.Expr, 0, s.offset)

	pList := make([]*plan.Expr, 0, len(sampleList))
	for _, se := range sampleList {
		astStr := semanticAstKey(se.Expr)

		_, grouped := lookupGroupByAst(ctx, se.Expr, astStr)
		_, elidedGroup := ctx.sampleGroupByAst[astStr]
		if grouped || elidedGroup {
			return nil, moerr.NewInternalErrorNoCtx("cannot sample the group by column.")
		}

		if colPos, ok := ctx.sampleByAst[astStr]; ok {
			expr := GetColExpr(ctx.sampleFunc.columns[colPos].Typ, ctx.sampleTag, colPos)
			ctx.projects = append(ctx.projects, expr)
			continue
		}
		expr, err := binder.baseBindExpr(se.Expr, 0, true)
		if err != nil {
			return nil, err
		}
		colPos := int32(len(s.columns))
		if s.direction == tree.DefaultDirection {
			ctx.sampleByAst[astStr] = colPos
		}
		s.columns = append(s.columns, expr)

		pList = append(pList, GetColExpr(ctx.sampleFunc.columns[colPos].Typ, ctx.sampleTag, colPos))
	}
	// Publish ordered keys only after binding all of them against the input.
	// Otherwise a later expression such as a+1 can refer to the output of a.
	if s.direction != tree.DefaultDirection {
		for i, se := range sampleList {
			ctx.sampleByAst[semanticAstKey(se.Expr)] = int32(i)
		}
	}
	return pList, nil
}

func (s *SampleFuncCtx) SetStartOffset(start, offset int) {
	s.start = start
	s.offset = offset
}

func validSample(ctx *BindContext, builder *QueryBuilder) error {
	if len(ctx.aggregates) > 0 {
		return moerr.NewSyntaxError(builder.GetContext(), "cannot fixed non-scalar function and scalar function in the same query")
	}
	if ctx.bindingRecurStmt() || builder.isForUpdate {
		return moerr.NewInternalError(builder.GetContext(), "not support sample function recursive cte or for update")
	}
	if len(ctx.windows) > 0 {
		return moerr.NewNYI(builder.GetContext(), "sample for window function not support now")
	}
	return nil
}

//type SampleClauseCtx struct {
//	hasSampleClause bool
//
//	sRows    bool // if true, sample rows.
//	rows     int32
//	percents float64
//}

func generateSamplePlanNode(ctx *BindContext, childNodeID int32) *plan.Node {
	sampleNode := &plan.Node{
		NodeType:    plan.Node_SAMPLE,
		Children:    []int32{childNodeID},
		GroupBy:     ctx.groups,
		AggList:     ctx.sampleFunc.columns,
		BindingTags: []int32{ctx.groupTag, ctx.sampleTag},
		SampleFunc:  &plan.SampleFuncSpec{Rows: NotSampleByRows, Percent: NotSampleByPercents},
	}
	if ctx.sampleFunc.sRows {
		sampleNode.SampleFunc.Rows = ctx.sampleFunc.rows
		sampleNode.SampleFunc.UsingRow = ctx.sampleFunc.sampleUsingRow
	} else {
		sampleNode.SampleFunc.Percent = ctx.sampleFunc.percents
		sampleNode.SampleFunc.UsingRow = true
	}
	return sampleNode
}

// appendOrderedRows keeps the selector's ordering and bound independent of
// the outer query's presentation order, HAVING, DISTINCT and pagination.
func (builder *QueryBuilder) appendOrderedRows(ctx *BindContext, child int32, having []*plan.Expr) (int32, error) {
	tag := builder.genNewBindTag()
	slots := make(map[[2]int32]*plan.Expr)
	var inputs []*plan.Expr
	project := func(key [2]int32, expr *plan.Expr) *plan.Expr {
		ref := GetColExpr(expr.Typ, tag, int32(len(inputs)))
		inputs = append(inputs, expr)
		slots[key] = ref
		return ref
	}
	partition := make([]*plan.Expr, len(ctx.groups))
	for i, key := range ctx.groups {
		partition[i] = project([2]int32{ctx.groupTag, int32(i)}, key)
	}
	flag := plan.OrderBySpec_INTERNAL | plan.OrderBySpec_ASC
	if ctx.sampleFunc.direction == tree.Descending {
		flag = plan.OrderBySpec_INTERNAL | plan.OrderBySpec_DESC
	}
	order := make([]*plan.OrderBySpec, len(ctx.sampleFunc.columns))
	native := make([]bool, len(order))
	for i, key := range ctx.sampleFunc.columns {
		key = DeepCopyExpr(key)
		// An expression can contain a group key already resolved by the binder.
		if err := visitExecutablePlanExprTree(key, func(e *plan.Expr) error {
			if c := e.GetCol(); c != nil && c.RelPos == ctx.groupTag {
				*e = *DeepCopyExpr(ctx.groups[c.ColPos])
			}
			if e.GetSub() != nil || e.GetDependent() != nil {
				return moerr.NewNYI(builder.GetContext(), "subquery in ordered row selection")
			}
			return nil
		}); err != nil {
			return 0, err
		}
		ref := project([2]int32{ctx.sampleTag, int32(i)}, key)
		if typ := ctx.mysqlSpecialOrderTypeForExpr(key); typ != nil {
			// A transparent derived column may still carry its original bitmap.
			// Canonicalized values must keep the existing ambiguity checks.
			if ctx.mysqlSpecialCanonicalTypeForExpr(key) == nil {
				native[i] = builder.proveTransparentMySQLSpecialValue(key, make(map[[2]int32]bool))
			}
			raw, err := builder.mysqlSpecialOrderKey(ctx, DeepCopyExpr(key), typ)
			if err != nil {
				return 0, err
			}
			ref = GetColExpr(raw.Typ, tag, int32(len(inputs)))
			inputs = append(inputs, raw)
		}
		order[i] = &plan.OrderBySpec{Expr: ref, Flag: flag}
	}

	// Ranking selects intact rows. Keep the selected storage key as hidden
	// payload since a SET label alone may identify several bitmaps.
	if !ctx.isDistinct {
		for i, expr := range ctx.projects {
			col := expr.GetCol()
			if col == nil || col.RelPos != ctx.sampleTag || col.ColPos < 0 || int(col.ColPos) >= len(order) {
				continue
			}
			if !native[col.ColPos] {
				continue
			}
			pos, err := appendOrderByProjectExpr(ctx, DeepCopyExpr(order[col.ColPos].Expr))
			if err != nil {
				return 0, err
			}
			if ctx.mysqlSpecialRawProjectPositions == nil {
				ctx.mysqlSpecialRawProjectPositions = make(map[int32]int32)
			}
			ctx.mysqlSpecialRawProjectPositions[int32(i)] = pos
		}
	}

	// Save native ordering before replacing selector references with project slots.
	for i, expr := range ctx.projects {
		if typ := ctx.mysqlSpecialOrderTypeForExpr(expr); typ != nil {
			ctx.setMySQLSpecialOrderType(int32(i), typ)
		}
	}

	// Carry bare input columns used by other projections (including hidden
	// ORDER BY slots) without evaluating those expressions before selection.
	for _, list := range [][]*plan.Expr{ctx.projects, having} {
		for _, expr := range list {
			if err := visitExecutablePlanExprTree(expr, func(e *plan.Expr) error {
				if e.GetSub() != nil || e.GetDependent() != nil {
					return moerr.NewNYI(builder.GetContext(), "subquery above ordered row selection")
				}
				if col := e.GetCol(); col != nil && col.RelPos != tag {
					key := [2]int32{col.RelPos, col.ColPos}
					if _, ok := slots[key]; !ok {
						project(key, DeepCopyExpr(e))
					}
				}
				return nil
			}); err != nil {
				return 0, err
			}
		}
		replaceColumnsForExprList(list, slots)
	}
	child = builder.appendNode(&plan.Node{
		NodeType:    plan.Node_PROJECT,
		Children:    []int32{child},
		ProjectList: inputs,
		BindingTags: []int32{tag},
	}, ctx)
	rows := ctx.sampleFunc.rows
	if len(partition) == 0 {
		sort := builder.appendSortNode(ctx, child, order)
		builder.qry.Nodes[sort].Limit = makePlan2Uint64ConstExprWithType(uint64(rows))
		return sort, nil
	}
	return builder.appendPartitionRowLimit(child, ctx, partition, order, int64(rows))
}
