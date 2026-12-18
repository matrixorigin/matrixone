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
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// InsertWarningSources identifies conversions on the final, row-preserving
// write stream. Diagnostics produced earlier by the SELECT (for example while
// evaluating a join predicate or an aggregate) are source-query diagnostics.
func InsertWarningSources(nodes []*plan.Node, input int32) (projections, values []*plan.Node) {
	for {
		node := nodes[input]
		// These operators apply pagination after projection. A projection here
		// cannot assign the destination's row number to its inputs.
		pagesAfterProjection := node.NodeType != plan.Node_SORT &&
			(node.Limit != nil || node.Offset != nil || len(node.OrderBy) != 0)
		if pagesAfterProjection {
			break
		}
		if slices.ContainsFunc(node.ProjectList, insertExprMayWarn) {
			projections = append(projections, node)
		}
		if node.NodeType == plan.Node_VALUE_SCAN && node.RowsetData != nil {
			for _, col := range node.RowsetData.Cols {
				if slices.ContainsFunc(col.Data, func(row *plan.RowsetExpr) bool {
					return insertExprMayWarn(row.Expr)
				}) {
					values = append(values, node)
					break
				}
			}
		}
		if len(node.Children) != 1 || (node.NodeType != plan.Node_PROJECT && node.NodeType != plan.Node_PRE_INSERT) {
			break
		}
		input = node.Children[0]
	}
	return projections, values
}

func insertExprMayWarn(expr *plan.Expr) bool {
	fn := expr.GetF()
	if fn == nil {
		return false
	}
	if function.MayWarnOnIntegerCast(fn) {
		return true
	}
	id, _ := function.DecodeOverloadID(fn.GetFunc().GetObj())
	switch id {
	case function.CAST_VALUE_TO_INDEX, function.CAST_INDEX_VALUE_TO_INDEX:
		return true
	case function.CAST_ASSIGN, function.CAST_IGNORE:
		if expr.Typ.Id == int32(types.T_year) {
			return true
		}
	}
	return slices.ContainsFunc(fn.Args, insertExprMayWarn)
}

// Sort and page the SELECT stream before evaluating output conversions when
// the ordering keys are available from the input and independent of warnings.
func (builder *QueryBuilder) insertIgnoreOutputOrder(ctx *BindContext, input int32, order []*plan.OrderBySpec, limit, offset *Expr, rank *plan.RankOption) ([]*plan.OrderBySpec, bool) {
	if !ctx.insertIgnoreSource || (len(order) == 0 && limit == nil && offset == nil) ||
		ctx.isDistinct || rank != nil || !slices.ContainsFunc(ctx.projects, insertExprMayWarn) ||
		slices.ContainsFunc(ctx.projects, hasSubquery) {
		return nil, false
	}
	tags := builder.collectBindingTags(builder.qry.Nodes[input])
	result := make([]*plan.OrderBySpec, len(order))
	for i, key := range order {
		expr := key.Expr
		if col := expr.GetCol(); col != nil && col.RelPos == ctx.projectTag {
			expr = ctx.projects[col.ColPos]
		}
		if !containsOnlyTags(expr, tags) || hasSubquery(expr) || insertExprMayWarn(expr) || exprMayChangeWhenRepeated(expr) {
			return nil, false
		}
		result[i] = DeepCopyOrderBySpec(key)
		result[i].Expr = DeepCopyExpr(expr)
	}
	return result, true
}
