// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"slices"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// A SINGLE join returns NULL for the columns of a scalar subquery when an outer
// row has no match. removeSimpleProjections inlines the subquery's select list
// above that join, where a literal, COALESCE or another expression that can turn
// NULL into a value would give an unmatched row that value instead of NULL.
//
// Such an expression is inlined as CASE WHEN key IS NOT NULL THEN expr END, where
// key is an inner column that every match proves to be not NULL. It is not
// computed below the join instead: there it would also run, and could fail, for
// inner rows that no outer row selects, and its PROJECT would hide the scan from
// the runtime filter of a right-sided SINGLE join. The PROJECT stays only when the
// join has no such key.

// singleJoinNulls describes the SINGLE joins whose NULL-extended side holds a node.
type singleJoinNulls struct {
	// matchKey is the join's match key, or nil if it has none.
	matchKey *plan.Expr
	// outer is the next SINGLE join above, or nil.
	outer *singleJoinNulls
}

// singleJoinMatchKey returns a column of the NULL-extended child that is not NULL
// in every row the join matches: one that a comparison in the join condition reads
// through functions that only propagate NULL. It returns nil if there is none.
func (builder *QueryBuilder) singleJoinMatchKey(join *plan.Node, childID int32) *plan.Expr {
	tags := builder.enumerateTags(childID)
	for _, cond := range join.OnList {
		fn := cond.GetF()
		if fn == nil || !isStrictComparison(fn.Func) {
			continue
		}
		for _, arg := range fn.Args {
			if key := nullPropagatingColumn(arg, tags); key != nil {
				return key
			}
		}
	}
	return nil
}

func isStrictComparison(fn *plan.ObjectRef) bool {
	fid, _ := function.DecodeOverloadID(fn.GetObj())
	switch fid {
	case function.EQUAL, function.NOT_EQUAL, function.GREAT_THAN, function.GREAT_EQUAL,
		function.LESS_THAN, function.LESS_EQUAL:
		return true
	}
	return false
}

// nullPropagatingColumn returns a column of tags whose NULL makes expr NULL.
func nullPropagatingColumn(expr *plan.Expr, tags []int32) *plan.Expr {
	switch impl := expr.Expr.(type) {
	case *plan.Expr_Col:
		if slices.Contains(tags, impl.Col.RelPos) {
			return expr
		}
	case *plan.Expr_F:
		if !nullPropagatesThroughDeepScalarConsumer(impl.F.Func) {
			return nil
		}
		for _, arg := range impl.F.Args {
			if col := nullPropagatingColumn(arg, tags); col != nil {
				return col
			}
		}
	}
	return nil
}

// nullPropagatesFromColumn reports whether expr is proven to be NULL when every
// column it reads is NULL.
func nullPropagatesFromColumn(expr *plan.Expr) bool {
	switch impl := expr.Expr.(type) {
	case *plan.Expr_Col:
		return true
	case *plan.Expr_F:
		if fid, _ := function.DecodeOverloadID(impl.F.Func.GetObj()); fid == function.COALESCE {
			return !slices.ContainsFunc(impl.F.Args, func(arg *plan.Expr) bool {
				return !nullPropagatesFromColumn(arg)
			})
		}
		return nullPropagatesThroughDeepScalarConsumer(impl.F.Func) &&
			slices.ContainsFunc(impl.F.Args, nullPropagatesFromColumn)
	}
	return false
}

// canInlineAboveSingleJoin reports whether the select list of project can move
// above the SINGLE joins that NULL-extend it without giving an unmatched row a value.
func (builder *QueryBuilder) canInlineAboveSingleJoin(project *plan.Node, single *singleJoinNulls) bool {
	for ; single != nil; single = single.outer {
		if key := single.matchKey.GetCol(); key != nil && slices.Contains(project.BindingTags, key.RelPos) &&
			!nullPropagatesFromColumn(project.ProjectList[key.ColPos]) {
			// Inlined, the key itself would not be NULL for an unmatched row.
			return false
		}
		for _, expr := range project.ProjectList {
			if !nullPropagatesFromColumn(expr) &&
				(single.matchKey == nil || builder.nullUnlessMatched(expr, single.matchKey) == nil) {
				return false
			}
		}
	}
	return true
}

// nullUnlessMatched returns CASE WHEN key IS NOT NULL THEN expr END, or nil if
// CASE would change the type of expr.
func (builder *QueryBuilder) nullUnlessMatched(expr, key *plan.Expr) *plan.Expr {
	ctx := builder.GetContext()
	matched, err := BindFuncExprImplByPlanExpr(ctx, "isnotnull", []*plan.Expr{DeepCopyExpr(key)})
	if err != nil {
		return nil
	}
	guarded, err := BindFuncExprImplByPlanExpr(ctx, "case",
		[]*plan.Expr{matched, DeepCopyExpr(expr), makePlan2NullConstExprWithType()})
	if err != nil {
		return nil
	}
	want, got := expr.Typ, guarded.Typ
	if got.Id != want.Id || got.Width != want.Width || got.Scale != want.Scale ||
		got.Charset != want.Charset || got.Enumvalues != want.Enumvalues ||
		got.NumericAttributes != want.NumericAttributes {
		return nil
	}
	guarded.Typ = want
	guarded.Typ.NotNullable = false
	return guarded
}
