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
// key is an inner column that is not NULL in any matched row. It is not computed
// below the join instead: there it would also run, and could fail, for inner rows
// that no outer row selects, and its PROJECT would hide the scan from the runtime
// filter of a right-sided SINGLE join. The PROJECT stays only when there is no key.

// singleJoinNulls describes the SINGLE joins whose NULL-extended side holds a node.
type singleJoinNulls struct {
	// keys are inner columns that are not NULL in any row the join matches. An
	// inlined projection must leave at least one of them usable.
	keys []*plan.Expr
	// conditional is false when the join has no condition. It then reads every
	// inner row, so computing a value below it runs for no additional rows.
	conditional bool
	// outer is the next SINGLE join above, or nil.
	outer *singleJoinNulls
}

func (builder *QueryBuilder) newSingleJoinNulls(join *plan.Node, childID int32, outer *singleJoinNulls) *singleJoinNulls {
	nulls := &singleJoinNulls{conditional: len(join.OnList) > 0, outer: outer}
	tags := builder.enumerateTags(childID)
	for _, cond := range join.OnList {
		if fn := cond.GetF(); fn != nil && isStrictComparison(fn.Func) {
			for _, arg := range fn.Args {
				nulls.keys = appendNullPropagatingColumns(nulls.keys, arg)
			}
		}
	}
	nulls.keys = slices.DeleteFunc(nulls.keys, func(key *plan.Expr) bool {
		return !slices.Contains(tags, key.GetCol().RelPos)
	})
	return nulls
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

// joinHiddenChild returns the child whose columns are not visible above the join,
// or -1. Nothing inlined from it can reach a SINGLE join above.
func joinHiddenChild(join *plan.Node) int {
	switch join.JoinType {
	case plan.Node_SEMI, plan.Node_ANTI, plan.Node_MARK:
		if join.IsRightJoin {
			return 0
		}
		return 1
	}
	return -1
}

// appendNullPropagatingColumns appends the columns whose NULL alone makes expr
// NULL. None of them is NULL when expr is not.
func appendNullPropagatingColumns(cols []*plan.Expr, expr *plan.Expr) []*plan.Expr {
	switch impl := expr.Expr.(type) {
	case *plan.Expr_Col:
		cols = append(cols, expr)
	case *plan.Expr_F:
		if nullPropagatesThroughDeepScalarConsumer(impl.F.Func) {
			for _, arg := range impl.F.Args {
				cols = appendNullPropagatingColumns(cols, arg)
			}
		}
	}
	return cols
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
// above the SINGLE joins that NULL-extend it without giving an unmatched row a
// value. If so, it updates the keys of these joins for the inlined projection.
// nullable: another join below the nearest SINGLE join can NULL-extend project too.
func (builder *QueryBuilder) canInlineAboveSingleJoin(project *plan.Node, single *singleJoinNulls, nullable bool) bool {
	if single == nil {
		return true
	}
	guard := false
	for _, expr := range project.ProjectList {
		if nullPropagatesFromColumn(expr) {
			continue
		}
		guard = true
		if builder.nullUnlessMatched(expr, newSubqueryBoolConst(true)) == nil {
			return false
		}
	}

	var updated [][]*plan.Expr
	for nulls := single; nulls != nil; nulls = nulls.outer {
		var keys []*plan.Expr
		for _, key := range nulls.keys {
			if col := key.GetCol(); slices.Contains(project.BindingTags, col.RelPos) {
				// Test a column the key reads, not the key: computing the key for a
				// missing row could fail.
				keys = appendNullPropagatingColumns(keys, project.ProjectList[col.ColPos])
			} else {
				keys = append(keys, key)
			}
		}
		if len(keys) == 0 && !guard && len(nulls.keys) == 0 {
			updated = append(updated, nil)
			continue
		}
		// Rows of the outer joins can lack a match in the nearest one, so only that
		// one can rely on a stored column that is never NULL.
		if len(keys) == 0 && nulls == single && nulls.conditional && !nullable {
			if key := builder.visiblePrimaryKey(project.Children[0]); key != nil {
				keys = append(keys, key)
			}
		}
		if len(keys) == 0 {
			return false
		}
		updated = append(updated, keys)
	}
	for i, nulls := 0, single; nulls != nil; i, nulls = i+1, nulls.outer {
		nulls.keys = updated[i]
	}
	return true
}

// visiblePrimaryKey returns the primary key of a table scan that every row of the
// node reads and whose columns are visible above the node, or nil.
func (builder *QueryBuilder) visiblePrimaryKey(nodeID int32) *plan.Expr {
	node := builder.qry.Nodes[nodeID]
	switch node.NodeType {
	case plan.Node_FILTER, plan.Node_SORT:
		return builder.visiblePrimaryKey(node.Children[0])
	case plan.Node_JOIN:
		switch node.JoinType {
		case plan.Node_INNER, plan.Node_LEFT, plan.Node_RIGHT, plan.Node_SEMI, plan.Node_ANTI, plan.Node_SINGLE, plan.Node_MARK:
		default:
			return nil
		}
		hidden := joinHiddenChild(node)
		for i, childID := range node.Children {
			if i == hidden || nodeNullExtendsChild(node, i) {
				continue
			}
			if key := builder.visiblePrimaryKey(childID); key != nil {
				return key
			}
		}
	case plan.Node_TABLE_SCAN:
		if node.TableDef == nil || node.TableDef.Pkey == nil || len(node.BindingTags) == 0 {
			return nil
		}
		for i, col := range node.TableDef.Cols {
			if col.Name == node.TableDef.Pkey.PkeyColName {
				return GetColExpr(col.Typ, node.BindingTags[0], int32(i))
			}
		}
	}
	return nil
}

// guardSingleJoinValues makes the values inlined from the NULL-extended child of a
// SINGLE join NULL for an unmatched row.
func (builder *QueryBuilder) guardSingleJoinValues(values map[[2]int32]*plan.Expr, nulls *singleJoinNulls, projMap map[[2]int32]*plan.Expr) {
	if len(nulls.keys) == 0 {
		return
	}
	var matched *plan.Expr
	for ref, expr := range values {
		if nullPropagatesFromColumn(expr) {
			continue
		}
		if matched == nil {
			var err error
			matched, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "isnotnull", []*plan.Expr{DeepCopyExpr(nulls.keys[0])})
			if err != nil {
				return
			}
		}
		if guarded := builder.nullUnlessMatched(expr, matched); guarded != nil {
			projMap[ref] = guarded
		}
	}
}

// nullUnlessMatched returns expr, or NULL if matched is false: CASE WHEN matched
// THEN expr END. If CASE would change the type of expr, as it does for CHAR, it
// guards an argument whose NULL makes expr NULL. It returns nil if there is none.
func (builder *QueryBuilder) nullUnlessMatched(expr, matched *plan.Expr) *plan.Expr {
	guarded, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "case",
		[]*plan.Expr{DeepCopyExpr(matched), DeepCopyExpr(expr), makePlan2NullConstExprWithType()})
	if err == nil && sameValueType(guarded.Typ, expr.Typ) {
		guarded.Typ = expr.Typ
		guarded.Typ.NotNullable = false
		return guarded
	}

	fn := expr.GetF()
	if fn == nil || !nullPropagatesThroughDeepScalarConsumer(fn.Func) {
		return nil
	}
	for i, arg := range fn.Args {
		if arg.GetT() != nil {
			continue
		}
		if guardedArg := builder.nullUnlessMatched(arg, matched); guardedArg != nil {
			result := DeepCopyExpr(expr)
			result.GetF().Args[i] = guardedArg
			result.Typ.NotNullable = false
			return result
		}
	}
	return nil
}

func sameValueType(a, b plan.Type) bool {
	return a.Id == b.Id && a.Width == b.Width && a.Scale == b.Scale && a.Charset == b.Charset &&
		a.Enumvalues == b.Enumvalues && a.NumericAttributes == b.NumericAttributes
}
