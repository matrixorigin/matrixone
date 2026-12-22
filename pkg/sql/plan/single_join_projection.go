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
// filter of a right-sided SINGLE join.
//
// Without such a column, the PROJECT stays, but it only passes on what the
// expressions read, the computed join keys and, if there is no key, a TRUE that
// marks a match.
//
// A value that can be guarded neither as a whole nor through an argument is still
// computed above the join, unguarded: an unmatched row then gets what it got
// before this rewrite, but no inner row that no outer row selects is evaluated.

// singleJoinNulls describes the SINGLE joins whose NULL-extended side holds a node.
type singleJoinNulls struct {
	// keys are inner columns that are not NULL in any row the join matches.
	keys []*plan.Expr
	// outer is the next SINGLE join above, or nil. A value guarded for the nearest
	// join is NULL for an unmatched row of the outer ones too, but inlining must
	// not take away their keys.
	outer *singleJoinNulls
}

// singleJoinKeys returns the columns of the NULL-extended child that a comparison
// in the join condition proves to be not NULL in a matched row.
func (builder *QueryBuilder) singleJoinKeys(join *plan.Node, childID int32) []*plan.Expr {
	var keys []*plan.Expr
	for _, cond := range join.OnList {
		if fn := cond.GetF(); fn != nil && isStrictComparison(fn.Func) {
			for _, arg := range fn.Args {
				keys = appendNullPropagatingColumns(keys, arg)
			}
		}
	}
	tags := builder.enumerateTags(childID)
	return slices.DeleteFunc(keys, func(key *plan.Expr) bool {
		return !slices.Contains(tags, key.GetCol().RelPos)
	})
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

// nullPropagatingArgs returns the arguments of fn whose NULL alone makes fn NULL.
func nullPropagatingArgs(fn *plan.Function) []*plan.Expr {
	switch fid, _ := function.DecodeOverloadID(fn.Func.GetObj()); fid {
	case function.DATE_ADD, function.DATE_SUB:
		// Every overload returns NULL for a NULL date or interval. The third
		// argument is the unit, a constant.
		if len(fn.Args) == 3 {
			return fn.Args[:2]
		}
		return nil
	case function.CAST, function.CAST_STRICT:
		// The second argument only gives the target type. Its value is not read.
		return fn.Args[:1]
	}
	if !nullPropagatesThroughDeepScalarConsumer(fn.Func) {
		return nil
	}
	return fn.Args
}

// appendNullPropagatingColumns appends the columns whose NULL alone makes expr
// NULL. None of them is NULL when expr is not.
func appendNullPropagatingColumns(cols []*plan.Expr, expr *plan.Expr) []*plan.Expr {
	switch impl := expr.Expr.(type) {
	case *plan.Expr_Col:
		cols = append(cols, expr)
	case *plan.Expr_F:
		for _, arg := range nullPropagatingArgs(impl.F) {
			cols = appendNullPropagatingColumns(cols, arg)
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
		switch fid, _ := function.DecodeOverloadID(impl.F.Func.GetObj()); fid {
		case function.COALESCE:
			return !slices.ContainsFunc(impl.F.Args, func(arg *plan.Expr) bool {
				return !nullPropagatesFromColumn(arg)
			})
		case function.CASE, function.IFF:
			return isMatchGuard(impl.F)
		}
		return slices.ContainsFunc(nullPropagatingArgs(impl.F), nullPropagatesFromColumn)
	}
	return false
}

// isMatchGuard reports whether fn is CASE WHEN column IS NOT NULL THEN ... END, or
// the same as IF(column IS NOT NULL, ..., NULL).
func isMatchGuard(fn *plan.Function) bool {
	if len(fn.Args) != 3 {
		return false
	}
	matched := fn.Args[0].GetF()
	if matched == nil || len(matched.Args) != 1 || matched.Args[0].GetCol() == nil {
		return false
	}
	if fid, _ := function.DecodeOverloadID(matched.Func.GetObj()); fid != function.ISNOTNULL {
		return false
	}
	missing := fn.Args[2]
	if cast := missing.GetF(); cast != nil {
		if args := nullPropagatingArgs(cast); len(args) > 0 {
			missing = args[0]
		}
	}
	return missing.GetLit() != nil && missing.GetLit().Isnull
}

// canInlineAboveSingleJoin reports whether the whole select list of project can
// move above the SINGLE joins that NULL-extend it, with a key left to guard its
// values. If so, it updates the keys of these joins for the inlined projection.
func (builder *QueryBuilder) canInlineAboveSingleJoin(project *plan.Node, single *singleJoinNulls) bool {
	var updated [][]*plan.Expr
	lost := false
	isKey := make(map[int32]bool)
	for nulls := single; nulls != nil; nulls = nulls.outer {
		var keys []*plan.Expr
		for _, key := range nulls.keys {
			if col := key.GetCol(); slices.Contains(project.BindingTags, col.RelPos) {
				isKey[col.ColPos] = true
				// Test a column the key reads, not the key: computing the key for a
				// missing row could fail.
				keys = appendNullPropagatingColumns(keys, project.ProjectList[col.ColPos])
			} else {
				keys = append(keys, key)
			}
		}
		lost = lost || len(keys) == 0 && len(nulls.keys) > 0
		updated = append(updated, keys)
	}
	if single != nil && (lost || len(updated[0]) == 0) {
		// Without a key, only a value that needs a guard keeps the PROJECT. One
		// that needs none, or that no guard can cover, is inlined as without this
		// rewrite: the PROJECT would only hide the scan from a runtime filter. A
		// join key is read by the join itself, never above it.
		for i, expr := range project.ProjectList {
			if !isKey[int32(i)] && !nullPropagatesFromColumn(expr) && builder.canGuard(expr) {
				return false
			}
		}
	}
	for i, nulls := 0, single; nulls != nil; i, nulls = i+1, nulls.outer {
		nulls.keys = updated[i]
	}
	return true
}

// liftAboveSingleJoin moves the computed values of a project that has to stay
// below a SINGLE join above that join. The project passes on the columns they read.
func (builder *QueryBuilder) liftAboveSingleJoin(project *plan.Node, single *singleJoinNulls, colRefCnt map[[2]int32]int, projMap map[[2]int32]*plan.Expr) {
	tag := project.BindingTags[0]
	// A key this PROJECT computes would run for every inner row, while the join
	// evaluates a residual condition only for candidate matches. Such a key moves
	// back into the join condition, and the match marker drives the guard.
	single.keys = slices.DeleteFunc(slices.Clone(single.keys), func(key *plan.Expr) bool {
		col := key.GetCol()
		return col.RelPos == tag && project.ProjectList[col.ColPos].GetF() != nil
	})
	isKey := func(pos int) bool {
		for nulls := single; nulls != nil; nulls = nulls.outer {
			if slices.ContainsFunc(nulls.keys, func(key *plan.Expr) bool {
				return key.GetCol().RelPos == tag && int(key.GetCol().ColPos) == pos
			}) {
				return true
			}
		}
		return false
	}

	slots := make(map[[2]int32]*plan.Expr)
	for i, expr := range project.ProjectList {
		if col := expr.GetCol(); col != nil {
			slots[[2]int32{col.RelPos, col.ColPos}] = GetColExpr(expr.Typ, tag, int32(i))
		}
	}
	addSlot := func(expr *plan.Expr, name string) *plan.Expr {
		pos := int32(len(project.ProjectList))
		project.ProjectList = append(project.ProjectList, DeepCopyExpr(expr))
		colRefCnt[[2]int32{tag, pos}]++
		builder.nameByColRef[[2]int32{tag, pos}] = name
		return GetColExpr(expr.Typ, tag, pos)
	}

	lifted := false
	for i, expr := range project.ProjectList {
		ref := [2]int32{tag, int32(i)}
		// The join computes its keys for every inner row in any case.
		if expr.GetF() == nil || colRefCnt[ref] == 0 || isKey(i) {
			continue
		}
		// A value that no CASE can guard is lifted too, unguarded as before this
		// rewrite: below the join it would run, and could fail, for inner rows no
		// outer row selects.
		cols, ok := appendColumns(nil, expr)
		if !ok {
			continue
		}
		for _, col := range cols {
			colRef := [2]int32{col.GetCol().RelPos, col.GetCol().ColPos}
			if slots[colRef] == nil {
				slots[colRef] = addSlot(col, col.GetCol().Name)
			}
		}
		projMap[ref] = replaceColumnsForExpr(DeepCopyExpr(expr), slots)
		lifted = true
	}
	if lifted && len(single.keys) == 0 {
		single.keys = []*plan.Expr{addSlot(newSubqueryBoolConst(true), "matched")}
	}
}

// appendColumns appends the columns expr reads. It returns false if expr holds
// anything but columns, constants and scalar functions.
func appendColumns(cols []*plan.Expr, expr *plan.Expr) ([]*plan.Expr, bool) {
	var args []*plan.Expr
	switch impl := expr.Expr.(type) {
	case *plan.Expr_Col:
		return append(cols, expr), true
	case *plan.Expr_Lit, *plan.Expr_T, *plan.Expr_P, *plan.Expr_V:
		return cols, true
	case *plan.Expr_F:
		args = impl.F.Args
	case *plan.Expr_List:
		args = impl.List.List
	default:
		return cols, false
	}
	ok := true
	for _, arg := range args {
		if cols, ok = appendColumns(cols, arg); !ok {
			break
		}
	}
	return cols, ok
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

// canGuard reports whether nullUnlessMatched can guard expr. A value that cannot be
// guarded keeps the PROJECT below the join, but is still computed above it.
func (builder *QueryBuilder) canGuard(expr *plan.Expr) bool {
	return builder.nullUnlessMatched(expr, newSubqueryBoolConst(true)) != nil
}

// nullUnlessMatched returns expr, or NULL if matched is false: CASE WHEN matched
// THEN expr END. If CASE would change the type of expr, as it does for CHAR, it
// uses IF with a NULL of that type, and failing that guards an argument whose NULL
// makes expr NULL. It returns nil if there is none.
func (builder *QueryBuilder) nullUnlessMatched(expr, matched *plan.Expr) *plan.Expr {
	guarded, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "case",
		[]*plan.Expr{DeepCopyExpr(matched), DeepCopyExpr(expr), makePlan2NullConstExprWithType()})
	if err == nil && sameValueType(guarded.Typ, expr.Typ) {
		guarded.Typ = expr.Typ
		guarded.Typ.NotNullable = false
		return guarded
	}
	// IF with a NULL of the same type keeps a type that CASE does not, such as CHAR,
	// and selects GEOMETRY, YEAR, ENUM and SET values without coercing them.
	nullType := expr.Typ
	nullType.NotNullable = false
	if missing, err := makePlan2CastExpr(builder.GetContext(), makePlan2NullConstExprWithType(), nullType); err == nil {
		guarded, err = builder.guardTargetLocalExpr(matched, DeepCopyExpr(expr), missing)
		if err == nil && sameValueType(guarded.Typ, expr.Typ) {
			guarded.Typ = nullType
			return guarded
		}
	}

	fn := expr.GetF()
	if fn == nil {
		return nil
	}
	for i, arg := range nullPropagatingArgs(fn) {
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
