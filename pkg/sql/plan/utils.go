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
	"bytes"
	"container/list"
	"context"
	"encoding/csv"
	"fmt"
	"math"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/rule"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
	"github.com/matrixorigin/matrixone/pkg/stage"
	"github.com/matrixorigin/matrixone/pkg/stage/stageutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"go.uber.org/zap"
)

func GetBindings(expr *plan.Expr) []int32 {
	bindingSet := make(map[int32]bool)
	doGetBindings(expr, bindingSet)
	bindings := make([]int32, 0, len(bindingSet))
	for id := range bindingSet {
		bindings = append(bindings, id)
	}
	return bindings
}

func doGetBindings(expr *plan.Expr, res map[int32]bool) {
	if col := expr.GetCol(); col != nil {
		res[col.RelPos] = true
	}
	for _, child := range scalarExprChildren(expr) {
		doGetBindings(child, res)
	}
}

// scalarExprChildren returns the mutable children of ordinary scalar
// containers. Subqueries, windows, and literal sources require their own
// scope or evaluation rules and are intentionally not traversed here.
func scalarExprChildren(expr *plan.Expr) []*plan.Expr {
	if expr == nil {
		return nil
	}
	switch e := expr.Expr.(type) {
	case *plan.Expr_F:
		if e.F != nil {
			return e.F.Args
		}
	case *plan.Expr_List:
		if e.List != nil {
			return e.List.List
		}
	}
	return nil
}

func hasCorrCol(expr *plan.Expr) bool {
	if _, ok := expr.Expr.(*plan.Expr_Corr); ok {
		return true
	}
	for _, arg := range scalarExprChildren(expr) {
		if hasCorrCol(arg) {
			return true
		}
	}
	return false
}

func hasSubquery(expr *plan.Expr) bool {
	if _, ok := expr.Expr.(*plan.Expr_Sub); ok {
		return true
	}
	for _, arg := range scalarExprChildren(expr) {
		if hasSubquery(arg) {
			return true
		}
	}
	return false
}

func HasTag(expr *plan.Expr, tag int32) bool {
	if col := expr.GetCol(); col != nil {
		return col.RelPos == tag
	}
	for _, arg := range scalarExprChildren(expr) {
		if HasTag(arg, tag) {
			return true
		}
	}
	return false
}

func decreaseDepthAndDispatch(preds []*plan.Expr) ([]*plan.Expr, []*plan.Expr) {
	filterPreds := make([]*plan.Expr, 0, len(preds))
	joinPreds := make([]*plan.Expr, 0, len(preds))

	var adjuster correlationDepthAdjuster
	for _, pred := range preds {
		newPred, correlated := adjuster.decreaseDepth(pred)
		if !correlated {
			joinPreds = append(joinPreds, newPred)
			continue
		}
		filterPreds = append(filterPreds, newPred)
	}

	return filterPreds, joinPreds
}

func decreaseDepth(expr *plan.Expr) (*plan.Expr, bool) {
	var adjuster correlationDepthAdjuster
	return adjuster.decreaseDepth(expr)
}

type correlationDepthAdjuster struct {
	inline   [4]*plan.CorrColRef
	count    int
	overflow map[*plan.CorrColRef]struct{}
}

func (a *correlationDepthAdjuster) wasAdjusted(col *plan.CorrColRef) bool {
	for _, seen := range a.inline[:a.count] {
		if seen == col {
			return true
		}
	}
	_, ok := a.overflow[col]
	return ok
}

func (a *correlationDepthAdjuster) remember(col *plan.CorrColRef) {
	if a.count < len(a.inline) {
		a.inline[a.count] = col
		a.count++
		return
	}
	if a.overflow == nil {
		a.overflow = make(map[*plan.CorrColRef]struct{})
	}
	a.overflow[col] = struct{}{}
}

func (a *correlationDepthAdjuster) decreaseDepth(expr *plan.Expr) (*plan.Expr, bool) {
	var correlated bool

	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_Corr:
		// Expressions can share a column reference within or across predicates.
		// Each reference must cross this scope boundary only once.
		if a.wasAdjusted(exprImpl.Corr) {
			return expr, true
		}
		if exprImpl.Corr.Depth > 1 {
			a.remember(exprImpl.Corr)
			exprImpl.Corr.Depth--
			correlated = true
		} else {
			expr.Expr = &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: exprImpl.Corr.RelPos,
					ColPos: exprImpl.Corr.ColPos,
				},
			}
		}

	default:
		var tmp bool
		children := scalarExprChildren(expr)
		for i, arg := range children {
			children[i], tmp = a.decreaseDepth(arg)
			correlated = correlated || tmp
		}
	}

	return expr, correlated
}

func getJoinSide(expr *plan.Expr, leftTags, rightTags map[int32]bool, markTag int32) int8 {
	return joinSide(expr, leftTags, rightTags, markTag, false)
}

func getJoinSideWithOuterScope(expr *plan.Expr, leftTags, rightTags map[int32]bool, markTag int32) int8 {
	return joinSide(expr, leftTags, rightTags, markTag, true)
}

func joinSide(expr *plan.Expr, leftTags, rightTags map[int32]bool, markTag int32, includeOuter bool) (side int8) {
	if expr == nil {
		return JoinSideBoth | JoinSideOuter
	}
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_Col:
		if exprImpl.Col == nil {
			return JoinSideBoth | JoinSideOuter
		}
		tag := exprImpl.Col.RelPos
		if leftTags[tag] {
			side = JoinSideLeft
		} else if rightTags[tag] {
			side = JoinSideRight
		} else if tag == markTag {
			side = JoinSideMark
		} else if includeOuter {
			side = JoinSideOuter
		}

	case *plan.Expr_Corr:
		side = JoinSideCorrelated
	case *plan.Expr_F, *plan.Expr_List:
		if expr.GetF() == nil && expr.GetList() == nil {
			return JoinSideBoth | JoinSideOuter
		}
		for _, arg := range scalarExprChildren(expr) {
			side |= joinSide(arg, leftTags, rightTags, markTag, includeOuter)
		}
	case *plan.Expr_Lit, *plan.Expr_P, *plan.Expr_V, *plan.Expr_T,
		*plan.Expr_Vec, *plan.Expr_Max, *plan.Expr_Fold:
		// Values without column references do not belong to either input.
	default:
		// Subqueries, windows, raw references, and unknown forms require a
		// separate scope or evaluation contract. Do not move them past a join.
		side = JoinSideBoth | JoinSideOuter
	}

	return
}

func containsTag(expr *plan.Expr, tag int32) bool {
	if expr == nil {
		return false
	}

	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_F:
		for _, arg := range exprImpl.F.Args {
			if containsTag(arg, tag) {
				return true
			}
		}
	case *plan.Expr_W:
		if containsTag(exprImpl.W.WindowFunc, tag) {
			return true
		}
		for _, arg := range exprImpl.W.PartitionBy {
			if containsTag(arg, tag) {
				return true
			}
		}
		for _, order := range exprImpl.W.OrderBy {
			if containsTag(order.Expr, tag) {
				return true
			}
		}
	case *plan.Expr_List:
		for _, arg := range exprImpl.List.List {
			if containsTag(arg, tag) {
				return true
			}
		}
	case *plan.Expr_Sub:
		if exprImpl.Sub == nil {
			return false
		}
		return containsTag(exprImpl.Sub.Child, tag)
	case *plan.Expr_Col:
		return exprImpl.Col.RelPos == tag
	case *plan.Expr_Corr:
		return exprImpl.Corr.RelPos == tag
	}

	return false
}

func containsOnlyTags(expr *plan.Expr, tags map[int32]bool) bool {
	if expr == nil {
		return true
	}

	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_F:
		for _, arg := range exprImpl.F.Args {
			if !containsOnlyTags(arg, tags) {
				return false
			}
		}

	case *plan.Expr_List:
		for _, arg := range exprImpl.List.List {
			if !containsOnlyTags(arg, tags) {
				return false
			}
		}

	case *plan.Expr_Col:
		return tags[exprImpl.Col.RelPos]

	case *plan.Expr_Corr, *plan.Expr_Sub:
		return false
	}

	return true
}

func replaceColRefs(expr *plan.Expr, tag int32, projects []*plan.Expr) *plan.Expr {
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_F:
		for i, arg := range exprImpl.F.Args {
			exprImpl.F.Args[i] = replaceColRefs(arg, tag, projects)
		}
	case *plan.Expr_List:
		for i, item := range exprImpl.List.List {
			exprImpl.List.List[i] = replaceColRefs(item, tag, projects)
		}

	case *plan.Expr_Col:
		colRef := exprImpl.Col
		if colRef.RelPos == tag {
			expr = DeepCopyExpr(projects[colRef.ColPos])
		}
	case *plan.Expr_W:
		replaceColRefs(exprImpl.W.WindowFunc, tag, projects)
		for _, arg := range exprImpl.W.PartitionBy {
			replaceColRefs(arg, tag, projects)
		}
		for _, order := range exprImpl.W.OrderBy {
			replaceColRefs(order.Expr, tag, projects)
		}
	}

	return expr
}

func replaceColRefTag(expr *plan.Expr, oldTag, newTag int32) {
	if expr == nil {
		return
	}
	switch impl := expr.Expr.(type) {
	case *plan.Expr_Col:
		if impl.Col.RelPos == oldTag {
			impl.Col.RelPos = newTag
		}
	case *plan.Expr_F:
		for _, arg := range impl.F.Args {
			replaceColRefTag(arg, oldTag, newTag)
		}
	case *plan.Expr_List:
		for _, sub := range impl.List.List {
			replaceColRefTag(sub, oldTag, newTag)
		}
	}
}

func splitAndBindCondition(builder *QueryBuilder, astExpr tree.Expr, expandAlias ExpandAliasMode, ctx *BindContext) ([]*plan.Expr, error) {
	conds := splitAstConjunction(astExpr)
	exprs := make([]*plan.Expr, len(conds))
	for i, cond := range conds {
		expr, err := bindCondition(builder, cond, expandAlias, ctx, ctx.binder)
		if err != nil {
			return nil, err
		}
		exprs[i] = expr
	}

	return exprs, nil
}

func bindCondition(builder *QueryBuilder, cond tree.Expr, expandAlias ExpandAliasMode, ctx *BindContext, binder Binder) (*plan.Expr, error) {
	cond, err := ctx.qualifyColumnNames(cond, expandAlias)
	if err != nil {
		return nil, err
	}

	expr, err := binder.BindExpr(cond, 0, true)
	if err != nil {
		return nil, err
	}
	expr, err = bindMySQLSpecialTruthOperand(binder.GetContext(), builder, ctx, cond, expr)
	if err != nil {
		return nil, err
	}
	fn := expr.GetF()
	// The optimizer needs fulltext_match to remain visible in the filter
	// list. Subquery predicates get their type when they are lowered.
	if expr.GetSub() == nil && (fn == nil || fn.Func.ObjName != "fulltext_match") {
		if ctx.queryPublication && !queryPublicationTruthType(expr.Typ) {
			return nil, moerr.NewNotSupported(binder.GetContext(), "session-dependent predicate in a query publication")
		}
		return makePlan2CastExpr(binder.GetContext(), expr, plan.Type{Id: int32(types.T_bool)})
	}
	return expr, nil
}

// splitAstConjunction split a expression to a list of AND conditions.
func splitAstConjunction(astExpr tree.Expr) []tree.Expr {
	var astExprs []tree.Expr
	switch typ := astExpr.(type) {
	case nil:
	case *tree.AndExpr:
		astExprs = append(astExprs, splitAstConjunction(typ.Left)...)
		astExprs = append(astExprs, splitAstConjunction(typ.Right)...)
	case *tree.ParenExpr:
		astExprs = append(astExprs, splitAstConjunction(typ.Expr)...)
	default:
		astExprs = append(astExprs, astExpr)
	}
	return astExprs
}

// Parameters and session variables are statement inputs. Expressions with
// their own evaluation scope (subqueries, windows) cannot be shared here.
func evaluationCountMatters(expr *plan.Expr) bool {
	return hasSensitiveEvaluation(expr, false)
}

// An unused generator result may be discarded even when separate calls
// cannot be shared. Never apply that exception to a retained predicate.
func mustEvaluate(expr *plan.Expr) bool {
	return hasSensitiveEvaluation(expr, true)
}

func hasSensitiveEvaluation(expr *plan.Expr, discarding bool) bool {
	var args []*plan.Expr
	switch e := expr.GetExpr().(type) {
	case *plan.Expr_Col, *plan.Expr_Corr, *plan.Expr_P, *plan.Expr_V,
		*plan.Expr_T, *plan.Expr_Vec, *plan.Expr_Max:
		return false
	case *plan.Expr_Lit:
		return e.Lit == nil || (e.Lit.Src != nil && hasSensitiveEvaluation(e.Lit.Src, discarding))
	case *plan.Expr_F:
		if e.F == nil || e.F.Func == nil {
			return true
		}
		if (function.EvaluationCountMatters(e.F.Func.Obj, e.F.Args...) || function.MayWarnOnIntegerCast(e.F)) && !(discarding && discardableGenerator(e.F)) {
			return true
		}
		args = e.F.Args
	case *plan.Expr_List:
		if e.List == nil {
			return true
		}
		args = e.List.List
	default:
		return true
	}
	for _, arg := range args {
		if hasSensitiveEvaluation(arg, discarding) {
			return true
		}
	}
	return false
}

// applyDistributivity (X AND B) OR (X AND C) OR (X AND D) => X AND (B OR C OR D)
// TODO: move it into optimizer
//
// Conjuncts are compared via a structural fingerprint (exprStructuralHash +
// exprStructuralEqual) rather than proto serialization. For deeply nested
// IN/OR trees the old Marshal path walked every expression twice (ProtoSize
// + writeTo) per lookup and dominated CPU; hashing traverses once with no
// allocation and collisions are rare enough that Equal rarely runs.
func applyDistributivity(ctx context.Context, expr *plan.Expr) *plan.Expr {
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_F:
		// Row-scoped diagnostic expressions rely on exact left-to-right 3-valued
		// short-circuiting and eager non-diagnostic siblings; never factor OR
		// trees that contain them.
		if exprImpl.F.Func.ObjName == "or" && rule.ContainsRowScopedDiagnostics(expr) {
			return expr
		}
		for i, arg := range exprImpl.F.Args {
			exprImpl.F.Args[i] = applyDistributivity(ctx, arg)
		}

		if exprImpl.F.Func.ObjName != "or" {
			break
		}

		// Keep single-input disjunctions intact for composite key merging.
		// A shared join key must reference both inputs in the right arm too.
		if HasColExpr(exprImpl.F.Args[1], -1) >= 0 {
			return expr
		}

		leftConds := splitPlanConjunction(exprImpl.F.Args[0])
		rightConds := splitPlanConjunction(exprImpl.F.Args[1])

		// Bucket right conjuncts by structural hash. Each bucket stores the
		// original expr + the per-bucket side state, so the left scan can
		// collision-check with exprStructuralEqual against the few conds
		// sharing a hash (normally 1).
		type rightEntry struct {
			cond *plan.Expr
			side int
		}
		rightBuckets := make(map[uint64][]*rightEntry, len(rightConds))
		rightEntries := make([]*rightEntry, len(rightConds))

		for i, cond := range rightConds {
			h := exprStructuralHash(cond)
			entry := &rightEntry{cond: cond, side: JoinSideRight}
			rightEntries[i] = entry
			rightBuckets[h] = append(rightBuckets[h], entry)
		}

		var commonConds, leftOnlyConds, rightOnlyConds []*plan.Expr

		for _, cond := range leftConds {
			h := exprStructuralHash(cond)
			bucket := rightBuckets[h]
			var matched *rightEntry
			for _, entry := range bucket {
				if entry.side != JoinSideRight {
					continue
				}
				if exprStructuralEqual(entry.cond, cond) {
					matched = entry
					break
				}
			}
			// Structurally identical calls may represent separate evaluations.
			if matched != nil && !evaluationCountMatters(cond) {
				commonConds = append(commonConds, cond)
				matched.side = JoinSideBoth
			} else {
				leftOnlyConds = append(leftOnlyConds, cond)
			}
		}

		for i, cond := range rightConds {
			if rightEntries[i].side == JoinSideRight {
				rightOnlyConds = append(rightOnlyConds, cond)
			}
		}

		if len(commonConds) == 0 {
			return expr
		}

		if len(leftOnlyConds) == 0 || len(rightOnlyConds) == 0 {
			// Absorption (X OR (X AND Y)) would discard Y entirely.
			if evaluationCountMatters(expr) {
				return expr
			}
			common, _ := combinePlanConjunction(ctx, commonConds)
			return common
		}

		expr, _ = combinePlanConjunction(ctx, commonConds)

		leftExpr, _ := combinePlanConjunction(ctx, leftOnlyConds)
		rightExpr, _ := combinePlanConjunction(ctx, rightOnlyConds)

		leftExpr, _ = BindFuncExprImplByPlanExpr(ctx, "or", []*plan.Expr{leftExpr, rightExpr})

		expr, _ = BindFuncExprImplByPlanExpr(ctx, "and", []*plan.Expr{expr, leftExpr})
	}

	return expr
}

func unionSlice(left, right []string) []string {
	if len(left) < 1 {
		return right
	}
	if len(right) < 1 {
		return left
	}
	m := make(map[string]bool, len(left)+len(right))
	for _, s := range left {
		m[s] = true
	}
	for _, s := range right {
		m[s] = true
	}
	ret := make([]string, 0)
	for s := range m {
		ret = append(ret, s)
	}
	return ret
}

func intersectSlice(left, right []string) []string {
	if len(left) < 1 || len(right) < 1 {
		return left
	}
	m := make(map[string]bool, len(left)+len(right))
	for _, s := range left {
		m[s] = true
	}
	ret := make([]string, 0)
	for _, s := range right {
		if _, ok := m[s]; ok {
			ret = append(ret, s)
		}
	}
	return ret
}

/*
DNF means disjunctive normal form, for example (a and b) or (c and d) or (e and f)
if we have a DNF filter, for example (c1=1 and c2=1) or (c1=2 and c2=2)
we can have extra filter: (c1=1 or c1=2) and (c2=1 or c2=2), which can be pushed down to optimize join

checkDNF scan the expr and return all groups of cond
for example (c1=1 and c2=1) or (c1=2 and c3=2), c1 is a group because it appears in all disjunctives
and c2,c3 is not a group

walkThroughDNF accept a keyword string, walk through the expr,
and extract all the conds which contains the keyword
*/
func checkDNF(expr *plan.Expr) []string {
	var ret []string
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_F:
		if exprImpl.F.Func.ObjName == "or" {
			left := checkDNF(exprImpl.F.Args[0])
			right := checkDNF(exprImpl.F.Args[1])
			return intersectSlice(left, right)
		}
		for _, arg := range exprImpl.F.Args {
			ret = unionSlice(ret, checkDNF(arg))
		}
		return ret

	case *plan.Expr_Col:
		ret = append(ret, exprImpl.Col.ColRefString())
	}
	return ret
}

func walkThroughDNF(ctx context.Context, expr *plan.Expr, keywords string) *plan.Expr {
	var retExpr *plan.Expr
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_F:
		if exprImpl.F.Func.ObjName == "or" {
			left := walkThroughDNF(ctx, exprImpl.F.Args[0], keywords)
			right := walkThroughDNF(ctx, exprImpl.F.Args[1], keywords)
			if left != nil && right != nil {
				retExpr, _ = BindFuncExprImplByPlanExpr(ctx, "or", []*plan.Expr{left, right})
				return retExpr
			}
		} else if exprImpl.F.Func.ObjName == "and" {
			left := walkThroughDNF(ctx, exprImpl.F.Args[0], keywords)
			right := walkThroughDNF(ctx, exprImpl.F.Args[1], keywords)
			if left == nil {
				return right
			} else if right == nil {
				return left
			} else {
				retExpr, _ = BindFuncExprImplByPlanExpr(ctx, "and", []*plan.Expr{left, right})
				return retExpr
			}
		} else {
			for _, arg := range exprImpl.F.Args {
				if walkThroughDNF(ctx, arg, keywords) == nil {
					return nil
				}
			}
			return expr
		}

	case *plan.Expr_Col:
		if exprImpl.Col.ColRefString() == keywords {
			return expr
		} else {
			return nil
		}
	}
	return expr
}

// deduction of new predicates for join on list. for example join on a=b and b=c, then a=c can be deduced
func deduceNewOnList(onList []*plan.Expr) []*plan.Expr {
	var newPreds []*plan.Expr
	lenOnlist := len(onList)
	for i := range onList {
		ok1, col1, col2 := checkStrictJoinPred(onList[i])
		if !ok1 {
			continue
		}
		for j := i + 1; j < lenOnlist; j++ {
			ok2, col3, col4 := checkStrictJoinPred(onList[j])
			if ok2 {
				ok, newPred := deduceTranstivity(onList[i], col1, col2, col3, col4)
				if ok {
					newPreds = append(newPreds, newPred)
				}
			}
		}
	}
	return newPreds
}

// deduction of new predicates. for example join on a=b where b=1, then a=1 can be deduced
func deduceNewFilterList(filters, onList []*plan.Expr) []*plan.Expr {
	var newFilters []*plan.Expr
	for _, onPred := range onList {
		ret, col1, col2 := checkStrictJoinPred(onPred)
		if !ret {
			continue
		}
		for _, filter := range filters {
			col := extractColRefInFilter(filter)
			if col != nil {
				newExpr := DeepCopyExpr(filter)
				if substituteMatchColumn(newExpr, col1, col2) {
					newFilters = append(newFilters, newExpr)
				}
			}
		}
	}
	return newFilters
}

func extractColRefAndLiteralsInFilter(expr *plan.Expr) (col *ColRef, litType types.T, literals []*Const, colFnName string, hasDynamicParam bool) {
	fn := expr.GetF()
	if fn == nil || len(fn.Args) == 0 {
		return
	}
	for i := range fn.Args {
		if containsDynamicParam(fn.Args[i]) {
			hasDynamicParam = true
			break
		}
	}

	col = fn.Args[0].GetCol()
	if col == nil {
		if fn0 := fn.Args[0].GetF(); fn0 != nil {
			switch fn0.Func.ObjName {
			case "year":
				colFnName = "year"
				col = fn0.Args[0].GetCol()
			}
		}
	}
	if col == nil {
		return
	}

	switch fn.Func.ObjName {
	case "=", ">", "<", ">=", "<=":
		lit := fn.Args[1].GetLit()
		if lit == nil {
			return
		}
		litType = types.T(fn.Args[0].Typ.Id)
		literals = []*Const{lit}

	case "between":
		litType = types.T(fn.Args[0].Typ.Id)
		literals = []*Const{fn.Args[1].GetLit(), fn.Args[2].GetLit()}
	}

	return
}

// extractColRefInFilter extracts a unique column reference from an expression.
// Used for predicate deduction, where filters must contain only one column reference.
//
// This function implements unified logic for extracting column references:
//   - For column expressions: returns the column reference directly
//   - For function expressions:
//   - The first argument MUST contain a column reference (otherwise returns nil)
//   - All other arguments must satisfy one of the following:
//     1. Not contain any column references (i.e., literals/constants), OR
//     2. Contain the same column reference as the first argument
//
// This unified approach works for all function types:
//   - Comparison operators (=, >, <, >=, <=, between, in, etc.):
//   - col = 1 → returns col (literal is allowed)
//   - col = trim(col) → returns col (same column in function is allowed)
//   - col = col2 → returns nil (different column is rejected)
//   - func(col) > 2 → returns col (nested function calls are supported recursively)
//   - Logical operators (and, or, etc.):
//   - and(col, col) → returns col (same column in all args)
//   - and(col, col2) → returns nil (different columns are rejected)
//   - and(col, 1) → returns col (literal is allowed, though may be semantically invalid)
//   - Cast functions:
//   - cast(col, type) → returns col (type argument is literal)
//
// Returns the column reference if the expression contains exactly one unique column reference,
// nil otherwise.
func extractColRefInFilter(expr *plan.Expr) *ColRef {
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_Col:
		return exprImpl.Col
	case *plan.Expr_F:
		args := exprImpl.F.Args
		if len(args) == 0 {
			return nil
		}

		// Extract column reference from the first argument
		col := extractColRefInFilter(args[0])
		if col == nil {
			return nil
		}

		// A nil extraction can also mean multiple columns or an unsupported
		// expression, not just a constant. Check the entire remaining subtree.
		allowed := map[[2]int32]bool{{col.RelPos, col.ColPos}: true}
		for _, arg := range args[1:] {
			// Prepared IN keeps its parameters in a list until execution.
			// Column-bearing lists cannot be rewritten by substituteMatchColumn.
			if list := arg.GetList(); list != nil && len(list.List) > 0 && isRuntimeConstExpr(arg) {
				continue
			}
			if !exprColRefsSubsetOf(arg, allowed) {
				return nil
			}
		}

		return col
	}
	return nil
}

// for col1=col2 and col3 = col4, trying to deduce new pred
// for example , if col1 and col3 are the same, then we can deduce that col2=col4
func deduceTranstivity(expr *plan.Expr, col1, col2, col3, col4 *ColRef) (bool, *plan.Expr) {
	if col1.ColRefString() == col3.ColRefString() ||
		col1.ColRefString() == col4.ColRefString() ||
		col2.ColRefString() == col3.ColRefString() ||
		col2.ColRefString() == col4.ColRefString() {
		retExpr := DeepCopyExpr(expr)
		substituteMatchColumn(retExpr, col3, col4)
		return true, retExpr
	}
	return false, nil
}

// if match col1 in expr, substitute it to col2. and othterwise
func substituteMatchColumn(expr *plan.Expr, onPredCol1, onPredCol2 *ColRef) bool {
	var ret bool
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_Col:
		colName := exprImpl.Col.ColRefString()
		if colName == onPredCol1.ColRefString() {
			exprImpl.Col.RelPos = onPredCol2.RelPos
			exprImpl.Col.ColPos = onPredCol2.ColPos
			exprImpl.Col.Name = onPredCol2.Name
			return true
		} else if colName == onPredCol2.ColRefString() {
			exprImpl.Col.RelPos = onPredCol1.RelPos
			exprImpl.Col.ColPos = onPredCol1.ColPos
			exprImpl.Col.Name = onPredCol1.Name
			return true
		}
	case *plan.Expr_F:
		for _, arg := range exprImpl.F.Args {
			if substituteMatchColumn(arg, onPredCol1, onPredCol2) {
				ret = true
			}
		}
	}
	return ret
}

func checkStrictJoinPred(onPred *plan.Expr) (bool, *ColRef, *ColRef) {
	//onPred must be equality, children must be column name
	switch onPredImpl := onPred.Expr.(type) {
	case *plan.Expr_F:
		if onPredImpl.F.Func.ObjName != "=" {
			return false, nil, nil
		}
		args := onPredImpl.F.Args
		var col1, col2 *ColRef
		switch child1 := args[0].Expr.(type) {
		case *plan.Expr_Col:
			col1 = child1.Col
		}
		switch child2 := args[1].Expr.(type) {
		case *plan.Expr_Col:
			col2 = child2.Col
		}
		if col1 != nil && col2 != nil {
			return true, col1, col2
		}
	}
	return false, nil, nil
}

func splitPlanConjunctions(exprList []*plan.Expr) []*plan.Expr {
	var exprs []*plan.Expr
	for _, expr := range exprList {
		exprs = append(exprs, splitPlanConjunction(expr)...)
	}
	return exprs
}

func splitPlanConjunction(expr *plan.Expr) []*plan.Expr {
	var exprs []*plan.Expr
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_F:
		if exprImpl.F.Func.ObjName == "and" {
			exprs = append(exprs, splitPlanConjunction(exprImpl.F.Args[0])...)
			exprs = append(exprs, splitPlanConjunction(exprImpl.F.Args[1])...)
		} else {
			exprs = append(exprs, expr)
		}

	default:
		exprs = append(exprs, expr)
	}

	return exprs
}

func combinePlanConjunction(ctx context.Context, exprs []*plan.Expr) (expr *plan.Expr, err error) {
	expr = exprs[0]

	for i := 1; i < len(exprs); i++ {
		expr, err = BindFuncExprImplByPlanExpr(ctx, "and", []*plan.Expr{expr, exprs[i]})

		if err != nil {
			break
		}
	}

	return
}

func rejectsNull(filter *plan.Expr, proc *process.Process) bool {
	if filter.GetF() != nil && filter.GetF().Func.ObjName == "in" && filter.GetF().Args[0].GetCol() != nil {
		return true // in is always null rejecting
	}

	return filterFoldsToFalseOrNull(replaceColRefWithNull(DeepCopyExpr(filter)), proc)
}

func filterFoldsToFalseOrNull(filter *plan.Expr, proc *process.Process) bool {
	filter, err := ConstantFold(batch.EmptyForConstFoldBatch, filter, proc, false, true)
	if err != nil {
		return false
	}

	if f, ok := filter.Expr.(*plan.Expr_Lit); ok {
		if f.Lit.Isnull {
			return true
		}

		if fbool, ok := f.Lit.Value.(*plan.Literal_Bval); ok {
			return !fbool.Bval
		}
	}

	return false
}

func replaceColRefWithNull(expr *plan.Expr) *plan.Expr {
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_Col:
		expr = &plan.Expr{
			Typ: expr.Typ,
			Expr: &plan.Expr_Lit{
				Lit: &plan.Literal{
					Isnull: true,
				},
			},
		}

	case *plan.Expr_F:
		for i, arg := range exprImpl.F.Args {
			exprImpl.F.Args[i] = replaceColRefWithNull(arg)
		}
	}

	return expr
}

func increaseRefCnt(expr *plan.Expr, inc int, colRefCnt map[[2]int32]int) {
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_Col:
		colRefCnt[[2]int32{exprImpl.Col.RelPos, exprImpl.Col.ColPos}] += inc

	case *plan.Expr_F:
		for _, arg := range exprImpl.F.Args {
			increaseRefCnt(arg, inc, colRefCnt)
		}
	case *plan.Expr_List:
		for _, arg := range exprImpl.List.List {
			increaseRefCnt(arg, inc, colRefCnt)
		}
	case *plan.Expr_W:
		increaseRefCnt(exprImpl.W.WindowFunc, inc, colRefCnt)
		//for _, arg := range exprImpl.W.PartitionBy {
		//	increaseRefCnt(arg, inc, colRefCnt)
		//}
		for _, order := range exprImpl.W.OrderBy {
			increaseRefCnt(order.Expr, inc, colRefCnt)
		}
	}
}

func getHyperEdgeFromExpr(expr *plan.Expr, leafByTag map[int32]int32, hyperEdge map[int32]bool) {
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_Col:
		hyperEdge[leafByTag[exprImpl.Col.RelPos]] = true

	case *plan.Expr_F:
		for _, arg := range exprImpl.F.Args {
			getHyperEdgeFromExpr(arg, leafByTag, hyperEdge)
		}
	}
}

func getNumOfCharacters(str string) int {
	strRune := []rune(str)
	return len(strRune)
}

func getUnionSelects(ctx context.Context, stmt *tree.UnionClause, selects *[]tree.Statement, unionTypes *[]plan.Node_NodeType) error {
	switch leftStmt := stmt.Left.(type) {
	case *tree.UnionClause:
		err := getUnionSelects(ctx, leftStmt, selects, unionTypes)
		if err != nil {
			return err
		}
	case *tree.SelectClause:
		*selects = append(*selects, leftStmt)
	case *tree.ValuesClause:
		*selects = append(*selects, leftStmt)
	case *tree.ParenSelect:
		*selects = append(*selects, leftStmt.Select)
	default:
		return moerr.NewParseErrorf(ctx, "unexpected statement in union: '%v'", tree.String(leftStmt, dialect.MYSQL))
	}

	// right is not UNION always
	switch rightStmt := stmt.Right.(type) {
	case *tree.SelectClause:
		*selects = append(*selects, rightStmt)
	case *tree.ValuesClause:
		*selects = append(*selects, rightStmt)
	case *tree.ParenSelect:
		*selects = append(*selects, rightStmt.Select)
	default:
		return moerr.NewParseErrorf(ctx, "unexpected statement in union2: '%v'", tree.String(rightStmt, dialect.MYSQL))
	}

	switch stmt.Type {
	case tree.UNION:
		if stmt.All {
			*unionTypes = append(*unionTypes, plan.Node_UNION_ALL)
		} else {
			*unionTypes = append(*unionTypes, plan.Node_UNION)
		}
	case tree.INTERSECT:
		if stmt.All {
			*unionTypes = append(*unionTypes, plan.Node_INTERSECT_ALL)
		} else {
			*unionTypes = append(*unionTypes, plan.Node_INTERSECT)
		}
	case tree.EXCEPT, tree.UT_MINUS:
		if stmt.All {
			if stmt.Type == tree.UT_MINUS {
				return moerr.NewNYI(ctx, "EXCEPT/MINUS ALL clause")
			}
			*unionTypes = append(*unionTypes, plan.Node_MINUS_ALL)
		} else {
			*unionTypes = append(*unionTypes, plan.Node_MINUS)
		}
	}
	return nil
}

// ColRefColumnName removes the exact scan qualifier when available. Legacy
// plans without that identity retain their historical one-dot representation.
func ColRefColumnName(col *plan.ColRef) string {
	if col.TblName != "" && strings.HasPrefix(col.Name, col.TblName+".") {
		return col.Name[len(col.TblName)+1:]
	}
	return col.Name[strings.IndexByte(col.Name, '.')+1:]
}

func GetColumnMapByExpr(expr *plan.Expr, tableDef *plan.TableDef, columnMap map[int]int) {
	if expr == nil {
		return
	}
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_F:
		for _, arg := range exprImpl.F.Args {
			GetColumnMapByExpr(arg, tableDef, columnMap)
		}

	case *plan.Expr_Col:
		idx := exprImpl.Col.ColPos
		colName := ColRefColumnName(exprImpl.Col)
		colIdx := tableDef.Name2ColIndex[colName]
		seqnum := int(colIdx) // for extenal scan case, tableDef has only Name2ColIndex, no Cols, leave seqnum as colIdx
		if len(tableDef.Cols) > 0 {
			seqnum = int(tableDef.Cols[colIdx].Seqnum)
		}
		columnMap[int(idx)] = seqnum
	}
}

func GetColumnMapByExprs(exprs []*plan.Expr, tableDef *plan.TableDef, columnMap map[int]int) {
	for _, expr := range exprs {
		GetColumnMapByExpr(expr, tableDef, columnMap)
	}
}

func GetColumnsByExpr(
	expr *plan.Expr,
	tableDef *plan.TableDef,
) (columnMap map[int]int, defColumns, exprColumns []int, maxCol int) {
	columnMap = make(map[int]int)
	// key = expr's ColPos,  value = tableDef's ColPos
	GetColumnMapByExpr(expr, tableDef, columnMap)

	if len(columnMap) == 0 {
		return
	}

	defColumns = make([]int, len(columnMap))
	exprColumns = make([]int, len(columnMap))

	// k: col pos in expr
	// v: col pos in def
	i := 0
	for k, v := range columnMap {
		if v > maxCol {
			maxCol = v
		}
		exprColumns[i] = k
		defColumns[i] = v
		i = i + 1
	}
	return
}

func EvalFilterExpr(ctx context.Context, expr *plan.Expr, bat *batch.Batch, proc *process.Process) (bool, error) {
	if len(bat.Vecs) == 0 { //that's constant expr
		e, err := ConstantFold(bat, expr, proc, false, true)
		if err != nil {
			return false, err
		}

		if cExpr, ok := e.Expr.(*plan.Expr_Lit); ok {
			if bVal, bOk := cExpr.Lit.Value.(*plan.Literal_Bval); bOk {
				return bVal.Bval, nil
			}
		}
		return false, moerr.NewInternalError(ctx, "cannot eval filter expr")
	} else {
		executor, err := colexec.NewExpressionExecutor(proc, expr)
		if err != nil {
			return false, err
		}
		defer executor.Free()

		vec, err := executor.Eval(proc, []*batch.Batch{bat}, nil)
		if err != nil {
			return false, err
		}
		if vec.GetType().Oid != types.T_bool {
			return false, moerr.NewInternalError(ctx, "cannot eval filter expr")
		}
		cols := vector.MustFixedColWithTypeCheck[bool](vec)
		for _, isNeed := range cols {
			if isNeed {
				return true, nil
			}
		}
		return false, nil
	}
}

func exchangeVectors(datas [][2]any, depth int, tmpResult []any, result *[]*vector.Vector, mp *mpool.MPool) {
	for i := 0; i < len(datas[depth]); i++ {
		tmpResult[depth] = datas[depth][i]
		if depth != len(datas)-1 {
			exchangeVectors(datas, depth+1, tmpResult, result, mp)
		} else {
			for j, val := range tmpResult {
				vector.AppendAny((*result)[j], val, false, mp)
			}
		}
	}
}

func BuildVectorsByData(datas [][2]any, dataTypes []uint8, mp *mpool.MPool) []*vector.Vector {
	vectors := make([]*vector.Vector, len(dataTypes))
	for i, typ := range dataTypes {
		vectors[i] = vector.NewVec(types.T(typ).ToType())
	}

	tmpResult := make([]any, len(datas))
	exchangeVectors(datas, 0, tmpResult, &vectors, mp)

	return vectors
}

func ExprIsZonemappable(ctx context.Context, expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_F:
		if exprImpl.F == nil || exprImpl.F.Func == nil {
			return false
		}
		f, exists := function.GetFunctionByIdWithoutError(exprImpl.F.Func.GetObj())
		if !exists || f.CannotFold() || f.HasRowScopedDiagnostics() || function.MayWarnOnIntegerCast(exprImpl.F) {
			return false
		}
		isConst := true
		for _, arg := range exprImpl.F.Args {
			if isRuntimeConstExpr(arg) {
				continue
			} else {
				isConst = false
			}
			isZonemappable := ExprIsZonemappable(ctx, arg)
			if !isZonemappable {
				return false
			}
		}
		if isConst {
			return true
		}

		if exprImpl.F.Func.ObjName == "cast" {
			switch exprImpl.F.Args[0].Typ.Id {
			case int32(types.T_date), int32(types.T_time), int32(types.T_datetime), int32(types.T_timestamp), int32(types.T_year):
				if exprImpl.F.Args[1].Typ.Id == int32(types.T_timestamp) {
					//this cast is monotonic, can safely pushdown to block filters
					return true
				}
			}
		}

		isZonemappable, _ := function.GetFunctionIsZonemappableById(ctx, exprImpl.F.Func.GetObj())
		if !isZonemappable {
			return false
		}

		return true
	case *plan.Expr_List:
		if exprImpl.List == nil {
			return false
		}
		for _, item := range exprImpl.List.List {
			if !ExprIsZonemappable(ctx, item) {
				return false
			}
		}
		return true
	default:
		return true
	}
}

func GetSortOrderByName(tableDef *plan.TableDef, colName string) int {
	if tableDef.ClusterBy != nil {
		return util.GetClusterByColumnOrder(tableDef.ClusterBy.Name, colName)
	}

	if tableDef.Pkey == nil {
		// view has no pk
		logutil.Warn("GetSortOrderByName table has no PK",
			zap.String("dbName", tableDef.DbName),
			zap.String("tableName", tableDef.Name),
			zap.String("relKind", tableDef.TableType))
		return -1
	}

	if catalog.IsFakePkName(tableDef.Pkey.PkeyColName) {
		return -1
	}

	if colName == tableDef.Pkey.PkeyColName {
		return 0
	}
	pkNames := tableDef.Pkey.Names
	for i := range pkNames {
		if pkNames[i] == colName {
			return i
		}
	}
	return -1
}

func GetSortOrder(tableDef *plan.TableDef, colPos int32) int {
	colName := tableDef.Cols[colPos].Name
	return GetSortOrderByName(tableDef, colName)
}

func checkOp(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	if expr.GetCol() != nil || expr.GetLit() != nil {
		return true
	}

	fn := expr.GetF()
	if fn == nil {
		return false
	}

	switch fn.Func.ObjName {
	case "+", "-":
		for _, childExpr := range fn.Args {
			if !checkOp(childExpr) {
				return false
			}
		}
	default:
		return false
	}

	return true
}

func getColRefCnt(expr *plan.Expr) int {
	if expr == nil {
		return 0
	}

	if colRef := expr.GetCol(); colRef != nil {
		return 1
	}

	if fn := expr.GetF(); fn != nil {
		cnt := 0
		for _, arg := range fn.Args {
			cnt += getColRefCnt(arg)
		}
		return cnt
	}

	return 0
}

func canTranspose(expr *plan.Expr) (can bool, leftCnt int, rightCnt int) {
	fn := expr.GetF()
	if fn == nil {
		return false, 0, 0
	}

	switch fn.Func.ObjName {
	case "=":
		if len(fn.Args) != 2 {
			return false, 0, 0
		}

		left, right := fn.Args[0], fn.Args[1]

		if !checkOp(left) || !checkOp(right) {
			return false, 0, 0
		}

		leftCnt = getColRefCnt(left)
		rightCnt = getColRefCnt(right)
		if !((leftCnt == 1 && rightCnt == 0) || (leftCnt == 0 && rightCnt == 1)) {
			return false, 0, 0
		}

	default:
		return false, 0, 0
	}

	return true, leftCnt, rightCnt
}

func getPath(expr *plan.Expr) []int {
	if expr == nil {
		return nil
	}

	if expr.GetCol() != nil {
		return []int{}
	}

	fn := expr.GetF()
	if fn == nil {
		return nil
	}

	if colPath := getPath(fn.Args[0]); colPath != nil {
		return append([]int{0}, colPath...)
	}

	if colPath := getPath(fn.Args[1]); colPath != nil {
		return append([]int{1}, colPath...)
	}

	return nil
}

func ConstantTranspose(expr *plan.Expr, proc *process.Process) (*plan.Expr, error) {
	can, leftCnt, rightCnt := canTranspose(expr)
	if !can {
		return expr, nil
	}

	if leftCnt == 0 && rightCnt == 1 {
		fn := expr.GetF()
		left, right := fn.Args[0], fn.Args[1]
		exchangedExpr, err := BindFuncExprImplByPlanExpr(proc.Ctx, fn.Func.ObjName, []*plan.Expr{right, left})
		if err != nil {
			return nil, err
		}
		expr = exchangedExpr
	}

	fn := expr.GetF()
	curLeft, curRight := fn.Args[0], fn.Args[1]

	colPath := getPath(curLeft)
	if colPath == nil {
		return expr, nil
	}

	for _, direction := range colPath {
		f := curLeft.GetF()
		if f == nil {
			break
		}

		var colSide, constSide *plan.Expr
		if direction == 0 {
			colSide = f.Args[0]
			constSide = f.Args[1]
		} else {
			colSide = f.Args[1]
			constSide = f.Args[0]
		}

		switch f.Func.ObjName {
		case "+":
			newRight, err := BindFuncExprImplByPlanExpr(proc.Ctx, "-", []*plan.Expr{curRight, constSide})
			if err != nil {
				return nil, err
			}
			curLeft = colSide
			curRight = newRight

		case "-":
			if direction == 0 {
				// col - const = right    →    col = right + const
				newRight, err := BindFuncExprImplByPlanExpr(proc.Ctx, "+", []*plan.Expr{curRight, constSide})
				if err != nil {
					return nil, err
				}
				curLeft = colSide
				curRight = newRight
			} else {
				// const - col = right    →    col = const - right
				newRight, err := BindFuncExprImplByPlanExpr(proc.Ctx, "-", []*plan.Expr{constSide, curRight})
				if err != nil {
					return nil, err
				}
				curLeft = colSide
				curRight = newRight
			}
		}
	}
	newExpr, err := BindFuncExprImplByPlanExpr(proc.Ctx, fn.Func.ObjName, []*plan.Expr{curLeft, curRight})
	if err != nil {
		return nil, err
	}

	return newExpr, nil
}

func ConstantFold(bat *batch.Batch, expr *plan.Expr, proc *process.Process, varAndParamIsConst bool, foldInExpr bool) (*plan.Expr, error) {
	if expr.Typ.Id == int32(types.T_interval) {
		panic(moerr.NewInternalError(proc.Ctx, "not supported type INTERVAL"))
	}

	// If it is Expr_List, perform constant folding on its elements
	if elist := expr.GetList(); elist != nil {
		exprList := elist.List
		cannotFold := false
		for i := range exprList {
			foldExpr, err := ConstantFold(bat, exprList[i], proc, varAndParamIsConst, foldInExpr)
			if err != nil {
				return nil, err
			}
			exprList[i] = foldExpr
			if foldExpr.GetLit() == nil {
				cannotFold = true
			}
		}

		if cannotFold || !foldInExpr {
			return expr, nil
		}

		vec, err := colexec.GenerateConstListExpressionExecutor(proc, exprList)
		if err != nil {
			return nil, err
		}
		defer vec.Free(proc.Mp())

		// Nullable IN-lists must keep their null bitmap aligned with values.
		if !vec.IsConstNull() && !vec.GetNulls().Any() {
			vec.InplaceSortAndCompact()
		}
		sanitizeNativeVectorCollation(vec)
		data, err := vec.MarshalBinary()
		if err != nil {
			return nil, err
		}

		return &plan.Expr{
			Typ: expr.Typ,
			Expr: &plan.Expr_Vec{
				Vec: &plan.LiteralVec{
					Len:  int32(vec.Length()),
					Data: data,
				},
			},
		}, nil
	}

	fn := expr.GetF()
	if fn == nil || proc == nil {
		return expr, nil
	}

	overloadID := fn.Func.GetObj()
	f, err := function.GetFunctionById(proc.Ctx, overloadID)
	if err != nil {
		return nil, err
	}
	if f.CannotFold() {
		return expr, nil
	}
	if f.IsRealTimeRelated() && !varAndParamIsConst {
		return expr, nil
	}
	isVec := false
	for i := range fn.Args {
		foldExpr, errFold := ConstantFold(bat, fn.Args[i], proc, varAndParamIsConst, foldInExpr)
		if errFold != nil {
			return nil, errFold
		}
		fn.Args[i] = foldExpr
		isVec = isVec || foldExpr.GetVec() != nil
	}
	if f.IsAgg() || f.IsWin() {
		return expr, nil
	}
	if !rule.IsConstant(expr, varAndParamIsConst) {
		return expr, nil
	}

	// Skip constant folding for division/modulo by zero.
	// This allows runtime to check sql_mode and statement type for proper error handling.
	if rule.IsDivisionByZeroConstant(fn) {
		return expr, nil
	}

	vec, free, warned, err := rule.EvaluateConstantExpression(proc, expr, bat)
	if err != nil {
		return nil, err
	}
	defer free()
	if warned {
		return expr, nil
	}

	if isVec {
		sanitizeNativeVectorCollation(vec)
		data, err := vec.MarshalBinary()
		if err != nil {
			return expr, nil
		}

		return &plan.Expr{
			Typ: plan.Type{Id: int32(vec.GetType().Oid), Scale: vec.GetType().Scale, Width: vec.GetType().Width},
			Expr: &plan.Expr_Vec{
				Vec: &plan.LiteralVec{
					Len:  int32(vec.Length()),
					Data: data,
				},
			},
		}, nil
	}
	c := rule.GetConstantValue(vec, false, 0)
	if c == nil {
		return expr, nil
	}
	ec := &plan.Expr_Lit{
		Lit: c,
	}
	expr.Expr = ec
	return expr, nil
}

func (builder *QueryBuilder) unwindTupleComparison(nonEqOp, op string, leftExprs, rightExprs []*plan.Expr, idx int, ctx *BindContext) (*plan.Expr, error) {
	if idx == len(leftExprs)-1 {
		return builder.bindSubqueryComparison(op, leftExprs[idx], rightExprs[idx], ctx)
	}

	expr, err := builder.bindSubqueryComparison(nonEqOp, DeepCopyExpr(leftExprs[idx]), DeepCopyExpr(rightExprs[idx]), ctx)
	if err != nil {
		return nil, err
	}

	eqExpr, err := builder.bindSubqueryComparison("=", leftExprs[idx], rightExprs[idx], ctx)
	if err != nil {
		return nil, err
	}

	tailExpr, err := builder.unwindTupleComparison(nonEqOp, op, leftExprs, rightExprs, idx+1, ctx)
	if err != nil {
		return nil, err
	}

	tailExpr, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "and", []*plan.Expr{eqExpr, tailExpr})
	if err != nil {
		return nil, err
	}

	return BindFuncExprImplByPlanExpr(builder.GetContext(), "or", []*plan.Expr{expr, tailExpr})
}

// decimalLiteralCoefficient returns the exact integer coefficient. A cast
// whose source and target scales differ is not a literal value proof.
func decimalLiteralCoefficient(expr *plan.Expr) (types.Decimal256, bool) {
	if expr == nil || !types.T(expr.Typ.Id).IsDecimal() {
		return types.Decimal256{}, false
	}
	source := expr
	if fn := expr.GetF(); fn != nil {
		if fn.Func == nil || fn.Func.ObjName != "cast" || len(fn.Args) == 0 || fn.Args[0] == nil {
			return types.Decimal256{}, false
		}
		source = fn.Args[0]
		if types.T(source.Typ.Id).IsDecimal() && source.Typ.Scale != expr.Typ.Scale {
			return types.Decimal256{}, false
		}
	}
	lit := source.GetLit()
	if lit == nil || lit.Isnull || lit.IsBin {
		return types.Decimal256{}, false
	}
	var coefficient types.Decimal256
	switch value := lit.Value.(type) {
	case *plan.Literal_Decimal64Val:
		if value.Decimal64Val == nil || types.T(source.Typ.Id) != types.T_decimal64 {
			return types.Decimal256{}, false
		}
		coefficient = types.Decimal256FromInt64(value.Decimal64Val.A)
	case *plan.Literal_Decimal128Val:
		if value.Decimal128Val == nil || types.T(source.Typ.Id) != types.T_decimal128 {
			return types.Decimal256{}, false
		}
		coefficient = types.Decimal256FromDecimal128(types.Decimal128{
			B0_63: uint64(value.Decimal128Val.A), B64_127: uint64(value.Decimal128Val.B),
		})
	case *plan.Literal_Sval:
		if source == expr && types.T(expr.Typ.Id) != types.T_decimal256 {
			return types.Decimal256{}, false
		}
		if !isPlainDecimalLiteral(value.Sval) {
			return types.Decimal256{}, false
		}
		var scale int32
		var err error
		coefficient, scale, err = types.Parse256(value.Sval)
		if err != nil || scale != expr.Typ.Scale {
			return types.Decimal256{}, false
		}
		if source != expr {
			switch types.T(expr.Typ.Id) {
			case types.T_decimal64:
				parsed, parseErr := types.ParseDecimal64(value.Sval, expr.Typ.Width, expr.Typ.Scale)
				if parseErr != nil || types.Decimal256FromInt64(int64(parsed)) != coefficient {
					return types.Decimal256{}, false
				}
			case types.T_decimal128:
				parsed, parseErr := types.ParseDecimal128(value.Sval, expr.Typ.Width, expr.Typ.Scale)
				if parseErr != nil || types.Decimal256FromDecimal128(parsed) != coefficient {
					return types.Decimal256{}, false
				}
			case types.T_decimal256:
				parsed, parseErr := types.ParseDecimal256(value.Sval, expr.Typ.Width, expr.Typ.Scale)
				if parseErr != nil || parsed != coefficient {
					return types.Decimal256{}, false
				}
			default:
				return types.Decimal256{}, false
			}
		}
	default:
		return types.Decimal256{}, false
	}
	// A failed cast is observable even when no stored column value can equal
	// its mathematical value. Prove the cast itself cannot overflow before
	// replacing a comparison by a constant.
	if source != expr && (expr.Typ.Scale < 0 || expr.Typ.Scale > expr.Typ.Width ||
		!decimal256FitsPrecision(coefficient, expr.Typ.Width)) {
		return types.Decimal256{}, false
	}
	return coefficient, true
}

// The execution cast parser has broader and different syntax from Parse256.
// Accept only the common, unambiguous decimal-literal grammar for proofs.
func isPlainDecimalLiteral(s string) bool {
	if len(s) == 0 {
		return false
	}
	start := 0
	if s[0] == '-' {
		start++
	}
	if start == len(s) {
		return false
	}
	dot := false
	digits := 0
	for i := start; i < len(s); i++ {
		switch {
		case s[i] >= '0' && s[i] <= '9':
			digits++
		case s[i] == '.' && !dot && digits > 0 && i+1 < len(s):
			dot = true
		default:
			return false
		}
	}
	return digits > 0
}

func decimal256TrailingZerosStatus(value types.Decimal256, digits int32) (bool, bool) {
	if digits <= 0 {
		return false, true
	}
	if digits > 76 {
		return decimal256IsZero(value), true
	}
	divisor, ok := decimal256PowerOfTen(digits)
	if !ok {
		return false, false
	}
	if value.Sign() {
		value = value.Minus()
		if value.Sign() {
			return false, false
		}
	}
	remainder, err := value.Mod256(divisor)
	return err == nil && decimal256IsZero(remainder), err == nil
}

func decimal256PowerOfTen(power int32) (types.Decimal256, bool) {
	if power < 0 || power > 76 {
		return types.Decimal256{}, false
	}
	result := types.Decimal256{B0_63: 1}
	for power >= 19 {
		next, err := result.Mul256(types.Decimal256{B0_63: types.Pow10[19]})
		if err != nil {
			return types.Decimal256{}, false
		}
		result = next
		power -= 19
	}
	if power > 0 {
		next, err := result.Mul256(types.Decimal256{B0_63: types.Pow10[power]})
		if err != nil {
			return types.Decimal256{}, false
		}
		result = next
	}
	return result, true
}

func decimal256FitsPrecision(value types.Decimal256, width int32) bool {
	if width <= 0 || width > 76 {
		return false
	}
	if value.Sign() {
		value = value.Minus()
		if value.Sign() {
			return false
		}
	}
	limit, ok := decimal256PowerOfTen(width)
	return ok && value.Less(limit)
}

func decimal256IsZero(value types.Decimal256) bool {
	return value.B0_63 == 0 && value.B64_127 == 0 &&
		value.B128_191 == 0 && value.B192_255 == 0
}

// integerDomainContains checks whether conversion preserves every source value.
func integerDomainContains(target, source types.T) bool {
	sw, ss, sok := integerTypeWidth(source)
	tw, ts, tok := integerTypeWidth(target)
	return sok && tok && (ss == ts && sw <= tw || !ss && ts && sw < tw)
}

// losslessIntegerCastInput proves that every cast in a chain preserves the
// full domain of its original integer input, including round-trip casts.
func losslessIntegerCastInput(expr *plan.Expr) (*plan.Expr, bool) {
	var targets []types.T
	current := expr
	for current != nil {
		fn := current.GetF()
		if fn == nil || fn.Func == nil || fn.Func.ObjName != "cast" {
			break
		}
		id, _ := function.DecodeOverloadID(fn.Func.Obj)
		if id != function.CAST || len(fn.Args) != 2 || fn.Args[0] == nil || fn.Args[1] == nil ||
			fn.Args[1].GetT() == nil || fn.Args[1].Typ.Id != current.Typ.Id {
			return nil, false
		}
		targets = append(targets, types.T(current.Typ.Id))
		current = fn.Args[0]
	}
	if current == nil || len(targets) == 0 {
		return nil, false
	}
	for _, target := range targets {
		if !integerDomainContains(target, types.T(current.Typ.Id)) {
			return nil, false
		}
	}
	return current, true
}

// decimalDomainContains proves that every source value can be represented
// exactly by the target, including both fractional and integer digits.
func decimalDomainContains(target, source types.Type) bool {
	if !target.Oid.IsDecimal() || !source.Oid.IsDecimal() ||
		target.Width <= 0 || source.Width <= 0 || target.Scale < 0 || source.Scale < 0 ||
		target.Scale > target.Width || source.Scale > source.Width {
		return false
	}
	return target.Scale >= source.Scale &&
		target.Width-target.Scale >= source.Width-source.Scale
}

// integerConstantFitsDeclaredDecimalDomain reports whether an integer
// constant magnitude stays inside the declared domain of a DECIMAL column.
// Converting an integer to DECIMAL(w,s) multiplies it by 10^s, and the
// strict integer->decimal conversion rejects scaled magnitudes that reach
// 10^w. The col-vs-const comparison rewrite replaces the constant with
// cast(const AS DECIMAL(w,s)); that replacement is only valid while the
// cast cannot raise the range error. A non-positive column width marks a
// synthesized decimal type whose conversion skips the declared-range check,
// so the rewrite remains valid there.
func integerConstantFitsDeclaredDecimalDomain(columnT types.Type, magnitude uint64) bool {
	if columnT.Width <= 0 {
		return true
	}
	intDigits := columnT.Width - columnT.Scale
	if intDigits < 0 {
		intDigits = 0
	}
	if intDigits > 18 {
		// Declared integer digits beyond the int64 range impose no extra
		// constraint on a 64-bit constant.
		return true
	}
	bound := uint64(1)
	for i := int32(0); i < intDigits; i++ {
		bound *= 10
	}
	return magnitude < bound
}

func checkNoNeedCast(constT, columnT types.Type, constExpr *plan.Expr) bool {
	if constExpr.GetP() != nil && columnT.IsNumeric() {
		if columnT.Oid.IsDecimal() {
			return decimalDomainContains(columnT, constT)
		}
		return true
	}

	lit := constExpr.GetLit()
	if lit == nil {
		return false
	}

	//TODO: Check if T_array is required here?
	if constT.Eq(columnT) {
		return true
	}
	switch constT.Oid {
	case types.T_char, types.T_varchar, types.T_text, types.T_datalink:
		switch columnT.Oid {
		case types.T_char, types.T_varchar:
			return constT.Width <= columnT.Width
		case types.T_text, types.T_datalink:
			return true
		default:
			return false
		}

	case types.T_binary, types.T_varbinary, types.T_blob:
		switch columnT.Oid {
		case types.T_binary, types.T_varbinary:
			if constT.Width <= columnT.Width {
				return true
			} else {
				return false
			}
		case types.T_blob:
			return true
		default:
			return false
		}

	case types.T_int8, types.T_int16, types.T_int32, types.T_int64:
		val, valOk := lit.Value.(*plan.Literal_I64Val)
		if !valOk {
			return false
		}
		constVal := val.I64Val
		switch columnT.Oid {
		case types.T_bit:
			return constVal >= 0 && uint64(constVal) <= uint64(1<<columnT.Width-1)
		case types.T_int8:
			return constVal <= int64(math.MaxInt8) && constVal >= int64(math.MinInt8)
		case types.T_int16:
			return constVal <= int64(math.MaxInt16) && constVal >= int64(math.MinInt16)
		case types.T_int32:
			return constVal <= int64(math.MaxInt32) && constVal >= int64(math.MinInt32)
		case types.T_int64:
			return true
		case types.T_uint8:
			return constVal <= math.MaxUint8 && constVal >= 0
		case types.T_uint16:
			return constVal <= math.MaxUint16 && constVal >= 0
		case types.T_uint32:
			return constVal <= math.MaxUint32 && constVal >= 0
		case types.T_uint64:
			return constVal >= 0
		case types.T_float32:
			// float32 has ~7 decimal digits of precision (IEEE 754 single precision: 24 bits mantissa)
			// Safe range: -16777216 to 16777216 (2^24, exact integer representation)
			// For general values, use conservative limit to avoid precision loss
			return constVal <= 16777216 && constVal >= -16777216
		case types.T_float64:
			// float64 has ~15-16 decimal digits of precision (IEEE 754 double precision: 53 bits mantissa)
			// Safe range: -9007199254740992 to 9007199254740992 (2^53, exact integer representation)
			// Use MaxInt32 as conservative limit for practical purposes
			return constVal <= int64(math.MaxInt32) && constVal >= int64(math.MinInt32)
		case types.T_decimal64:
			magnitude := uint64(constVal)
			if constVal < 0 {
				magnitude = -magnitude
			}
			return constVal <= int64(math.MaxInt32) && constVal >= int64(math.MinInt32) &&
				integerConstantFitsDeclaredDecimalDomain(columnT, magnitude)
		default:
			return false
		}

	case types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64:
		val_u, valOk := lit.Value.(*plan.Literal_U64Val)
		if !valOk {
			return false
		}
		constVal := val_u.U64Val
		switch columnT.Oid {
		case types.T_bit:
			return constVal <= uint64(1<<columnT.Width-1)
		case types.T_int8:
			return constVal <= math.MaxInt8
		case types.T_int16:
			return constVal <= math.MaxInt16
		case types.T_int32:
			return constVal <= math.MaxInt32
		case types.T_int64:
			return constVal <= math.MaxInt64
		case types.T_uint8:
			return constVal <= math.MaxUint8
		case types.T_uint16:
			return constVal <= math.MaxUint16
		case types.T_uint32:
			return constVal <= math.MaxUint32
		case types.T_uint64:
			return true
		case types.T_float32:
			// float32 safe range for exact integer representation: 0 to 2^24 (16777216)
			return constVal <= 16777216
		case types.T_float64:
			// float64 safe range for exact integer representation: 0 to 2^53
			// Use MaxUint32 as conservative limit
			return constVal <= math.MaxUint32
		case types.T_decimal64:
			return constVal <= math.MaxInt32 &&
				integerConstantFitsDeclaredDecimalDomain(columnT, constVal)
		default:
			return false
		}

	case types.T_decimal64, types.T_decimal128, types.T_decimal256:
		if columnT.Oid.IsDecimal() {
			return losslessIndexDecimalBound(constExpr, columnT)
		}
		// Allow casting decimal constants to float columns only if precision is acceptable
		// For FLOAT32: only allow if value has <= 7 significant digits
		// For FLOAT64: only allow if value has <= 15 significant digits
		if columnT.Oid == types.T_float32 || columnT.Oid == types.T_float64 {
			// TODO: Add precision check based on decimal value
			// For now, conservatively return false to avoid precision loss
			return false
		}
		return false

	case types.T_float32, types.T_float64:
		// Allow casting float constants to float/decimal columns
		if columnT.Oid == types.T_float32 || columnT.Oid == types.T_float64 {
			return true
		}
		if columnT.Oid == types.T_decimal64 || columnT.Oid == types.T_decimal128 {
			return true
		}
		return false

	case types.T_timestamp:
		if columnT.Oid != types.T_timestamp || lit.Isnull || columnT.Scale < 0 {
			return false
		}
		if constT.Scale <= columnT.Scale {
			return true
		}
		v, ok := lit.Value.(*plan.Literal_Timestampval)
		if !ok {
			return false
		}
		ts := types.Timestamp(v.Timestampval)
		return ts >= 0 && ts.TruncateToScale(columnT.Scale) == ts && ts.TruncateToScaleWithoutRounding(columnT.Scale) == ts

	case types.T_datetime:
		if columnT.Oid != types.T_datetime || lit.Isnull || columnT.Scale < 0 {
			return false
		}
		if constT.Scale <= columnT.Scale {
			return true
		}
		v, ok := lit.Value.(*plan.Literal_Datetimeval)
		if !ok {
			return false
		}
		dt := types.Datetime(v.Datetimeval)
		return dt >= 0 && dt.TruncateToScale(columnT.Scale) == dt && dt.TruncateToScaleWithoutRounding(columnT.Scale) == dt

	default:
		return false
	}

}

// parseHiveOptionKV handles hive_partitioning / hive_partition_columns keys in
// Init*Param. It is defensive against legacy JSON where stripHiveOptionKeys
// (build_ddl.go) had not run; when the param already has values normalized
// during DDL, the legacy option is skipped to avoid case-flip or type drift.
//
// Each key's skip guard MUST inspect only its own field. An earlier version
// coupled the hive_partitioning guard to HivePartitionCols; for legacy option
// orders like "hive_partition_columns=year, hive_partitioning=true" that caused
// hive_partitioning to be silently skipped after cols was populated, leaving
// HivePartitioning=false and the table mis-classified as non-hive.
//
// Returns (handled, err):
//   - (false, nil)  : key is not a hive key; caller should fall through to its own switch
//   - (true, nil)   : key handled (either applied or intentionally skipped)
//   - (true, err)   : key handled but value invalid
func parseHiveOptionKV(param *tree.ExternParam, key, val string) (bool, error) {
	switch key {
	case "hive_partitioning":
		// Guard only on HivePartitioning itself — do NOT consult HivePartitionCols.
		if param.HivePartitioning {
			return true, nil
		}
		v := strings.ToLower(val)
		if v != "true" && v != "false" {
			return true, moerr.NewBadConfigf(param.Ctx, "hive_partitioning must be 'true' or 'false'")
		}
		param.HivePartitioning = (v == "true")
		return true, nil
	case "hive_partition_columns":
		if len(param.HivePartitionCols) > 0 {
			return true, nil
		}
		for _, p := range strings.Split(val, ",") {
			p = strings.TrimSpace(p)
			if p != "" {
				param.HivePartitionCols = append(param.HivePartitionCols, sqlcompat.ToLower(p))
			}
		}
		return true, nil
	}
	return false, nil
}

func validateHiveOptionConsistency(param *tree.ExternParam) error {
	if !param.HivePartitioning && len(param.HivePartitionCols) > 0 {
		return moerr.NewBadConfig(param.Ctx, "hive_partition_columns requires hive_partitioning='true'")
	}
	return nil
}

func InitInfileParam(param *tree.ExternParam) error {
	for i := 0; i < len(param.Option); i += 2 {
		key := strings.ToLower(param.Option[i])
		if handled, err := parseStoredEnumSetOption(param, key, param.Option[i+1]); handled {
			if err != nil {
				return err
			}
			continue
		}
		if handled, err := parseHiveOptionKV(param, key, param.Option[i+1]); handled {
			if err != nil {
				return err
			}
			continue
		}
		switch key {
		case "filepath":
			param.Filepath = param.Option[i+1]
		case "compression":
			param.CompressType = param.Option[i+1]
		case "format":
			format := strings.ToLower(param.Option[i+1])
			if format != tree.CSV && format != tree.JSONLINE && format != tree.PARQUET {
				return moerr.NewBadConfigf(param.Ctx, "the format '%s' is not supported", format)
			}
			param.Format = format
		case "jsondata":
			jsondata := strings.ToLower(param.Option[i+1])
			if jsondata != tree.OBJECT && jsondata != tree.ARRAY {
				return moerr.NewBadConfigf(param.Ctx, "the jsondata '%s' is not supported", jsondata)
			}
			param.JsonData = jsondata
			param.Format = tree.JSONLINE
		case JSONBinaryOptionKey:
			// Validated after all format options have been read.
		case ExternalWriteFilePatternKey, CSVCommentKey:
			// write_file_pattern is write-only; comment is read at parse time. Both
			// are kept in Option and consumed elsewhere, ignored here.
		default:
			return moerr.NewBadConfigf(param.Ctx, "the keyword '%s' is not support", key)
		}
	}
	if err := validateHiveOptionConsistency(param); err != nil {
		return err
	}
	if len(param.Filepath) == 0 {
		return moerr.NewBadConfig(param.Ctx, "the filepath must be specified")
	}
	if param.Format == tree.JSONLINE && len(param.JsonData) == 0 {
		return moerr.NewBadConfig(param.Ctx, "the jsondata must be specified")
	}
	if len(param.Format) == 0 {
		param.Format = tree.CSV
	}
	if err := validateStoredEnumSetFormat(param); err != nil {
		return err
	}
	return initJSONBinaryOption(param)
}

func InitS3Param(param *tree.ExternParam) error {
	param.S3Param = &tree.S3Parameter{}
	for i := 0; i < len(param.Option); i += 2 {
		key := strings.ToLower(param.Option[i])
		if handled, err := parseStoredEnumSetOption(param, key, param.Option[i+1]); handled {
			if err != nil {
				return err
			}
			continue
		}
		if handled, err := parseHiveOptionKV(param, key, param.Option[i+1]); handled {
			if err != nil {
				return err
			}
			continue
		}
		switch key {
		case "endpoint":
			param.S3Param.Endpoint = param.Option[i+1]
		case "region":
			param.S3Param.Region = param.Option[i+1]
		case "access_key_id":
			param.S3Param.APIKey = param.Option[i+1]
		case "secret_access_key":
			param.S3Param.APISecret = param.Option[i+1]
		case "bucket":
			param.S3Param.Bucket = param.Option[i+1]
		case "filepath":
			param.Filepath = param.Option[i+1]
		case "compression":
			param.CompressType = param.Option[i+1]
		case "provider":
			param.S3Param.Provider = param.Option[i+1]
		case "role_arn":
			param.S3Param.RoleArn = param.Option[i+1]
		case "external_id":
			param.S3Param.ExternalId = param.Option[i+1]
		case "format":
			format := strings.ToLower(param.Option[i+1])
			if format != tree.CSV && format != tree.JSONLINE && format != tree.PARQUET {
				return moerr.NewBadConfigf(param.Ctx, "the format '%s' is not supported", format)
			}
			param.Format = format
		case "jsondata":
			jsondata := strings.ToLower(param.Option[i+1])
			if jsondata != tree.OBJECT && jsondata != tree.ARRAY {
				return moerr.NewBadConfigf(param.Ctx, "the jsondata '%s' is not supported", jsondata)
			}
			param.JsonData = jsondata
			param.Format = tree.JSONLINE
		case JSONBinaryOptionKey:
			// Validated after all format options have been read.
		case ExternalWriteFilePatternKey, CSVCommentKey:
			// write_file_pattern is write-only; comment is read at parse time. Both
			// are kept in Option and consumed elsewhere, ignored here.
		default:
			return moerr.NewBadConfigf(param.Ctx, "the keyword '%s' is not support", key)
		}
	}
	if err := validateHiveOptionConsistency(param); err != nil {
		return err
	}
	if param.Format == tree.JSONLINE && len(param.JsonData) == 0 {
		return moerr.NewBadConfig(param.Ctx, "the jsondata must be specified")
	}
	if len(param.Format) == 0 {
		param.Format = tree.CSV
	}
	if err := validateStoredEnumSetFormat(param); err != nil {
		return err
	}
	return initJSONBinaryOption(param)
}

// JSONBinaryOptionKey opts into reading pre-wrapper MatrixOne JSONLINE archives.
const JSONBinaryOptionKey = "json_binary"
const JSONBinaryLegacyBase64 = "legacy_base64"

// CREATE EXTERNAL TABLE validates raw options before the scan initializes Format.
// An explicit non-JSONLINE format must not be hidden by a later jsondata option.
func initJSONBinaryOption(param *tree.ExternParam) error {
	var mode string
	seen := false
	format := param.Format
	for i := 0; i+1 < len(param.Option); i += 2 {
		switch strings.ToLower(param.Option[i]) {
		case "format":
			format = strings.ToLower(param.Option[i+1])
		case "jsondata":
			if format == "" {
				format = tree.JSONLINE
			}
		case JSONBinaryOptionKey:
			if seen {
				return moerr.NewBadConfig(param.Ctx, "duplicate json_binary option")
			}
			seen = true
			mode = strings.ToLower(strings.TrimSpace(param.Option[i+1]))
		}
	}
	if !seen {
		return nil
	}
	if mode != JSONBinaryLegacyBase64 {
		return moerr.NewBadConfigf(param.Ctx, "unsupported json_binary '%s'; use 'legacy_base64' for old MatrixOne JSONLINE archives", mode)
	}
	if format != tree.JSONLINE {
		return moerr.NewBadConfig(param.Ctx, "json_binary requires format='jsonline'")
	}
	if _, writable := GetWriteFilePattern(param); writable {
		return moerr.NewBadConfig(param.Ctx, "json_binary is only supported on read-only JSONLINE inputs")
	}
	param.JsonBinary = mode
	return nil
}

func parseStoredEnumSetOption(param *tree.ExternParam, key, value string) (bool, error) {
	var enabled *bool
	switch key {
	case tree.EnumOrdinalOption:
		enabled = &param.EnumAsOrdinal
	case tree.SetBitmapOption:
		enabled = &param.SetAsBitmap
	default:
		return false, nil
	}
	switch strings.ToLower(value) {
	case "true":
		*enabled = true
	case "false":
		*enabled = false
	default:
		return true, moerr.NewBadConfigf(param.Ctx, "%s must be true or false", key)
	}
	return true, nil
}

func validateStoredEnumSetFormat(param *tree.ExternParam) error {
	if param.EnumAsOrdinal && param.Format != tree.CSV {
		return moerr.NewBadConfig(param.Ctx, "enum_as_ordinal requires CSV format")
	}
	if param.SetAsBitmap && param.Format != tree.CSV {
		return moerr.NewBadConfig(param.Ctx, "set_as_bitmap requires CSV format")
	}
	return nil
}

func GetFilePathFromParam(param *tree.ExternParam) string {
	fpath := param.Filepath
	for i := 0; i < len(param.Option); i += 2 {
		name := strings.ToLower(param.Option[i])
		if name == "filepath" {
			fpath = param.Option[i+1]
			break
		}
	}

	return fpath
}

// ExternalWriteFilePatternKey is the external-table option that turns the table
// into a writable external table. Its value is a strftime template (with the
// %nN and %U MatrixOne extensions) that must resolve to a stage:// path.
const ExternalWriteFilePatternKey = "write_file_pattern"

// GetWriteFilePattern returns the WRITE_FILE_PATTERN option of an external table
// and whether it was set. An external table is writable iff this returns ok.
func GetWriteFilePattern(param *tree.ExternParam) (string, bool) {
	if param == nil {
		return "", false
	}
	for i := 0; i+1 < len(param.Option); i += 2 {
		if strings.ToLower(param.Option[i]) == ExternalWriteFilePatternKey {
			return param.Option[i+1], true
		}
	}
	return "", false
}

// CSVCommentKey is the external-table option that sets the CSV reader's comment
// marker: a line whose raw prefix (before unquoting) equals it is skipped on
// read. The default (option absent or empty) is no marker — every line is data.
const CSVCommentKey = "comment"

// GetCSVComment returns the COMMENT option of an external table (empty when
// unset, meaning no comment marker).
func GetCSVComment(param *tree.ExternParam) string {
	if param == nil {
		return ""
	}
	for i := 0; i+1 < len(param.Option); i += 2 {
		if strings.ToLower(param.Option[i]) == CSVCommentKey {
			return param.Option[i+1]
		}
	}
	return ""
}

func InitStageS3Param(param *tree.ExternParam, s stage.StageDef) error {

	param.ScanType = tree.S3
	param.S3Param = &tree.S3Parameter{}

	if len(s.Url.RawQuery) > 0 {
		return moerr.NewBadConfig(param.Ctx, "S3 URL Query does not support in ExternParam")
	}

	if s.Url.Scheme != stage.S3_PROTOCOL {
		return moerr.NewBadConfig(param.Ctx, "URL protocol is not S3")
	}

	bucket, prefix, _, err := stage.ParseS3Url(s.Url)
	if err != nil {
		return err
	}

	var found bool
	param.S3Param.Bucket = bucket
	param.Filepath = prefix

	// mandatory
	param.S3Param.APIKey, found = s.GetCredentials(stage.PARAMKEY_AWS_KEY_ID, "")
	if !found {
		return moerr.NewBadConfigf(param.Ctx, "Credentials %s not found", stage.PARAMKEY_AWS_KEY_ID)
	}
	param.S3Param.APISecret, found = s.GetCredentials(stage.PARAMKEY_AWS_SECRET_KEY, "")
	if !found {
		return moerr.NewBadConfigf(param.Ctx, "Credentials %s not found", stage.PARAMKEY_AWS_SECRET_KEY)
	}

	param.S3Param.Region, found = s.GetCredentials(stage.PARAMKEY_AWS_REGION, "")
	if !found {
		return moerr.NewBadConfigf(param.Ctx, "Credentials %s not found", stage.PARAMKEY_AWS_REGION)
	}

	param.S3Param.Endpoint, found = s.GetCredentials(stage.PARAMKEY_ENDPOINT, "")
	if !found {
		return moerr.NewBadConfigf(param.Ctx, "Credentials %s not found", stage.PARAMKEY_ENDPOINT)
	}

	// optional
	param.S3Param.Provider, _ = s.GetCredentials(stage.PARAMKEY_PROVIDER, stage.S3_PROVIDER_AMAZON)
	param.CompressType, _ = s.GetCredentials(stage.PARAMKEY_COMPRESSION, "auto")

	// Note: the parseHiveOptionKV call below is kept for parity with the other
	// two Init*Param functions, but hive_partitioning on a stage external table
	// is rejected at DDL (build_ddl.go validateAndSetHivePartitionOptions). The
	// hive branch here is therefore unreachable via normal DDL; it exists only
	// so every Init*Param follows the same shape and would tolerate legacy JSON
	// that snuck hive keys past validation.
	for i := 0; i < len(param.Option); i += 2 {
		key := strings.ToLower(param.Option[i])
		if handled, err := parseStoredEnumSetOption(param, key, param.Option[i+1]); handled {
			if err != nil {
				return err
			}
			continue
		}
		if handled, err := parseHiveOptionKV(param, key, param.Option[i+1]); handled {
			if err != nil {
				return err
			}
			continue
		}
		switch key {
		case "filepath":
			// stage:// paths have already been expanded to s.Url by
			// InitInfileOrStageParam. Keep the raw option for show/serialization
			// compatibility, but never let it override the resolved S3 prefix.
			continue
		case "format":
			format := strings.ToLower(param.Option[i+1])
			if format != tree.CSV && format != tree.JSONLINE && format != tree.PARQUET {
				return moerr.NewBadConfigf(param.Ctx, "the format '%s' is not supported", format)
			}
			param.Format = format
		case "jsondata":
			jsondata := strings.ToLower(param.Option[i+1])
			if jsondata != tree.OBJECT && jsondata != tree.ARRAY {
				return moerr.NewBadConfigf(param.Ctx, "the jsondata '%s' is not supported", jsondata)
			}
			param.JsonData = jsondata
			param.Format = tree.JSONLINE
		case JSONBinaryOptionKey:
			// Validated after all format options have been read.
		case ExternalWriteFilePatternKey, CSVCommentKey:
			// write_file_pattern is write-only; comment is read at parse time. Both
			// are kept in Option and consumed elsewhere, ignored here.
		default:
			return moerr.NewBadConfigf(param.Ctx, "the keyword '%s' is not support", key)
		}
	}

	if err := validateHiveOptionConsistency(param); err != nil {
		return err
	}
	if param.Format == tree.JSONLINE && len(param.JsonData) == 0 {
		return moerr.NewBadConfig(param.Ctx, "the jsondata must be specified")
	}
	if len(param.Format) == 0 {
		param.Format = tree.CSV
	}

	if err := validateStoredEnumSetFormat(param); err != nil {
		return err
	}
	return initJSONBinaryOption(param)

}

func InitInfileOrStageParam(param *tree.ExternParam, proc *process.Process) error {

	fpath := GetFilePathFromParam(param)

	if !strings.HasPrefix(fpath, stage.STAGE_PROTOCOL+"://") {
		return InitInfileParam(param)
	}

	s, err := stageutil.UrlToStageDef(fpath, proc)
	if err != nil {
		return err
	}

	if len(s.Url.RawQuery) > 0 {
		return moerr.NewBadConfig(param.Ctx, "Invalid URL: query not supported in ExternParam")
	}

	if s.Url.Scheme == stage.S3_PROTOCOL {
		return InitStageS3Param(param, s)
	} else if s.Url.Scheme == stage.FILE_PROTOCOL {

		err := InitInfileParam(param)
		if err != nil {
			return err
		}

		param.Filepath = s.Url.Path

	} else {
		return moerr.NewBadConfigf(param.Ctx, "invalid URL: protocol %s not supported", s.Url.Scheme)
	}

	return nil
}

// AuthorizeExternalFileAccess admits a server-side external source before stat,
// listing, or reader creation. LOCAL and INLINE read client-supplied data. A
// RESULT_SCAN is an engine-owned path admitted by its existing result owner.
func AuthorizeExternalFileAccess(param *tree.ExternParam, proc *process.Process) error {
	if param.Local || param.ScanType == tree.INLINE || param.ExternType == int32(plan.ExternType_RESULT_SCAN) {
		return nil
	}
	target, err := etlPathWithType(param, param.Filepath)
	if err != nil {
		return err
	}
	provider, err := fileservice.ParseETLService(target)
	if err != nil {
		return err
	}
	return process.AuthorizeSQLFileAccessPath(proc, provider)
}

func etlPathWithType(param *tree.ExternParam, prefix string) (string, error) {
	if param.ScanType != tree.S3 {
		return prefix, nil
	}
	if param.S3Param == nil {
		return "", moerr.NewBadConfig(param.Ctx, "missing S3 parameters")
	}
	buf := new(strings.Builder)
	w := csv.NewWriter(buf)
	opts := []string{"s3-opts", "endpoint=" + param.S3Param.Endpoint, "region=" + param.S3Param.Region, "key=" + param.S3Param.APIKey, "secret=" + param.S3Param.APISecret,
		"bucket=" + param.S3Param.Bucket, "role-arn=" + param.S3Param.RoleArn, "external-id=" + param.S3Param.ExternalId}
	if strings.EqualFold(param.S3Param.Provider, "minio") {
		opts = append(opts, "is-minio=true")
	}
	if err := w.Write(opts); err != nil {
		return "", err
	}
	w.Flush()
	return fileservice.JoinPath(buf.String(), prefix), nil
}

func GetForETLWithType(param *tree.ExternParam, prefix string) (res fileservice.ETLFileService, readPath string, err error) {
	target, err := etlPathWithType(param, prefix)
	if err != nil {
		return nil, "", err
	}
	fs := param.FileService
	if param.ScanType == tree.S3 {
		fs = nil
	}
	if param.LoadFileRoot != "" && !param.Local && param.ScanType != tree.S3 {
		return fileservice.GetForLoad(param.Ctx, fs, target, param.LoadFileRoot)
	}
	return fileservice.GetForETL(param.Ctx, fs, target)
}

func StatFile(param *tree.ExternParam) error {
	filePath := strings.TrimSpace(param.Filepath)
	if strings.HasPrefix(filePath, "etl:") {
		filePath = path.Clean(filePath)
	} else {
		filePath = path.Clean("/" + filePath)
	}
	param.Filepath = filePath
	fs, readPath, err := GetForETLWithType(param, filePath)
	if err != nil {
		return err
	}
	st, err := fs.StatFile(param.Ctx, readPath)
	if err != nil {
		return err
	}
	param.Ctx = nil
	param.FileSize = st.Size
	return nil
}

// ReadDir support "etl:" and "/..." absolute path, NOT support relative path.
func ReadDir(param *tree.ExternParam) (fileList []string, fileSize []int64, err error) {
	filePath := strings.TrimSpace(param.Filepath)
	if strings.HasPrefix(filePath, "etl:") {
		filePath = path.Clean(filePath)
	} else {
		filePath = path.Clean("/" + filePath)
	}

	sep := "/"
	pathDir := strings.Split(filePath, sep)
	l := list.New()
	l2 := list.New()
	if pathDir[0] == "" {
		l.PushBack(sep)
	} else {
		l.PushBack(pathDir[0])
	}

	for i := 1; i < len(pathDir); i++ {
		length := l.Len()
		for j := 0; j < length; j++ {
			prefix := l.Front().Value.(string)
			fs, readPath, err := GetForETLWithType(param, prefix)
			if err != nil {
				return nil, nil, err
			}
			entries := fs.List(param.Ctx, readPath)
			// Dot-prefixed components explicitly select hidden local entries.
			// Keep ordinary glob discovery (and other List consumers) unchanged.
			if local, ok := fs.(*fileservice.LocalETLFS); ok && strings.HasPrefix(pathDir[i], ".") {
				entries = local.ListWithHidden(param.Ctx, readPath)
			}
			for entry, err := range entries {
				if err != nil {
					return nil, nil, err
				}
				if !entry.IsDir && i+1 != len(pathDir) {
					continue
				}
				if entry.IsDir && i+1 == len(pathDir) {
					continue
				}
				matched, err := path.Match(pathDir[i], entry.Name)
				if err != nil {
					return nil, nil, err
				}
				if !matched {
					continue
				}
				l.PushBack(path.Join(l.Front().Value.(string), entry.Name))
				if !entry.IsDir {
					l2.PushBack(entry.Size)
				}
			}
			l.Remove(l.Front())
		}
	}
	length := l.Len()
	length2 := l2.Len()
	// Ensure l and l2 have matching lengths to avoid panic
	if length != length2 {
		return nil, nil, moerr.NewInternalErrorNoCtxf("file list and size list length mismatch: %d vs %d", length, length2)
	}
	for j := 0; j < length; j++ {
		fileList = append(fileList, l.Front().Value.(string))
		l.Remove(l.Front())
		fileSize = append(fileSize, l2.Front().Value.(int64))
		l2.Remove(l2.Front())
	}
	return fileList, fileSize, err
}

func onlyContainsTag(filter *Expr, tag int32) bool {
	switch ex := filter.Expr.(type) {
	case *plan.Expr_Col:
		return ex.Col.RelPos == tag
	case *plan.Expr_F:
		for _, arg := range ex.F.Args {
			if !onlyContainsTag(arg, tag) {
				return false
			}
		}
		return true
	case *plan.Expr_List:
		for _, item := range ex.List.List {
			if !onlyContainsTag(item, tag) {
				return false
			}
		}
		return true
	default:
		return true
	}
}

func AssignAuxIdForExpr(expr *plan.Expr, start int32) int32 {
	expr.AuxId = start
	vertexCnt := int32(1)

	if f, ok := expr.Expr.(*plan.Expr_F); ok {
		for _, child := range f.F.Args {
			vertexCnt += AssignAuxIdForExpr(child, start+vertexCnt)
		}
	}

	return vertexCnt
}

func ResetAuxIdForExpr(expr *plan.Expr) {
	expr.AuxId = 0

	if f, ok := expr.Expr.(*plan.Expr_F); ok {
		for _, child := range f.F.Args {
			ResetAuxIdForExpr(child)
		}
	}
}

// func SubstitueParam(expr *plan.Expr, proc *process.Process) *plan.Expr {
// 	switch t := expr.Expr.(type) {
// 	case *plan.Expr_F:
// 		for _, arg := range t.F.Args {
// 			SubstitueParam(arg, proc)
// 		}
// 	case *plan.Expr_P:
// 		vec, _ := proc.GetPrepareParamsAt(int(t.P.Pos))
// 		c := rule.GetConstantValue(vec, false)
// 		ec := &plan.Expr_C{
// 			C: c,
// 		}
// 		expr.Typ = &plan.Type{Id: int32(vec.GetType().Oid), Scale: vec.GetType().Scale, Width: vec.GetType().Width}
// 		expr.Expr = ec
// 	case *plan.Expr_V:
// 		val, _ := proc.GetResolveVariableFunc()(t.V.Name, t.V.System, t.V.Global)
// 		typ := types.New(types.T(expr.Typ.Id), expr.Typ.Width, expr.Typ.Scale)
// 		vec, _ := util.GenVectorByVarValue(proc, typ, val)
// 		c := rule.GetConstantValue(vec, false)
// 		ec := &plan.Expr_C{
// 			C: c,
// 		}
// 		expr.Typ = &plan.Type{Id: int32(vec.GetType().Oid), Scale: vec.GetType().Scale, Width: vec.GetType().Width}
// 		expr.Expr = ec
// 	}
// 	return expr
// }

func ExprType2Type(typ *plan.Type) types.Type {
	return types.New(types.T(typ.Id), typ.Width, typ.Scale)
}

func PkColByTableDef(tblDef *plan.TableDef) *plan.ColDef {
	pkColIdx := tblDef.Name2ColIndex[tblDef.Pkey.PkeyColName]
	pkCol := tblDef.Cols[pkColIdx]
	return pkCol
}

type FormatOption struct {
	ExpandVec       bool
	ExpandVecMaxLen int

	// <=0 means no limit
	MaxDepth int
}

func FormatExprs(exprs []*plan.Expr, option FormatOption) string {
	return FormatExprsInConsole(exprs, option)
}

func FormatExpr(expr *plan.Expr, option FormatOption) string {
	return FormatExprInConsole(expr, option)
}

func FormatExprsInConsole(exprs []*plan.Expr, option FormatOption) string {
	var w bytes.Buffer
	for _, expr := range exprs {
		w.WriteString(FormatExpr(expr, option))
		w.WriteByte('\n')
	}
	return w.String()
}

func FormatExprInConsole(expr *plan.Expr, option FormatOption) string {
	var w bytes.Buffer
	doFormatExprInConsole(expr, &w, 0, option)
	return w.String()
}

func doFormatExprInConsole(expr *plan.Expr, out *bytes.Buffer, depth int, option FormatOption) {
	out.WriteByte('\n')
	prefix := strings.Repeat("\t", depth)
	if depth >= option.MaxDepth && option.MaxDepth > 0 {
		out.WriteString(fmt.Sprintf("%s...", prefix))
		return
	}
	switch t := expr.Expr.(type) {
	case *plan.Expr_Col:
		out.WriteString(fmt.Sprintf("%sExpr_Col(%s.%d)", prefix, t.Col.Name, t.Col.ColPos))
	case *plan.Expr_Lit:
		out.WriteString(fmt.Sprintf("%sExpr_C(%s)", prefix, t.Lit.String()))
	case *plan.Expr_F:
		out.WriteString(fmt.Sprintf("%sExpr_F(\n%s\tFunc[\"%s\"](nargs=%d)", prefix, prefix, t.F.Func.ObjName, len(t.F.Args)))
		for _, arg := range t.F.Args {
			doFormatExprInConsole(arg, out, depth+1, option)
		}
		out.WriteString(fmt.Sprintf("\n%s)", prefix))
	case *plan.Expr_P:
		out.WriteString(fmt.Sprintf("%sExpr_P(%d)", prefix, t.P.Pos))
	case *plan.Expr_T:
		out.WriteString(fmt.Sprintf("%sExpr_T(%s)", prefix, t.T.String()))
	case *plan.Expr_Vec:
		if option.ExpandVec {
			expandVecMaxLen := option.ExpandVecMaxLen
			if expandVecMaxLen <= 0 {
				expandVecMaxLen = 1
			}
			var (
				vecStr string
				vec    vector.Vector
			)
			if err := vec.UnmarshalBinary(t.Vec.Data); err != nil {
				vecStr = fmt.Sprintf("error: %s", err.Error())
			} else {
				vecStr = common.MoVectorToString(&vec, expandVecMaxLen)
			}
			out.WriteString(fmt.Sprintf("%sExpr_Vec(%s)", prefix, vecStr))
		} else {
			out.WriteString(fmt.Sprintf("%sExpr_Vec(len=%d)", prefix, t.Vec.Len))
		}
	case *plan.Expr_Fold:
		out.WriteString(fmt.Sprintf("%sExpr_Fold(id=%d)", prefix, t.Fold.Id))
	case *plan.Expr_List:
		out.WriteString(fmt.Sprintf("%sExpr_List(len=%d)", prefix, len(t.List.List)))
		for _, arg := range t.List.List {
			doFormatExprInConsole(arg, out, depth+1, option)
		}
	default:
		out.WriteString(fmt.Sprintf("%sExpr_Unknown(%s)", prefix, expr.String()))
	}
}

// databaseIsValid checks whether the database exists or not.
func databaseIsValid(dbName string, ctx CompilerContext, snapshot *Snapshot) (string, error) {
	connectDBFirst := false
	if len(dbName) == 0 {
		connectDBFirst = true
	}
	if dbName == "" {
		dbName = ctx.DefaultDatabase()
	}

	// In order to be compatible with various GUI clients and BI tools, lower case db and table name if it's a mysql system table
	if slices.Contains(mysql.CaseInsensitiveDbs, strings.ToLower(dbName)) {
		dbName = strings.ToLower(dbName)
	}

	if len(dbName) == 0 || !ctx.DatabaseExists(dbName, snapshot) {
		if connectDBFirst {
			return "", moerr.NewNoDB(ctx.GetContext())
		} else {
			return "", moerr.NewBadDB(ctx.GetContext(), dbName)
		}
	}
	return dbName, nil
}

/*
*
getSuitableDBName get the database name which need to be used in next steps.

For Cases:

	SHOW XXX FROM [DB_NAME1].TABLE_NAME [FROM [DB_NAME2]];

	In mysql,
		if the second FROM clause exists, the DB_NAME1 in first FROM clause if it exists will be ignored.
		if the second FROM clause does not exist, the DB_NAME1 in first FROM clause if it exists  will be used.
		if the DB_NAME1 and DB_NAME2 neither does not exist, the current connected database (by USE statement) will be used.
		if neither case above succeeds, an error is reported.
*/
func getSuitableDBName(dbName1 string, dbName2 string) string {
	if len(dbName2) != 0 {
		return dbName2
	}
	return dbName1
}

func detectedExprWhetherTimeRelated(expr *plan.Expr, builder *QueryBuilder) bool {
	if ef, ok := expr.Expr.(*plan.Expr_F); !ok {
		return false
	} else {
		overloadID := ef.F.Func.GetObj()
		f, exists := function.GetFunctionByIdWithoutError(overloadID)
		// current_timestamp()
		if !exists {
			return false
		}
		// Rendering a stored ENUM column depends only on that column and its
		// literal domain, including when the column comes from an outer group.
		if f.IsRealTimeRelated() && enumDisplayColumnForBuilder(expr, builder) == nil {
			return true
		}

		// current_timestamp() + 1
		for _, arg := range ef.F.Args {
			if detectedExprWhetherTimeRelated(arg, builder) {
				return true
			}
		}
	}
	return false
}

func ResetPreparePlan(ctx CompilerContext, preparePlan *Plan) ([]*plan.ObjectRef, []int32, error) {
	return resetPreparePlan(ctx, preparePlan, nil, nil, nil)
}

// ResetPreparePlanWithParameters preserves the parsed signature when a
// prepared statement is rebuilt and some parameter expressions have vanished.
func ResetPreparePlanWithParameters(ctx CompilerContext, preparePlan *Plan, parameters *tree.ParameterRange) ([]*plan.ObjectRef, []int32, error) {
	return resetPreparePlan(ctx, preparePlan, nil, parameters, nil)
}

// setPrepareParameterOrder uses the signature of the parsed SQL rather than
// the subset of parameter expressions left in the executable plan.
func setPrepareParameterOrder(ctx context.Context, rule *GetParamRule, parameters *tree.ParameterRange) error {
	if parameters == nil {
		rule.SetParamOrder()
		return nil
	}
	if parameters.Count < 0 || parameters.First < 1 || parameters.First > math.MaxInt32-parameters.Count {
		return moerr.NewInternalError(ctx, "invalid prepared parameter range")
	}
	if parameters.Count > math.MaxUint16 {
		return moerr.NewErrTooManyParameter(ctx)
	}
	end := parameters.First + parameters.Count
	for pos := range rule.params {
		if pos < parameters.First || pos >= end {
			return moerr.NewInvalidInput(ctx, "parameter marker does not belong to the prepared statement")
		}
	}
	for pos := parameters.First; pos < end; pos++ {
		rule.params[pos] = 0
	}
	rule.SetParamOrder()
	return nil
}

// NormalizePrepareParamRefs converts the parser's one-based parameter ordinals
// to execution-time zero-based positions without compacting gaps.
func NormalizePrepareParamRefs(ctx context.Context, preparePlan *Plan) error {
	if preparePlan == nil || preparePlan.GetQuery() == nil {
		return nil
	}
	rule := &decrementParamOrdinalRule{seen: make(map[*plan.ParamRef]struct{})}
	visit := NewVisitPlan(preparePlan, []VisitPlanRule{rule})
	if err := visit.Visit(ctx); err != nil {
		return err
	}
	return visitMissingNodeExprs(
		preparePlan.GetQuery(), preparePlan.GetQuery().Steps, []VisitPlanRule{rule})
}

func resetPreparePlan(
	ctx CompilerContext,
	preparePlan *Plan,
	transientQuery *Query,
	parameters *tree.ParameterRange,
	paramSlots *map[int]int,
) ([]*plan.ObjectRef, []int32, error) {
	// dcl tcl is not support
	var schemas []*plan.ObjectRef
	var paramTypes []int32
	resolveIndexDependencies := func(getParamRule *GetParamRule) ([]*plan.ObjectRef, error) {
		querySchemas := getParamRule.schemas
		for _, dependency := range getParamRule.indexDependencies {
			objRef, tableDef, err := ctx.ResolveIndexTableByRef(dependency.baseRef, dependency.tableName, dependency.snapshot)
			if err != nil {
				return nil, err
			}
			if objRef == nil || tableDef == nil {
				return nil, moerr.NewInternalErrorf(ctx.GetContext(), "resolved index table %q without catalog metadata", dependency.tableName)
			}
			querySchemas = appendPrepareSchemas(querySchemas,
				prepareSchemaRefWithSnapshot(objRef, tableDef, dependency.snapshot))
		}
		return querySchemas, nil
	}
	resetQuery := func(query *Query) ([]*plan.ObjectRef, []int32, error) {
		queryPlan := &Plan{Plan: &plan.Plan_Query{Query: query}}
		getParamRule := NewGetParamRule()
		visitQuery := NewVisitPlan(queryPlan, []VisitPlanRule{getParamRule})
		if err := visitQuery.Visit(ctx.GetContext()); err != nil {
			return nil, nil, err
		}

		if err := setPrepareParameterOrder(ctx.GetContext(), getParamRule, parameters); err != nil {
			return nil, nil, err
		}
		args := getParamRule.params
		if paramSlots != nil {
			*paramSlots = args
		}
		querySchemas, err := resolveIndexDependencies(getParamRule)
		if err != nil {
			return nil, nil, err
		}
		querySchemas = appendPrepareSchemas(querySchemas, query.GetCatalogDependencies()...)

		resetParamRule := NewResetParamOrderRule(args)
		visitQuery = NewVisitPlan(queryPlan, []VisitPlanRule{resetParamRule})
		if err := visitQuery.Visit(ctx.GetContext()); err != nil {
			return nil, nil, err
		}
		return querySchemas, getParamRule.paramTypes, nil
	}
	resetSetVariables := func(setVars *plan.SetVariables) ([]*plan.ObjectRef, []int32, error) {
		getParamRule := NewGetParamRule()
		subqueryRoots := newSubqueryRootRule()
		for _, item := range setVars.Items {
			var err error
			item.Value, err = subqueryRoots.ApplyExpr(item.Value)
			if err != nil {
				return nil, nil, err
			}
			item.Value, err = getParamRule.ApplyExpr(item.Value)
			if err != nil {
				return nil, nil, err
			}
			if item.Reserved != nil {
				item.Reserved, err = subqueryRoots.ApplyExpr(item.Reserved)
				if err != nil {
					return nil, nil, err
				}
				item.Reserved, err = getParamRule.ApplyExpr(item.Reserved)
				if err != nil {
					return nil, nil, err
				}
			}
		}
		visitedRoots := make(map[int32]struct{})
		for len(subqueryRoots.pending) > 0 {
			root := subqueryRoots.pending[0]
			subqueryRoots.pending = subqueryRoots.pending[1:]
			if _, ok := visitedRoots[root]; ok {
				continue
			}
			if transientQuery == nil || root < 0 || int(root) >= len(transientQuery.Nodes) {
				return nil, nil, moerr.NewInternalErrorf(
					ctx.GetContext(), "missing transient query root %d for prepared SET", root)
			}
			visitedRoots[root] = struct{}{}
			query := *transientQuery
			query.Steps = []int32{root}
			queryPlan := &Plan{Plan: &plan.Plan_Query{Query: &query}}
			visitQuery := NewVisitPlan(queryPlan, []VisitPlanRule{getParamRule, subqueryRoots})
			if err := visitQuery.Visit(ctx.GetContext()); err != nil {
				return nil, nil, err
			}
			if err := visitMissingNodeExprs(
				&query, query.Steps, []VisitPlanRule{getParamRule, subqueryRoots},
			); err != nil {
				return nil, nil, err
			}
		}
		if err := setPrepareParameterOrder(ctx.GetContext(), getParamRule, parameters); err != nil {
			return nil, nil, err
		}
		resetRule := NewResetParamOrderRule(getParamRule.params)
		for _, item := range setVars.Items {
			var err error
			item.Value, err = resetRule.ApplyExpr(item.Value)
			if err != nil {
				return nil, nil, err
			}
			if item.Reserved != nil {
				item.Reserved, err = resetRule.ApplyExpr(item.Reserved)
				if err != nil {
					return nil, nil, err
				}
			}
		}
		querySchemas, err := resolveIndexDependencies(getParamRule)
		if err != nil {
			return nil, nil, err
		}
		if transientQuery != nil {
			querySchemas = appendPrepareSchemas(
				querySchemas, transientQuery.GetCatalogDependencies()...)
		}
		return querySchemas, getParamRule.paramTypes, nil
	}

	switch pp := preparePlan.Plan.(type) {
	case *plan.Plan_Tcl:
		return nil, nil, moerr.NewInvalidInput(ctx.GetContext(), "cannot prepare TCL and DCL statement")
	case *plan.Plan_Dcl:
		switch pp.Dcl.GetDclType() {
		case plan.DataControl_CREATE_ACCOUNT,
			plan.DataControl_ALTER_ACCOUNT,
			plan.DataControl_DROP_ACCOUNT:
			return nil, pp.Dcl.GetOther().GetParamTypes(), nil
		case plan.DataControl_SET_VARIABLES:
			schemas, paramTypes, err := resetSetVariables(pp.Dcl.GetSetVariables())
			if err != nil {
				return nil, nil, err
			}
			return schemas, paramTypes, nil
		default:
			return nil, nil, moerr.NewInvalidInput(ctx.GetContext(), "cannot prepare TCL and DCL statement")
		}
	case *plan.Plan_Ddl:
		if pp.Ddl.Query != nil {
			return resetQuery(pp.Ddl.Query)
		}

	case *plan.Plan_Query:
		return resetQuery(pp.Query)
	}
	return schemas, paramTypes, nil
}

func getParamTypes(params []tree.Expr, ctx CompilerContext, isPrepareStmt bool) ([]int32, error) {
	paramTypes := make([]int32, 0, len(params))
	for _, p := range params {
		switch ast := p.(type) {
		case *tree.NumVal:
			if ast.ValType != tree.P_char {
				return nil, moerr.NewInvalidInputf(ctx.GetContext(), "unsupport value '%s'", ast.String())
			}
		case *tree.ParamExpr:
			if !isPrepareStmt {
				return nil, moerr.NewInvalidInputf(ctx.GetContext(), "only prepare statement can use ? expr")
			}
			paramTypes = append(paramTypes, int32(types.T_varchar))
			if ast.Offset != len(paramTypes) {
				return nil, moerr.NewInternalError(ctx.GetContext(), "offset not match")
			}
		default:
			return nil, moerr.NewInvalidInputf(ctx.GetContext(), "unsupport value '%s'", ast.String())
		}
	}
	return paramTypes, nil
}

// ProjectHasMoCtrl identifies control calls checked by frontend authorization.
func ProjectHasMoCtrl(node *plan.Node) bool {
	if node == nil || node.NodeType != plan.Node_PROJECT {
		return false
	}
	for _, expr := range node.ProjectList {
		if expr != nil && HasMoCtrl(expr) {
			return true
		}
	}
	return false
}

// HasMoCtrl checks whether the expression has mo_ctrl(..,..,..)
func HasMoCtrl(expr *plan.Expr) bool {
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_F:
		if exprImpl.F.Func.ObjName == "mo_ctl" || exprImpl.F.Func.ObjName == "fault_inject" {
			return true
		}
		for _, arg := range exprImpl.F.Args {
			if HasMoCtrl(arg) {
				return true
			}
		}
		return false

	case *plan.Expr_List:
		for _, arg := range exprImpl.List.List {
			if HasMoCtrl(arg) {
				return true
			}
		}
		return false

	default:
		return false
	}
}

// IsFkSelfRefer checks the foreign key referencing itself
func IsFkSelfRefer(fkDbName, fkTableName, curDbName, curTableName string) bool {
	return fkDbName == curDbName && fkTableName == curTableName
}

// HasFkSelfReferOnly checks the foreign key referencing itself only.
// If there is no children tables, it also returns true
// the tbleId 0 is special. it always denotes the table itself.
func HasFkSelfReferOnly(tableDef *TableDef) bool {
	for _, tbl := range tableDef.RefChildTbls {
		if tbl != 0 {
			return false
		}
	}
	return true
}

func IsFalseExpr(e *Expr) bool {
	if e == nil || e.GetTyp().Id != int32(types.T_bool) || e.GetLit() == nil {
		return false
	}
	if x, ok := e.GetLit().GetValue().(*plan.Literal_Bval); ok {
		return !x.Bval
	}
	return false
}
func MakeFalseExpr() *Expr {
	return &plan.Expr{
		Typ: plan.Type{
			Id: int32(types.T_bool),
		},
		Expr: &plan.Expr_Lit{
			Lit: &plan.Literal{
				Isnull: false,
				Value:  &plan.Literal_Bval{Bval: false},
			},
		},
	}
}

func MakeCPKEYRuntimeFilter(tag int32, upperlimit int32, expr *Expr, tableDef *plan.TableDef, notOnPk bool) *plan.RuntimeFilterSpec {
	cpkeyIdx, ok := tableDef.Name2ColIndex[catalog.CPrimaryKeyColName]
	if !ok {
		panic("fail to convert runtime filter to composite primary key!")
	}
	col := expr.GetCol()
	col.ColPos = cpkeyIdx
	expr.Typ = tableDef.Cols[cpkeyIdx].Typ
	return &plan.RuntimeFilterSpec{
		Tag:         tag,
		UpperLimit:  upperlimit,
		Expr:        expr,
		MatchPrefix: true,
		NotOnPk:     notOnPk,
	}
}

func MakeSerialRuntimeFilter(ctx context.Context, tag int32, matchPrefix bool, upperlimit int32, expr *Expr, notOnPk bool) *plan.RuntimeFilterSpec {
	serialExpr, _ := BindFuncExprImplByPlanExpr(ctx, "serial", []*plan.Expr{expr})
	return &plan.RuntimeFilterSpec{
		Tag:         tag,
		UpperLimit:  upperlimit,
		Expr:        serialExpr,
		MatchPrefix: matchPrefix,
		NotOnPk:     notOnPk,
	}
}

func MakeRuntimeFilter(tag int32, matchPrefix bool, upperlimit int32, expr *Expr, notOnPk bool) *plan.RuntimeFilterSpec {
	return &plan.RuntimeFilterSpec{
		Tag:         tag,
		UpperLimit:  upperlimit,
		Expr:        expr,
		MatchPrefix: matchPrefix,
		NotOnPk:     notOnPk,
	}
}

func MakeIntervalExpr(num int64, str string) *Expr {
	arg0 := makePlan2Int64ConstExprWithType(num)
	arg1 := makePlan2StringConstExprWithType(str, false)
	return &plan.Expr{
		Typ: plan.Type{
			Id: int32(types.T_interval),
		},
		Expr: &plan.Expr_List{
			List: &plan.ExprList{
				List: []*Expr{arg0, arg1},
			},
		},
	}
}

func GetColExpr(typ Type, relpos int32, colpos int32) *plan.Expr {
	return &plan.Expr{
		Typ: typ,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				RelPos: relpos,
				ColPos: colpos,
			},
		},
	}
}

func MakeSerialExtractExpr(ctx context.Context, fromExpr *Expr, origType Type, serialIdx int64) (*Expr, error) {
	return BindFuncExprImplByPlanExpr(ctx, "serial_extract", []*plan.Expr{
		fromExpr,
		{
			Typ: plan.Type{
				Id: int32(types.T_int64),
			},
			Expr: &plan.Expr_Lit{
				Lit: &plan.Literal{
					Value: &plan.Literal_I64Val{I64Val: serialIdx},
				},
			},
		},
		{
			Typ: origType,
			Expr: &plan.Expr_T{
				T: &plan.TargetType{},
			},
		},
	})
}

func MakeInExpr(ctx context.Context, left *Expr, length int32, data []byte, matchPrefix bool) *Expr {
	rightArg := &plan.Expr{
		Typ: left.Typ,
		Expr: &plan.Expr_Vec{
			Vec: &plan.LiteralVec{
				Len:  length,
				Data: data,
			},
		},
	}

	funcID := function.InFunctionEncodedID
	funcName := function.InFunctionName
	if matchPrefix {
		// The serialized RHS is a materialized candidate set. Mark it as a
		// tuple so overload resolution preserves set rather than row-scalar
		// semantics; Expr_Vec execution still unmarshals the stored vector.
		rightArg.Typ = plan.Type{Id: int32(types.T_tuple)}
		funcID = function.PrefixInFunctionEncodedID
		funcName = function.PrefixInFunctionName
	}
	args := []types.Type{makeTypeByPlan2Expr(left), makeTypeByPlan2Expr(rightArg)}
	fGet, err := function.GetFunctionByName(ctx, funcName, args)
	if err == nil {
		funcID = fGet.GetEncodedOverloadID()
	}
	inExpr := &plan.Expr{
		Typ: plan.Type{
			Id:          int32(types.T_bool),
			NotNullable: left.Typ.NotNullable,
		},
		Expr: &plan.Expr_F{
			F: &plan.Function{
				Func: &plan.ObjectRef{
					Obj:     funcID,
					ObjName: funcName,
				},
				Args: []*plan.Expr{
					left,
					rightArg,
				},
			},
		},
	}
	return inExpr
}

// FillValuesOfParamsInPlan replaces the params by their values
func FillValuesOfParamsInPlan(ctx context.Context, preparePlan *Plan, paramVals []any) (*Plan, error) {
	switch preparePlan.Plan.(type) {
	case *plan.Plan_Tcl, *plan.Plan_Dcl:
		return nil, moerr.NewInvalidInput(ctx, "cannot prepare TCL and DCL statement")
	}

	copied := DeepCopyPlan(preparePlan)
	switch pp := copied.Plan.(type) {

	case *plan.Plan_Ddl:
		if pp.Ddl.Query != nil {
			err := replaceParamVals(ctx, copied, paramVals)
			if err != nil {
				return nil, err
			}
		}

	case *plan.Plan_Query:
		err := replaceParamVals(ctx, copied, paramVals)
		if err != nil {
			return nil, err
		}
	}
	return copied, nil
}

type ParamValue struct {
	Value any
	IsBin bool
}

func replaceParamVals(ctx context.Context, plan0 *Plan, paramVals []any) error {
	params := make([]*Expr, len(paramVals))
	for i, val := range paramVals {
		isBin := false
		if param, ok := val.(ParamValue); ok {
			val = param.Value
			isBin = param.IsBin
		}
		if val == nil {
			pc := &plan.Literal{
				Isnull: true,
				Value:  &plan.Literal_Sval{Sval: ""},
			}
			params[i] = &plan.Expr{
				Expr: &plan.Expr_Lit{
					Lit: pc,
				},
			}
		} else {
			pc := &plan.Literal{IsBin: isBin}
			pc.Value = &plan.Literal_Sval{Sval: fmt.Sprintf("%v", val)}
			params[i] = &plan.Expr{
				Expr: &plan.Expr_Lit{
					Lit: pc,
				},
			}
		}
	}
	paramRule := NewResetParamRefRule(ctx, params)
	VisitQuery := NewVisitPlan(plan0, []VisitPlanRule{paramRule})
	err := VisitQuery.Visit(ctx)
	if err != nil {
		return err
	}
	return nil
}

// XXX: Any code relying on Name in ColRef, except for "explain", is bad design and practically buggy.
func (builder *QueryBuilder) addNameByColRef(tag int32, tableDef *plan.TableDef) {
	for i, col := range tableDef.Cols {
		builder.nameByColRef[[2]int32{tag, int32(i)}] = tableDef.Name + "." + col.Name
	}
}

func GetRowSizeFromTableDef(tableDef *TableDef, ignoreHiddenKey bool) float64 {
	size := int32(0)
	for _, col := range tableDef.Cols {
		if col.Hidden && ignoreHiddenKey {
			continue
		}
		if col.Typ.Width > 0 {
			size += col.Typ.Width
			continue
		}
		typ := types.T(col.Typ.Id).ToType()
		if typ.Width > 0 {
			size += typ.Width
		} else {
			size += typ.Size
		}
	}
	return float64(size)
}

type UnorderedSet[T ~string | ~int] map[T]int

func (set UnorderedSet[T]) Insert(val T) {
	set[val] = 0
}

func (set UnorderedSet[T]) Find(val T) bool {
	if _, ok := set[val]; ok {
		return ok
	}
	return false
}

// RemoveIf removes the elements that pred is true.
func RemoveIf[T any](data []T, pred func(t T) bool) []T {
	if len(data) == 0 {
		return data
	}
	res := 0
	for i := 0; i < len(data); i++ {
		if !pred(data[i]) {
			if res != i {
				data[res] = data[i]
			}
			res++
		}
	}
	return data[:res]
}

func Find[T ~string | ~int, S any](data map[T]S, val T) bool {
	if len(data) == 0 {
		return false
	}
	if _, exists := data[val]; exists {
		return true
	}
	return false
}

func containGrouping(expr *Expr) bool {
	var ret bool

	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_F:
		for _, arg := range exprImpl.F.Args {
			ret = ret || containGrouping(arg)
		}
		ret = ret || (exprImpl.F.Func.ObjName == "grouping")
	case *plan.Expr_Col:
		ret = false
	}

	return ret
}

func checkGrouping(ctx context.Context, expr *Expr) error {
	if containGrouping(expr) {
		return moerr.NewSyntaxError(ctx, "aggregate function grouping not allowed in WHERE clause")
	}
	return nil
}

func canFoldExprTree(expr *Expr) bool {
	if expr == nil {
		return true
	}
	switch e := expr.Expr.(type) {
	case *plan.Expr_Col, *plan.Expr_Vec:
		return false
	case *plan.Expr_List:
		if e.List == nil {
			return true
		}
		for _, item := range e.List.List {
			if !canFoldExprTree(item) {
				return false
			}
		}
		return true
	case *plan.Expr_F:
		if e.F == nil || e.F.Func == nil {
			return false
		}
		f, exists := function.GetFunctionByIdWithoutError(e.F.Func.GetObj())
		if !exists || f.CannotFold() || f.HasRowScopedDiagnostics() || function.MayWarnOnIntegerCast(e.F) {
			return false
		}
		for _, arg := range e.F.Args {
			if !canFoldExprTree(arg) {
				return false
			}
		}
		return true
	default:
		return true
	}
}

// a > current_time() + 1 and b < ? + c and d > ? + 2
// =>
// a > foldVal1 and b < foldVal2 + c and d > foldVal3
func ReplaceFoldExpr(proc *process.Process, expr *Expr, exes *[]colexec.ExpressionExecutor) (bool, error) {
	allCanFold := true
	var err error

	fn := expr.GetF()
	if fn == nil {
		switch expr.Expr.(type) {
		case *plan.Expr_List:
			return canFoldExprTree(expr), nil
		case *plan.Expr_Col:
			return false, nil
		case *plan.Expr_Vec:
			return false, nil
		default:
			return true, nil
		}
	}

	overloadID := fn.Func.GetObj()
	f, exists := function.GetFunctionByIdWithoutError(overloadID)
	if !exists {
		panic("ReplaceFoldVal: function not exist")
	}
	if f.IsAgg() || f.IsWin() {
		panic("ReplaceFoldVal: agg or window function")
	}

	// Volatile or diagnostic-bearing functions must run in the execution attempt, never as a scan bound.
	if f.CannotFold() || f.HasRowScopedDiagnostics() || function.MayWarnOnIntegerCast(fn) {
		return false, nil
	}

	argFold := make([]bool, len(fn.Args))
	for i := range fn.Args {
		argFold[i], err = ReplaceFoldExpr(proc, fn.Args[i], exes)
		if err != nil {
			return false, err
		}
		if !argFold[i] {
			allCanFold = false
		}
	}

	if allCanFold {
		return true, nil
	} else {
		for i, canFold := range argFold {
			if canFold {
				fn.Args[i], err = ConstantFold(batch.EmptyForConstFoldBatch, fn.Args[i], proc, false, true)
				if err != nil {
					return false, err
				}
				if _, ok := fn.Args[i].Expr.(*plan.Expr_Vec); ok {
					continue
				}

				exprExecutor, err := colexec.NewExpressionExecutor(proc, fn.Args[i])
				if err != nil {
					return false, err
				}
				newID := len(*exes)
				*exes = append(*exes, exprExecutor)

				fn.Args[i] = &plan.Expr{
					Typ: fn.Args[i].Typ,
					Expr: &plan.Expr_Fold{
						Fold: &plan.FoldVal{
							Id: int32(newID),
						},
					},
					AuxId:       fn.Args[i].AuxId,
					Ndv:         fn.Args[i].Ndv,
					Selectivity: fn.Args[i].Selectivity,
				}

			}
		}
		return false, nil
	}
}

func EvalFoldExpr(proc *process.Process, expr *Expr, executors *[]colexec.ExpressionExecutor) (err error) {
	switch ef := expr.Expr.(type) {
	case *plan.Expr_Fold:
		var vec *vector.Vector
		idx := int(ef.Fold.Id)
		if idx >= len(*executors) {
			panic("EvalFoldVal: fold id not exist")
		}
		exe := (*executors)[idx]
		var data []byte
		var err error

		if _, ok := exe.(*colexec.ListExpressionExecutor); ok {
			vec, err = exe.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
			if err != nil {
				return err
			}
			// Nullable folded lists must keep their null bitmap aligned with values.
			if !vec.IsConstNull() && !vec.GetNulls().Any() {
				vec.InplaceSortAndCompact()
			}
			sanitizeNativeVectorCollation(vec)
			data, err = vec.MarshalBinary()
			if err != nil {
				return err
			}
			ef.Fold.IsConst = false
		} else {
			vec, err = exe.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
			if err != nil {
				return err
			}
			data, _ = getConstantBytes(vec, false, 0)
			ef.Fold.IsConst = true
		}
		ef.Fold.Data = data
	case *plan.Expr_F:
		for i := range ef.F.Args {
			err = EvalFoldExpr(proc, ef.F.Args[i], executors)
			if err != nil {
				return err
			}
		}
	}

	return nil
}

func HasFoldExprForList(exprs []*Expr) bool {
	for _, e := range exprs {
		hasFoldExpr := HasFoldValExpr(e)
		if hasFoldExpr {
			return true
		}
	}
	return false
}

func HasFoldValExpr(expr *Expr) bool {
	switch ef := expr.Expr.(type) {
	case *plan.Expr_Fold:
		return true
	case *plan.Expr_F:
		for i := range ef.F.Args {
			hasFoldExpr := HasFoldValExpr(ef.F.Args[i])
			if hasFoldExpr {
				return true
			}
		}
	}
	return false
}

func getConstantBytes(vec *vector.Vector, transAll bool, row uint64) (ret []byte, can bool) {
	if vec.IsConstNull() || vec.GetNulls().Contains(row) {
		return
	}
	can = true
	switch vec.GetType().Oid {
	case types.T_bool:
		val := vector.MustFixedColNoTypeCheck[bool](vec)[row]
		ret = types.EncodeBool(&val)

	case types.T_bit:
		val := vector.MustFixedColNoTypeCheck[uint64](vec)[row]
		ret = types.EncodeUint64(&val)

	case types.T_int8:
		val := vector.MustFixedColNoTypeCheck[int8](vec)[row]
		ret = types.EncodeInt8(&val)

	case types.T_int16:
		val := vector.MustFixedColNoTypeCheck[int16](vec)[row]
		ret = types.EncodeInt16(&val)

	case types.T_int32:
		val := vector.MustFixedColNoTypeCheck[int32](vec)[row]
		ret = types.EncodeInt32(&val)

	case types.T_int64:
		val := vector.MustFixedColNoTypeCheck[int64](vec)[row]
		ret = types.EncodeInt64(&val)

	case types.T_uint8:
		val := vector.MustFixedColNoTypeCheck[uint8](vec)[row]
		ret = types.EncodeUint8(&val)

	case types.T_uint16:
		val := vector.MustFixedColNoTypeCheck[uint16](vec)[row]
		ret = types.EncodeUint16(&val)

	case types.T_uint32:
		val := vector.MustFixedColNoTypeCheck[uint32](vec)[row]
		ret = types.EncodeUint32(&val)

	case types.T_uint64:
		val := vector.MustFixedColNoTypeCheck[uint64](vec)[row]
		ret = types.EncodeUint64(&val)

	case types.T_float32:
		val := vector.MustFixedColNoTypeCheck[float32](vec)[row]
		ret = types.EncodeFloat32(&val)

	case types.T_float64:
		val := vector.MustFixedColNoTypeCheck[float64](vec)[row]
		ret = types.EncodeFloat64(&val)

	case types.T_varchar, types.T_char,
		types.T_binary, types.T_varbinary, types.T_text, types.T_blob, types.T_datalink:
		ret = []byte(vec.GetStringAt(int(row)))

	case types.T_json:
		if !transAll {
			can = false
			return
		}
		ret = []byte(vec.GetStringAt(int(row)))

	case types.T_timestamp:
		val := vector.MustFixedColNoTypeCheck[types.Timestamp](vec)[row]
		ret = types.EncodeTimestamp(&val)

	case types.T_date:
		val := vector.MustFixedColNoTypeCheck[types.Date](vec)[row]
		ret = types.EncodeDate(&val)

	case types.T_time:
		val := vector.MustFixedColNoTypeCheck[types.Time](vec)[row]
		ret = types.EncodeTime(&val)

	case types.T_datetime:
		val := vector.MustFixedColNoTypeCheck[types.Datetime](vec)[row]
		ret = types.EncodeDatetime(&val)

	case types.T_enum:
		if !transAll {
			can = false
			return
		}
		val := vector.MustFixedColNoTypeCheck[types.Enum](vec)[row]
		ret = types.EncodeEnum(&val)

	case types.T_decimal64:
		val := vector.MustFixedColNoTypeCheck[types.Decimal64](vec)[row]
		ret = types.EncodeDecimal64(&val)

	case types.T_decimal128:
		val := vector.MustFixedColNoTypeCheck[types.Decimal128](vec)[row]
		ret = types.EncodeDecimal128(&val)

	case types.T_uuid:
		val := vector.MustFixedColNoTypeCheck[types.Uuid](vec)[row]
		ret = types.EncodeUuid(&val)

	default:
		can = false
	}

	return
}

//func getOffsetFromUTC() string {
//	now := time.Now()
//	_, localOffset := now.Zone()
//	return offsetToString(localOffset)
//}
//
//func offsetToString(offset int) string {
//	hours := offset / 3600
//	minutes := (offset % 3600) / 60
//	if hours < 0 {
//		return fmt.Sprintf("-%02d:%02d", -hours, -minutes)
//	}
//	return fmt.Sprintf("+%02d:%02d", hours, minutes)
//}

// do not lock table if lock no rows now.
// if need to lock table, uncomment these codes
// func getLockTableAtTheEnd(tableDef *TableDef) bool {
// if tableDef.Pkey.PkeyColName == catalog.FakePrimaryKeyColName || //fake pk, skip
// 	tableDef.Partition != nil { // unsupport partition table
// 	return false
// }
// return !strings.HasPrefix(tableDef.Name, catalog.IndexTableNamePrefix)
// }

// DbNameOfObjRef return subscription name of ObjectRef if exists, to avoid the mismatching of account id and db name
func DbNameOfObjRef(objRef *ObjectRef) string {
	if objRef.SubscriptionName == "" {
		return objRef.SchemaName
	}
	return objRef.SubscriptionName
}
func doResolveTimeStamp(timeStamp string) (ts int64, err error) {
	loc, err := time.LoadLocation("Local")
	if err != nil {
		return 0, err
	}
	if len(timeStamp) == 0 {
		return 0, moerr.NewInvalidInputNoCtx("timestamp is empty")
	}
	t, err := time.ParseInLocation("2006-01-02 15:04:05", timeStamp, loc)
	if err != nil {
		return 0, moerr.NewInvalidInputNoCtxf("invalid timestamp format: %s", timeStamp)
	}
	ts = t.UTC().UnixNano()
	return ts, nil
}
