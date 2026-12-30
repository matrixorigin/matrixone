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
	"math/big"
	"path"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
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
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func hasCorrCol(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_Dependent:
		for _, args := range [][]*plan.Expr{exprImpl.Dependent.Inputs, exprImpl.Dependent.Lhs} {
			for _, arg := range args {
				if hasCorrCol(arg) {
					return true
				}
			}
		}
		return false
	case *plan.Expr_Corr:
		return true

	case *plan.Expr_F:
		for _, arg := range exprImpl.F.Args {
			if hasCorrCol(arg) {
				return true
			}
		}
		return false

	case *plan.Expr_List:
		for _, arg := range exprImpl.List.List {
			if hasCorrCol(arg) {
				return true
			}
		}
		return false

	default:
		return false
	}
}

func hasSubquery(expr *plan.Expr) bool {
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_Sub:
		return true

	case *plan.Expr_F:
		for _, arg := range exprImpl.F.Args {
			if hasSubquery(arg) {
				return true
			}
		}
		return false

	case *plan.Expr_List:
		for _, arg := range exprImpl.List.List {
			if hasSubquery(arg) {
				return true
			}
		}
		return false

	default:
		return false
	}
}

func HasTag(expr *plan.Expr, tag int32) bool {
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_Col:
		return exprImpl.Col.RelPos == tag

	case *plan.Expr_F:
		for _, arg := range exprImpl.F.Args {
			if HasTag(arg, tag) {
				return true
			}
		}
		return false

	case *plan.Expr_List:
		for _, arg := range exprImpl.List.List {
			if HasTag(arg, tag) {
				return true
			}
		}
		return false

	default:
		return false
	}
}

func decreaseDepthAndDispatch(preds []*plan.Expr) ([]*plan.Expr, []*plan.Expr) {
	filterPreds := make([]*plan.Expr, 0, len(preds))
	joinPreds := make([]*plan.Expr, 0, len(preds))

	for _, pred := range preds {
		newPred, correlated := decreaseDepth(pred)
		if !correlated {
			joinPreds = append(joinPreds, newPred)
			continue
		}
		filterPreds = append(filterPreds, newPred)
	}

	return filterPreds, joinPreds
}

func decreaseDepth(expr *plan.Expr) (*plan.Expr, bool) {
	var correlated bool

	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_Corr:
		if exprImpl.Corr.Depth > 1 {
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

	case *plan.Expr_F:
		var tmp bool
		for i, arg := range exprImpl.F.Args {
			exprImpl.F.Args[i], tmp = decreaseDepth(arg)
			correlated = correlated || tmp
		}
	}

	return expr, correlated
}

func getJoinSide(expr *plan.Expr, leftTags, rightTags map[int32]bool, markTag int32) (side int8) {
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_F:
		for _, arg := range exprImpl.F.Args {
			side |= getJoinSide(arg, leftTags, rightTags, markTag)
		}

	case *plan.Expr_Col:
		if leftTags[exprImpl.Col.RelPos] {
			side = JoinSideLeft
		} else if rightTags[exprImpl.Col.RelPos] {
			side = JoinSideRight
		} else if exprImpl.Col.RelPos == markTag {
			side = JoinSideMark
		}

	case *plan.Expr_Corr:
		side = JoinSideCorrelated
	}

	return
}

func getJoinSideWithOuterScope(expr *plan.Expr, leftTags, rightTags map[int32]bool, markTag int32) (side int8) {
	if expr == nil {
		return JoinSideOuter
	}
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_F:
		if exprImpl.F == nil || exprImpl.F.Func == nil {
			return JoinSideOuter
		}
		for _, arg := range exprImpl.F.Args {
			side |= getJoinSideWithOuterScope(arg, leftTags, rightTags, markTag)
		}
	case *plan.Expr_List:
		if exprImpl.List == nil {
			return JoinSideOuter
		}
		for _, arg := range exprImpl.List.List {
			side |= getJoinSideWithOuterScope(arg, leftTags, rightTags, markTag)
		}
	case *plan.Expr_Col:
		if exprImpl.Col == nil {
			return JoinSideOuter
		}
		tag := exprImpl.Col.RelPos
		if leftTags[tag] {
			side = JoinSideLeft
		} else if rightTags[tag] {
			side = JoinSideRight
		} else if tag == markTag {
			side = JoinSideMark
		} else {
			side = JoinSideOuter
		}
	case *plan.Expr_Corr:
		side = JoinSideCorrelated
	case *plan.Expr_Lit, *plan.Expr_P, *plan.Expr_V, *plan.Expr_T, *plan.Expr_Vec, *plan.Expr_Fold:
		// Literal.Src records provenance, not an executable column dependency.
	default:
		// Unbound or non-scalar forms cannot prove single-input evaluation.
		side = JoinSideOuter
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
		for i, arg := range exprImpl.List.List {
			exprImpl.List.List[i] = replaceColRefs(arg, tag, projects)
		}
	case *plan.Expr_Dependent:
		for i, arg := range exprImpl.Dependent.Inputs {
			exprImpl.Dependent.Inputs[i] = replaceColRefs(arg, tag, projects)
		}
		for i, arg := range exprImpl.Dependent.Lhs {
			exprImpl.Dependent.Lhs[i] = replaceColRefs(arg, tag, projects)
		}
		// Comparison columns refer to the reducer's lhs/rhs tuples.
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

// Tag -1 matches by position, just like replaceColRefsForSet.
func replaceColRefsIntroducesVolatile(expr *plan.Expr, tag int32, projects []*plan.Expr) bool {
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_F:
		for _, arg := range exprImpl.F.Args {
			if replaceColRefsIntroducesVolatile(arg, tag, projects) {
				return true
			}
		}
	case *plan.Expr_Col:
		colRef := exprImpl.Col
		if tag != -1 && colRef.RelPos != tag {
			return false
		}
		return colRef.ColPos < 0 || int(colRef.ColPos) >= len(projects) || ContainsVolatileFunction(projects[colRef.ColPos])
	case *plan.Expr_W:
		if replaceColRefsIntroducesVolatile(exprImpl.W.WindowFunc, tag, projects) {
			return true
		}
		for _, arg := range exprImpl.W.PartitionBy {
			if replaceColRefsIntroducesVolatile(arg, tag, projects) {
				return true
			}
		}
		for _, order := range exprImpl.W.OrderBy {
			if replaceColRefsIntroducesVolatile(order.Expr, tag, projects) {
				return true
			}
		}
	}

	return false
}

func replaceColRefsForSet(expr *plan.Expr, projects []*plan.Expr) *plan.Expr {
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_F:
		for i, arg := range exprImpl.F.Args {
			exprImpl.F.Args[i] = replaceColRefsForSet(arg, projects)
		}

	case *plan.Expr_Col:
		expr = DeepCopyExpr(projects[exprImpl.Col.ColPos])
	}

	return expr
}

func splitAndBindCondition(astExpr tree.Expr, expandAlias ExpandAliasMode, ctx *BindContext) ([]*plan.Expr, error) {
	conds := splitAstConjunction(astExpr)
	exprs := make([]*plan.Expr, len(conds))
	for i, cond := range conds {
		cond, err := ctx.qualifyColumnNames(cond, expandAlias)
		if err != nil {
			return nil, err
		}

		expr, err := ctx.binder.BindExpr(cond, 0, true)
		if err != nil {
			return nil, err
		}
		// WHERE, HAVING and JOIN ON are executable scalar boundaries. Check
		// before boolean coercion so an interval pseudo-value reports the real
		// contract violation instead of an incidental INTERVAL-to-BOOL cast
		// overload error.
		if err = rejectStandaloneIntervalExpr(ctx.binder.GetContext(), expr, "predicate"); err != nil {
			return nil, err
		}
		needCast := true
		fn := expr.GetF()
		if fn != nil {
			// fulltext_match / bm25_match are rewritten to an index-scan join by the
			// optimizer; leave them un-cast so the rewrite can find them by name in the
			// filter list (a wrapping cast(... AS BOOL) would hide the function).
			needCast = fn.Func.ObjName != "fulltext_match"
		}
		// expr must be bool type, if not, try to do type convert
		// but just ignore the subQuery. It will be solved at optimizer.
		if expr.GetSub() == nil && needCast {
			if ctx.builder != nil && ctx.builder.queryPublication != nil && !queryPublicationTruthType(expr.Typ) {
				return nil, moerr.NewNotSupported(ctx.binder.GetContext(), "session-dependent predicate in a query publication")
			}
			// A GROUP BY can flatten a bare HAVING ENUM/SET condition into its
			// display reference. Restore the stored ordinal/bitmap before the
			// BOOL cast so truth follows MySQL numeric semantics. Ungrouped
			// display wrappers and unrelated operands stay untouched for the
			// cast-time display rewrite below.
			if b, ok := ctx.binder.(interface {
				mysqlSpecialBooleanPredicateOperand(context.Context, *plan.Expr) (*plan.Expr, error)
			}); ok {
				recovered, recoveredErr := b.mysqlSpecialBooleanPredicateOperand(ctx.binder.GetContext(), expr)
				if recoveredErr != nil {
					return nil, recoveredErr
				}
				expr = recovered
			}
			expr, err = makePlan2CastExpr(ctx.binder.GetContext(), expr, plan.Type{Id: int32(types.T_bool)})
			if err != nil {
				return nil, err
			}
		}
		exprs[i] = ctx.foldPredicateTemporalConstants(expr)
	}

	return exprs, nil
}

// foldPredicateTemporalConstants materializes warning-free CAST('...' AS DATE)
// and similar constants of a completely bound predicate. Expression binding
// leaves an explicit temporal CAST alone because an integer consumer may still
// bind around it; here no consumer is left. Without this step the constant
// counts as a conversion that can warn, and the predicate stays above every
// join instead of reaching its scan. The exclusions are those of the binder:
// PREPARE keeps its sources for the zero-date policy of each EXECUTE.
func (bc *BindContext) foldPredicateTemporalConstants(expr *plan.Expr) *plan.Expr {
	if bc.builder == nil || bc.builder.isPrepareStatement || defines.IsNoEvaluationViewBinding(bc.binder.GetContext()) {
		return expr
	}
	proc := bc.builder.compCtx.GetProcess()
	var fold func(*plan.Expr) *plan.Expr
	fold = func(e *plan.Expr) *plan.Expr {
		if list := e.GetList(); list != nil {
			for i, item := range list.List {
				list.List[i] = fold(item)
			}
		}
		if fn := e.GetF(); fn != nil {
			for i, arg := range fn.Args {
				fn.Args[i] = fold(arg)
			}
		}
		return materializeTemporalTextConstant(proc, e)
	}
	return fold(expr)
}

// PredicateExpr returns the bound condition expr as the BOOL predicate a
// WHERE clause evaluates, for callers that bind a condition outside a query
// (the SHOW ... WHERE filters): a non-boolean condition, such as an untyped
// NULL or a number, is cast to BOOL with MySQL truth semantics.
func PredicateExpr(ctx context.Context, expr *plan.Expr) (*plan.Expr, error) {
	if err := rejectStandaloneIntervalExpr(ctx, expr, "predicate"); err != nil {
		return nil, err
	}
	return makePlan2CastExpr(ctx, expr, plan.Type{Id: int32(types.T_bool)})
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

// applyDistributivity (X AND B) OR (X AND C) OR (X AND D) => X AND (B OR C OR D)
// TODO: move it into optimizer
//
// Conjuncts are compared via a structural fingerprint (exprStructuralHash +
// exprStructuralEqual) rather than proto serialization. For deeply nested
// IN/OR trees the old Marshal path walked every expression twice (ProtoSize
// + writeTo) per lookup and dominated CPU; hashing traverses once with no
// allocation and collisions are rare enough that Equal rarely runs.
func applyDistributivity(ctx context.Context, expr *plan.Expr, exposeCrossTableKeys ...bool) *plan.Expr {
	exposeCrossTable := len(exposeCrossTableKeys) == 0 || exposeCrossTableKeys[0]
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_F:
		for i, arg := range exprImpl.F.Args {
			exprImpl.F.Args[i] = applyDistributivity(ctx, arg, exposeCrossTable)
		}

		if exprImpl.F.Func.ObjName != "or" {
			break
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

		rightRelations := make(map[int32]struct{}, 2)
		rightRelationsKnown := true
		legacyRelPos := int32(-1)
		for i, cond := range rightConds {
			h := exprStructuralHash(cond)
			entry := &rightEntry{cond: cond, side: JoinSideRight}
			rightEntries[i] = entry
			rightBuckets[h] = append(rightBuckets[h], entry)
			rightRelationsKnown = collectExprRelations(cond, rightRelations) && rightRelationsKnown
			if !exposeCrossTable {
				args := cond.GetF().GetArgs()
				if len(args) == 2 {
					if col := args[0].GetCol(); col != nil {
						if legacyRelPos == -1 {
							legacyRelPos = col.RelPos
						} else if legacyRelPos != col.RelPos {
							legacyRelPos = -2
						}
					}
				}
			}
		}
		// Keep single-table DNF intact for composite-key range folding. The old
		// first-argument heuristic missed columns hidden in BETWEEN/IN and the
		// second side of equalities, so a cross-table DNF could be mistaken for
		// a single-table predicate and hide a common hash-join key.
		if exposeCrossTable && rightRelationsKnown && len(rightRelations) == 1 ||
			!exposeCrossTable && legacyRelPos >= 0 {
			return expr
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
			if matched != nil {
				// Factoring evaluates a common predicate before the residual OR.
				// Keep predicates that are not proven total in both residual
				// branches, but do not let one such predicate hide an independent,
				// safe common join key.
				if !exposeCrossTable || isTruncationSafePredicateExpr(cond) {
					commonConds = append(commonConds, cond)
					matched.side = JoinSideBoth
				} else {
					leftOnlyConds = append(leftOnlyConds, cond)
				}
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
		expr, _ = combinePlanConjunction(ctx, commonConds)

		if len(leftOnlyConds) == 0 || len(rightOnlyConds) == 0 {
			return expr
		}

		leftExpr, _ := combinePlanConjunction(ctx, leftOnlyConds)
		rightExpr, _ := combinePlanConjunction(ctx, rightOnlyConds)

		leftExpr, _ = BindFuncExprImplByPlanExpr(ctx, "or", []*plan.Expr{leftExpr, rightExpr})

		expr, _ = BindFuncExprImplByPlanExpr(ctx, "and", []*plan.Expr{expr, leftExpr})
	}

	return expr
}

func collectExprRelations(expr *plan.Expr, relations map[int32]struct{}) bool {
	if expr == nil {
		return true
	}
	switch item := expr.Expr.(type) {
	case *plan.Expr_Col:
		if item.Col == nil || item.Col.RelPos < 0 {
			return false
		}
		relations[item.Col.RelPos] = struct{}{}
	case *plan.Expr_Corr:
		if item.Corr == nil || item.Corr.RelPos < 0 {
			return false
		}
		relations[item.Corr.RelPos] = struct{}{}
	case *plan.Expr_F:
		if item.F != nil {
			for _, arg := range item.F.Args {
				if !collectExprRelations(arg, relations) {
					return false
				}
			}
		}
	case *plan.Expr_List:
		if item.List != nil {
			for _, arg := range item.List.List {
				if !collectExprRelations(arg, relations) {
					return false
				}
			}
		}
	case *plan.Expr_W:
		if item.W != nil {
			if !collectExprRelations(item.W.WindowFunc, relations) {
				return false
			}
			for _, arg := range item.W.PartitionBy {
				if !collectExprRelations(arg, relations) {
					return false
				}
			}
			for _, order := range item.W.OrderBy {
				if !collectExprRelations(order.Expr, relations) {
					return false
				}
			}
		}
	case *plan.Expr_Sub:
		if item.Sub != nil && !collectExprRelations(item.Sub.Child, relations) {
			return false
		}
	case *plan.Expr_Lit:
		if item.Lit != nil && !collectExprRelations(item.Lit.Src, relations) {
			return false
		}
	}
	return true
}

func unionSlice(left, right []string) []string {
	if len(left) < 1 {
		return right
	}
	if len(right) < 1 {
		return left
	}
	// Keep first-seen order: it decides the order of the filters derived from a
	// DNF, and a map's order would make the plan change from run to run.
	m := make(map[string]bool, len(left)+len(right))
	ret := make([]string, 0, len(left)+len(right))
	for _, list := range [][]string{left, right} {
		for _, s := range list {
			if !m[s] {
				m[s] = true
				ret = append(ret, s)
			}
		}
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

		// Verify all remaining arguments either:
		// 1. Don't contain any column references (literals/constants), OR
		// 2. Contain the same column reference as the first argument
		for i := 1; i < len(args); i++ {
			otherCol := extractColRefInFilter(args[i])
			if otherCol != nil {
				// If this argument has a column reference, it must match the first argument's column
				if col.RelPos != otherCol.RelPos || col.ColPos != otherCol.ColPos {
					return nil
				}
			}
			// If otherCol is nil, the argument is a literal/constant (no column reference), which is acceptable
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
		if onPredImpl.F.Func.ObjName != "=" || isJSONNumericComparisonArgs(onPredImpl.F.Args) {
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
	exprs := make([]*plan.Expr, 0, len(exprList))
	for _, expr := range exprList {
		exprs = append(exprs, splitPlanConjunction(expr)...)
	}
	return exprs
}

func splitPlanConjunction(expr *plan.Expr) []*plan.Expr {
	var exprs []*plan.Expr
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_F:
		if exprImpl.F.Func.ObjName == "and" && !conjunctionSharesMemoAcrossBranches(exprImpl.F.Args) {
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

// conjunctionSharesMemoAcrossBranches reports whether splitting an AND would
// separate occurrences that must share one volatile-expression memo cache.
func conjunctionSharesMemoAcrossBranches(args []*plan.Expr) bool {
	if len(args) != 2 {
		return false
	}
	left := make(map[int32]struct{})
	collectNegativeAuxIDs(args[0], left)
	if len(left) == 0 {
		return false
	}
	right := make(map[int32]struct{})
	collectNegativeAuxIDs(args[1], right)
	for id := range left {
		if _, ok := right[id]; ok {
			return true
		}
	}
	return false
}

func collectNegativeAuxIDs(expr *plan.Expr, ids map[int32]struct{}) {
	if expr == nil {
		return
	}
	if expr.AuxId < 0 {
		ids[expr.AuxId] = struct{}{}
	}
	switch e := expr.Expr.(type) {
	case *plan.Expr_F:
		if e.F != nil {
			for _, arg := range e.F.Args {
				collectNegativeAuxIDs(arg, ids)
			}
		}
	case *plan.Expr_List:
		if e.List != nil {
			for _, item := range e.List.List {
				collectNegativeAuxIDs(item, ids)
			}
		}
	case *plan.Expr_Lit:
		if e.Lit != nil {
			collectNegativeAuxIDs(e.Lit.Src, ids)
		}
	}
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

// PreparedPlanHasDeferredNumericFunction reports whether a prepared plan has
// a deferred numeric function argument whose overload was deferred until execution. This is
// kept as a plan-introspection helper for tests and diagnostics; execute-time
// eligibility is cached on PrepareStmt and must not call this walker for every
// execution.
func PreparedPlanHasDeferredNumericFunction(preparePlan *Plan) bool {
	return len(PreparedPlanNumericFallbackParamPositions(preparePlan)) > 0
}

// PreparedPlanNumericFallbackParamPositions returns the parameter positions
// whose value supplies a deferred numeric function argument or a private
// integer-argument conversion. The result is
// plan metadata, not an execute-time decision: callers can compute it once when a
// prepared plan is built and use it to decide whether runtime values must be
// decoded. In particular, this avoids scanning/deep-copying the entire plan
// on every ordinary execution.
func PreparedPlanNumericFallbackParamPositions(preparePlan *Plan) []int32 {
	numeric, _ := PreparedPlanNumericMarkers(preparePlan)
	return numeric
}

// PreparedPlanNumericMarkers collects ordinary numeric conversions and the
// independently evolving BIT_COUNT markers in one walk at PREPARE or rebind.
func PreparedPlanNumericMarkers(preparePlan *Plan) (numeric, bitCount []int32) {
	if preparePlan.GetQuery() == nil {
		return nil, nil
	}
	positions := make(map[int32]struct{})
	bitPositions := make(map[int32]struct{})
	query := preparePlan.GetQuery()
	for nodeID, node := range query.Nodes {
		if node == nil {
			continue
		}
		_ = plan.VisitExpressionsInOwner(node, func(expr *plan.Expr) error {
			fn := expr.GetF()
			_ = plan.VisitExprTree(expr, func(nested *plan.Expr) error {
				nestedFn := nested.GetF()
				if nestedFn != nil && nestedFn.Func != nil &&
					strings.EqualFold(nestedFn.Func.GetObjName(), "bit_count") &&
					len(nestedFn.Args) == 1 && isPreparedNumericFallbackExpr(nestedFn.Args[0]) {
					// A BIT_COUNT inside another expression has the same marker
					// contract as a direct projection. Explicit casts have no fallback.
					for pos := range preparedNumericValueParamPositions(nestedFn.Args[0]) {
						bitPositions[pos] = struct{}{}
					}
					return nil
				}
				for _, source := range integerArgumentSources(nested) {
					collectPreparedIntegerArgumentParamPositions(
						query, int32(nodeID), source, positions,
						make(map[[2]int32]struct{}), nil)
				}
				return nil
			})
			if fn == nil || fn.Func == nil {
				return nil
			}
			arg, ok := preparedNumericFallbackFunctionArg(fn)
			if !ok {
				return nil
			}
			for pos := range preparedNumericValueParamPositions(arg) {
				positions[pos] = struct{}{}
			}
			return nil
		})
	}
	return sortedParamPositions(positions), sortedParamPositions(bitPositions)
}

func sortedParamPositions(positions map[int32]struct{}) []int32 {
	if len(positions) == 0 {
		return nil
	}
	result := make([]int32, 0, len(positions))
	for pos := range positions {
		result = append(result, pos)
	}
	slices.Sort(result)
	return result
}

// preparedNodeOutputContainsParam follows projected columns through derived
// tables so set-operation reconciliation can see a marker hidden behind ColRef.
func preparedNodeOutputContainsParam(
	query *plan.Query, nodeID, colPos int32, visited map[[2]int32]struct{},
) bool {
	if query == nil || nodeID < 0 || int(nodeID) >= len(query.Nodes) || colPos < 0 {
		return false
	}
	key := [2]int32{nodeID, colPos}
	if _, seen := visited[key]; seen {
		return false
	}
	visited[key] = struct{}{}
	node := query.Nodes[nodeID]
	if node != nil && node.NodeType == plan.Node_FUNCTION_SCAN && colPos == 0 &&
		node.TableDef != nil && node.TableDef.TblFunc != nil &&
		node.TableDef.TblFunc.Name == "generate_series" &&
		len(node.TblFuncExprList) > 0 && node.TblFuncExprList[0].GetP() != nil {
		return true
	}
	if node == nil || int(colPos) >= len(node.ProjectList) || node.ProjectList[colPos] == nil {
		return false
	}
	expr := node.ProjectList[colPos]
	if preparedExprContainsParam(expr) {
		return true
	}
	found := false
	_ = plan.VisitExprTree(expr, func(nested *plan.Expr) error {
		col := nested.GetCol()
		if found || col == nil || col.ColPos < 0 {
			return nil
		}
		if col.RelPos >= 0 && int(col.RelPos) < len(node.Children) &&
			preparedNodeOutputContainsParam(query, node.Children[col.RelPos], col.ColPos, visited) {
			found = true
		} else if len(node.Children) == 1 &&
			preparedNodeOutputContainsParam(query, node.Children[0], col.ColPos, visited) {
			found = true
		}
		return nil
	})
	return found
}

// collectPreparedIntegerArgumentParamPositions follows only projected ColRef
// lineage from the private CAST's owning node. After scalar-subquery
// flattening, the outer CAST sees a ColRef while the contributing ParamRef
// remains in an inner PROJECT expression. Predicate-only markers stay outside
// this projection walk and cannot become value candidates.
func collectPreparedIntegerArgumentParamPositions(
	query *plan.Query,
	nodeID int32,
	expr *plan.Expr,
	positions map[int32]struct{},
	visited map[[2]int32]struct{},
	sources map[*plan.Expr]struct{},
) {
	if query == nil || expr == nil || nodeID < 0 || int(nodeID) >= len(query.Nodes) {
		return
	}
	for pos := range preparedNumericValueParamPositions(expr) {
		positions[pos] = struct{}{}
	}
	if sources != nil {
		// This occurrence is itself a value producer for the integer consumer,
		// even when flattening replaced its marker with a ColRef.
		sources[expr] = struct{}{}
	}
	visitPreparedIntegerValueExpr(expr, func(nested *plan.Expr) {
		if sources != nil && (nested.GetP() != nil || nested.GetF() != nil || nested.GetW() != nil) {
			// Every expression on this selected-value path belongs to the integer
			// source contract. Flattening may have replaced its marker with a
			// ColRef, so marker containment is not a valid admission test here.
			sources[nested] = struct{}{}
		}
		col := nested.GetCol()
		if col == nil || col.ColPos < 0 {
			return
		}
		node := query.Nodes[nodeID]
		if node == nil {
			return
		}
		// Aggregate and window outputs refer to local value producers, not
		// ordinary child projections. Resolve those producers before walking
		// their inputs; predicate/order-only parameters are not output values.
		var producer *plan.Expr
		if node.NodeType == plan.Node_AGG && col.RelPos == -2 {
			index := col.ColPos - int32(len(node.GroupBy))
			if index >= 0 && int(index) < len(node.AggList) {
				producer = node.AggList[index]
			}
		} else if node.NodeType == plan.Node_WINDOW && col.RelPos == -1 && len(node.Children) == 1 {
			childID := node.Children[0]
			if childID >= 0 && int(childID) < len(query.Nodes) && query.Nodes[childID] != nil {
				index := col.ColPos - int32(len(query.Nodes[childID].ProjectList))
				if index >= 0 && int(index) < len(node.WinSpecList) {
					producer = node.WinSpecList[index].GetW().GetWindowFunc()
				}
			}
		}
		if producer != nil {
			key := [2]int32{nodeID, -col.ColPos - 1}
			if _, seen := visited[key]; !seen {
				visited[key] = struct{}{}
				collectPreparedIntegerArgumentParamPositions(query, nodeID, producer, positions, visited, sources)
			}
			return
		}
		// AGG emits grouping columns as negative-relation ColRefs. Their value
		// lineage is the corresponding GROUP BY expression on this node, not a
		// child projection with the same column ordinal.
		if col.RelPos == -1 && node.NodeType == plan.Node_AGG &&
			int(col.ColPos) < len(node.GroupBy) && node.GroupBy[col.ColPos] != nil {
			// Use a distinct key namespace from child projections: the same
			// (node, column) pair was consumed to arrive at this AGG output.
			key := [2]int32{nodeID, -col.ColPos - 1}
			if _, ok := visited[key]; !ok {
				visited[key] = struct{}{}
				collectPreparedIntegerArgumentParamPositions(
					query, nodeID, node.GroupBy[col.ColPos], positions, visited, sources)
			}
			return
		}
		// A set output represents the same ordinal in every branch. RelPos=0
		// is an output encoding, not proof that only the left input contributes.
		var children []int32
		if isPreparedSetOperationNode(node.NodeType) {
			children = node.Children
		} else if col.RelPos >= 0 && int(col.RelPos) < len(node.Children) {
			children = node.Children[col.RelPos : col.RelPos+1]
		} else if len(node.Children) == 1 {
			children = node.Children
		}
		// SINK_SCAN/recursive CTE inputs are connected by step ordinals rather
		// than Children. Follow every producer step because each generation can
		// supply the same output column.
		for _, sourceStep := range node.SourceStep {
			if sourceStep >= 0 && int(sourceStep) < len(query.Steps) {
				children = append(children, query.Steps[sourceStep])
			}
		}
		anchorOwnsDomain := node.NodeType == plan.Node_RECURSIVE_CTE && len(children) > 0
		if sources != nil && (len(children) == 1 || anchorOwnsDomain) {
			// A recursive CTE's anchor (the first source step) owns its output
			// domain; recursive terms must conform to that schema.
			metadata := ensurePreparedNumericMetadata(nested)
			metadata.FallbackSource = true
			metadata.FallbackSourceNodeId = children[0]
			metadata.FallbackSourceColPos = col.ColPos
		}
		for _, childID := range children {
			key := [2]int32{childID, col.ColPos}
			if _, ok := visited[key]; ok || childID < 0 || int(childID) >= len(query.Nodes) {
				continue
			}
			child := query.Nodes[childID]
			if child == nil || int(col.ColPos) >= len(child.ProjectList) || child.ProjectList[col.ColPos] == nil {
				continue
			}
			visited[key] = struct{}{}
			collectPreparedIntegerArgumentParamPositions(
				query, childID, child.ProjectList[col.ColPos], positions, visited, sources)
		}
	})
}

// Visit only value-producing descendants of an integer source. CASE/IF
// conditions choose a result but do not supply its integer domain. A NULLIF
// comparison's marker must not acquire its result's integer conversion.
func visitPreparedIntegerValueExpr(expr *plan.Expr, visit func(*plan.Expr)) {
	if expr == nil {
		return
	}
	visit(expr)
	if lit := expr.GetLit(); lit != nil {
		visitPreparedIntegerValueExpr(lit.Src, visit)
	}
	if fn := expr.GetF(); fn != nil {
		for i, arg := range fn.Args {
			if isIntegerSelector(expr) {
				if fn.Func.ObjName == "case" && i%2 == 0 && i != len(fn.Args)-1 {
					continue
				}
				if fn.Func.ObjName != "case" && i == 0 {
					continue
				}
			}
			visitPreparedIntegerValueExpr(arg, visit)
		}
	}
	if list := expr.GetList(); list != nil {
		for _, item := range list.List {
			visitPreparedIntegerValueExpr(item, visit)
		}
	}
	if sub := expr.GetSub(); sub != nil {
		visitPreparedIntegerValueExpr(sub.Child, visit)
	}
	if window := expr.GetW(); window != nil {
		visitPreparedIntegerValueExpr(window.WindowFunc, visit)
		for _, item := range window.PartitionBy {
			visitPreparedIntegerValueExpr(item, visit)
		}
		for _, order := range window.OrderBy {
			if order != nil {
				visitPreparedIntegerValueExpr(order.Expr, visit)
			}
		}
		if window.Frame != nil {
			if window.Frame.Start != nil {
				visitPreparedIntegerValueExpr(window.Frame.Start.Val, visit)
			}
			if window.Frame.End != nil {
				visitPreparedIntegerValueExpr(window.Frame.End.Val, visit)
			}
		}
	}
}

func preparedComparisonHasNumericLiteral(expr *plan.Expr) bool {
	fn := expr.GetF()
	if fn == nil || fn.Func == nil || fn.Func.ObjName != "=" || len(fn.Args) != 2 {
		return false
	}
	for _, arg := range fn.Args {
		if lit := arg.GetLit(); lit != nil && !lit.Isnull {
			typ := types.T(arg.Typ.Id)
			if typ.IsInteger() || typ.IsFloat() || typ.IsDecimal() {
				return true
			}
		}
	}
	return false
}

func preparedNullValueExpr(expr *plan.Expr) bool {
	if expr.GetLit().GetIsnull() {
		return true
	}
	fn := expr.GetF()
	return fn != nil && fn.Func != nil && fn.Func.ObjName == "cast" && len(fn.Args) == 2 &&
		preparedNullValueExpr(fn.Args[0])
}

func preparedComparisonUsesResultMarker(positions map[int32]struct{}, result *plan.Expr) bool {
	for position := range preparedNumericValueParamPositions(result) {
		if _, ok := positions[position]; ok {
			return true
		}
	}
	return false
}

// PreparedPlanBitCountFallbackParamPositions returns unresolved BIT_COUNT
// marker positions whose prepare-time binary-string default must be rebound
// only when execution supplies a numeric domain.
func PreparedPlanBitCountFallbackParamPositions(preparePlan *Plan) []int32 {
	_, positions := PreparedPlanNumericMarkers(preparePlan)
	return positions
}

// PreparedPlanConversionParamPositions returns the marker positions used as
// the value operand of BIN/CONV. These functions defer their first-operand
// domain until EXECUTE, so SQL PREPARE needs the positions once per plan
// generation rather than rescanning the expression tree on every execution.
func PreparedPlanConversionParamPositions(preparePlan *Plan) []int32 {
	if preparePlan == nil {
		return nil
	}
	positions := make(map[int32]struct{})
	_ = plan.VisitExpressionsInOwner(preparePlan, func(expr *plan.Expr) error {
		fn := expr.GetF()
		if fn == nil || fn.Func == nil || len(fn.Args) == 0 {
			return nil
		}
		name := strings.ToLower(fn.Func.GetObjName())
		if name != "bin" && name != "conv" {
			return nil
		}
		if name == "conv" && len(fn.Args) != 3 {
			return nil
		}
		if position, ok := preparedParamPosition(fn.Args[0]); ok {
			positions[int32(position)] = struct{}{}
		}
		return nil
	})
	if len(positions) == 0 {
		return nil
	}
	result := make([]int32, 0, len(positions))
	for position := range positions {
		result = append(result, position)
	}
	slices.Sort(result)
	return result
}

// PreparedPlanInetNtoaParamPositions returns marker positions whose direct
// value is consumed by INET_NTOA. SQL EXECUTE uses this bounded plan metadata
// to carry temporal/JSON source provenance only to that function; the same
// marker can still retain the ordinary text transport contract elsewhere in
// the statement.
func PreparedPlanInetNtoaParamPositions(preparePlan *Plan) []int32 {
	if preparePlan == nil {
		return nil
	}
	positions := make(map[int32]struct{})
	_ = plan.VisitExpressionsInOwner(preparePlan, func(expr *plan.Expr) error {
		fn := expr.GetF()
		if fn == nil || fn.Func == nil ||
			!strings.EqualFold(fn.Func.GetObjName(), "inet_ntoa") || len(fn.Args) != 1 {
			return nil
		}
		if position, ok := preparedParamPosition(fn.Args[0]); ok {
			positions[int32(position)] = struct{}{}
			return nil
		}
		if position, ok := preparedResultParamPosition(fn.Args[0], "inet_ntoa"); ok {
			positions[int32(position)] = struct{}{}
		}
		return nil
	})
	if len(positions) == 0 {
		return nil
	}
	result := make([]int32, 0, len(positions))
	for position := range positions {
		result = append(result, position)
	}
	slices.Sort(result)
	return result
}

func isPreparedNumericFallbackFunction(name string) bool {
	switch strings.ToLower(name) {
	case "abs", "sign", "elt", "round", "truncate":
		return true
	default:
		return false
	}
}

func isPreparedNumericFallbackFunctionCall(name string, argCount int) bool {
	if !isPreparedNumericFallbackFunction(name) {
		return false
	}
	switch strings.ToLower(name) {
	case "elt":
		return argCount >= 2
	case "abs", "sign":
		return argCount == 1
	case "round", "truncate":
		return argCount == 1 || argCount == 2
	default:
		return false
	}
}

func preparedNumericFallbackFunctionArg(fn *plan.Function) (*plan.Expr, bool) {
	if fn == nil || fn.Func == nil ||
		!isPreparedNumericFallbackFunctionCall(fn.Func.GetObjName(), len(fn.Args)) {
		return nil, false
	}
	arg := fn.Args[0]
	if !isPreparedNumericFallbackExpr(arg) {
		return nil, false
	}
	return arg, true
}

func isPreparedNumericFallbackExpr(expr *plan.Expr) bool {
	return expr != nil && expr.GetPreparedNumeric().GetFallback()
}

func ensurePreparedNumericMetadata(expr *plan.Expr) *plan.PreparedNumericMetadata {
	if expr == nil {
		return nil
	}
	if expr.PreparedNumeric == nil {
		expr.PreparedNumeric = &plan.PreparedNumericMetadata{}
	}
	return expr.PreparedNumeric
}

func copyPreparedNumericMetadata(metadata *plan.PreparedNumericMetadata) *plan.PreparedNumericMetadata {
	if metadata == nil {
		return nil
	}
	return &plan.PreparedNumericMetadata{
		Fallback:                    metadata.Fallback,
		ParamPos:                    metadata.ParamPos,
		FallbackSource:              metadata.FallbackSource,
		FallbackSourceNodeId:        metadata.FallbackSourceNodeId,
		FallbackSourceColPos:        metadata.FallbackSourceColPos,
		ProvisionalResultCast:       metadata.ProvisionalResultCast,
		ProvisionalResultPeer:       metadata.ProvisionalResultPeer,
		ProvisionalResultPeerTypeId: metadata.ProvisionalResultPeerTypeId,
		ProvisionalResultPeerWidth:  metadata.ProvisionalResultPeerWidth,
		ProvisionalResultPeerScale:  metadata.ProvisionalResultPeerScale,
		StringDomainSource:          DeepCopyExpr(metadata.StringDomainSource),
		IfnullCommonValue:           metadata.IfnullCommonValue,
		ProjectedCommonValue:        metadata.ProjectedCommonValue,
	}
}

func rejectsNull(filter *plan.Expr, proc *process.Process) bool {
	if filter.GetF() != nil && filter.GetF().Func.ObjName == "in" && filter.GetF().Args[0].GetCol() != nil {
		return true // in is always null rejecting
	}

	filter = replaceColRefWithNull(DeepCopyExpr(filter))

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
		expr = plan.NewLiteralExpr(expr.Typ, &plan.Literal{Isnull: true})

	case *plan.Expr_F:
		for i, arg := range exprImpl.F.Args {
			exprImpl.F.Args[i] = replaceColRefWithNull(arg)
		}
	}

	return expr
}

func increaseRefCnt(expr *plan.Expr, inc int, colRefCnt map[[2]int32]int) {
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_Dependent:
		for _, args := range [][]*plan.Expr{exprImpl.Dependent.Inputs, exprImpl.Dependent.Lhs} {
			for _, arg := range args {
				increaseRefCnt(arg, inc, colRefCnt)
			}
		}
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
		if leaf, ok := leafByTag[exprImpl.Col.RelPos]; ok {
			hyperEdge[leaf] = true
		}

	case *plan.Expr_F:
		for _, arg := range exprImpl.F.Args {
			getHyperEdgeFromExpr(arg, leafByTag, hyperEdge)
		}
	case *plan.Expr_List:
		for _, arg := range exprImpl.List.List {
			getHyperEdgeFromExpr(arg, leafByTag, hyperEdge)
		}
	}
}

func getNumOfCharacters(str string) int {
	strRune := []rune(str)
	return len(strRune)
}

// Preserve every input until binding and execution. SQL formatting is lossy,
// and even identical inputs may produce different rows or have side effects.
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
			*unionTypes = append(*unionTypes, plan.Node_MINUS_ALL)
		} else {
			*unionTypes = append(*unionTypes, plan.Node_MINUS)
		}
	}
	return nil
}

// GetColumnMapByExpr adds an entry from the ColPos of each column of expr to
// the column's Seqnum in tableDef. A column whose name is not resolved gets no
// entry, and no data may be skipped because of it.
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
		colIdx, ok := util.ResolveTableColumn(tableDef, exprImpl.Col.Name)
		if !ok {
			// GetExprZoneMap treats a column without an entry as unknown.
			return
		}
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

func ExprIsZonemappable(ctx context.Context, expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	// Column-free is not the same as scan-invariant. A volatile function can
	// produce a new value for every row and must not be evaluated once more by
	// block pruning before the row-level filter runs.
	if containsVolatileFunction(expr) {
		return false
	}
	return exprIsZonemappable(ctx, expr)
}

func exprIsZonemappable(ctx context.Context, expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	if fn := expr.GetF(); fn != nil {
		kind := function.GetZoneMapEvaluation(fn)
		if kind == function.ZoneMapUnsupported {
			return false
		}
		if kind != function.ZoneMapConstant && kind != function.ZoneMapTemporal {
			candidate, _ := function.GetFunctionIsZonemappableById(ctx, fn.Func.GetObj())
			if !candidate {
				return false
			}
		}
		for _, arg := range fn.Args {
			if !exprIsZonemappable(ctx, arg) {
				return false
			}
		}
	}
	return true
}

// ConstantTranspose canonicalizes native comparison direction without moving
// arithmetic across an equality. Inverse arithmetic does not preserve floating
// rounding or checked integer/decimal overflow.
func ConstantTranspose(expr *plan.Expr, proc *process.Process) (*plan.Expr, error) {
	return normalizeNativeRangeDirection(expr, proc)
}

// Normalize native comparison direction consistently at the root and inside
// Boolean trees, retaining the original arithmetic evaluation domain.
func normalizeNativeRangeDirection(expr *plan.Expr, proc *process.Process) (*plan.Expr, error) {
	fn := expr.GetF()
	if hasNonNilFunctionArgs(fn, 2) {
		if fn.Func.ObjName == "and" || fn.Func.ObjName == "or" {
			var args []*plan.Expr
			for i, arg := range fn.Args {
				transposed, err := normalizeNativeRangeDirection(arg, proc)
				if err != nil {
					return nil, err
				}
				if transposed != arg {
					if args == nil {
						args = append([]*plan.Expr(nil), fn.Args...)
					}
					args[i] = transposed
				}
			}
			if args == nil {
				return expr, nil
			}
			return BindFuncExprImplByPlanExpr(proc.Ctx, fn.Func.ObjName, args)
		}
		// Scan consumers interpret native comparisons with the column on the left.
		if (isRangeOp(fn) || fn.Func.ObjName == "=") && fn.Args[1].GetCol() != nil && isRuntimeConstExpr(fn.Args[0]) {
			return BindFuncExprImplByPlanExpr(proc.Ctx, canonicalRangeOp(fn), []*plan.Expr{fn.Args[1], fn.Args[0]})
		}
	}
	return expr, nil
}

func ConstantFold(bat *batch.Batch, expr *plan.Expr, proc *process.Process, varAndParamIsConst bool, foldInExpr bool) (*plan.Expr, error) {
	return constantFoldWithPreparedExactSource(
		bat, expr, proc, varAndParamIsConst, foldInExpr, containsDynamicParam(expr), false, false)
}

func foldBoundConstant(ctx context.Context, expr *plan.Expr, proc *process.Process) (*plan.Expr, error) {
	return ConstantFold(batch.EmptyForConstFoldBatch, expr, processForBoundExpr(ctx, expr, proc), false, true)
}

func processForBoundExpr(ctx context.Context, expr *plan.Expr, proc *process.Process) *process.Process {
	if proc != nil && ctx != nil && containsJSONExtraction(expr) {
		// A binder fold can run after the previous pipeline has stopped.
		// Use the current request for this expression, including any JSON
		// extraction the executor still has to evaluate inside a parent call.
		proc = proc.NewNoContextChildProc(0)
		proc.Ctx = ctx
	}
	return proc
}

func containsJSONExtraction(expr *plan.Expr) bool {
	if fn := expr.GetF(); fn != nil {
		id, _ := function.DecodeOverloadID(fn.GetFunc().GetObj())
		if id == function.JSON_EXTRACT {
			return true
		}
		for _, arg := range fn.Args {
			if containsJSONExtraction(arg) {
				return true
			}
		}
	}
	for _, item := range expr.GetList().GetList() {
		if containsJSONExtraction(item) {
			return true
		}
	}
	return false
}

func constantFoldWithPreparedExactSource(
	bat *batch.Batch,
	expr *plan.Expr,
	proc *process.Process,
	varAndParamIsConst bool,
	foldInExpr bool,
	preservePreparedExactSource bool,
	spatialChecked bool,
	jsonFeatureChecked bool,
) (*plan.Expr, error) {
	if function.RequiresRuntimeEvaluation(expr) {
		return expr, nil
	}
	if expr.Typ.Id == int32(types.T_interval) {
		// INTERVAL is an executable argument type but has no standalone scalar
		// constant-fold representation. Keep it unchanged so callers can fold an
		// enclosing temporal expression or let a public scalar boundary reject it
		// without turning a bound expression into a planner panic.
		return expr, nil
	}

	// If it is Expr_List, perform constant folding on its elements
	if elist := expr.GetList(); elist != nil {
		exprList := elist.List
		cannotFold := false
		for i := range exprList {
			foldExpr, err := constantFoldWithPreparedExactSource(
				bat, exprList[i], proc, varAndParamIsConst, foldInExpr, preservePreparedExactSource, spatialChecked, jsonFeatureChecked)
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
		requiresStringProvenance, err := plan.RequiresMORPCVersion23StringProvenance(exprList)
		if err != nil {
			return nil, err
		}
		if requiresStringProvenance {
			// LiteralVec uses the stable Vector wire format, which cannot carry
			// per-item runtime string domains. Keep the literal list executable
			// and visible to the remote protocol capability analysis.
			return expr, nil
		}
		requiresDecimalProvenance, err := plan.RequiresMORPCVersion89DecimalLiteralSemantics(exprList)
		if err != nil {
			return nil, err
		}
		isSerialized := rule.ContainsSerializedLiteral(exprList)

		// LiteralVec has only a uniform source field. Keep mixed-owner lists
		// structured so each scalar literal retains its identity.
		listSource, uniform := rule.ListStringSource(exprList, proc)
		if !uniform {
			return expr, nil
		}
		vec, err := colexec.GenerateConstListExpressionExecutor(proc, exprList)
		if err != nil {
			return nil, err
		}
		defer vec.Free(proc.Mp())

		// Nullable IN-lists must keep their null bitmap aligned with values.
		if !vec.IsConstNull() && !vec.GetNulls().Any() {
			if err := vec.InplaceSortAndCompact(proc.Mp()); err != nil {
				return nil, err
			}
		}
		data, err := vec.MarshalBinary()
		if err != nil {
			return nil, err
		}

		return &plan.Expr{
			Typ: expr.Typ,
			Expr: &plan.Expr_Vec{
				Vec: &plan.LiteralVec{
					Len:                       int32(vec.Length()),
					Data:                      data,
					IsSerialized:              isSerialized,
					StringSource:              uint32(listSource),
					DecimalLiteralRequiresV82: requiresDecimalProvenance,
				},
			},
		}, nil
	}

	fn := expr.GetF()
	if fn == nil || proc == nil {
		return expr, nil
	}
	// Typed external routines are execute-time calls. Do not let statistics or
	// binder-side folding execute or replace a captured FunctionRef/revision.
	if fn.RoutineCall != nil {
		return expr, nil
	}

	overloadID := fn.Func.GetObj()
	functionID, _ := function.DecodeOverloadID(overloadID)
	if preservePreparedExactSource && rule.IsNullIntegerArgumentCast(expr) {
		return expr, nil
	}
	f, err := function.GetFunctionById(proc.Ctx, overloadID)
	if err != nil {
		return nil, err
	}
	// One feature walk preserves spatial and JSON admission identities. A
	// negative result covers every descendant: folding cannot introduce either
	// contract, and JSON ELT's selected subtree remains owned by its executor.
	if !spatialChecked || !jsonFeatureChecked {
		features, featureErr := plan.RequiredRemoteExpressionFeatures(expr)
		if featureErr != nil || (!spatialChecked && features.SpatialDistanceSemantics) ||
			(!jsonFeatureChecked && (features.JSONStringConsumerOverload || features.JSONOpaqueTextContracts && !historicalFloatDefaultFolding(proc.Ctx))) {
			return expr, nil
		}
		spatialChecked, jsonFeatureChecked = true, true
	}
	// Preserve lazy ELT evaluation instead of folding unselected arguments.
	if functionID == function.ELT && int32(overloadID) == 1 {
		return expr, nil
	}
	// Row-scoped diagnostics are admitted speculatively below; only a
	// warning-free evaluation may replace them with a literal.
	if f.IsVolatile() {
		return expr, nil
	}
	if rule.IsLegacyTimeAssignmentOutsideInternalRange(fn) {
		return expr, nil
	}
	if f.IsRealTimeRelated() && !varAndParamIsConst {
		return expr, nil
	}
	if preservePreparedExactSource && rule.IsImplicitFloatCastOfExplicitDecimalConstant(expr) {
		// Statistics and binder helpers use this generic folder before the
		// prepare optimizer runs. Preserve the same exact source boundary here,
		// otherwise the later prepared-only fold cannot recover lost digits.
		return expr, nil
	}
	isVec := false
	for i := range fn.Args {
		foldExpr, errFold := constantFoldWithPreparedExactSource(
			bat, fn.Args[i], proc, varAndParamIsConst, foldInExpr, preservePreparedExactSource, spatialChecked, jsonFeatureChecked)
		if errFold != nil {
			if functionID == function.CASE || functionID == function.IFF || functionID == function.COALESCE {
				// Selection owns branch errors. Retain the failing subtree for
				// runtime masking, but still fold safe constants in other branches
				// so const-only consumers do not lose their input contract.
				continue
			}
			return nil, errFold
		}
		fn.Args[i] = foldExpr
		isVec = isVec || foldExpr.GetVec() != nil && !rule.IsScalarConstantVector(foldExpr)
	}
	if preservePreparedExactSource && rule.ContainsSqlModeDependentTemporalCall(expr) {
		return expr, nil
	}
	if f.IsAgg() || f.IsWin() {
		return expr, nil
	}
	if !function.IsFoldCandidate(expr, varAndParamIsConst) {
		return expr, nil
	}
	if isVec && !rule.CanMaterializeConstantVector(expr) {
		return expr, nil
	}

	if rule.ContainsTruncatedFloatTextConversion(expr) {
		return expr, nil
	}

	// Preserve diagnostic-bearing division subtrees through their parents;
	// a later execution may use a different sql_mode or statement policy.
	if rule.ContainsSqlModeDependentDivision(expr) {
		return expr, nil
	}
	// Catalog proof can pre-fold independent children once while retaining
	// session-dependent islands for a later, private witness evaluation.
	if preserved, _ := proc.Ctx.Value(legacyFloatSessionFoldKey{}).(map[*plan.Expr]bool); preserved[expr] {
		return expr, nil
	}

	var text bool
	vec, free, warned, err := rule.EvaluateConstantExpression(proc, expr, bat, &text)
	if err != nil {
		return nil, err
	}
	defer free()
	if warned {
		return expr, nil
	}

	if isVec {
		requiresDecimalProvenance, err := plan.RequiresMORPCVersion89DecimalLiteralSemantics(fn.Args)
		if err != nil {
			return nil, err
		}
		data, err := vec.MarshalBinary()
		if err != nil {
			return expr, nil
		}

		return &plan.Expr{
			Typ: plan.Type{
				Id:               int32(vec.GetType().Oid),
				Scale:            vec.GetType().Scale,
				Width:            vec.GetType().Width,
				Charset:          uint32(vec.GetType().Charset),
				CollationVersion: uint32(vec.GetType().CollationVersion),
			},
			Expr: &plan.Expr_Vec{
				Vec: &plan.LiteralVec{
					Len:                       int32(vec.Length()),
					Data:                      data,
					StringSource:              uint32(rule.ExprStringSource(expr, proc)),
					DecimalLiteralRequiresV82: requiresDecimalProvenance,
				},
			},
		}, nil
	}
	source := rule.ExprStringSource(expr, proc)
	if function.LegacyPowerForTableDump(proc.Ctx) {
		// The released DEFAULT folder did not annotate computed scalar
		// literals with string-source provenance. Reproduce that encoding
		// when proving its POW binding, leaving current folding unchanged.
		source = types.StringSourceLiteral
	}
	c := rule.GetConstantValue(vec, false, 0, source)
	if c == nil {
		constant, err := rule.MaterializeDecimal256Constant(proc, expr, vec)
		if err != nil {
			return nil, err
		}
		if constant != nil {
			expr.Expr = &plan.Expr_Vec{Vec: constant}
		}
		return expr, nil
	}
	rule.PreserveFoldedLiteralStringDomain(expr, c)
	if text && !c.Isnull {
		c.LiteralForm = plan.StringLiteralForm_STRING_LITERAL_TEXT
	}
	rule.PreserveFoldedDecimalLiteralSemantics(expr, c)
	rule.MarkFoldedLiteralSerialized(overloadID, fn.Args, c)
	// This annotation is itself PREPARE provenance. An enclosing expression
	// can contain only ColRefs after relational binding, so a marker scan alone
	// cannot decide whether a later fold must retain the peer's exact source.
	if source, ok := rule.ProvisionalPreparedExactPeerSource(expr); ok {
		c.Src = source
	}
	// Schema consumers need the DIV precision source even when binding folds
	// the value before output provenance is captured. Reuse Literal.Src rather
	// than marking unrelated integer widths as decimal DIV results.
	if c.Src == nil && functionID == function.INTEGER_DIV &&
		expr.Typ.Width > 0 && expr.Typ.Width <= 20 && expr.Typ.Scale == 0 {
		c.Src = &plan.Expr{Typ: expr.Typ, Expr: expr.Expr}
	}
	ec := &plan.Expr_Lit{
		Lit: c,
	}
	expr.Expr = ec
	return expr, nil
}

// unwindTupleComparison expands a row ordering comparison. Each field before the
// last occurs in a strict and in an equality comparison; share, if set, receives
// both bound comparisons before they are combined.
func unwindTupleComparison(
	ctx context.Context, nonEqOp, op string, leftExprs, rightExprs []*plan.Expr, idx int,
	share func(strict, equal *plan.Expr) error,
) (*plan.Expr, error) {
	if idx == len(leftExprs)-1 {
		return BindFuncExprImplByPlanExpr(ctx, op, []*plan.Expr{
			leftExprs[idx],
			rightExprs[idx],
		})
	}

	expr, err := BindFuncExprImplByPlanExpr(ctx, nonEqOp, []*plan.Expr{
		DeepCopyExpr(leftExprs[idx]),
		DeepCopyExpr(rightExprs[idx]),
	})
	if err != nil {
		return nil, err
	}

	eqExpr, err := BindFuncExprImplByPlanExpr(ctx, "=", []*plan.Expr{
		leftExprs[idx],
		rightExprs[idx],
	})
	if err != nil {
		return nil, err
	}

	if share != nil {
		if err = share(expr, eqExpr); err != nil {
			return nil, err
		}
	}

	tailExpr, err := unwindTupleComparison(ctx, nonEqOp, op, leftExprs, rightExprs, idx+1, share)
	if err != nil {
		return nil, err
	}

	tailExpr, err = BindFuncExprImplByPlanExpr(ctx, "and", []*plan.Expr{eqExpr, tailExpr})
	if err != nil {
		return nil, err
	}

	return BindFuncExprImplByPlanExpr(ctx, "or", []*plan.Expr{expr, tailExpr})
}

// checkNoNeedCast
// if constant's type higher than column's type
// and constant's value in range of column's type, then no cast was needed
// hasTrailingZeros checks if a decimal constant has trailing zeros that can be safely truncated
// to match the column's scale, allowing index usage
func hasTrailingZeros(constExpr *plan.Expr, constT types.Type, columnScale int32) bool {
	hasZeros, proven := decimalTrailingZerosStatus(constExpr, constT, columnScale)
	// Every coercion consumer (including IN and BETWEEN) must record the
	// dependency before a cast or list fold can replace its source literal.
	if decimalSuffixUsesExtendedSemantics(constExpr, constT, columnScale, hasZeros, proven) {
		unwrapCast(constExpr).GetLit().DecimalLiteralRequiresV82 = true
	}
	return hasZeros
}

// decimalTrailingZerosStatus returns whether the removable suffix is zero and
// whether that answer was proven from the literal representation. The second
// result keeps an arithmetic/parsing limitation from being mistaken for a
// proven non-zero suffix by the early-comparison simplifier.
func decimalTrailingZerosStatus(constExpr *plan.Expr, constT types.Type, columnScale int32) (bool, bool) {
	if constT.Scale <= columnScale {
		return false, true
	}

	// Try to get the literal value
	// If constExpr is a Cast function, try to extract the inner literal
	var lit *plan.Literal
	if constExpr.GetLit() != nil {
		lit = constExpr.GetLit()
	} else if funcExpr := constExpr.GetF(); funcExpr != nil &&
		funcExpr.Func != nil && funcExpr.Func.GetObjName() == "cast" {
		// Check if it's a cast function with a literal argument
		if len(funcExpr.Args) > 0 {
			if innerLit := funcExpr.Args[0].GetLit(); innerLit != nil {
				lit = innerLit
			}
		}
	}

	if lit == nil || lit.Isnull {
		return false, false
	}

	// Calculate how many trailing digits we need to check
	trailingDigits := constT.Scale - columnScale
	// Convert all fixed-width decimal carriers to Decimal256 so the suffix
	// check does not silently narrow a wide value or stop at Decimal128's
	// 18-digit divisor boundary.
	if val, ok := lit.Value.(*plan.Literal_Decimal64Val); ok {
		if constExpr.Typ.Id == int32(types.T_decimal64) ||
			constExpr.Typ.Id == int32(types.T_decimal128) ||
			constExpr.Typ.Id == int32(types.T_decimal256) {
			if constExpr.Typ.Scale != constT.Scale {
				return false, false
			}
		}
		return decimal256TrailingZerosStatus(
			types.Decimal256FromInt64(val.Decimal64Val.A), trailingDigits)
	} else if val, ok := lit.Value.(*plan.Literal_Decimal128Val); ok {
		if constExpr.Typ.Id == int32(types.T_decimal64) ||
			constExpr.Typ.Id == int32(types.T_decimal128) ||
			constExpr.Typ.Id == int32(types.T_decimal256) {
			if constExpr.Typ.Scale != constT.Scale {
				return false, false
			}
		}
		return decimal256TrailingZerosStatus(
			types.Decimal256FromDecimal128(types.Decimal128{
				B0_63:   uint64(val.Decimal128Val.A),
				B64_127: uint64(val.Decimal128Val.B),
			}), trailingDigits)
	} else if sval, ok := lit.Value.(*plan.Literal_Sval); ok {
		// The literal is a string. It may be an exact DECIMAL256 source, so
		// parsing through Decimal128 can round the coefficient before we inspect
		// the removable suffix and incorrectly report a non-zero tail.
		dec, sourceScale, err := types.Parse256(sval.Sval)
		if err != nil {
			return false, false
		}
		if sourceScale != constT.Scale {
			// An explicit cast may have rescaled the source literal. The
			// source coefficient cannot be checked against the target scale
			// without reproducing cast rounding, so do not claim a safe tail.
			return false, false
		}
		return decimal256TrailingZerosStatus(dec, trailingDigits)
	}

	return false, false
}

// decimal128HasTrailingZeros checks if a 128-bit decimal value has trailing zeros
// that can be safely truncated. The value is represented as two int64 parts:
// low (bits 0-63) and high (bits 64-127).
func decimal128HasTrailingZeros(low, high int64, trailingDigits int32) bool {
	if trailingDigits <= 0 || trailingDigits > 18 {
		return false
	}

	divisor := int64(types.Pow10[trailingDigits])

	// If high part is zero, we can just check the low part
	if high == 0 {
		return low%divisor == 0
	}

	// For values with non-zero high part, we need 128-bit modulo
	// Use types.Decimal128 for proper 128-bit arithmetic
	d128 := types.Decimal128{B0_63: uint64(low), B64_127: uint64(high)}
	divisorDec := types.Decimal128{B0_63: uint64(divisor), B64_127: 0}

	// Compute d128 % divisorDec
	remainder, err := d128.Mod128(divisorDec)
	if err != nil {
		return false
	}

	return remainder.B0_63 == 0 && remainder.B64_127 == 0
}

func decimal256TrailingZerosStatus(value types.Decimal256, trailingDigits int32) (bool, bool) {
	if trailingDigits <= 0 {
		return false, true
	}
	if trailingDigits > types.T_decimal256.ToType().Width {
		// A Decimal256 coefficient has at most 76 decimal digits. Only zero is
		// divisible by a larger power of ten, so this remains a proven answer.
		return decimal256IsZero(value), true
	}
	divisor, ok := decimal256PowerOfTen(trailingDigits)
	if !ok {
		return false, false
	}
	// Divisibility by a positive power of ten is independent of the sign.
	// Mod256 operates on magnitudes, so normalize signed decimal coefficients
	// before using it as the trailing-zero oracle.
	if value.Sign() {
		value = value.Minus()
	}
	remainder, err := value.Mod256(divisor)
	if err != nil {
		return false, false
	}
	return decimal256IsZero(remainder), true
}

func decimal256PowerOfTen(power int32) (types.Decimal256, bool) {
	if power < 0 || power > types.T_decimal256.ToType().Width {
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

func decimal256IsZero(value types.Decimal256) bool {
	return value.B0_63 == 0 &&
		value.B64_127 == 0 &&
		value.B128_191 == 0 &&
		value.B192_255 == 0
}

// isDecimalComparisonAlwaysFalseCore checks if a decimal comparison is always false
// This happens when the constant has non-zero digits beyond the column's scale
func isDecimalComparisonAlwaysFalseCore(constExpr *plan.Expr, constT types.Type, columnScale int32) bool {
	if constT.Scale <= columnScale {
		return false
	}

	// If it has trailing zeros, it's not always false (can be optimized instead).
	// If the exact suffix cannot be proven, retain the comparison rather than
	// replacing a potentially matching predicate with a constant.
	hasZeros, proven := decimalTrailingZerosStatus(constExpr, constT, columnScale)
	if !proven {
		return false
	}
	if hasZeros {
		return false
	}

	// Has non-zero trailing digits, comparison is always false
	return true
}

// isDecimalComparisonAlwaysFalse checks if a decimal equality comparison between two expressions is always false
// Wrapper function that identifies column and constant, then calls the core logic
func isDecimalComparisonAlwaysFalse(ctx context.Context, expr1, expr2 *plan.Expr) bool {
	// Unwrap Cast expressions to get the underlying column/literal
	unwrap1 := unwrapCast(expr1)
	unwrap2 := unwrapCast(expr2)

	// Identify which is column and which is constant
	var colExpr, constExpr *plan.Expr
	var origConstExpr *plan.Expr

	if unwrap1.GetCol() != nil && unwrap2.GetLit() != nil {
		colExpr, constExpr = unwrap1, unwrap2
		origConstExpr = expr2
	} else if unwrap2.GetCol() != nil && unwrap1.GetLit() != nil {
		colExpr, constExpr = unwrap2, unwrap1
		origConstExpr = expr1
	} else {
		return false // Not a column-constant comparison
	}

	// Use unwrapped column for its original type, and original constant for its type
	colType := makeTypeByPlan2Expr(colExpr)
	constType := makeTypeByPlan2Expr(origConstExpr)

	if !colType.Oid.IsDecimal() || !constType.Oid.IsDecimal() {
		return false
	}

	// Call the core logic
	return isDecimalComparisonAlwaysFalseCore(constExpr, constType, colType.Scale)
}

// unwrapCast extracts the underlying expression from a Cast function
// Returns the original expression if it's not a Cast
func unwrapCast(expr *plan.Expr) *plan.Expr {
	if expr == nil {
		return nil
	}

	if funcExpr := expr.GetF(); funcExpr != nil {
		if funcExpr.Func.ObjName == "cast" && len(funcExpr.Args) > 0 {
			return funcExpr.Args[0]
		}
	}

	return expr
}

// decimalComparisonLiteralFloat uses the same decimal text conversion as CAST,
// including its target floating range check. Unknown expressions are not proofs.
func decimalComparisonLiteralFloat(expr *plan.Expr, bits int) (float64, bool) {
	literal := expr.GetLit()
	if literal == nil || literal.Isnull || !staticIntegerComparisonPeer(expr) {
		return 0, false
	}
	var text string
	switch value := literal.Value.(type) {
	case *plan.Literal_Decimal64Val:
		text = types.Decimal64(value.Decimal64Val.A).Format(expr.Typ.Scale)
	case *plan.Literal_Decimal128Val:
		text = (types.Decimal128{B0_63: uint64(value.Decimal128Val.A), B64_127: uint64(value.Decimal128Val.B)}).Format(expr.Typ.Scale)
	default:
		return 0, false
	}
	value, err := strconv.ParseFloat(text, bits)
	return value, err == nil
}

// boundedFloatComparisonPreservesValue is an additional storage-metadata proof,
// not a replacement for the source-domain checks in checkNoNeedCast.
func boundedFloatComparisonPreservesValue(columnT types.Type, expr *plan.Expr) bool {
	value, known := floatingComparisonConstant(expr)
	if !known {
		value, known = decimalComparisonLiteralFloat(expr, 64)
	}
	if literal := expr.GetLit(); !known && literal != nil && !literal.Isnull {
		switch v := literal.Value.(type) {
		case *plan.Literal_I64Val:
			value, known = float64(v.I64Val), true
		case *plan.Literal_U64Val:
			value, known = float64(v.U64Val), true
		}
	}
	if !known || math.IsNaN(value) || math.IsInf(value, 0) {
		return false
	}
	if columnT.Oid == types.T_float32 && float64(float32(value)) != value {
		return false
	}
	factor := math.Pow10(int(columnT.Scale))
	maximum := math.Pow10(int(columnT.Width-columnT.Scale)) - 1/factor
	rounded, outOfRange := function.ConvertToFixedFloat(value, factor, maximum)
	if outOfRange || rounded != value {
		return false
	}
	// A bounded FLOAT's promotion to DOUBLE uses the same CAST arithmetic.
	// Keep its native comparison normalization invariant as well.
	return columnT.Oid != types.T_float32 ||
		types.NewFloat32ScaleNormalizer(columnT.Scale).Normalize(float32(value)) == float32(value)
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

// runeLiteralFits reports whether expr is a text literal that the RuneX
// type columnT holds exactly, so a comparison with a column of columnT can
// cast the literal instead of promoting the column (D6 of
// docs/design/20261204-rune-types.md). For a CHAR column the literal's
// trailing spaces are dropped, as PAD SPACE comparison ignores them.
func runeLiteralFits(columnT types.Type, expr *plan.Expr) bool {
	lit := expr.GetLit()
	if lit == nil || lit.Isnull || lit.IsBin {
		return false
	}
	sval, ok := lit.Value.(*plan.Literal_Sval)
	if !ok {
		return false
	}
	_, err := types.ParseValue(columnT, sval.Sval, nil)
	return err == nil
}

func checkNoNeedCast(ctx context.Context, constT, columnT types.Type, constExpr *plan.Expr) bool {
	if columnT.Oid.IsRune() {
		if constT.Eq(columnT) && (function.IsConstant(constExpr, false) || isCastOfConstant(constExpr)) {
			return true
		}
		return constT.Oid.IsMySQLString() && runeLiteralFits(columnT, constExpr)
	}
	if columnT.Oid.IsInteger() && constT.Oid.IsDecimal() {
		return exactDecimalIntegerFits(constExpr, columnT.Oid)
	}
	if constExpr.GetP() != nil && columnT.IsNumeric() {
		// An unresolved PREPARE marker has a provisional TEXT transport type.
		// A resolved execution marker must satisfy the same source-domain
		// constraint as any other non-literal expression.
		return isUnresolvedPreparedParam(ctx, constExpr) || constT.Eq(columnT) ||
			integerDomainFits(constT.Oid, columnT.Oid)
	}
	// Runtime specialization materializes prepared values as typed constant
	// casts. When their domain already equals the IN left side, they are safe to
	// keep in the typed list just like a direct literal. Do not extend this to
	// row-dependent expressions merely because their declared types match.
	if constT.Eq(columnT) && (function.IsConstant(constExpr, false) || isCastOfConstant(constExpr)) {
		return true
	}

	// Bounded floating CASTs must preserve the peer before the ordinary
	// numeric-domain proof can justify keeping the column's native type.
	if (columnT.Oid == types.T_float32 || columnT.Oid == types.T_float64) && columnT.Width > 0 && columnT.Scale >= 0 &&
		!boundedFloatComparisonPreservesValue(columnT, constExpr) {
		return false
	}

	if columnT.Oid.IsDecimal() && (constT.Oid == types.T_float32 || constT.Oid == types.T_float64) {
		value, ok := floatingComparisonConstant(constExpr)
		return ok && decimalFloatComparisonHasUniqueValue(value, columnT)
	}

	if columnT.Oid == types.T_float32 && constT.Oid == types.T_float64 {
		value, ok := floatingComparisonConstant(constExpr)
		return ok && !math.IsNaN(value) && !math.IsInf(value, 0) && float64(float32(value)) == value
	}

	lit := constExpr.GetLit()
	if lit == nil {
		return false
	}

	//TODO: Check if T_array is required here?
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
		constVal, valOk := literalSignedValue(lit)
		if !valOk {
			return false
		}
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
		constVal, valOk := literalUnsignedValue(lit)
		if !valOk {
			return false
		}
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

	case types.T_decimal64, types.T_decimal128:
		// Allow casting decimal constants to decimal columns only if no precision loss
		if columnT.Oid == types.T_decimal64 || columnT.Oid == types.T_decimal128 {
			// Optimization 1: Check if column scale >= constant scale (already handled)
			if columnT.Scale >= constT.Scale {
				return true
			}

			// Optimization 2: Check if constant has trailing zeros that can be truncated
			if hasTrailingZeros(constExpr, constT, columnT.Scale) {
				return true
			}

			return false
		}
		// Preserve the established DECIMAL-constant coercion into a floating
		// column's domain. This is distinct from narrowing an explicit DOUBLE
		// peer, which must pass the exactness proof above. Bounded metadata
		// has already passed its additional value-preservation check.
		if columnT.Oid == types.T_float32 || columnT.Oid == types.T_float64 {
			bits := 64
			if columnT.Oid == types.T_float32 {
				bits = 32
			}
			_, ok := decimalComparisonLiteralFloat(constExpr, bits)
			return ok
		}
		return false

	case types.T_float32, types.T_float64:
		// Float-to-decimal narrowing was checked by the shared proof above.
		if columnT.Oid == types.T_float32 || columnT.Oid == types.T_float64 {
			return true
		}
		return false

	default:
		return false
	}

}

// isCastOfConstant preserves same-type casts whose source is a constant even
// when the cast function itself is intentionally non-foldable (for example a
// VARCHAR literal explicitly cast to UUID). A row-dependent source still takes
// the regular cast path.
func isCastOfConstant(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil || fn.Func.GetObjName() != "cast" || len(fn.Args) == 0 {
		return false
	}
	return function.IsConstant(fn.Args[0], false) || isCastOfConstant(fn.Args[0])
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
	case "hive_stage_version":
		if param.HiveStageAccountID == nil || val != "1" {
			return true, moerr.NewBadConfig(param.Ctx, "invalid Hive stage descriptor")
		}
		return true, nil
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
				param.HivePartitionCols = append(param.HivePartitionCols, strings.ToLower(p))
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
	if err := validateMCAPOptions(param.Ctx, param); err != nil {
		return err
	}
	for i := 0; i < len(param.Option); i += 2 {
		key := strings.ToLower(param.Option[i])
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
			if format != tree.CSV && format != tree.JSONLINE && format != tree.PARQUET && format != tree.ARROW && format != tree.MCAP {
				return moerr.NewBadConfigf(param.Ctx, "the format '%s' is not supported", format)
			}
			param.Format = format
		case "arrow_container":
			container, err := normalizeArrowContainer(param.Ctx, param.Option[i+1])
			if err != nil {
				return err
			}
			param.ArrowContainer = container
		case "jsondata":
			jsondata := strings.ToLower(param.Option[i+1])
			if jsondata != tree.OBJECT && jsondata != tree.ARRAY {
				return moerr.NewBadConfigf(param.Ctx, "the jsondata '%s' is not supported", jsondata)
			}
			param.JsonData = jsondata
			param.Format = tree.JSONLINE
		case "topic", "allow_missing":
			// Validated by validateMCAPOptions before normalization.
		case JSONBinaryOptionKey:
			// Parsed and validated by initJSONBinaryOption after format resolution.
		case ExternalWriteFilePatternKey, CSVCommentKey:
			// write_file_pattern is write-only; comment is read at parse time. Both
			// are kept in Option and consumed elsewhere, ignored here.
		default:
			return moerr.NewBadConfigf(param.Ctx, "the keyword '%s' is not support", key)
		}
	}
	if param.Format == tree.MCAP {
		param.CompressType = tree.NOCOMPRESS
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
	if err := validateArrowContainerOption(param); err != nil {
		return err
	}
	return initJSONBinaryOption(param)
}

func InitS3Param(param *tree.ExternParam) error {
	if err := validateMCAPOptions(param.Ctx, param); err != nil {
		return err
	}
	param.S3Param = &tree.S3Parameter{}
	for i := 0; i < len(param.Option); i += 2 {
		key := strings.ToLower(param.Option[i])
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
			if format != tree.CSV && format != tree.JSONLINE && format != tree.PARQUET && format != tree.ARROW && format != tree.MCAP {
				return moerr.NewBadConfigf(param.Ctx, "the format '%s' is not supported", format)
			}
			param.Format = format
		case "arrow_container":
			container, err := normalizeArrowContainer(param.Ctx, param.Option[i+1])
			if err != nil {
				return err
			}
			param.ArrowContainer = container
		case "jsondata":
			jsondata := strings.ToLower(param.Option[i+1])
			if jsondata != tree.OBJECT && jsondata != tree.ARRAY {
				return moerr.NewBadConfigf(param.Ctx, "the jsondata '%s' is not supported", jsondata)
			}
			param.JsonData = jsondata
			param.Format = tree.JSONLINE
		case "topic", "allow_missing":
			// Validated by validateMCAPOptions before normalization.
		case JSONBinaryOptionKey:
			// Parsed and validated by initJSONBinaryOption after format resolution.
		case ExternalWriteFilePatternKey, CSVCommentKey:
			// write_file_pattern is write-only; comment is read at parse time. Both
			// are kept in Option and consumed elsewhere, ignored here.
		default:
			return moerr.NewBadConfigf(param.Ctx, "the keyword '%s' is not support", key)
		}
	}
	if param.Format == tree.MCAP {
		param.CompressType = tree.NOCOMPRESS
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
	if err := validateArrowContainerOption(param); err != nil {
		return err
	}
	return initJSONBinaryOption(param)
}

// JSONBinaryOptionKey explicitly identifies pre-wrapper MatrixOne JSONLINE
// archives. Bare strings are otherwise ambiguous and must remain plain text.
const JSONBinaryOptionKey = "json_binary"

const JSONBinaryLegacyBase64 = "legacy_base64"

func initJSONBinaryOption(param *tree.ExternParam) error {
	mode, format := param.JsonBinary, param.Format
	seen := false
	for i := 0; i+1 < len(param.Option); i += 2 {
		switch strings.ToLower(param.Option[i]) {
		case "format":
			format = strings.ToLower(param.Option[i+1])
		case "jsondata":
			format = tree.JSONLINE
		case JSONBinaryOptionKey:
			if seen {
				return moerr.NewBadConfig(param.Ctx, "duplicate json_binary option")
			}
			seen = true
			mode = strings.ToLower(strings.TrimSpace(param.Option[i+1]))
		}
	}
	if !seen && mode == "" {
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

func normalizeArrowContainer(ctx context.Context, value string) (string, error) {
	value = strings.ToLower(strings.TrimSpace(value))
	switch value {
	case tree.ARROW_CONTAINER_AUTO, tree.ARROW_CONTAINER_FILE, tree.ARROW_CONTAINER_STREAM:
		return value, nil
	default:
		return "", moerr.NewBadConfigf(ctx, "the arrow_container '%s' is not supported", value)
	}
}

func validateArrowContainerOption(param *tree.ExternParam) error {
	if param.ArrowContainer != "" && param.Format != tree.ARROW {
		return moerr.NewBadConfig(param.Ctx, "arrow_container requires format='arrow'")
	}
	if param.Format == tree.ARROW && param.ArrowContainer == "" {
		param.ArrowContainer = tree.ARROW_CONTAINER_AUTO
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
	if err := validateMCAPOptions(param.Ctx, param); err != nil {
		return err
	}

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

	for i := 0; i < len(param.Option); i += 2 {
		key := strings.ToLower(param.Option[i])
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
		case "compression":
			if !param.HasMCAPOptions() {
				return moerr.NewBadConfig(param.Ctx, "the keyword 'compression' is not support")
			}
		case "format":
			format := strings.ToLower(param.Option[i+1])
			if format != tree.CSV && format != tree.JSONLINE && format != tree.PARQUET && format != tree.ARROW && format != tree.MCAP {
				return moerr.NewBadConfigf(param.Ctx, "the format '%s' is not supported", format)
			}
			param.Format = format
		case "arrow_container":
			container, err := normalizeArrowContainer(param.Ctx, param.Option[i+1])
			if err != nil {
				return err
			}
			param.ArrowContainer = container
		case "jsondata":
			jsondata := strings.ToLower(param.Option[i+1])
			if jsondata != tree.OBJECT && jsondata != tree.ARRAY {
				return moerr.NewBadConfigf(param.Ctx, "the jsondata '%s' is not supported", jsondata)
			}
			param.JsonData = jsondata
			param.Format = tree.JSONLINE
		case "topic", "allow_missing":
			// Validated by validateMCAPOptions before normalization.
		case JSONBinaryOptionKey:
			// Parsed and validated by initJSONBinaryOption after format resolution.
		case ExternalWriteFilePatternKey, CSVCommentKey:
			// write_file_pattern is write-only; comment is read at parse time. Both
			// are kept in Option and consumed elsewhere, ignored here.
		default:
			return moerr.NewBadConfigf(param.Ctx, "the keyword '%s' is not support", key)
		}
	}

	if param.Format == tree.MCAP {
		if !validMCAPCompression(param.CompressType) {
			return moerr.NewNotSupported(param.Ctx, "outer compression is not supported for MCAP")
		}
		param.CompressType = tree.NOCOMPRESS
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
	if err := validateArrowContainerOption(param); err != nil {
		return err
	}

	return initJSONBinaryOption(param)
}

func InitInfileOrStageParam(param *tree.ExternParam, proc *process.Process) error {
	if err := validateMCAPOptions(param.Ctx, param); err != nil {
		return err
	}

	fpath := GetFilePathFromParam(param)
	if param.StageFilepath != "" {
		fpath = param.StageFilepath
	}

	if param.HiveStageAccountID != nil {
		if !param.HivePartitioning || proc == nil {
			return moerr.NewBadConfig(param.Ctx, "invalid Hive Stage binding")
		}
		owner, err := defines.GetAccountId(proc.GetTopContext())
		if err != nil {
			return err
		}
		if owner != *param.HiveStageAccountID {
			return moerr.NewBadConfig(param.Ctx, "Hive Stage belongs to a different account")
		}
		s, err := stageutil.ResolveHiveStage(fpath, proc)
		if err != nil {
			return err
		}
		param.StageFilepath = fpath
		return InitStageS3Param(param, s)
	}
	if !strings.HasPrefix(fpath, stage.STAGE_PROTOCOL+"://") {
		return InitInfileParam(param)
	}
	param.StageFilepath = fpath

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
		param.ScanType = tree.INFILE
		param.S3Param = nil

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

// IsSharedETLSource classifies the resolved source without opening it.
func IsSharedETLSource(param *tree.ExternParam, file string) bool {
	target, err := etlPathWithType(param, file)
	return err == nil && fileservice.IsSharedETLPath(param.FileService, target)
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
	return fileservice.GetForETL(param.Ctx, fs, target)
}

// OwnsETLWithType reports whether GetForETLWithType creates a file service of its own for
// prefix.
func OwnsETLWithType(param *tree.ExternParam, prefix string) bool {
	target, err := etlPathWithType(param, prefix)
	if err != nil {
		return false
	}
	parsed, err := fileservice.ParsePath(target)
	return err == nil && fileservice.OwnsETLPath(parsed)
}

// CloseETLWithType closes fs if GetForETLWithType created it for prefix, and leaves a named
// service open.
func CloseETLWithType(param *tree.ExternParam, prefix string, fs fileservice.FileService) {
	if fs != nil && OwnsETLWithType(param, prefix) {
		fs.Close(context.Background())
	}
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
	defer CloseETLWithType(param, filePath, fs)
	if s3, ok := fs.(*fileservice.S3FS); ok && param.ScanType == tree.S3 && param.Format == tree.PARQUET && s3.SupportsObjectIdentity() {
		id, err := s3.StatFileIdentity(param.Ctx, readPath)
		if err != nil {
			return err
		}
		param.Ctx = nil
		param.FileSize = id.Size
		param.ParquetLoadIdentities = map[string]fileservice.ObjectIdentity{filePath: id}
		return nil
	}
	st, err := fs.StatFile(param.Ctx, readPath)
	if err != nil {
		return err
	}
	param.Ctx = nil
	param.FileSize = st.Size
	return nil
}

// readDirEntries pushes to l the paths of the entries of the directory prefix that match
// pattern, files if last and directories otherwise, and to l2 the sizes of the files.
func readDirEntries(param *tree.ExternParam, prefix, pattern string, last bool, l, l2 *list.List, mcapBudget *int) error {
	if mcapBudget != nil {
		if err := param.Ctx.Err(); err != nil {
			return err
		}
	}
	fs, readPath, err := GetForETLWithType(param, prefix)
	if err != nil {
		return err
	}
	defer CloseETLWithType(param, prefix, fs)
	entries := fs.List(param.Ctx, readPath)
	// Dot-prefixed components explicitly select hidden local entries.
	// Keep ordinary glob discovery (and other List consumers) unchanged.
	if local, ok := fs.(*fileservice.LocalETLFS); ok && strings.HasPrefix(pattern, ".") {
		entries = local.ListWithHidden(param.Ctx, readPath)
	}
	for entry, err := range entries {
		if err != nil {
			return err
		}
		if mcapBudget != nil {
			if err := param.Ctx.Err(); err != nil {
				return err
			}
		}
		if entry.IsDir != last {
			matched, err := path.Match(pattern, entry.Name)
			if err != nil {
				return err
			}
			if !matched {
				continue
			}
			matchedPath := path.Join(prefix, entry.Name)
			if mcapBudget != nil {
				if l.Len() >= 65536 || len(matchedPath) > *mcapBudget {
					return moerr.NewInvalidInput(param.Ctx, "MCAP file list limit")
				}
				*mcapBudget -= len(matchedPath)
			}
			l.PushBack(matchedPath)
			if !entry.IsDir {
				l2.PushBack(entry.Size)
				if s3, ok := fs.(*fileservice.S3FS); ok && param.ParquetLoadIdentities != nil {
					if id, ok := s3.ListedObjectIdentity(entry); ok {
						param.ParquetLoadIdentities[matchedPath] = id
					}
				}
			}
		}
	}
	return nil
}

// ReadLoadDir collects identities only for this expansion. An incomplete
// listing falls back to the existing per-file HEAD before any data read.
func ReadLoadDir(param *tree.ExternParam) ([]string, []int64, error) {
	if param.ScanType != tree.S3 || param.Format != tree.PARQUET {
		return ReadDir(param)
	}
	param.ParquetLoadIdentities = make(map[string]fileservice.ObjectIdentity)
	paths, sizes, err := ReadDir(param)
	if err != nil || len(paths) != len(param.ParquetLoadIdentities) {
		param.ParquetLoadIdentities = nil
	}
	return paths, sizes, err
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

	var mcapBudget *int
	if param.Format == tree.MCAP {
		remaining := 16<<20 - len(l.Front().Value.(string))
		mcapBudget = &remaining
	}
	for i := 1; i < len(pathDir); i++ {
		length := l.Len()
		for j := 0; j < length; j++ {
			prefix := l.Front().Value.(string)
			l.Remove(l.Front())
			if mcapBudget != nil {
				*mcapBudget += len(prefix)
			}
			if err := readDirEntries(param, prefix, pathDir[i], i+1 == len(pathDir), l, l2, mcapBudget); err != nil {
				return nil, nil, err
			}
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

// GetUniqueColAndIdxFromTableDef
// if get table:  t1(a int primary key, b int, c int, d int, unique key(b,c));
// return : []map[string]int { {'a'=1},  {'b'=2,'c'=3} }
func GetUniqueColAndIdxFromTableDef(tableDef *TableDef) ([]map[string]int, map[string]bool) {
	uniqueCols := make([]map[string]int, 0, len(tableDef.Cols))
	uniqueColNames := make(map[string]bool)
	if tableDef.Pkey != nil && !onlyHasHiddenPrimaryKey(tableDef) {
		pkMap := make(map[string]int)
		for _, colName := range tableDef.Pkey.Names {
			pkMap[colName] = int(tableDef.Name2ColIndex[colName])
			uniqueColNames[colName] = true
		}
		uniqueCols = append(uniqueCols, pkMap)
	}

	for _, index := range tableDef.Indexes {
		if index.Unique {
			pkMap := make(map[string]int)
			for _, part := range index.Parts {
				pkMap[part] = int(tableDef.Name2ColIndex[part])
				uniqueColNames[part] = true
			}
			uniqueCols = append(uniqueCols, pkMap)
		}
	}
	return uniqueCols, uniqueColNames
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

func ExprType2Type(typ *plan.Type) types.Type {
	return types.MustTypeFromPlan(*typ)
}

func PkColByTableDef(tblDef *plan.TableDef) *plan.ColDef {
	pkColIdx := tblDef.Name2ColIndex[tblDef.Pkey.PkeyColName]
	pkCol := tblDef.Cols[pkColIdx]
	return pkCol
}

// viewDatabaseExistenceChecker lets View regeneration distinguish an absent
// source database from a failed catalog lookup. The general CompilerContext
// boolean probe is retained for callers that cannot propagate errors.
type viewDatabaseExistenceChecker interface {
	CheckViewDatabase(name string, snapshot *Snapshot) (bool, error)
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

	if len(dbName) == 0 {
		return "", moerr.NewNoDB(ctx.GetContext())
	}
	exists := false
	if checker, ok := ctx.(viewDatabaseExistenceChecker); ok {
		var err error
		exists, err = checker.CheckViewDatabase(dbName, snapshot)
		if err != nil {
			return "", err
		}
	} else {
		exists = ctx.DatabaseExists(dbName, snapshot)
	}
	if !exists {
		if connectDBFirst {
			return "", moerr.NewNoDB(ctx.GetContext())
		}
		return "", moerr.NewBadDB(ctx.GetContext(), dbName)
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

func detectedExprWhetherTimeRelated(expr *plan.Expr) bool {
	if ef, ok := expr.Expr.(*plan.Expr_F); !ok {
		return false
	} else {
		overloadID := ef.F.Func.GetObj()
		f, exists := function.GetFunctionByIdWithoutError(overloadID)
		// current_timestamp()
		if !exists {
			return false
		}
		if f.IsRealTimeRelated() {
			return true
		}

		// current_timestamp() + 1
		for _, arg := range ef.F.Args {
			if detectedExprWhetherTimeRelated(arg) {
				return true
			}
		}
	}
	return false
}

func ResetPreparePlan(ctx CompilerContext, preparePlan *Plan, sourceParameterCount ...int) ([]*plan.ObjectRef, []int32, error) {
	return resetPreparePlan(ctx, preparePlan, nil, sourceParameterCount...)
}

// NormalizePrepareParamRefs converts the parser's one-based parameter ordinals
// to execution-time zero-based positions without compacting gaps.
func NormalizePrepareParamRefs(ctx context.Context, preparePlan *Plan) error {
	if preparePlan == nil || preparePlan.GetQuery() == nil {
		return nil
	}
	query := preparePlan.GetQuery()
	rule := &decrementParamOrdinalRule{
		seen:         make(map[*plan.ParamRef]struct{}),
		seenFallback: make(map[*plan.Expr]struct{}),
	}
	subqueryRoots := newSubqueryRootRule()
	rules := []VisitPlanRule{rule, subqueryRoots}
	visit := NewVisitPlan(preparePlan, rules)
	if err := visit.Visit(ctx); err != nil {
		return err
	}
	for i := range query.Params {
		var err error
		query.Params[i], err = subqueryRoots.ApplyExpr(query.Params[i])
		if err != nil {
			return err
		}
		query.Params[i], err = rule.ApplyExpr(query.Params[i])
		if err != nil {
			return err
		}
	}
	if err := visitMissingNodeExprs(query, query.Steps, rules); err != nil {
		return err
	}

	visitedRoots := make(map[int32]struct{})
	for len(subqueryRoots.pending) > 0 {
		root := subqueryRoots.pending[0]
		subqueryRoots.pending = subqueryRoots.pending[1:]
		if _, ok := visitedRoots[root]; ok {
			continue
		}
		if root < 0 || int(root) >= len(query.Nodes) {
			return moerr.NewInternalErrorf(ctx, "missing query root %d for prepared subquery", root)
		}
		visitedRoots[root] = struct{}{}
		queryCopy := *query
		queryCopy.Steps = []int32{root}
		queryPlan := &Plan{Plan: &plan.Plan_Query{Query: &queryCopy}}
		if err := NewVisitPlan(queryPlan, rules).Visit(ctx); err != nil {
			return err
		}
		if err := visitMissingNodeExprs(&queryCopy, queryCopy.Steps, rules); err != nil {
			return err
		}
	}
	return nil
}

func resetPreparePlan(
	ctx CompilerContext,
	preparePlan *Plan,
	transientQuery *Query,
	sourceParameterCount ...int,
) ([]*plan.ObjectRef, []int32, error) {
	// dcl tcl is not support
	var schemas []*plan.ObjectRef
	var paramTypes []int32
	newParamRule := func() *GetParamRule {
		rule := NewGetParamRule()
		if len(sourceParameterCount) != 0 {
			for ordinal := 1; ordinal <= sourceParameterCount[0]; ordinal++ {
				rule.params[ordinal] = ordinal - 1
			}
		}
		return rule
	}
	resolveIndexDependencies := func(getParamRule *GetParamRule) ([]*plan.ObjectRef, error) {
		querySchemas := getParamRule.schemas
		for _, dependency := range getParamRule.indexDependencies {
			objRef, tableDef, err := ctx.ResolveIndexTableByRef(dependency.baseRef, dependency.tableName, dependency.snapshot, nil)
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
		getParamRule := newParamRule()
		subqueryRoots := newSubqueryRootRule()
		visitQuery := NewVisitPlan(queryPlan, []VisitPlanRule{getParamRule, subqueryRoots})
		if err := visitQuery.Visit(ctx.GetContext()); err != nil {
			return nil, nil, err
		}
		for i := range query.Params {
			var err error
			query.Params[i], err = subqueryRoots.ApplyExpr(query.Params[i])
			if err != nil {
				return nil, nil, err
			}
			query.Params[i], err = getParamRule.ApplyExpr(query.Params[i])
			if err != nil {
				return nil, nil, err
			}
		}

		// Scalar subquery plans are referenced by Expr_Sub.NodeId rather than
		// linked through the writer's Children list. Visit each referenced root
		// so parameters in its projection/filter remain part of the prepared
		// statement, including nested subqueries in a discarded ODKU RHS.
		visitedRoots := make(map[int32]struct{})
		rootOrder := make([]int32, 0)
		for len(subqueryRoots.pending) > 0 {
			root := subqueryRoots.pending[0]
			subqueryRoots.pending = subqueryRoots.pending[1:]
			if _, ok := visitedRoots[root]; ok {
				continue
			}
			if root < 0 || int(root) >= len(query.Nodes) {
				return nil, nil, moerr.NewInternalErrorf(
					ctx.GetContext(), "missing query root %d for prepared subquery", root)
			}
			visitedRoots[root] = struct{}{}
			rootOrder = append(rootOrder, root)
			queryCopy := *query
			queryCopy.Steps = []int32{root}
			queryPlan = &Plan{Plan: &plan.Plan_Query{Query: &queryCopy}}
			visitQuery = NewVisitPlan(queryPlan, []VisitPlanRule{getParamRule, subqueryRoots})
			if err := visitQuery.Visit(ctx.GetContext()); err != nil {
				return nil, nil, err
			}
		}

		getParamRule.SetParamOrder()
		args := getParamRule.params
		querySchemas, err := resolveIndexDependencies(getParamRule)
		if err != nil {
			return nil, nil, err
		}
		querySchemas = appendPrepareSchemas(querySchemas, query.GetCatalogDependencies()...)

		resetParamRule := NewResetParamOrderRule(args)
		queryPlan = &Plan{Plan: &plan.Plan_Query{Query: query}}
		visitQuery = NewVisitPlan(queryPlan, []VisitPlanRule{resetParamRule})
		if err := visitQuery.Visit(ctx.GetContext()); err != nil {
			return nil, nil, err
		}
		for _, root := range rootOrder {
			queryCopy := *query
			queryCopy.Steps = []int32{root}
			queryPlan = &Plan{Plan: &plan.Plan_Query{Query: &queryCopy}}
			visitQuery = NewVisitPlan(queryPlan, []VisitPlanRule{resetParamRule})
			if err := visitQuery.Visit(ctx.GetContext()); err != nil {
				return nil, nil, err
			}
		}
		for i := range query.Params {
			var err error
			query.Params[i], err = resetParamRule.ApplyExpr(query.Params[i])
			if err != nil {
				return nil, nil, err
			}
		}
		return querySchemas, getParamRule.paramTypes, nil
	}
	resetSetVariables := func(setVars *plan.SetVariables) ([]*plan.ObjectRef, []int32, error) {
		getParamRule := newParamRule()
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
		if transientQuery != nil {
			subqueryRoots.pending = append(subqueryRoots.pending, transientQuery.Steps...)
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
		getParamRule.SetParamOrder()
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
		querySchemas = appendPrepareSchemas(nil, querySchemas...)
		return querySchemas, getParamRule.paramTypes, nil
	}

	switch pp := preparePlan.Plan.(type) {
	case *plan.Plan_Tcl:
		return nil, nil, moerr.NewUnsupportedPS(ctx.GetContext())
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

// HasMoCtrl checks whether the expression has mo_ctrl(..,..,..)
func HasMoCtrl(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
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

	case *plan.Expr_W:
		// A window entry carries its function and OVER partition/order-by as nested exprs, so a
		// call hidden in `mo_ctl(...) OVER ()` or `MAX(mo_ctl(...)) OVER ()` must be seen too --
		// WinSpecList holds Expr_W, not the bare Expr_F these Args recursions reach otherwise.
		if exprImpl.W == nil {
			return false
		}
		if HasMoCtrl(exprImpl.W.WindowFunc) {
			return true
		}
		for _, p := range exprImpl.W.PartitionBy {
			if HasMoCtrl(p) {
				return true
			}
		}
		for _, o := range exprImpl.W.OrderBy {
			if o != nil && HasMoCtrl(o.Expr) {
				return true
			}
		}
		return false

	default:
		return false
	}
}

// NodeHasMoCtrl reports whether any executable expression on the node contains mo_ctl / fault_inject.
// The frontend privilege gate scans EVERY node with this (not just the SELECT projection), so a call
// hidden in a WHERE/HAVING filter, a JOIN condition, GROUP BY / aggregate / window / ORDER BY /
// LIMIT / OFFSET, a table-function argument, an ON UPDATE assignment, or an INSERT VALUES row cannot
// bypass the sys-admin check by sitting outside ProjectList.
func NodeHasMoCtrl(node *plan.Node) bool {
	if node == nil {
		return false
	}
	lists := [][]*plan.Expr{
		node.ProjectList, node.FilterList, node.OnList, node.GroupBy, node.AggList,
		node.WinSpecList, node.TblFuncExprList, node.OnUpdateExprs, node.FillVal,
		node.TimeWindowPartitionBy, node.BlockFilterList,
	}
	for _, l := range lists {
		for _, e := range l {
			if HasMoCtrl(e) {
				return true
			}
		}
	}
	singles := []*plan.Expr{
		node.Limit, node.Offset, node.Interval, node.Sliding, node.Timestamp,
		node.WEnd, node.GapFillStart, node.GapFillEnd,
	}
	for _, e := range singles {
		if HasMoCtrl(e) {
			return true
		}
	}
	for _, o := range node.OrderBy {
		if o != nil && HasMoCtrl(o.Expr) {
			return true
		}
	}
	if node.RowsetData != nil {
		for _, col := range node.RowsetData.Cols {
			if col == nil {
				continue
			}
			for _, re := range col.Data {
				if re != nil && HasMoCtrl(re.Expr) {
					return true
				}
			}
		}
	}
	return false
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
	return plan.NewLiteralExpr(plan.Type{Id: int32(types.T_bool)}, &plan.Literal{Isnull: false, Value: &plan.Literal_Bval{Bval: false}})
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
	return plan.NewColExpr(typ, relpos, colpos, "")
}

func MakeSerialExtractExpr(ctx context.Context, fromExpr *Expr, origType Type, serialIdx int64) (*Expr, error) {
	return BindFuncExprImplByPlanExpr(ctx, "serial_extract", []*plan.Expr{
		fromExpr,
		plan.NewLiteralExpr(plan.Type{Id: int32(types.T_int64)}, &plan.Literal{Value: &plan.Literal_I64Val{I64Val: serialIdx}}),
		{
			Typ: origType,
			Expr: &plan.Expr_T{
				T: &plan.TargetType{},
			},
		},
	})
}

// FillValuesOfParamsInPlan replaces the params by their values
func FillValuesOfParamsInPlan(ctx context.Context, preparePlan *Plan, paramVals []any) (*Plan, error) {
	filled, _, err := FillValuesOfParamsInPlanWithSpecialization(ctx, preparePlan, paramVals)
	return filled, err
}

// FillValuesOfParamsInExpr applies the execute-time constant specialization
// that a plan-level fill applies to one free-standing bound predicate, but
// only where the runtime contract needs a constant argument: the LIKE/ILIKE
// ESCAPE operand. That marker becomes this execution's materialized constant
// with the same NULL, typed-runtime and string-domain rules as the plan-level
// fill. Every other marker keeps the typed ParamRef execution whose overload
// and slot contract binding already selected, so a strongly typed SQL
// EXECUTE user variable still reaches scalar functions and arithmetic with
// its bound scalar type on both protocols. The expression is freshly bound
// per execution and owned by its caller, so the rewrite never aliases a
// cached plan.
func FillValuesOfParamsInExpr(ctx context.Context, expr *Expr, paramVals []any) (*Expr, error) {
	if expr == nil || len(paramVals) == 0 {
		return expr, nil
	}
	params := make([]*Expr, len(paramVals))
	for i, val := range paramVals {
		isBin := false
		runtimeType := types.T_text.ToType()
		hasRuntimeType := false
		stringDomainType := types.Type{}
		hasStringDomainType := false
		runtimeStringDomain := types.RuntimeStringInherit
		sourceType := types.Type{}
		hasSourceType := false
		if param, ok := AsParamValue(val); ok {
			val = param.Value
			isBin = param.IsBin
			runtimeType = param.RuntimeType
			hasRuntimeType = param.HasRuntimeType
			runtimeStringDomain = param.RuntimeStringDomain
			if param.HasSourceType {
				sourceType = param.SourceType
				hasSourceType = true
			}
			switch {
			case param.HasSourceType &&
				types.StaticStringDomain(param.SourceType) == types.StringDomainBinary:
				stringDomainType = param.SourceType
				hasStringDomainType = true
			case param.Value != nil &&
				(param.IsBinaryString || param.RuntimeStringDomain == types.RuntimeStringBinary):
				stringDomainType = types.T_varbinary.ToType()
				hasStringDomainType = true
			}
		}
		paramType := plan.Type{Id: int32(types.T_text)}
		if hasRuntimeType {
			paramType = makePlan2Type(&runtimeType)
		} else if hasSourceType && sourceType.Oid != 0 && sourceType.Oid != types.T_any {
			paramType = makePlan2Type(&sourceType)
		} else if hasStringDomainType {
			paramType = makePlan2Type(&stringDomainType)
		}
		if val == nil {
			params[i] = plan.NewLiteralExpr(paramType, &plan.Literal{Isnull: true, Value: &plan.Literal_Sval{Sval: ""}})
		} else if hasRuntimeType || hasSourceType && sourceType.Oid != 0 && sourceType.Oid != types.T_any {
			// Bind the slot's own source type, matching what
			// preparedExecutionBindingsInto and bindPreparedSource installed,
			// so the surrounding function's already chosen overload and any
			// consumed cast stay valid for the folded constant.
			typ := runtimeType
			if !hasRuntimeType {
				typ = sourceType
			}
			materialized, err := preparedRuntimeParamExpr(ctx, val, isBin, typ)
			if err != nil {
				return nil, err
			}
			params[i] = materialized
		} else {
			// Keep source bytes verbatim for every carried spelling, so a
			// binary-domain value materializes the value itself and never a
			// formatted slice.
			spelling := ""
			switch v := val.(type) {
			case string:
				spelling = v
			case []byte:
				spelling = string(v)
			default:
				spelling = fmt.Sprintf("%v", v)
			}
			params[i] = plan.NewLiteralExpr(paramType, &plan.Literal{IsBin: isBin, Value: &plan.Literal_Sval{Sval: spelling}})
		}
		setPreparedRuntimeStringDomain(params[i], runtimeStringDomain)
	}
	return fillValuesOfParamsInExpr(expr, params), nil
}

// fillValuesOfParamsInExpr specializes only the constant-required ESCAPE
// operand of a like/ilike call: that marker loses its ParamRef in favor of
// this execution's materialized constant, while every other marker keeps the
// typed ParamRef execution binding selected, including its scalar overload.
func fillValuesOfParamsInExpr(e *Expr, params []*Expr) *Expr {
	if e == nil {
		return nil
	}
	switch impl := e.Expr.(type) {
	case *plan.Expr_F:
		if impl.F == nil {
			return e
		}
		name := ""
		if impl.F.Func != nil {
			name = impl.F.Func.GetObjName()
		}
		if len(impl.F.Args) == 3 &&
			(strings.EqualFold(name, "like") || strings.EqualFold(name, "ilike")) {
			escape := fillValuesOfParamsInEscapeSubtree(impl.F.Args[2], params)
			// Keep walking the value and pattern arguments as well: a nested
			// LIKE with its own ESCAPE operand under them still specializes.
			operands := []*Expr{
				fillValuesOfParamsInExpr(impl.F.Args[0], params),
				fillValuesOfParamsInExpr(impl.F.Args[1], params),
			}
			if escape == impl.F.Args[2] && operands[0] == impl.F.Args[0] &&
				operands[1] == impl.F.Args[1] {
				return e
			}
			fn := *impl.F
			fn.Args = append([]*Expr(nil), impl.F.Args...)
			fn.Args[0] = operands[0]
			fn.Args[1] = operands[1]
			fn.Args[2] = escape
			rewritten := *e
			rewritten.Expr = &plan.Expr_F{F: &fn}
			return &rewritten
		}
		changed := false
		args := make([]*Expr, len(impl.F.Args))
		for i, arg := range impl.F.Args {
			args[i] = fillValuesOfParamsInExpr(arg, params)
			changed = changed || args[i] != arg
		}
		if !changed {
			return e
		}
		fn := *impl.F
		fn.Args = args
		rewritten := *e
		rewritten.Expr = &plan.Expr_F{F: &fn}
		return &rewritten
	case *plan.Expr_List:
		if impl.List == nil {
			return e
		}
		changed := false
		entries := make([]*Expr, len(impl.List.List))
		for i, arg := range impl.List.List {
			entries[i] = fillValuesOfParamsInExpr(arg, params)
			changed = changed || entries[i] != arg
		}
		if !changed {
			return e
		}
		list := *impl.List
		list.List = entries
		rewritten := *e
		rewritten.Expr = &plan.Expr_List{List: &list}
		return &rewritten
	default:
		return e
	}
}

// fillValuesOfParamsInEscapeSubtree replaces every marker in a like/ilike
// ESCAPE operand's subtree -- the escape marker may sit behind the coercion
// the function argument contract inserted -- with this execution's
// materialized constants. Nothing outside the ESCAPE operand is touched, so
// scalar operands keep their bound typed ParamRef execution.
func fillValuesOfParamsInEscapeSubtree(e *Expr, params []*Expr) *Expr {
	if e == nil {
		return nil
	}
	switch impl := e.Expr.(type) {
	case *plan.Expr_P:
		if impl.P == nil || impl.P.Pos < 0 || int(impl.P.Pos) >= len(params) ||
			params[impl.P.Pos] == nil {
			return e
		}
		return params[impl.P.Pos]
	case *plan.Expr_F:
		if impl.F == nil {
			return e
		}
		changed := false
		args := make([]*Expr, len(impl.F.Args))
		for i, arg := range impl.F.Args {
			args[i] = fillValuesOfParamsInEscapeSubtree(arg, params)
			changed = changed || args[i] != arg
		}
		if !changed {
			return e
		}
		fn := *impl.F
		fn.Args = args
		rewritten := *e
		rewritten.Expr = &plan.Expr_F{F: &fn}
		return &rewritten
	case *plan.Expr_List:
		if impl.List == nil {
			return e
		}
		changed := false
		entries := make([]*Expr, len(impl.List.List))
		for i, arg := range impl.List.List {
			entries[i] = fillValuesOfParamsInEscapeSubtree(arg, params)
			changed = changed || entries[i] != arg
		}
		if !changed {
			return e
		}
		list := *impl.List
		list.List = entries
		rewritten := *e
		rewritten.Expr = &plan.Expr_List{List: &list}
		return &rewritten
	default:
		return e
	}
}

// ValidatePreparedWindowParams validates original window argument domains before
// the generic expression cast path can round away a fraction or a sign. This is
// also called by cached prepared execution, which retains ParamRefs in the plan.
func ValidatePreparedWindowParams(ctx context.Context, preparePlan *Plan, paramVals []any) error {
	if preparePlan == nil || len(paramVals) == 0 {
		return nil
	}
	query := preparePlan.GetQuery()
	if query == nil && preparePlan.GetDdl() != nil {
		query = preparePlan.GetDdl().GetQuery()
	}
	if query == nil {
		return nil
	}

	for _, node := range query.GetNodes() {
		if node == nil {
			continue
		}
		for _, expr := range node.GetWinSpecList() {
			window := expr.GetW()
			if window == nil {
				continue
			}
			if window.Frame != nil {
				for _, bound := range []*plan.FrameBound{window.Frame.Start, window.Frame.End} {
					if err := validatePreparedWindowFrameBound(ctx, window, bound, paramVals); err != nil {
						return err
					}
				}
			}
			function := window.GetWindowFunc().GetF()
			if function == nil || len(function.Args) < 2 {
				continue
			}
			name := function.GetFunc().GetObjName()
			if name != "lag" && name != "lead" && name != "nth_value" {
				continue
			}
			if position, ok := preparedWindowArgumentParamPosition(function.Args[1]); ok {
				if position < 0 || int(position) >= len(paramVals) {
					return moerr.NewInternalErrorf(ctx, "get prepare params error, index %d not exists", position)
				}
				value := paramVals[position]
				var valid bool
				if name == "nth_value" {
					valid = preparedWindowParamIsNull(value) || isPositivePreparedInteger(value)
					if !valid {
						_, valid = preparedNativeNthValueOffset(value)
					}
				} else {
					valid = isNonNegativePreparedInteger(value)
				}
				if !valid {
					return moerr.NewWrongArguments(ctx, name)
				}
			}
		}
	}
	return nil
}

func validatePreparedWindowFrameBound(
	ctx context.Context,
	window *plan.WindowSpec,
	bound *plan.FrameBound,
	paramVals []any,
) error {
	if bound == nil || bound.UnBounded || bound.Val == nil {
		return nil
	}
	position, ok := preparedWindowArgumentParamPosition(bound.Val)
	if !ok && window.Frame.Type == plan.FrameClause_RANGE && bound.Val.GetF() != nil {
		// The binder admits a single direct numeric marker per edge.
		// Look through the generated floor/ceiling expression so the
		// original negative fraction or NULL is checked before rounding.
		oid := types.T(bound.Val.Typ.Id)
		if oid.IsInteger() || oid.IsDecimal() {
			position, ok = firstPlanParamPosition(bound.Val)
		}
	}
	if !ok {
		return nil
	}
	if position < 0 || int(position) >= len(paramVals) {
		return moerr.NewInternalErrorf(ctx, "get prepare params error, index %d not exists", position)
	}
	value := paramVals[position]
	if param, ok := AsParamValue(value); ok {
		value = param.Value
	}
	if value == nil {
		return moerr.NewInvalidInput(ctx, "window frame bound cannot be NULL")
	}

	// Read the original domain before an integer ORDER BY key can round
	// away a negative fraction. RANGE permits positive fractions.
	integer, negative := validatePreparedPaginationValue(value)
	switch v := value.(type) {
	case float32:
		value = float64(v)
	case []byte:
		value = string(v)
	}
	switch v := value.(type) {
	case float64:
		negative = v < 0 || math.IsNaN(v) || math.IsInf(v, 0)
		integer = v < 1<<64 && math.Trunc(v) == v
	case string:
		if number, ok := windowFrameDecimal(v); ok {
			negative = number.Sign() < 0
			integer = number.IsInt() && number.Num().IsUint64()
		} else if window.Frame.Type == plan.FrameClause_RANGE && strings.HasPrefix(strings.TrimSpace(v), "-") {
			// Fractions beyond Decimal256 can lose their sign in the target
			// cast. Check the original digits before probing the plan cache.
			negative = negative || function.DecimalAssignmentLosesScale(v, 0)
		}
	}
	switch window.Frame.Type {
	case plan.FrameClause_ROWS:
		if negative || !integer {
			return moerr.NewInvalidInput(ctx, "window frame bound must be a non-negative integer")
		}
	case plan.FrameClause_RANGE:
		if negative {
			return moerr.NewInvalidInput(ctx, "window RANGE frame bound must be a finite non-negative numeric value")
		}
	}
	return nil
}

func preparedWindowParamIsNull(value any) bool {
	if param, ok := AsParamValue(value); ok {
		return param.Value == nil
	}
	return value == nil
}

// Normalize SQL decimal syntax before exact comparison. Rat.SetString
// alone also accepts rational fractions and arbitrarily large exponents.
func windowFrameDecimal(text string) (*big.Rat, bool) {
	_, _, canonical, ok := PreparedDecimalRuntimeDomains(text)
	if !ok {
		return nil, false
	}
	return new(big.Rat).SetString(canonical)
}

// Only a COM_STMT string marker may supply an integer as decimal text.
func preparedNativeNthValueOffset(value any) (int64, bool) {
	param, ok := AsParamValue(value)
	if !ok || !param.IsBinaryProtocol || ParamValueKind(param) != types.StringConversionString {
		return 0, false
	}
	var text string
	switch v := param.Value.(type) {
	case string:
		text = v
	case []byte:
		text = string(v)
	default:
		return 0, false
	}
	offset, err := strconv.ParseInt(strings.TrimSpace(text), 10, 64)
	return offset, err == nil && offset > 0
}

// PreparedWindowOffsets collects fixed LAG/LEAD markers and direct NTH_VALUE
// user variables in one pass per prepared plan. Only the latter need the
// current assignment type even when the statement has no markers.
func PreparedWindowOffsets(preparePlan *Plan) (lagLeadPositions []int32, hasNthValueVariable bool) {
	positions := make(map[int32]struct{})
	query := preparePlan.GetQuery()
	if query == nil {
		query = preparePlan.GetDdl().GetQuery()
	}

	for _, node := range query.GetNodes() {
		if node == nil {
			continue
		}
		for _, expr := range node.GetWinSpecList() {
			window := expr.GetW()
			if window == nil {
				continue
			}
			function := window.GetWindowFunc().GetF()
			if function == nil || len(function.Args) < 2 {
				continue
			}
			name := function.GetFunc().GetObjName()
			switch name {
			case "lag", "lead":
				if position, ok := preparedWindowArgumentParamPosition(function.Args[1]); ok {
					positions[position] = struct{}{}
				}
			case "nth_value":
				if variable := function.Args[1].GetV(); variable != nil && !variable.System {
					hasNthValueVariable = true
				}
			}
		}
	}

	lagLeadPositions = make([]int32, 0, len(positions))
	for position := range positions {
		lagLeadPositions = append(lagLeadPositions, position)
	}
	slices.Sort(lagLeadPositions)
	return lagLeadPositions, hasNthValueVariable
}

func preparedNumericComparisonTextParamPositions(
	preparePlan *Plan,
	runtimeParamTypes []types.Type,
) map[int]bool {
	positions := make(map[int]bool)
	if preparePlan == nil || len(runtimeParamTypes) == 0 {
		return positions
	}

	scanPlan := preparePlan
	query := scanPlan.GetQuery()
	if query == nil && scanPlan.GetDdl() != nil {
		query = scanPlan.GetDdl().GetQuery()
	}
	if query == nil {
		return positions
	}
	if scanPlan.GetQuery() == nil {
		scanPlan = &Plan{Plan: &plan.Plan_Query{Query: query}}
	}

	rule := &preparedRuntimeTextComparisonScanRule{
		runtimeParamTypes: runtimeParamTypes,
		positions:         positions,
		seen:              make(map[*plan.Expr]struct{}),
	}
	if err := NewVisitPlan(scanPlan, []VisitPlanRule{rule}).Visit(context.Background()); err != nil {
		// This scan only selects an additional specialization path. A visit
		// failure must not reinterpret parameters globally; the normal cached
		// execution remains the conservative fallback.
		return make(map[int]bool)
	}
	return positions
}

func isPreparedDMLStmt(stmtType plan.Query_StatementType) bool {
	switch stmtType {
	case plan.Query_INSERT, plan.Query_UPDATE, plan.Query_DELETE, plan.Query_MERGE:
		return true
	default:
		return false
	}
}

// Nonzero types identify destination row images; zero types mark intermediate
// projections whose generated temporal consumer casts may be re-inferred.
func preparedDMLWriteExpressions(query *plan.Query) map[*plan.Expr]plan.Type {
	writeExprs := make(map[*plan.Expr]plan.Type)
	if query == nil || !isPreparedDMLStmt(query.StmtType) {
		return writeExprs
	}
	add := func(expr *plan.Expr, target bool) {
		if preparedExprContainsParam(expr) {
			if target {
				writeExprs[expr] = expr.Typ
			} else if _, exists := writeExprs[expr]; !exists {
				writeExprs[expr] = plan.Type{}
			}
		}
	}

	// Follow only the writer's primary input path. ProjectList is used for
	// every relational projection, including private projects that implement
	// derived tables and scalar subqueries. Those secondary branches must stay
	// outside the preservation set so their marker comparisons can be rebound.
	// The final row-image projection and any unary projections below it are the
	// positional roots consumed by the writer.
	visited := make(map[int32]bool)
	var visitWritePath func(int32, bool)
	visitWritePath = func(nodeID int32, target bool) {
		if nodeID < 0 || int(nodeID) >= len(query.Nodes) {
			return
		}
		if wasTarget, ok := visited[nodeID]; ok && (wasTarget || !target) {
			return
		}
		// A shared source can later be another writer's final row image.
		// Revisit once to promote its destination contract, never downgrade it.
		visited[nodeID] = target
		node := query.Nodes[nodeID]
		if node == nil {
			return
		}
		if node.NodeType == plan.Node_PROJECT {
			for _, expr := range node.ProjectList {
				add(expr, target)
			}
			target = false
		}
		if len(node.Children) > 0 {
			// A DML input can fan out through joins/applies. The final
			// positional projection is above that fan-out; once below it,
			// follow only the primary (left) path and leave secondary
			// subquery/derived-table projections to normal specialization.
			visitWritePath(node.Children[0], target)
		}
	}
	for _, node := range query.Nodes {
		if node == nil {
			continue
		}
		// LOCK_OP consumes the primary-key expression positionally from its
		// child batch. Multi-table INSERT builds each target as an independent
		// write step, so these row-image roots are not necessarily reachable
		// from a MULTI_UPDATE child edge.
		if node.NodeType == plan.Node_LOCK_OP && len(node.Children) == 1 {
			childID := node.Children[0]
			if childID >= 0 && int(childID) < len(query.Nodes) {
				input := query.Nodes[childID]
				if input != nil {
					for _, expr := range input.ProjectList {
						add(expr, true)
					}
				}
			}
		}
		// INSERT/MULTI_UPDATE may carry a writer projection directly on the
		// sink node.  DELETE has no value projection; its parameters belong to
		// filter expressions and must remain eligible for specialization.
		if node.NodeType == plan.Node_INSERT || node.NodeType == plan.Node_MULTI_UPDATE {
			for _, expr := range node.ProjectList {
				add(expr, true)
			}
			for _, childID := range node.Children {
				visitWritePath(childID, true)
			}
		}
		for _, expr := range node.OnUpdateExprs {
			add(expr, true)
		}
		if node.DedupJoinCtx != nil {
			for _, expr := range node.DedupJoinCtx.UpdateColExprList {
				add(expr, true)
			}
		}
		if node.RowsetData != nil {
			for _, col := range node.RowsetData.Cols {
				for _, row := range col.Data {
					if row != nil {
						add(row.Expr, true)
					}
				}
			}
		}
	}
	return writeExprs
}

type preparedRuntimeTextComparisonScanRule struct {
	runtimeParamTypes []types.Type
	positions         map[int]bool
	seen              map[*plan.Expr]struct{}
}

func (rule *preparedRuntimeTextComparisonScanRule) MatchNode(_ *Node) bool {
	return false
}

func (rule *preparedRuntimeTextComparisonScanRule) IsApplyExpr() bool {
	return true
}

func (rule *preparedRuntimeTextComparisonScanRule) ApplyNode(_ *Node) error {
	return nil
}

func (rule *preparedRuntimeTextComparisonScanRule) ApplyExpr(expr *plan.Expr) (*plan.Expr, error) {
	rule.scanExpr(expr)
	return expr, nil
}

func (rule *preparedRuntimeTextComparisonScanRule) scanExpr(expr *plan.Expr) {
	if expr == nil {
		return
	}
	if _, ok := rule.seen[expr]; ok {
		return
	}
	rule.seen[expr] = struct{}{}

	if function := expr.GetF(); function != nil {
		name := ""
		if function.Func != nil {
			name = strings.ToLower(function.Func.GetObjName())
		}
		if isPreparedNumericComparisonContext(name) && rule.argsHaveNumericDomain(function.Args) {
			for _, arg := range function.Args {
				rule.collectTextParams(arg)
			}
		}
		for _, arg := range function.Args {
			rule.scanExpr(arg)
		}
		return
	}
	if list := expr.GetList(); list != nil {
		for _, item := range list.List {
			rule.scanExpr(item)
		}
		return
	}
	if window := expr.GetW(); window != nil {
		rule.scanExpr(window.WindowFunc)
		for _, arg := range window.PartitionBy {
			rule.scanExpr(arg)
		}
		for _, order := range window.OrderBy {
			if order != nil {
				rule.scanExpr(order.Expr)
			}
		}
		if window.Frame != nil {
			if window.Frame.Start != nil {
				rule.scanExpr(window.Frame.Start.Val)
			}
			if window.Frame.End != nil {
				rule.scanExpr(window.Frame.End.Val)
			}
		}
	}
}

func (rule *preparedRuntimeTextComparisonScanRule) argsHaveNumericDomain(args []*plan.Expr) bool {
	for _, arg := range args {
		if rule.exprHasNumericDomain(arg) {
			return true
		}
	}
	return false
}

func (rule *preparedRuntimeTextComparisonScanRule) exprHasNumericDomain(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	if param := expr.GetP(); param != nil {
		return rule.paramTypeIsNumeric(int(param.Pos))
	}
	if isImplicitPreparedParamCast(expr) {
		position, ok := implicitPreparedParamPosition(expr)
		return preparedComparisonTypeIsNumeric(types.T(expr.Typ.Id)) ||
			(ok && rule.paramTypeIsNumeric(position))
	}
	if expr.GetCol() != nil {
		// A numeric column is a numeric comparison domain too. Keep the column
		// expression itself unchanged; the text marker is rebound to the
		// engine's DOUBLE conversion so numeric-prefix and warning semantics are
		// preserved without relying on the stale prepare-time integer cast.
		return preparedComparisonTypeIsNumeric(types.T(expr.Typ.Id))
	}
	if preparedComparisonTypeIsNumeric(types.T(expr.Typ.Id)) {
		return true
	}
	if list := expr.GetList(); list != nil {
		for _, item := range list.List {
			if rule.exprHasNumericDomain(item) {
				return true
			}
		}
	}
	return false
}

func (rule *preparedRuntimeTextComparisonScanRule) collectTextParams(expr *plan.Expr) {
	if expr == nil {
		return
	}
	if param := expr.GetP(); param != nil {
		position := int(param.Pos)
		if rule.paramTypeIsText(position) {
			rule.positions[position] = true
		}
		return
	}
	if function := expr.GetF(); function != nil {
		name := ""
		if function.Func != nil {
			name = strings.ToLower(function.Func.GetObjName())
			if name == "cast" && !isImplicitPreparedParamCast(expr) {
				// An explicit CAST owns a direct marker's conversion contract.
				// If its child is a domain-sensitive expression (for example
				// CAST(ABS(?) AS INT)), keep walking so the nested overload can
				// still receive the COM_STMT text-to-DOUBLE conversion.
				if len(function.Args) > 0 && preparedExprContainsParam(function.Args[0]) &&
					function.Args[0].GetP() == nil {
					for _, arg := range function.Args {
						rule.collectTextParams(arg)
					}
				}
				return
			}
		}
		if !isImplicitPreparedParamCast(expr) &&
			!isNumericContextFunction(name) && !supportsGenericNumericFunctionContext(name) {
			// Convert the result of a string-producing/consuming expression at
			// the outer comparison, not its parameter leaves. For example,
			// LENGTH(?) and CONCAT(?) must see the original string.
			return
		}
		for _, arg := range function.Args {
			rule.collectTextParams(arg)
		}
		return
	}
	if list := expr.GetList(); list != nil {
		for _, item := range list.List {
			rule.collectTextParams(item)
		}
		return
	}
	if window := expr.GetW(); window != nil {
		rule.collectTextParams(window.WindowFunc)
	}
}

func (rule *preparedRuntimeTextComparisonScanRule) paramTypeIsNumeric(position int) bool {
	return position >= 0 && position < len(rule.runtimeParamTypes) &&
		preparedComparisonTypeIsNumeric(rule.runtimeParamTypes[position].Oid)
}

func directAssignmentParam(expr *plan.Expr) (int, bool) {
	if expr == nil {
		return 0, false
	}
	fn := expr.GetF()
	if fn == nil || len(fn.Args) != 2 ||
		(fn.Func.GetObjName() != "cast_assign" && fn.Func.GetObjName() != "cast_ignore") {
		return 0, false
	}
	param := fn.Args[0].GetP()
	if param == nil || param.Pos < 0 {
		return 0, false
	}
	return int(param.Pos), true
}

func directIntegerAssignmentParam(expr *plan.Expr) (int, bool) {
	if expr == nil || !types.T(expr.Typ.Id).IsInteger() {
		return 0, false
	}
	return directAssignmentParam(expr)
}

func preparedComparisonTypeIsNumeric(typ types.T) bool {
	return typ == types.T_bit || (types.Type{Oid: typ}).IsNumeric()
}

func (rule *preparedRuntimeTextComparisonScanRule) paramTypeIsText(position int) bool {
	return position >= 0 && position < len(rule.runtimeParamTypes) &&
		rule.runtimeParamTypes[position].Oid.IsMySQLString()
}

func preparedParamValueIsNull(param ParamValue) bool {
	return param.Value == nil
}

func preparedGeometrySRIDParamPositionsInExpr(expr *plan.Expr) []int32 {
	positions := make(map[int32]struct{})
	collectPreparedGeometryParamPositions(expr, positions)
	result := make([]int32, 0, len(positions))
	for position := range positions {
		result = append(result, position)
	}
	slices.Sort(result)
	return result
}

func collectPreparedGeometryParamPositions(expr *plan.Expr, positions map[int32]struct{}) {
	if expr == nil {
		return
	}
	if param := expr.GetP(); param != nil && param.Pos >= 0 {
		positions[param.Pos] = struct{}{}
		return
	}
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_F:
		if exprImpl.F != nil {
			for _, arg := range exprImpl.F.Args {
				collectPreparedGeometryParamPositions(arg, positions)
			}
		}
	case *plan.Expr_W:
		if exprImpl.W != nil {
			collectPreparedGeometryParamPositions(exprImpl.W.WindowFunc, positions)
			for _, arg := range exprImpl.W.PartitionBy {
				collectPreparedGeometryParamPositions(arg, positions)
			}
			for _, order := range exprImpl.W.OrderBy {
				if order != nil {
					collectPreparedGeometryParamPositions(order.Expr, positions)
				}
			}
		}
	case *plan.Expr_List:
		if exprImpl.List != nil {
			for _, item := range exprImpl.List.List {
				collectPreparedGeometryParamPositions(item, positions)
			}
		}
	case *plan.Expr_Sub:
		if exprImpl.Sub != nil {
			collectPreparedGeometryParamPositions(exprImpl.Sub.Child, positions)
		}
	}
}

func preparedExprContainsParam(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_P, *plan.Expr_V:
		return true
	case *plan.Expr_F:
		if exprImpl.F == nil {
			return false
		}
		for _, arg := range exprImpl.F.Args {
			if preparedExprContainsParam(arg) {
				return true
			}
		}
		for _, cfg := range exprImpl.F.AggConfig.ConfigExprs() {
			if preparedExprContainsParam(*cfg) {
				return true
			}
		}
	case *plan.Expr_W:
		if exprImpl.W == nil {
			return false
		}
		if preparedExprContainsParam(exprImpl.W.WindowFunc) {
			return true
		}
		for _, arg := range exprImpl.W.PartitionBy {
			if preparedExprContainsParam(arg) {
				return true
			}
		}
		for _, order := range exprImpl.W.OrderBy {
			if order != nil && preparedExprContainsParam(order.Expr) {
				return true
			}
		}
	case *plan.Expr_List:
		if exprImpl.List == nil {
			return false
		}
		for _, item := range exprImpl.List.List {
			if preparedExprContainsParam(item) {
				return true
			}
		}
	}
	return false
}

func canonicalPreparedResultFunctionName(name string) string {
	if name == "iff" {
		return "if"
	}
	return name
}

func preparedNumericResultPolymorphicFunction(name string) bool {
	switch canonicalPreparedResultFunctionName(name) {
	case "case", "if", "coalesce", "ifnull", "nullif", "greatest", "least",
		"sum", "avg", "min", "max", "any_value",
		"first_value", "last_value", "lag", "lead", "nth_value", "max_by", "max_by_non_null":
		return true
	default:
		return false
	}
}

var preparedRuntimeParamTypes = []types.Type{
	types.T_bool.ToType(),
	types.T_int8.ToType(), types.T_int16.ToType(), types.T_int32.ToType(), types.T_int64.ToType(),
	types.T_uint8.ToType(), types.T_uint16.ToType(), types.T_uint32.ToType(), types.T_uint64.ToType(),
	types.T_float32.ToType(), types.T_float64.ToType(),
	types.New(types.T_decimal64, 18, 2), types.New(types.T_decimal128, 38, 18),
	types.New(types.T_varchar, 64, 0), types.T_text.ToType(),
	types.T_date.ToType(), types.T_datetime.ToType(), types.T_timestamp.ToType(), types.T_time.ToType(),
	types.New(types.T_varbinary, 64, 0), types.T_json.ToType(), types.T_uuid.ToType(),
}

func preparedRuntimeParamTypeCandidates() []types.Type {
	return preparedRuntimeParamTypes
}

// FillValuesOfParamsInPlanWithSpecialization replaces parameters in an
// isolated plan copy and reports whether the replacement changed an overload
// or a result-column domain. Callers that already have a cached compile must
// only invalidate that compile when this flag is true; replacing a parameter
// with a same-domain literal is otherwise handled by the cached parameter
// executor.
func FillValuesOfParamsInPlanWithSpecialization(
	ctx context.Context,
	preparePlan *Plan,
	paramVals []any,
) (*Plan, bool, error) {
	return fillValuesOfParamsInPlanWithSpecialization(ctx, preparePlan, paramVals, false)
}

// FillValuesOfParamsInPlanWithSpecializationAtPositions limits execute-time
// rebinding to the supplied parameter positions. This is used when a binary
// protocol type only owns a direct result column: unrelated markers must
// remain ParamRefs so their expression-specific overloads and metadata are
// not changed while refreshing the visible result domain.
func FillValuesOfParamsInPlanWithSpecializationAtPositions(
	ctx context.Context,
	preparePlan *Plan,
	paramVals []any,
	positions []int32,
) (*Plan, bool, error) {
	selected := make([]bool, len(paramVals))
	for _, position := range positions {
		if position >= 0 && int(position) < len(selected) {
			selected[position] = true
		}
	}
	return fillValuesOfParamsInPlanWithSpecializationSelected(
		ctx, preparePlan, paramVals, false, selected)
}

// FillValuesOfParamsInPlanWithPreparedNumericOverload is the execute-time
// path for a prepared plan whose deferred numeric overload positions were
// computed when the plan was built. The caller has already made the
// eligibility decision, so this uses the normal specialization walk without
// changing the cached plan in place.
func FillValuesOfParamsInPlanWithPreparedNumericOverload(
	ctx context.Context,
	preparePlan *Plan,
	paramVals []any,
) (*Plan, bool, error) {
	return fillValuesOfParamsInPlanWithSpecialization(ctx, preparePlan, paramVals, false)
}

// FillValuesOfParamsInPlanWithSpecializationPreservingDMLWrites performs the
// same execute-time overload/result-type specialization as
// FillValuesOfParamsInPlanWithSpecialization, while preserving the outer
// expressions consumed positionally by INSERT/UPDATE/DELETE/MERGE writers.
// Parameters in predicates and other non-write expressions are still
// replaced and rebound normally.
func FillValuesOfParamsInPlanWithSpecializationPreservingDMLWrites(
	ctx context.Context,
	preparePlan *Plan,
	paramVals []any,
) (*Plan, bool, error) {
	return fillValuesOfParamsInPlanWithSpecialization(ctx, preparePlan, paramVals, true)
}

func fillValuesOfParamsInPlanWithSpecialization(
	ctx context.Context,
	preparePlan *Plan,
	paramVals []any,
	preserveDMLWrites bool,
) (*Plan, bool, error) {
	return fillValuesOfParamsInPlanWithSpecializationSelected(
		ctx, preparePlan, paramVals, preserveDMLWrites, nil)
}

func fillValuesOfParamsInPlanWithSpecializationSelected(
	ctx context.Context,
	preparePlan *Plan,
	paramVals []any,
	preserveDMLWrites bool,
	selected []bool,
) (*Plan, bool, error) {
	switch preparePlan.Plan.(type) {
	case *plan.Plan_Tcl:
		return nil, false, moerr.NewInvalidInput(ctx, "cannot prepare TCL statement")
	case *plan.Plan_Dcl:
		if preparePlan.GetDcl().GetSetVariables() == nil {
			return nil, false, moerr.NewInvalidInput(ctx, "cannot prepare this DCL statement")
		}
	}
	if err := ValidatePreparedWindowParams(ctx, preparePlan, paramVals); err != nil {
		return nil, false, err
	}
	if err := ValidatePreparedPaginationParams(ctx, preparePlan, paramVals); err != nil {
		return nil, false, err
	}
	effectiveParamVals := paramVals
	if selected != nil {
		effectiveParamVals = append([]any(nil), paramVals...)
		for i := range effectiveParamVals {
			if i >= len(selected) || !selected[i] {
				effectiveParamVals[i] = ParamValue{}
			}
		}
	}
	numericPrefixSpecialization := PreparedPlanNeedsNumericPrefixSpecialization(
		preparePlan, effectiveParamVals)
	copied := DeepCopyPlan(preparePlan)
	runtimeDecimalPrefix := hasRuntimeDecimalPrefixFilter(copied, effectiveParamVals)
	switch pp := copied.Plan.(type) {

	case *plan.Plan_Ddl:
		if pp.Ddl.Query != nil {
			queryPlan := &Plan{Plan: &plan.Plan_Query{Query: pp.Ddl.Query}}
			specialized, err := replaceParamValsWithSelection(
				ctx, queryPlan, effectiveParamVals, false, selected)
			if err != nil {
				return nil, false, err
			}
			refreshIntegerPrecisionParameters(pp.Ddl.Query, effectiveParamVals, selected)
			return copied, specialized || numericPrefixSpecialization, nil
		}

	case *plan.Plan_Query, *plan.Plan_Dcl:
		specialized, err := replaceParamValsWithSelection(
			ctx, copied, effectiveParamVals, preserveDMLWrites, selected)
		if err != nil {
			return nil, false, err
		}
		refreshIntegerPrecisionParameters(copied.GetQuery(), effectiveParamVals, selected)
		return copied, specialized || runtimeDecimalPrefix, nil
	}
	return copied, false, nil
}

// specializePreparedGenerateSeries fixes the FUNCTION_SCAN schema and argument
// domain together. A prepared endpoint is TEXT only because of its transport;
// the cached PREPARE plan cannot choose between integer and temporal series.
func specializePreparedGenerateSeries(ctx context.Context, plan0 *Plan, values []any) (bool, error) {
	query := plan0.GetQuery()
	if query == nil {
		return false, nil
	}
	changed := false
	for _, node := range query.Nodes {
		if node == nil || node.NodeType != plan.Node_FUNCTION_SCAN || node.TableDef == nil ||
			node.TableDef.TblFunc == nil || node.TableDef.TblFunc.Name != "generate_series" ||
			len(node.TblFuncExprList) == 0 || len(node.TableDef.Cols) == 0 {
			continue
		}
		first := unwrapPreparedImplicitCast(node.TblFuncExprList[0], true)
		marker := first.GetP()
		parameterized := marker != nil
		for _, arg := range node.TblFuncExprList[1:] {
			parameterized = parameterized || unwrapPreparedImplicitCast(arg, true).GetP() != nil
		}
		if !parameterized {
			continue
		}
		source := makeTypeByPlan2Expr(first)
		if marker != nil {
			if marker.Pos < 0 || int(marker.Pos) >= len(values) {
				continue
			}
			param, ok := AsParamValue(values[marker.Pos])
			if !ok {
				continue
			}
			source = types.T_text.ToType()
			if param.HasRuntimeType {
				source = param.RuntimeType
			} else if param.HasSourceType {
				source = param.SourceType
			}
		}
		numeric := source.Oid.IsInteger()
		bound := append([]*plan.Expr(nil), node.TblFuncExprList...)
		datetimeType := types.T_datetime.ToTypeWithScale(generateSeriesDatetimeScale(bound, values))
		endpointCount := min(len(bound), 2)
		for i := 0; i < endpointCount; i++ {
			original := unwrapPreparedImplicitCast(bound[i], true)
			if numeric {
				if original.GetP() == nil {
					continue
				}
				target := types.T_int64.ToType()
				casted, err := appendCastBeforeExpr(ctx, original, makePlan2Type(&target))
				if err != nil {
					return false, err
				}
				bound[i] = casted
				continue
			}
			if types.T(bound[i].Typ.Id) == types.T_datetime && bound[i].Typ.Scale == datetimeType.Scale {
				continue
			}
			casted, err := appendCastBeforeExpr(ctx, original, makePlan2Type(&datetimeType))
			if err != nil {
				return false, err
			}
			bound[i] = casted
		}
		if len(bound) > 2 && unwrapPreparedImplicitCast(bound[2], true).GetP() != nil {
			target := types.T_varchar.ToType()
			if numeric {
				target = types.T_int64.ToType()
			}
			casted, err := appendCastBeforeExpr(ctx, unwrapPreparedImplicitCast(bound[2], true), makePlan2Type(&target))
			if err != nil {
				return false, err
			}
			bound[2] = casted
		}
		node.TblFuncExprList = bound
		resultType := types.T_varchar.ToType()
		if numeric {
			resultType = types.T_int64.ToType()
		} else if source.Oid.IsDateRelate() {
			resultType = datetimeType
		}
		node.TableDef.Cols[0].Typ = makePlan2Type(&resultType)
		for _, projected := range node.ProjectList {
			if col := projected.GetCol(); col != nil && col.ColPos == 0 {
				projected.Typ = makePlan2Type(&resultType)
			}
		}
		changed = true
	}
	return changed, nil
}

// ValidatePreparedPaginationParams validates parameter markers used by LIMIT
// and OFFSET before the values are converted through the generic expression
// cast path. MySQL accepts NULL and Boolean user variables here, but rejects
// string, floating-point, and decimal SQL-level sources even when their text
// is an integer. Binary-protocol integer text is accepted for clients such as
// Connector/ODBC that bind integer values as MYSQL_TYPE_STRING. Negative
// signed values use the unsigned-range error required by EXECUTE.
func ValidatePreparedPaginationParams(ctx context.Context, preparePlan *Plan, paramVals []any) error {
	for _, pos := range PreparedPaginationParamPositions(preparePlan) {
		if pos < 0 || int(pos) >= len(paramVals) {
			continue
		}
		valid, negative := validatePreparedPaginationValue(paramVals[pos])
		if negative {
			return moerr.NewPreparedParamOutOfRange(ctx, "unsigned integer", "EXECUTE")
		}
		if !valid {
			return moerr.NewWrongArguments(ctx, "EXECUTE")
		}
	}
	return nil
}

// PreparedPlanHasPaginationParams reports whether a prepared plan must bind
// LIMIT/OFFSET values for each execution instead of reusing a value-filled
// compile from an earlier execution.
func PreparedPlanHasPaginationParams(preparePlan *Plan) bool {
	return len(preparedPaginationParamPositions(preparePlan)) > 0
}

// PreparedPlanGenerateSeriesParameterInfo identifies temporal endpoint packet
// positions and value-sensitive table-function plans. A temporal endpoint's
// binary protocol type is needed to choose the result domain. String endpoint
// fractions and the interval step can change DATETIME scale without changing
// the packet type, so any parameterized series needs a fresh runtime compile.
func PreparedPlanGenerateSeriesParameterInfo(preparePlan *Plan) (endpointPositions []int32, parameterized bool) {
	if preparePlan == nil {
		return nil, false
	}
	query := preparePlan.GetQuery()
	if query == nil && preparePlan.GetDdl() != nil {
		query = preparePlan.GetDdl().GetQuery()
	}
	if query == nil {
		return nil, false
	}
	for _, node := range query.Nodes {
		if node == nil || node.NodeType != plan.Node_FUNCTION_SCAN || node.TableDef == nil ||
			node.TableDef.TblFunc == nil || node.TableDef.TblFunc.Name != "generate_series" {
			continue
		}
		for i, arg := range node.TblFuncExprList {
			position, found := preparedRuntimeSourceParamPosition(arg)
			if !found || position < 0 {
				continue
			}
			parameterized = true
			if i < 2 {
				endpointPositions = append(endpointPositions, int32(position))
			}
		}
	}
	slices.Sort(endpointPositions)
	return slices.Compact(endpointPositions), parameterized
}

// PreparedPlanHasPercentileParams reports whether an aggregate percentile is
// supplied by a prepared marker. The value is compiled into aggregate
// configuration rather than read as a row argument, so a plan with such a
// marker must build a fresh physical aggregate for every EXECUTE value.
func PreparedPlanHasPercentileParams(preparePlan *Plan) bool {
	if preparePlan == nil {
		return false
	}
	found := false
	seen := make(map[*plan.Expr]struct{})
	_ = plan.VisitExpressionsInOwner(preparePlan, func(root *plan.Expr) error {
		if found {
			return nil
		}
		return plan.VisitExprTree(root, func(expr *plan.Expr) error {
			if found || expr == nil {
				return nil
			}
			if _, ok := seen[expr]; ok {
				return nil
			}
			seen[expr] = struct{}{}
			fn := expr.GetF()
			if fn == nil || fn.Func == nil {
				return nil
			}
			switch cfg := fn.GetAggConfig().GetKind().(type) {
			case *plan.AggregateConfig_Percentile:
				found = preparedExprContainsParam(cfg.Percentile.Fraction)
			case *plan.AggregateConfig_QuantileExactWeighted:
				found = preparedExprContainsParam(cfg.QuantileExactWeighted.Level)
			}
			return nil
		})
	})
	return found
}

// preparedEwmConfigIsExecutionDependent reports whether one ewm decay or
// policy argument depends on the EXECUTING statement rather than on the
// prepare-time plan alone: a prepared marker, a user variable, or a
// real-time function subtree (CURRENT_TIMESTAMP and kin) that the window
// binder admits as a per-execution constant. constructEwmConfig evaluates
// such a position with the executing process (its statement clock) while
// the aggregate configuration bytes stay immutable, so every prepared
// cache must treat the statement as execution-dependent: excluding it
// makes each EXECUTE rebuild the configuration from a fresh evaluation.
func preparedEwmConfigIsExecutionDependent(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_P, *plan.Expr_V:
		return true
	case *plan.Expr_F:
		if exprImpl.F == nil {
			return false
		}
		if exprImpl.F.Func != nil {
			if overload, ok := function.GetFunctionByIdWithoutError(exprImpl.F.Func.GetObj()); ok && overload.IsRealTimeRelated() {
				return true
			}
		}
		for _, arg := range exprImpl.F.Args {
			if preparedEwmConfigIsExecutionDependent(arg) {
				return true
			}
		}
	case *plan.Expr_W:
		if exprImpl.W == nil {
			return false
		}
		if preparedEwmConfigIsExecutionDependent(exprImpl.W.WindowFunc) {
			return true
		}
		for _, part := range exprImpl.W.PartitionBy {
			if preparedEwmConfigIsExecutionDependent(part) {
				return true
			}
		}
		for _, order := range exprImpl.W.OrderBy {
			if order != nil && preparedEwmConfigIsExecutionDependent(order.Expr) {
				return true
			}
		}
	case *plan.Expr_List:
		if exprImpl.List == nil {
			return false
		}
		for _, item := range exprImpl.List.List {
			if preparedEwmConfigIsExecutionDependent(item) {
				return true
			}
		}
	}
	return false
}

// PreparedPlanHasEwmParams reports whether an ewm window statistic's decay
// or policy positions are execution-dependent: a prepared marker, a user
// variable, or a real-time function subtree the binder admits as a
// per-execution constant. Those values are compiled into
// the immutable window-arg configuration at construction time (constructEwmConfig),
// so a plan with such a position must rebuild the physical configuration for every
// EXECUTE value: both the prepare-compile cache and the diagnostic-free
// runtime-specialization cache must exclude such statements.
func PreparedPlanHasEwmParams(preparePlan *Plan) bool {
	if preparePlan == nil {
		return false
	}
	found := false
	seen := make(map[*plan.Expr]struct{})
	_ = plan.VisitExpressionsInOwner(preparePlan, func(root *plan.Expr) error {
		if found {
			return nil
		}
		return plan.VisitExprTree(root, func(expr *plan.Expr) error {
			if found || expr == nil {
				return nil
			}
			if _, ok := seen[expr]; ok {
				return nil
			}
			seen[expr] = struct{}{}
			fn := expr.GetF()
			if fn == nil || fn.Func == nil {
				return nil
			}
			for _, arg := range fn.GetAggConfig().GetEwm().GetArgs() {
				if preparedEwmConfigIsExecutionDependent(arg) {
					found = true
					return nil
				}
			}
			return nil
		})
	})
	return found
}

// PreparedPlanHasDirectResultParams reports whether a visible SELECT result
// column is ultimately sourced from a parameter marker.
func PreparedPlanHasDirectResultParams(preparePlan *Plan) bool {
	return len(PreparedPlanDirectResultParamPositions(preparePlan)) > 0
}

// PreparedPlanDirectResultParamPositions returns the zero-based parameter
// positions that flow directly into visible SELECT result columns. Optimizer
// passes can insert projection and pass-through nodes above the original
// marker, so this traces output ordinals and ColRefs back to the marker while
// deliberately excluding parameters nested in ordinary result functions.
//
// Callers must compute this once per prepared-plan generation. It is not an
// execute-time predicate: walking the plan on every COM_STMT_EXECUTE previously
// caused a material prepared-statement hot-path regression.
func PreparedPlanDirectResultParamPositions(preparePlan *Plan) []int32 {
	if preparePlan == nil {
		return nil
	}
	query := preparePlan.GetQuery()
	if query == nil || query.StmtType != plan.Query_SELECT || len(query.Steps) == 0 {
		return nil
	}
	rootStep := int(query.MainOutputStep())
	if query.HasReturning {
		if query.ReturningStep < 0 || int(query.ReturningStep) >= len(query.Steps) {
			return nil
		}
		rootStep = int(query.ReturningStep)
	}
	rootID := query.Steps[rootStep]
	if rootID < 0 || int(rootID) >= len(query.Nodes) || query.Nodes[rootID] == nil {
		return nil
	}

	positions := make(map[int32]struct{})
	seen := make(map[directResultTraceKey]struct{})
	for colPos := range query.Nodes[rootID].ProjectList {
		collectDirectResultParamPositions(query, rootID, int32(colPos), positions, seen)
	}
	if len(positions) == 0 {
		return nil
	}
	result := make([]int32, 0, len(positions))
	for position := range positions {
		result = append(result, position)
	}
	slices.Sort(result)
	return result
}

type directResultTraceKey struct {
	nodeID int32
	colPos int32
}

func collectDirectResultParamPositions(
	query *plan.Query,
	nodeID, colPos int32,
	positions map[int32]struct{},
	seen map[directResultTraceKey]struct{},
) {
	if query == nil || nodeID < 0 || int(nodeID) >= len(query.Nodes) || colPos < 0 {
		return
	}
	node := query.Nodes[nodeID]
	if node == nil {
		return
	}
	key := directResultTraceKey{nodeID: nodeID, colPos: colPos}
	if _, ok := seen[key]; ok {
		return
	}
	seen[key] = struct{}{}

	if int(colPos) < len(node.ProjectList) {
		expr := node.ProjectList[colPos]
		if expr == nil {
			return
		}
		if collectDirectResultParamFromExpr(expr, positions) {
			return
		}
		col := expr.GetCol()
		if col == nil {
			return
		}
		childColPos := col.ColPos
		switch node.NodeType {
		case plan.Node_UNION, plan.Node_UNION_ALL,
			plan.Node_INTERSECT, plan.Node_INTERSECT_ALL,
			plan.Node_MINUS, plan.Node_MINUS_ALL:
			// A set operation owns a common-type result rather than transparently
			// forwarding one branch. PREPARE-time coercion can materialize the
			// other branches, so direct-result specialization must not guess a new
			// common domain from the surviving plan.
			return
		case plan.Node_AGG:
			// DISTINCT over a real row source is represented by PROJECT -> AGG.
			// The AGG projection references its grouping output with rel_pos=-1;
			// following child 0 at the same ordinal skips the owned group expression.
			if col.RelPos < 0 && col.ColPos >= 0 && int(col.ColPos) < len(node.GroupBy) {
				groupExpr := node.GroupBy[col.ColPos]
				if collectDirectResultParamFromExpr(groupExpr, positions) {
					return
				}
				if groupCol := groupExpr.GetCol(); groupCol != nil && len(node.Children) == 1 {
					collectDirectResultParamPositions(
						query, node.Children[0], groupCol.ColPos, positions, seen)
				}
				return
			}
		}
		if col.RelPos >= 0 && int(col.RelPos) < len(node.Children) {
			collectDirectResultParamPositions(query, node.Children[col.RelPos], childColPos, positions, seen)
			return
		}
		if len(node.Children) == 1 {
			collectDirectResultParamPositions(query, node.Children[0], childColPos, positions, seen)
		}
		return
	}

	// Some physical pass-through nodes have no projection. Preserve the output
	// ordinal through their sole child.
	if len(node.Children) == 1 {
		collectDirectResultParamPositions(query, node.Children[0], colPos, positions, seen)
	}
}

func collectDirectResultParamFromExpr(expr *Expr, positions map[int32]struct{}) bool {
	if expr == nil {
		return false
	}
	if param := expr.GetP(); param != nil {
		positions[param.Pos] = struct{}{}
		return true
	}
	// Implicit overload casts preserve marker provenance. Explicit CAST owns a
	// fixed result domain and must remain outside direct-result specialization.
	if isImplicitPreparedParamCast(expr) {
		fn := expr.GetF()
		return len(fn.Args) > 0 && collectDirectResultParamFromExpr(fn.Args[0], positions)
	}
	return false
}

// PreparedPaginationParamPositions returns the zero-based parameter positions
// used by LIMIT/OFFSET in a prepared plan.
func PreparedPaginationParamPositions(preparePlan *Plan) []int32 {
	positions := preparedPaginationParamPositions(preparePlan)
	result := make([]int32, 0, len(positions))
	for position := range positions {
		result = append(result, position)
	}
	slices.Sort(result)
	return result
}

// PreparedJSONComparisonParamPositions returns direct parameter markers whose
// runtime SQL type controls a JSON comparison. The hidden adapter remains in a
// cacheable generic plan; execution metadata supplies the concrete type for
// only these positions. MEMBER OF retains direct markers on both operands:
// its own executor converts their scalar domains after SQL NULL checks.
func PreparedJSONComparisonParamPositions(preparePlan *Plan) []int32 {
	if preparePlan == nil {
		return nil
	}
	positions := make(map[int32]struct{})
	seen := make(map[*plan.Expr]struct{})
	// The protobuf owner walker covers every present and future plan field. The
	// expression collector below owns tree recursion because owner walking stops
	// at each expression root.
	_ = plan.VisitExpressionsInOwner(preparePlan, func(expr *plan.Expr) error {
		collectPreparedJSONComparisonParamPositions(expr, positions, seen, nil)
		return nil
	})

	result := make([]int32, 0, len(positions))
	for position := range positions {
		result = append(result, position)
	}
	slices.Sort(result)
	return result
}

// PreparedJSONMemberOfParamPositions returns direct parameter markers used by
// MEMBER OF operands. Unlike generic JSON comparisons, these positions need
// the exact protocol SQL domain at binary EXECUTE time.
func PreparedJSONMemberOfParamPositions(preparePlan *Plan) []int32 {
	if preparePlan == nil {
		return nil
	}
	positions := make(map[int32]struct{})
	seen := make(map[*plan.Expr]struct{})
	_ = plan.VisitExpressionsInOwner(preparePlan, func(expr *plan.Expr) error {
		collectPreparedJSONComparisonParamPositions(expr, nil, seen, positions)
		return nil
	})

	result := make([]int32, 0, len(positions))
	for position := range positions {
		result = append(result, position)
	}
	slices.Sort(result)
	return result
}

func collectPreparedJSONComparisonParamPositions(
	expr *plan.Expr,
	positions map[int32]struct{},
	seen map[*plan.Expr]struct{},
	memberOfPositions map[int32]struct{},
) {
	if expr == nil {
		return
	}
	if _, ok := seen[expr]; ok {
		return
	}
	seen[expr] = struct{}{}

	switch impl := expr.Expr.(type) {
	case *plan.Expr_F:
		functionName := impl.F.GetFunc().GetObjName()
		// Constructor value arguments also consume concrete prepared metadata.
		// Do not mark OBJECT keys, modifier documents or paths: their legacy
		// string conversion is a separate contract from JSON scalar values.
		if positions != nil {
			for i, arg := range impl.F.Args {
				valueArg := functionName == "json_array" ||
					(functionName == "json_object" && i%2 == 1) ||
					((functionName == "json_set" || functionName == "json_insert" || functionName == "json_replace" || functionName == "json_array_append" || functionName == "json_array_insert") && i >= 2 && i%2 == 0)
				if valueArg {
					if param := arg.GetP(); param != nil {
						positions[param.Pos] = struct{}{}
					}
				}
			}
		}
		if functionName == function.JsonMemberOfFunctionName && len(impl.F.Args) == 2 {
			if positions != nil {
				if param := impl.F.Args[0].GetP(); param != nil {
					positions[param.Pos] = struct{}{}
				}
				if param := impl.F.Args[1].GetP(); param != nil {
					positions[param.Pos] = struct{}{}
				}
			}
			addPreparedJSONMemberOfParamPosition(impl.F.Args[0], memberOfPositions)
			addPreparedJSONMemberOfParamPosition(impl.F.Args[1], memberOfPositions)
		}
		for _, arg := range impl.F.Args {
			collectPreparedJSONComparisonParamPositions(arg, positions, seen, memberOfPositions)
		}
	case *plan.Expr_W:
		window := impl.W
		collectPreparedJSONComparisonParamPositions(window.GetWindowFunc(), positions, seen, memberOfPositions)
		for _, item := range window.GetPartitionBy() {
			collectPreparedJSONComparisonParamPositions(item, positions, seen, memberOfPositions)
		}
		for _, order := range window.GetOrderBy() {
			collectPreparedJSONComparisonParamPositions(order.GetExpr(), positions, seen, memberOfPositions)
		}
		if frame := window.GetFrame(); frame != nil {
			collectPreparedJSONComparisonParamPositions(frame.GetStart().GetVal(), positions, seen, memberOfPositions)
			collectPreparedJSONComparisonParamPositions(frame.GetEnd().GetVal(), positions, seen, memberOfPositions)
		}
	case *plan.Expr_List:
		for _, item := range impl.List.List {
			collectPreparedJSONComparisonParamPositions(item, positions, seen, memberOfPositions)
		}
	case *plan.Expr_Sub:
		collectPreparedJSONComparisonParamPositions(impl.Sub.GetChild(), positions, seen, memberOfPositions)
	}
}

func addPreparedJSONMemberOfParamPosition(expr *plan.Expr, positions map[int32]struct{}) {
	if expr == nil || positions == nil {
		return
	}
	if param := expr.GetP(); param != nil {
		positions[param.Pos] = struct{}{}
	}
}

func preparedPaginationParamPositions(preparePlan *Plan) map[int32]struct{} {
	positions := make(map[int32]struct{})
	if preparePlan == nil {
		return positions
	}
	query := preparePlan.GetQuery()
	if query == nil && preparePlan.GetDdl() != nil {
		query = preparePlan.GetDdl().GetQuery()
	}
	if query == nil {
		return positions
	}

	for _, node := range query.GetNodes() {
		if node == nil {
			continue
		}
		collectPreparedParamPositions(node.GetLimit(), positions)
		collectPreparedParamPositions(node.GetOffset(), positions)
	}
	return positions
}

func collectPreparedParamPositions(expr *Expr, positions map[int32]struct{}) {
	if expr == nil {
		return
	}
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_P:
		positions[exprImpl.P.Pos] = struct{}{}
	case *plan.Expr_F:
		for _, arg := range exprImpl.F.Args {
			collectPreparedParamPositions(arg, positions)
		}
	case *plan.Expr_List:
		for _, item := range exprImpl.List.List {
			collectPreparedParamPositions(item, positions)
		}
	}
}

func validatePreparedPaginationValue(value any) (valid bool, negative bool) {
	kind := types.StringConversionString
	isBinaryProtocol := false
	if param, ok := AsParamValue(value); ok {
		value = param.Value
		kind = ParamValueKind(param)
		isBinaryProtocol = param.IsBinaryProtocol
	}
	if value == nil {
		return true, false
	}
	if kind != types.StringConversionString && kind != types.StringConversionInteger && kind != types.StringConversionBoolean {
		return false, false
	}

	switch value := value.(type) {
	case int:
		return true, value < 0
	case int8:
		return true, value < 0
	case int16:
		return true, value < 0
	case int32:
		return true, value < 0
	case int64:
		return true, value < 0
	case uint, uint8, uint16, uint32, uint64, types.MoYear, bool:
		return true, false
	case string:
		// Integer and Boolean parameters arrive as native values. Text is valid
		// only in one form: Connector/ODBC converts SQL_INTEGER and SQL_BIGINT
		// values to their decimal text form and binds them as MYSQL_TYPE_STRING
		// for server-side prepared statements. Accept that wire representation
		// only when the value came from COM_STMT_EXECUTE. SQL PREPARE user
		// variables and other non-binary-protocol text values keep the stricter
		// validation.
		if !isBinaryProtocol || kind != types.StringConversionString {
			return false, false
		}
		if strings.HasPrefix(value, "-") {
			digits := strings.TrimPrefix(value, "-")
			if digits == "" {
				return false, false
			}
			if _, err := strconv.ParseUint(digits, 10, 64); err != nil {
				return false, false
			}
			return true, strings.TrimLeft(digits, "0") != ""
		}
		_, err := strconv.ParseUint(value, 10, 64)
		return err == nil, false
	default:
		return false, false
	}
}

type ParamValue = executor.ParamValue

// PreparedParamValueHasNumericRuntime reports whether the prepared value owns
// an explicit numeric runtime domain without inferring one from text.
func PreparedParamValueHasNumericRuntime(value any) bool {
	_, ok := PreparedParamValueNumericReprepareType(value)
	return ok
}

// PreparedRuntimeTypeFromString infers the narrowest numeric type needed by a
// textual value when it is used as an argument to a numeric overload.  A
// direct SELECT ? remains TEXT unless the protocol supplied an explicit
// numeric type; this helper is only used while rebinding a function argument.
func PreparedParamValueNumericReprepareType(value any) (types.Type, bool) {
	if param, ok := AsParamValue(value); ok {
		if param.Value == nil {
			return types.Type{}, false
		}
		if param.HasRuntimeType && preparedRuntimeTypeIsNumeric(param.RuntimeType) {
			return preparedNumericReprepareType(param.RuntimeType)
		}
		if param.HasSourceType && preparedRuntimeTypeIsNumeric(param.SourceType) {
			return preparedNumericReprepareType(param.SourceType)
		}
		if ParamValueKind(param) == types.StringConversionDecimal {
			return mysqlPreparedDecimalReprepareType(), true
		}
		return PreparedParamValueNumericReprepareType(param.Value)
	}
	var source types.Type
	switch value.(type) {
	case bool:
		source = types.T_bool.ToType()
	case int, int64:
		source = types.T_int64.ToType()
	case int8:
		source = types.T_int8.ToType()
	case int16:
		source = types.T_int16.ToType()
	case int32:
		source = types.T_int32.ToType()
	case uint, uint64:
		source = types.T_uint64.ToType()
	case uint8:
		source = types.T_uint8.ToType()
	case uint16:
		source = types.T_uint16.ToType()
	case uint32:
		source = types.T_uint32.ToType()
	case float32:
		source = types.T_float32.ToType()
	case float64:
		source = types.T_float64.ToType()
	case types.MoYear:
		source = types.T_year.ToType()
	case types.Decimal64:
		source = types.T_decimal64.ToType()
	case types.Decimal128:
		source = types.T_decimal128.ToType()
	case types.Decimal256:
		source = types.T_decimal256.ToType()
	default:
		return types.Type{}, false
	}
	return preparedNumericReprepareType(source)
}

func preparedNumericReprepareType(source types.Type) (types.Type, bool) {
	switch {
	case source.Oid.IsUnsignedInt(), source.Oid == types.T_bit:
		return types.T_uint64.ToType(), true
	case source.Oid.IsSignedInt(), source.Oid == types.T_bool, source.Oid == types.T_year:
		return types.T_int64.ToType(), true
	case source.Oid == types.T_float32, source.Oid == types.T_float64:
		return types.T_float64.ToType(), true
	case source.IsDecimal():
		return mysqlPreparedDecimalReprepareType(), true
	default:
		return types.Type{}, false
	}
}

func mysqlPreparedDecimalReprepareType() types.Type {
	// MySQL's DECIMAL_MAX_PRECISION and DECIMAL_MAX_SCALE. DECIMAL256 is
	// MatrixOne's physical carrier for that logical parameter envelope.
	return types.New(types.T_decimal256, 65, 30)
}

func preparedRuntimeTypeIsNumeric(typ types.Type) bool {
	return typ.IsNumeric() || typ.Oid == types.T_bool || typ.Oid == types.T_bit || typ.Oid == types.T_year
}

// PreparedRuntimeTypeFromString infers the narrowest numeric type needed by a
// textual value when it is used as an argument to a numeric overload.  A
// direct SELECT ? remains TEXT unless the protocol supplied an explicit
// numeric type; this helper is only used while rebinding a function argument.
func PreparedRuntimeTypeFromString(value string) (types.Type, bool) {
	value = strings.TrimSpace(value)
	if value == "" {
		return types.Type{}, false
	}
	if strings.ContainsAny(value, ".eE") {
		return preparedDecimalType(value)
	}
	negative := strings.HasPrefix(value, "-")
	value = strings.TrimPrefix(value, "+")
	if negative {
		value = value[1:]
	}
	if value == "" {
		return types.Type{}, false
	}
	parsed, err := strconv.ParseUint(value, 10, 64)
	if err != nil {
		return preparedDecimalType(value)
	}
	if negative {
		if parsed <= uint64(math.MaxInt64)+1 {
			return types.T_int64.ToType(), true
		}
		return types.Type{}, false
	}
	if parsed <= uint64(math.MaxInt64) {
		return types.T_int64.ToType(), true
	}
	return types.T_uint64.ToType(), true
}

// PreparedNumericPrefixTypeFromString derives the exact numeric domain of the
// prefix accepted by the CAST layer. It is intentionally separate from
// PreparedRuntimeTypeFromString: arbitrary text remains text outside a
// DECIMAL-aware common-type consumer, while that consumer follows MySQL and
// treats a missing numeric prefix as zero.
func PreparedNumericPrefixTypeFromString(value string) types.Type {
	integralWidth, scale, _, _, bounded := preparedNumericPrefixWidths(value)
	if !bounded {
		return types.T_float64.ToType()
	}
	width := integralWidth + scale
	if width < 1 {
		width = 1
	}
	if width > int64(types.T_decimal256.ToType().Width) || scale > int64(types.T_decimal256.ToType().Width) {
		return types.T_float64.ToType()
	}

	w, s := int32(width), int32(scale)
	switch {
	case w <= types.T_decimal64.ToType().Width:
		return types.New(types.T_decimal64, w, s)
	case w <= types.T_decimal128.ToType().Width:
		return types.New(types.T_decimal128, w, s)
	default:
		return types.New(types.T_decimal256, w, s)
	}
}

// The shape remains available when total precision exceeds Decimal256, so a
// fixed DECIMAL peer can reserve integral digits before reducing text scale.
func preparedNumericPrefixWidths(value string) (integralWidth, scale int64, coefficient string, decimalExponent int64, bounded bool) {
	prefix, ok := function.GetNumericStringPrefix(value)
	if !ok {
		return 1, 0, "", 0, true
	}

	unsigned := prefix
	if unsigned[0] == '+' || unsigned[0] == '-' {
		unsigned = unsigned[1:]
	}
	mantissa := unsigned
	exponentText := ""
	if exponentAt := strings.IndexAny(unsigned, "eE"); exponentAt >= 0 {
		mantissa = unsigned[:exponentAt]
		exponentText = unsigned[exponentAt+1:]
	}

	digits := strings.ReplaceAll(mantissa, ".", "")
	nonZero := strings.TrimLeft(digits, "0")
	if nonZero == "" {
		return 1, 0, "", 0, true
	}

	fractionalDigits := int64(0)
	if pointAt := strings.IndexByte(mantissa, '.'); pointAt >= 0 {
		fractionalDigits = int64(len(mantissa) - pointAt - 1)
	}
	trailingZeros := len(nonZero) - len(strings.TrimRight(nonZero, "0"))
	exponentCompensation := -fractionalDigits + int64(trailingZeros)
	exponent, bounded := preparedBoundedDecimalExponent(exponentText, exponentCompensation)
	if !bounded {
		return 0, 0, "", 0, false
	}

	coefficient = nonZero[:len(nonZero)-trailingZeros]
	decimalExponent = exponent

	if decimalExponent >= 0 {
		integralWidth = int64(len(coefficient)) + decimalExponent
	} else {
		scale = -decimalExponent
		integralWidth = int64(len(coefficient)) - scale
		if integralWidth < 0 {
			integralWidth = 0
		}
	}
	return integralWidth, scale, coefficient, decimalExponent, true
}

// Only a carry across every retained 9 can increase the integer width when
// Decimal256 forces a text prefix to lose fractional digits.
func preparedNumericPrefixIntegralCarry(coefficient string, decimalExponent int64, targetScale int32) bool {
	decimalPosition := int64(len(coefficient)) + decimalExponent
	cut := decimalPosition + int64(targetScale)
	if decimalPosition < 0 || cut < 0 || cut >= int64(len(coefficient)) || coefficient[cut] < '5' {
		return false
	}
	for i := int64(0); i < cut; i++ {
		if coefficient[i] != '9' {
			return false
		}
	}
	return true
}

// PreparedNumericStringIsComplete reports whether the whole value (apart from
// surrounding ASCII whitespace) is one numeric lexeme accepted by the MySQL
// numeric-prefix scanner.  CHAR's prepared-marker context uses this boundary
// to distinguish an exact numeric value from a string with a numeric prefix
// and a suffix, whose existing prefix-truncation semantics must be preserved.
func PreparedNumericStringIsComplete(value string) bool {
	trimmed := strings.Trim(value, " \t\n\v\f\r")
	if trimmed == "" {
		return false
	}
	prefix, ok := function.GetNumericStringPrefix(value)
	return ok && prefix == trimmed
}

// PreparedCharSourceTypeFromString returns the effective source domain used by
// a bare prepared CHAR marker. A complete integer lexeme retains its exact
// integer type; fractional text follows CHAR's truncating VARCHAR parser.
// Keeping the fallback type explicit lets the
// frontend runtime cache distinguish values whose numeric-prefix envelope is
// equal but whose CHAR signedness differs.
func PreparedCharSourceTypeFromString(value string) (types.Type, bool) {
	if !PreparedNumericStringIsComplete(value) {
		return types.T_varchar.ToType(), false
	}
	typ, ok := PreparedRuntimeTypeFromString(strings.Trim(value, " \t\n\v\f\r"))
	if !ok || typ.Oid.IsDecimal() || typ.Oid.IsFloat() {
		return types.T_varchar.ToType(), false
	}
	return typ, true
}

func preparedBoundedDecimalExponent(value string, compensation int64) (int64, bool) {
	if value == "" {
		return compensation, absInt64Within(compensation, int64(types.T_decimal256.ToType().Width))
	}
	negative := value[0] == '-'
	if value[0] == '+' || value[0] == '-' {
		value = value[1:]
	}
	value = strings.TrimLeft(value, "0")
	if value == "" {
		return compensation, absInt64Within(compensation, int64(types.T_decimal256.ToType().Width))
	}
	// Parse at most an int64-sized exponent after discarding leading zeroes.
	// This keeps attacker-sized inputs O(n) and avoids big integers or
	// input-length allocations. Any larger magnitude cannot be compensated by
	// the bounded mantissa length into a Decimal256 domain.
	if len(value) > 19 {
		return 0, false
	}
	exponent, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return 0, false
	}
	if negative {
		exponent = -exponent
	}
	if compensation > 0 && exponent > math.MaxInt64-compensation ||
		compensation < 0 && exponent < math.MinInt64-compensation {
		return 0, false
	}
	netExponent := exponent + compensation
	return netExponent, absInt64Within(netExponent, int64(types.T_decimal256.ToType().Width))
}

func absInt64Within(value, limit int64) bool {
	return value >= -limit && value <= limit
}

// PreparedDecimalRuntimeTypes parses one complete binary-protocol DECIMAL
// lexeme and returns both domains needed by prepared execution. normalized is
// the trailing-zero-free domain used by numeric-prefix/common-type consumers;
// visible preserves the lexeme's effective scale when representable and falls
// back to normalized when redundant trailing zeroes alone exceed DECIMAL256.
// The scan performs no input-length allocation, even for a
// max_allowed_packet-sized value.
func PreparedDecimalRuntimeTypes(value string) (normalized, visible types.Type, ok bool) {
	normalized, visible, _, ok = preparedDecimalRuntimeDomains(value, false)
	return normalized, visible, ok
}

// PreparedDecimalRuntimeDomains additionally returns a bounded canonical
// lexeme suitable for typed literal materialization. The canonical lexeme is
// always emitted in the normalized domain, so it is parseable by both the
// normalized runtime type and the optional visible result type. Redundant
// trailing zeroes are represented by the target type's scale instead of by
// an oversized coefficient.
func PreparedDecimalRuntimeDomains(value string) (normalized, visible types.Type, canonical string, ok bool) {
	return preparedDecimalRuntimeDomains(value, true)
}

func preparedDecimalRuntimeDomains(
	value string,
	materialize bool,
) (normalized, visible types.Type, canonical string, ok bool) {
	value = strings.TrimSpace(value)
	if value == "" {
		return types.Type{}, types.Type{}, "", false
	}

	pos := 0
	negative := value[pos] == '-'
	if value[pos] == '+' || value[pos] == '-' {
		pos++
	}
	if pos == len(value) {
		return types.Type{}, types.Type{}, "", false
	}

	var digitCount, leadingZeros, fractionalDigits, trailingZeros int64
	var coefficient [76]byte
	coefficientStored := 0
	seenDigit, seenPoint, seenNonZero := false, false, false
	for pos < len(value) && value[pos] != 'e' && value[pos] != 'E' {
		ch := value[pos]
		switch {
		case ch >= '0' && ch <= '9':
			seenDigit = true
			digitCount++
			if seenPoint {
				fractionalDigits++
			}
			if !seenNonZero {
				if ch == '0' {
					leadingZeros++
				} else {
					seenNonZero = true
				}
			} else if ch == '0' {
				trailingZeros++
			} else {
				trailingZeros = 0
			}
			if seenNonZero && coefficientStored < len(coefficient) {
				coefficient[coefficientStored] = ch
				coefficientStored++
			}
		case ch == '.' && !seenPoint:
			seenPoint = true
		default:
			return types.Type{}, types.Type{}, "", false
		}
		pos++
	}
	if !seenDigit {
		return types.Type{}, types.Type{}, "", false
	}

	exponent, exponentState, valid := scanPreparedDecimalExponent(value[pos:])
	if !valid {
		return types.Type{}, types.Type{}, "", false
	}
	coefficientDigits := digitCount - leadingZeros
	if coefficientDigits == 0 {
		// Zero is representable independently of a positive exponent. Only the
		// effective negative scale can exceed Decimal256.
		var scale int64
		switch exponentState {
		case preparedExponentHugePositive:
			scale = 0
		case preparedExponentHugeNegative:
			return types.Type{}, types.Type{}, "", false
		default:
			netExponent, bounded := addPreparedDecimalExponent(exponent, -fractionalDigits)
			if !bounded || netExponent < -int64(types.T_decimal256.ToType().Width) {
				return types.Type{}, types.Type{}, "", false
			}
			if netExponent < 0 {
				scale = -netExponent
			}
		}
		visible, ok = preparedDecimalTypeForWidth(max(int64(1), scale), scale)
		if !ok {
			return types.Type{}, types.Type{}, "", false
		}
		canonical := ""
		if materialize {
			canonical = "0"
		}
		return types.New(types.T_decimal64, 1, 0), visible, canonical, true
	}
	if exponentState != preparedExponentFinite {
		return types.Type{}, types.Type{}, "", false
	}

	visibleExponent, visibleExponentBounded := addPreparedDecimalExponent(exponent, -fractionalDigits)
	normalizedExponent, bounded := addPreparedDecimalExponent(
		exponent, -fractionalDigits+trailingZeros)
	if !bounded {
		return types.Type{}, types.Type{}, "", false
	}
	normalizedCoefficientDigits := coefficientDigits - trailingZeros
	normalized, ok = preparedDecimalTypeFromCoefficient(normalizedCoefficientDigits, normalizedExponent)
	if !ok || normalizedCoefficientDigits > int64(len(coefficient)) {
		return types.Type{}, types.Type{}, "", false
	}

	if visibleExponentBounded {
		visible, ok = preparedDecimalTypeFromCoefficient(coefficientDigits, visibleExponent)
	}
	if !visibleExponentBounded || !ok {
		// A DECIMAL transport lexeme can expose more than 76 coefficient digits
		// solely through removable trailing zeroes. Preserve the exact value by
		// falling back to its normalized domain instead of rejecting it before
		// normalization or materializing the unbounded visible spelling.
		visible = normalized
	}
	if !materialize {
		return normalized, visible, "", true
	}
	var canonicalBuilder strings.Builder
	canonicalBuilder.Grow(int(normalizedCoefficientDigits) + 21)
	if negative {
		canonicalBuilder.WriteByte('-')
	}
	canonicalBuilder.Write(coefficient[:int(normalizedCoefficientDigits)])
	if normalizedExponent != 0 {
		canonicalBuilder.WriteByte('e')
		canonicalBuilder.WriteString(strconv.FormatInt(normalizedExponent, 10))
	}
	return normalized, visible, canonicalBuilder.String(), true
}

type preparedExponentState uint8

const (
	preparedExponentFinite preparedExponentState = iota
	preparedExponentHugePositive
	preparedExponentHugeNegative
)

func scanPreparedDecimalExponent(value string) (int64, preparedExponentState, bool) {
	if value == "" {
		return 0, preparedExponentFinite, true
	}
	if value[0] != 'e' && value[0] != 'E' {
		return 0, preparedExponentFinite, false
	}
	value = value[1:]
	if value == "" {
		return 0, preparedExponentFinite, false
	}
	negative := false
	if value[0] == '+' || value[0] == '-' {
		negative = value[0] == '-'
		value = value[1:]
	}
	if value == "" {
		return 0, preparedExponentFinite, false
	}
	for len(value) > 0 && value[0] == '0' {
		value = value[1:]
	}
	if value == "" {
		return 0, preparedExponentFinite, true
	}
	for i := range len(value) {
		if value[i] < '0' || value[i] > '9' {
			return 0, preparedExponentFinite, false
		}
	}
	if len(value) > 19 {
		if negative {
			return 0, preparedExponentHugeNegative, true
		}
		return 0, preparedExponentHugePositive, true
	}
	magnitude, err := strconv.ParseUint(value, 10, 64)
	if err != nil || magnitude > math.MaxInt64 {
		if negative {
			return 0, preparedExponentHugeNegative, true
		}
		return 0, preparedExponentHugePositive, true
	}
	exponent := int64(magnitude)
	if negative {
		exponent = -exponent
	}
	return exponent, preparedExponentFinite, true
}

func addPreparedDecimalExponent(exponent, compensation int64) (int64, bool) {
	if compensation > 0 && exponent > math.MaxInt64-compensation ||
		compensation < 0 && exponent < math.MinInt64-compensation {
		return 0, false
	}
	return exponent + compensation, true
}

func preparedDecimalTypeFromCoefficient(coefficientDigits, exponent int64) (types.Type, bool) {
	maxWidth := int64(types.T_decimal256.ToType().Width)
	if coefficientDigits < 1 || exponent < -maxWidth || exponent > maxWidth {
		return types.Type{}, false
	}
	if exponent >= 0 {
		return preparedDecimalTypeForWidth(coefficientDigits+exponent, 0)
	}
	scale := -exponent
	return preparedDecimalTypeForWidth(max(coefficientDigits, scale), scale)
}

func preparedDecimalTypeForWidth(width, scale int64) (types.Type, bool) {
	maxWidth := int64(types.T_decimal256.ToType().Width)
	if width < 1 || width > maxWidth || scale < 0 || scale > maxWidth || scale > width {
		return types.Type{}, false
	}
	w, s := int32(width), int32(scale)
	switch {
	case w <= types.T_decimal64.ToType().Width:
		return types.New(types.T_decimal64, w, s), true
	case w <= types.T_decimal128.ToType().Width:
		return types.New(types.T_decimal128, w, s), true
	default:
		return types.New(types.T_decimal256, w, s), true
	}
}

// PreparedDecimalRuntimeType derives the scale-preserving visible domain of a
// complete binary-protocol DECIMAL lexeme.
func PreparedDecimalRuntimeType(value string) (types.Type, bool) {
	_, visible, ok := PreparedDecimalRuntimeTypes(value)
	return visible, ok
}

func preparedDecimalType(value string) (types.Type, bool) {
	value = strings.TrimSpace(value)
	if value == "" {
		return types.Type{}, false
	}
	unsigned := value
	if unsigned[0] == '+' || unsigned[0] == '-' {
		unsigned = unsigned[1:]
	}
	if unsigned == "" {
		return types.Type{}, false
	}
	mantissa := unsigned
	if exponentAt := strings.IndexAny(unsigned, "eE"); exponentAt >= 0 {
		if strings.ContainsAny(unsigned[exponentAt+1:], "eE") ||
			!isDecimalExponent(unsigned[exponentAt+1:]) {
			return types.Type{}, false
		}
		mantissa = unsigned[:exponentAt]
	}
	if !isDecimalMantissa(mantissa) {
		return types.Type{}, false
	}
	typ := PreparedNumericPrefixTypeFromString(value)
	if !typ.IsDecimal() {
		return types.Type{}, false
	}
	return typ, true
}

// preparedNumericPrefixParamPositions returns the parameter positions that
// independently satisfy the decimal-aware common-type eligibility check. The
// frontend normally computes this one-position-at-a-time before calling the
// replacement path; doing the same here keeps direct callers (and tests) from
// combining the numeric-prefix and COM_STMT text-comparison conversions for an
// unrelated marker in the same plan.
func preparedNumericPrefixParamPositions(preparePlan *Plan, paramVals []any) map[int]bool {
	positions := make(map[int]bool)
	candidates := make([]any, len(paramVals))
	for i, value := range paramVals {
		param, ok := AsParamValue(value)
		if !ok {
			candidates[i] = value
			continue
		}
		// A text COM_STMT value must use the common DOUBLE comparison domain
		// whenever its numeric prefix is absent, out of range, or loses DOUBLE
		// precision for the target column. Numeric-prefix casts are intended for
		// index keys and would otherwise narrow the value to DECIMAL64(1,0) (for
		// example, `foo`) or round a >2^53 integer before the filter sees it.
		// This guard is specific to COM_STMT text packets. SQL EXECUTE and direct
		// unit-test callers use EnableNumericPrefix for the decimal-aware
		// common-type path, where an implicit DECIMAL cast is the intended domain
		// rather than a text-comparison fallback. Keep all remaining eligible
		// markers together: a common-value expression such as COALESCE can need
		// more than one marker to establish its numeric context.
		if param.IsBinaryProtocol &&
			preparedTextParamNeedsDoubleComparison(preparePlan, i, param.Value) {
			param.EnableNumericPrefix = false
		}
		candidates[i] = param
	}
	if !PreparedPlanNeedsNumericPrefixSpecialization(preparePlan, candidates) {
		return positions
	}
	for i, value := range candidates {
		param, ok := AsParamValue(value)
		if ok && param.EnableNumericPrefix {
			positions[i] = true
		}
	}
	return positions
}

func preparedTextParamNeedsDoubleComparison(preparePlan *Plan, position int, value any) bool {
	if preparePlan == nil || value == nil {
		return false
	}
	text, ok := value.(string)
	if !ok {
		text = fmt.Sprint(value)
	}
	foundTarget := false
	needsFallback := false
	_ = plan.VisitExpressionsInOwner(preparePlan, func(expr *plan.Expr) error {
		if needsFallback {
			return nil
		}
		if expr.GetF() == nil || expr.GetF().Func == nil ||
			strings.ToLower(expr.GetF().Func.GetObjName()) != "cast" ||
			!isImplicitPreparedParamCast(expr) {
			return nil
		}
		paramPosition, ok := implicitPreparedParamPosition(expr)
		if !ok || paramPosition != position {
			return nil
		}
		foundTarget = true
		needsFallback = preparedComparisonTextNeedsDoubleFallback(text, expr.Typ)
		return nil
	})
	if needsFallback {
		return true
	}
	// A marker without an implicit target cast can only be admitted by a
	// decimal-aware context after its string has been parsed.  Keep nonnumeric
	// strings in the generic DOUBLE path rather than synthesizing a decimal
	// prefix cast.
	return !foundTarget && func() bool {
		_, ok := function.GetNumericStringPrefix(text)
		return !ok
	}()
}

func exprContainsPreparedPosition(expr *plan.Expr, position int) bool {
	if expr == nil {
		return false
	}
	if param := expr.GetP(); param != nil && param.Pos == int32(position) {
		return true
	}
	if literal := expr.GetLit(); literal != nil && exprContainsPreparedPosition(literal.Src, position) {
		return true
	}
	if fn := expr.GetF(); fn != nil {
		for _, arg := range fn.Args {
			if exprContainsPreparedPosition(arg, position) {
				return true
			}
		}
	}
	if list := expr.GetList(); list != nil {
		for _, item := range list.List {
			if exprContainsPreparedPosition(item, position) {
				return true
			}
		}
	}
	return false
}

// preparedPlanHasStaticDecimalPeer reports whether a marker participates in a
// function whose other operand contains a real DECIMAL expression. An integer
// column may cause the frontend to tentatively classify a text packet as a
// possible DECIMAL candidate, but that must not suppress the COM_STMT
// text-to-DOUBLE comparison path (for example, an indexed `id = ?` filter).
func preparedPlanHasStaticDecimalPeer(preparePlan *Plan, position int) bool {
	found := false
	_ = plan.VisitExpressionsInOwner(preparePlan, func(expr *plan.Expr) error {
		if found {
			return nil
		}
		fn := expr.GetF()
		if fn == nil {
			return nil
		}
		for _, arg := range fn.Args {
			if !exprContainsPreparedPosition(arg, position) {
				continue
			}
			for _, peer := range fn.Args {
				if peer != arg && exprHasStaticDecimalOperand(peer, position) {
					found = true
					return nil
				}
			}
		}
		return nil
	})
	return found
}

func exprHasStaticDecimalOperand(expr *plan.Expr, position int) bool {
	if expr == nil || exprContainsPreparedPosition(expr, position) {
		return false
	}
	if types.T(expr.Typ.Id).IsDecimal() {
		return true
	}
	if fn := expr.GetF(); fn != nil {
		for _, arg := range fn.Args {
			if exprHasStaticDecimalOperand(arg, position) {
				return true
			}
		}
	}
	if list := expr.GetList(); list != nil {
		for _, item := range list.List {
			if exprHasStaticDecimalOperand(item, position) {
				return true
			}
		}
	}
	return false
}

// PreparedRuntimeDecimalTypeFromString infers metadata for a parameter whose
// binary protocol type is explicitly DECIMAL/NEWDECIMAL.
func PreparedRuntimeDecimalTypeFromString(value string) (types.Type, bool) {
	return preparedDecimalType(value)
}

// preparedExponentType validates a finite floating-point exponent form. It is
// retained for callers that need the approximate domain.
func preparedExponentType(value string) (types.Type, bool) {
	value = strings.TrimSpace(value)
	if value == "" || !strings.ContainsAny(value, "eE") {
		return types.Type{}, false
	}
	unsigned := value
	if unsigned[0] == '+' || unsigned[0] == '-' {
		unsigned = unsigned[1:]
	}
	exponentAt := strings.IndexAny(unsigned, "eE")
	if exponentAt <= 0 || strings.ContainsAny(unsigned[exponentAt+1:], "eE") ||
		!isDecimalMantissa(unsigned[:exponentAt]) || !isDecimalExponent(unsigned[exponentAt+1:]) {
		return types.Type{}, false
	}
	parsed, err := strconv.ParseFloat(value, 64)
	if err != nil || math.IsInf(parsed, 0) {
		return types.Type{}, false
	}
	return types.T_float64.ToType(), true
}

// preparedNumericComparisonTextType selects the DOUBLE comparison domain for
// textual operands in numeric comparisons.
func preparedNumericComparisonTextType() types.Type {
	return types.T_float64.ToType()
}

func isDecimalMantissa(value string) bool {
	parts := strings.Split(value, ".")
	if len(parts) > 2 || len(parts) == 0 || (parts[0] == "" && (len(parts) == 1 || parts[1] == "")) {
		return false
	}
	for _, part := range parts {
		for i := 0; i < len(part); i++ {
			if part[i] < '0' || part[i] > '9' {
				return false
			}
		}
	}
	return parts[0] != "" || (len(parts) == 2 && parts[1] != "")
}

func isDecimalExponent(value string) bool {
	if value == "" {
		return false
	}
	if value[0] == '+' || value[0] == '-' {
		value = value[1:]
	}
	if value == "" {
		return false
	}
	for i := 0; i < len(value); i++ {
		if value[i] < '0' || value[i] > '9' {
			return false
		}
	}
	return true
}

func preparedWindowArgumentParamPosition(expr *Expr) (int32, bool) {
	if param := expr.GetP(); param != nil {
		return param.Pos, true
	}
	fn := expr.GetF()
	if fn == nil || fn.GetFunc().GetObjName() != "cast" || len(fn.Args) == 0 {
		return 0, false
	}
	param := fn.Args[0].GetP()
	if param == nil {
		return 0, false
	}
	return param.Pos, true
}

func isPositivePreparedInteger(value any) bool {
	kind := types.StringConversionString
	if paramValue, ok := AsParamValue(value); ok {
		value = paramValue.Value
		kind = ParamValueKind(paramValue)
	}
	if value == nil || kind != types.StringConversionString && kind != types.StringConversionInteger {
		return false
	}

	switch value := value.(type) {
	case int:
		return value > 0
	case int8:
		return value > 0
	case int16:
		return value > 0
	case int32:
		return value > 0
	case int64:
		return value > 0
	case uint:
		return value > 0 && uint64(value) <= uint64(math.MaxInt64)
	case uint8:
		return value > 0
	case uint16:
		return value > 0
	case uint32:
		return value > 0
	case uint64:
		return value > 0 && value <= uint64(math.MaxInt64)
	case types.MoYear:
		return value > 0
	default:
		return false
	}
}

// preparedRuntimeParamExpr materializes a binary-protocol parameter using the
// same literal representation that the expression executor uses for a value of
// runtimeType.  Keeping only a numeric Expr.Typ is not sufficient: the
// executor dispatches on Literal.Value, and a Sval always produces a VARCHAR
// vector even when the surrounding expression advertises a numeric type.
// PreparedRuntimeParamExpr materializes value as a typed prepared-parameter
// expression. Frontend query-aware SET evaluation uses it to preserve the
// specialized result domain after a scalar subquery is executed separately.
func PreparedRuntimeParamExpr(ctx context.Context, value any, isBin bool, runtimeType types.Type) (*Expr, error) {
	return preparedRuntimeParamExpr(ctx, value, isBin, runtimeType)
}

func preparedSQLExecuteNumericParamExpr(
	ctx context.Context,
	value any,
	isBin bool,
	sourceType types.Type,
) (*Expr, error) {
	source, err := preparedRuntimeParamExpr(ctx, value, isBin, sourceType)
	if err != nil {
		return nil, err
	}
	if isStringBackedType(sourceType) {
		if _, ok := function.GetNumericStringPrefix(fmt.Sprintf("%v", value)); !ok {
			// An entirely non-numeric string must retain the existing cast/error
			// contract of the prepared expression. The approximate arithmetic
			// source path only owns strings with a MySQL numeric prefix.
			return nil, nil
		}
		// A SQL string user variable enters arithmetic through MySQL's
		// approximate numeric-prefix domain. Keep that distinct from a DECIMAL
		// user variable, even though both arrive in the frontend's text vector.
		return appendExplicitCastBeforeExpr(ctx, source, makeSimplePlan2Type(types.T_float64))
	}
	if sourceType.Oid == types.T_bool {
		return makePlan2CastExpr(ctx, source, makeSimplePlan2Type(types.T_int64))
	}
	if sourceType.Oid == types.T_bit {
		return makePlan2CastExpr(ctx, source, makeSimplePlan2Type(types.T_uint64))
	}
	if sourceType.IsNumeric() || sourceType.Oid == types.T_year {
		return source, nil
	}
	return nil, nil
}

func preparedRuntimeParamExpr(ctx context.Context, value any, isBin bool, runtimeType types.Type) (*Expr, error) {
	rawText := fmt.Sprintf("%v", value)
	if rawBytes, ok := value.([]byte); ok {
		// SELECT ... INTO loads the user variable with the source column's
		// bytes ([]byte with a source type): formatting the slice would
		// replace the payload with its %v form ("[33]") and break every
		// contract that needs the carried bytes, the LIKE ESCAPE operand
		// first among them. Keep the source bytes verbatim, the same rule
		// the plain-spelling materialization branch already applies.
		rawText = string(rawBytes)
	}
	text := strings.TrimSpace(rawText)
	paramType := makePlan2Type(&runtimeType)
	makeLiteral := func(literal any) *Expr {
		lit := &plan.Literal{IsBin: isBin}
		switch value := literal.(type) {
		case *plan.Literal_Bval:
			lit.Value = value
		case *plan.Literal_I8Val:
			lit.Value = value
		case *plan.Literal_I16Val:
			lit.Value = value
		case *plan.Literal_I32Val:
			lit.Value = value
		case *plan.Literal_I64Val:
			lit.Value = value
		case *plan.Literal_U8Val:
			lit.Value = value
		case *plan.Literal_U16Val:
			lit.Value = value
		case *plan.Literal_U32Val:
			lit.Value = value
		case *plan.Literal_U64Val:
			lit.Value = value
		case *plan.Literal_Fval:
			lit.Value = value
		case *plan.Literal_Dval:
			lit.Value = value
		case *plan.Literal_Sval:
			lit.Value = value
		default:
			lit.Value = &plan.Literal_Sval{Sval: fmt.Sprintf("%v", literal)}
		}
		return &Expr{Typ: paramType, Expr: &plan.Expr_Lit{Lit: lit}}
	}
	castText := func() (*Expr, error) {
		textExpr := makePlan2StringConstExprWithType(rawText, isBin)
		if isBin && textExpr.GetLit() != nil {
			// A prepared runtime parameter is a string value that arrived over
			// the binary protocol, not a parsed bit/hex literal. Rebadge the
			// isBin container's default HEX form to the binary-introducer form
			// so the pending cast keeps ordinary string truthiness (the same
			// contract _binary'..' text has) instead of being folded by the
			// bit/hex literal BOOL rule.
			textExpr.GetLit().LiteralForm = plan.StringLiteralForm_STRING_LITERAL_BINARY_INTRODUCER
		}
		return makePlan2CastExpr(
			ctx,
			textExpr,
			paramType,
		)
	}

	switch runtimeType.Oid {
	case types.T_bool:
		value, err := strconv.ParseBool(text)
		if err != nil {
			switch text {
			case "0":
				value, err = false, nil
			case "1":
				value, err = true, nil
			}
		}
		if err != nil {
			return castText()
		}
		return makeLiteral(&plan.Literal_Bval{Bval: value}), nil
	case types.T_int8:
		value, err := strconv.ParseInt(text, 10, 8)
		if err != nil {
			return castText()
		}
		return makeLiteral(&plan.Literal_I8Val{I8Val: int32(value)}), nil
	case types.T_int16:
		value, err := strconv.ParseInt(text, 10, 16)
		if err != nil {
			return castText()
		}
		return makeLiteral(&plan.Literal_I16Val{I16Val: int32(value)}), nil
	case types.T_int32:
		value, err := strconv.ParseInt(text, 10, 32)
		if err != nil {
			return castText()
		}
		return makeLiteral(&plan.Literal_I32Val{I32Val: int32(value)}), nil
	case types.T_int64:
		value, err := strconv.ParseInt(text, 10, 64)
		if err != nil {
			return castText()
		}
		return makeLiteral(&plan.Literal_I64Val{I64Val: value}), nil
	case types.T_uint8:
		value, err := strconv.ParseUint(text, 10, 8)
		if err != nil {
			return castText()
		}
		return makeLiteral(&plan.Literal_U8Val{U8Val: uint32(value)}), nil
	case types.T_uint16:
		value, err := strconv.ParseUint(text, 10, 16)
		if err != nil {
			return castText()
		}
		return makeLiteral(&plan.Literal_U16Val{U16Val: uint32(value)}), nil
	case types.T_uint32:
		value, err := strconv.ParseUint(text, 10, 32)
		if err != nil {
			return castText()
		}
		return makeLiteral(&plan.Literal_U32Val{U32Val: uint32(value)}), nil
	case types.T_uint64, types.T_bit:
		value, err := strconv.ParseUint(text, 10, 64)
		if err != nil {
			return castText()
		}
		return makeLiteral(&plan.Literal_U64Val{U64Val: value}), nil
	case types.T_year:
		value, err := strconv.ParseInt(text, 10, 32)
		if err != nil {
			return castText()
		}
		return makeLiteral(&plan.Literal_I32Val{I32Val: int32(value)}), nil
	case types.T_float32:
		value, err := strconv.ParseFloat(text, 32)
		if err != nil {
			return castText()
		}
		return makeLiteral(&plan.Literal_Fval{Fval: float32(value)}), nil
	case types.T_float64:
		value, err := strconv.ParseFloat(text, 64)
		if err != nil {
			return castText()
		}
		return makeLiteral(&plan.Literal_Dval{Dval: value}), nil
	case types.T_date, types.T_time, types.T_datetime, types.T_timestamp:
		// The plan literal protocol has no temporal oneofs. Keep the
		// execute-time domain explicit with a typed cast so the dynamic
		// executor receives a fixed-width temporal vector.
		return castText()
	case types.T_decimal64:
		width, scale := runtimeType.Width, runtimeType.Scale
		if width <= 0 || scale < 0 || scale > width {
			if inferred, ok := preparedDecimalType(text); ok && inferred.Oid == types.T_decimal64 {
				width, scale = inferred.Width, inferred.Scale
			}
		}
		value, err := types.ParseDecimal64(text, width, scale)
		if err != nil {
			return castText()
		}
		paramType.Width, paramType.Scale = width, scale
		return plan.NewLiteralExpr(paramType, &plan.Literal{
			IsBin: isBin,
			Value: &plan.Literal_Decimal64Val{Decimal64Val: &plan.Decimal64{A: int64(value)}},
		}), nil
	case types.T_decimal128:
		width, scale := runtimeType.Width, runtimeType.Scale
		if width <= 0 || scale < 0 || scale > width {
			if inferred, ok := preparedDecimalType(text); ok && inferred.Oid == types.T_decimal128 {
				width, scale = inferred.Width, inferred.Scale
			}
		}
		value, err := types.ParseDecimal128(text, width, scale)
		if err != nil {
			return castText()
		}
		paramType.Width, paramType.Scale = width, scale
		return plan.NewLiteralExpr(paramType, &plan.Literal{
			IsBin: isBin,
			Value: &plan.Literal_Decimal128Val{Decimal128Val: &plan.Decimal128{
				A: int64(value.B0_63), B: int64(value.B64_127),
			}},
		}), nil
	case types.T_decimal256:
		// The plan literal protocol has no Decimal256 oneof.  Keep the
		// conversion explicit so execution still materializes a Decimal256
		// vector instead of treating the value as VARCHAR.
		return castText()
	default:
		if runtimeType.Oid.IsMySQLString() {
			return makeLiteral(&plan.Literal_Sval{Sval: rawText}), nil
		}
		return castText()
	}
}

func isNonNegativePreparedInteger(value any) bool {
	kind := types.StringConversionString
	if paramValue, ok := AsParamValue(value); ok {
		value = paramValue.Value
		kind = ParamValueKind(paramValue)
	}
	if value == nil || kind == types.StringConversionFloat || kind == types.StringConversionDecimal {
		return false
	}
	if kind == types.StringConversionBoolean {
		_, isBool := value.(bool)
		return isBool
	}
	if _, ok := value.(bool); ok {
		return true
	}
	// Validate the bare value: the COM_STMT integer-text form accepted for
	// LIMIT/OFFSET (see validatePreparedPaginationValue) is not accepted here.
	valid, negative := validatePreparedPaginationValue(value)
	return valid && !negative
}

func setPreparedRuntimeStringDomain(expr *Expr, domain types.RuntimeStringDomain) {
	literal := expr.GetLit()
	if literal == nil {
		return
	}
	switch domain {
	case types.RuntimeStringText:
		literal.LiteralForm = plan.StringLiteralForm_STRING_LITERAL_TEXT
	case types.RuntimeStringBinary:
		literal.LiteralForm = plan.StringLiteralForm_STRING_LITERAL_BINARY_INTRODUCER
	}
}

func replaceParamVals(
	ctx context.Context,
	plan0 *Plan,
	paramVals []any,
	preserveDMLWriteArgs ...bool,
) (bool, error) {
	preserveDMLWrites := len(preserveDMLWriteArgs) > 0 && preserveDMLWriteArgs[0]
	return replaceParamValsWithSelection(ctx, plan0, paramVals, preserveDMLWrites, nil)
}

func replaceParamValsWithSelection(
	ctx context.Context,
	plan0 *Plan,
	paramVals []any,
	preserveDMLWrites bool,
	selected []bool,
) (bool, error) {
	originalSetOperationTypes := snapshotPreparedSetOperationOutputTypes(plan0.GetQuery())
	originalSetOperationInputTypes := snapshotPreparedSetOperationInputTypes(
		plan0.GetQuery(), originalSetOperationTypes)
	seriesSpecialized, err := specializePreparedGenerateSeries(ctx, plan0, paramVals)
	if err != nil {
		return false, err
	}
	directResultPositions := PreparedPlanDirectResultParamPositions(plan0)
	params := make([]*Expr, len(paramVals))
	sqlExecuteNumericParams := make([]*Expr, len(paramVals))
	sqlExecuteStringBackedParams := make([]bool, len(paramVals))
	for i, val := range paramVals {
		if selected != nil && (i >= len(selected) || !selected[i]) {
			continue
		}
		isBin := false
		runtimeType := types.T_text.ToType()
		hasRuntimeType := false
		stringDomainType := types.Type{}
		hasStringDomainType := false
		numericPrefixSource := false
		retainParamRef := false
		runtimeStringDomain := types.RuntimeStringInherit
		if param, ok := AsParamValue(val); ok {
			val = param.Value
			isBin = param.IsBin
			runtimeType = param.RuntimeType
			hasRuntimeType = param.HasRuntimeType
			numericPrefixSource = param.EnableNumericPrefix
			retainParamRef = param.RetainParamRef
			runtimeStringDomain = param.RuntimeStringDomain
			// Materialize only a non-NULL binary string domain. NULL retains the
			// prepared marker type, while text sources keep the TEXT transport type.
			switch {
			case param.HasSourceType &&
				types.StaticStringDomain(param.SourceType) == types.StringDomainBinary:
				// A typed NULL still owns its assignment-time VARBINARY/BLOB type;
				// RuntimeStringDomain may independently override row semantics.
				stringDomainType = param.SourceType
				hasStringDomainType = true
			case param.Value != nil &&
				(param.IsBinaryString || param.RuntimeStringDomain == types.RuntimeStringBinary):
				stringDomainType = types.T_varbinary.ToType()
				hasStringDomainType = true
			}
			if param.HasSourceType && param.Value != nil {
				sqlExecuteStringBackedParams[i] = isStringBackedType(param.SourceType)
				sqlExecuteNumericParams[i], err = preparedSQLExecuteNumericParamExpr(
					ctx, param.Value, param.IsBin, param.SourceType)
				if err != nil {
					return false, err
				}
				if sqlExecuteNumericParams[i] != nil && (numericPrefixSource || retainParamRef) {
					attachPreparedRuntimeParamSource(sqlExecuteNumericParams[i], &plan.Expr{
						Typ:  makePlan2Type(&param.SourceType),
						Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: int32(i)}},
					})
				}
			}
		}
		paramType := plan.Type{Id: int32(types.T_text)}
		if hasRuntimeType {
			paramType = makePlan2Type(&runtimeType)
		} else if hasStringDomainType {
			paramType = makePlan2Type(&stringDomainType)
		}
		_, directRuntimeResult := slices.BinarySearch(directResultPositions, int32(i))
		directRuntimeResult = directRuntimeResult && hasRuntimeType
		if val == nil {
			pc := &plan.Literal{
				Isnull: true,
				Value:  &plan.Literal_Sval{Sval: ""},
			}
			params[i] = &plan.Expr{
				Typ: paramType,
				Expr: &plan.Expr_Lit{
					Lit: pc,
				},
			}
		} else {
			if hasRuntimeType {
				params[i], err = preparedRuntimeParamExpr(ctx, val, isBin, runtimeType)
				if err != nil {
					return false, err
				}
				if numericPrefixSource || retainParamRef || directRuntimeResult {
					attachPreparedRuntimeParamSource(params[i], &plan.Expr{
						Typ: paramType, Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: int32(i)}},
					})
				}
				setPreparedRuntimeStringDomain(params[i], runtimeStringDomain)
				continue
			}
			pc := &plan.Literal{IsBin: isBin}
			pc.Value = &plan.Literal_Sval{Sval: fmt.Sprintf("%v", val)}
			params[i] = &plan.Expr{
				Typ: paramType,
				Expr: &plan.Expr_Lit{
					Lit: pc,
				},
			}
		}
		setPreparedRuntimeStringDomain(params[i], runtimeStringDomain)
		if (numericPrefixSource || retainParamRef || directRuntimeResult) && params[i].GetLit() != nil {
			params[i].GetLit().Src = &plan.Expr{
				Typ: paramType, Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: int32(i)}},
			}
		}
	}
	// LIMIT/OFFSET and LAG/LEAD offset markers have fixed unsigned-integer
	// contracts. Their assignment-time SQL SourceType must not participate in
	// result-domain specialization (for example SET @k = 2 may carry DECIMAL
	// metadata while LIMIT still requires UINT64).
	fixedIntegerPositions := PreparedPaginationParamPositions(plan0)
	lagLeadPositions, _ := PreparedWindowOffsets(plan0)
	fixedIntegerPositions = append(fixedIntegerPositions, lagLeadPositions...)
	for _, position := range fixedIntegerPositions {
		if position >= 0 && int(position) < len(sqlExecuteNumericParams) {
			sqlExecuteNumericParams[position] = nil
			sqlExecuteStringBackedParams[position] = false
		}
	}

	paramRule := NewResetParamRefRule(ctx, params)
	paramRule.sqlExecuteNumericParams = sqlExecuteNumericParams
	paramRule.sqlExecuteStringBackedParams = sqlExecuteStringBackedParams
	paramRule.setPreparedPlan(plan0)
	// Keep the original execute-time values and protocol categories on the
	// rebinding rule.  The plan parameters above intentionally use their
	// prepare-time transport literals; overloaded functions such as ABS need
	// the runtime category to select an exact integer/decimal overload.
	paramRule.SetParamValues(paramVals)
	if preserveDMLWrites {
		paramRule.preserveRoots = preparedDMLWriteExpressions(plan0.GetQuery())
	}
	runtimeParamTypes := make([]types.Type, len(paramVals))
	for i, val := range paramVals {
		if selected != nil && (i >= len(selected) || !selected[i]) {
			continue
		}
		param, ok := AsParamValue(val)
		if !ok {
			continue
		}
		if !param.IsBinaryProtocol {
			if param.HasSourceType && isStringBackedType(param.SourceType) {
				runtimeParamTypes[i] = types.T_text.ToType()
			}
			continue
		}
		if ParamValueKind(param) == types.StringConversionBoolean {
			// database/sql encodes bool as MYSQL_TYPE_TINY. Keep the Boolean
			// literal for functions such as JSON_SET, but retain its numeric
			// protocol domain while selecting comparison coercion.
			runtimeParamTypes[i] = types.T_int8.ToType()
		} else if param.HasRuntimeType {
			runtimeParamTypes[i] = param.RuntimeType
		} else if param.IsBinaryProtocol && param.Value != nil {
			runtimeParamTypes[i] = types.T_text.ToType()
		}
	}
	paramRule.numericComparisonTextParamPositions =
		preparedNumericComparisonTextParamPositions(plan0, runtimeParamTypes)
	numericPrefixPositions := preparedNumericPrefixParamPositions(plan0, paramVals)
	paramRule.inferTextParamPositions = make(map[int]bool)
	paramRule.numericPrefixParamPositions = make(map[int]bool)
	paramRule.numericPrefixParamKinds = make(map[int]types.StringConversionKind)
	for i, val := range paramVals {
		if selected != nil && (i >= len(selected) || !selected[i]) {
			continue
		}
		if param, ok := AsParamValue(val); ok {
			if param.IsBinaryProtocol {
				paramRule.inferTextParamPositions[i] = true
			}
			if param.HasRuntimeType && param.RuntimeType.Oid == types.T_text {
				paramRule.inferTextParamTypes = true
			}
			if param.EnableNumericPrefix && numericPrefixPositions[i] {
				paramRule.numericPrefixParamPositions[i] = true
				paramRule.numericPrefixParamKinds[i] = ParamValueKind(param)
				// The numeric-prefix capability is the stronger execute-time
				// contract only when this position is selected by the
				// decimal-aware common-type path. Do not also route that marker
				// through the generic COM_STMT text-vs-numeric DOUBLE fallback;
				// the two conversions have different result domains (notably for
				// nested COALESCE). Marker-to-marker comparisons keep the DOUBLE
				// path because they have no exact numeric peer.
				if numericPrefixPositions[i] && preparedPlanHasStaticDecimalPeer(plan0, i) {
					delete(paramRule.numericComparisonTextParamPositions, i)
				}
			}
		}
	}

	if setVariables := plan0.GetDcl().GetSetVariables(); setVariables != nil {
		for _, item := range setVariables.Items {
			if item.Value != nil {
				item.Value, err = paramRule.ApplyExpr(item.Value)
				if err != nil {
					return false, err
				}
			}
			if item.Reserved != nil {
				item.Reserved, err = paramRule.ApplyExpr(item.Reserved)
				if err != nil {
					return false, err
				}
			}
		}
	} else {
		visitPlan := NewVisitPlan(plan0, []VisitPlanRule{paramRule})
		err = visitPlan.Visit(ctx)
		if err != nil {
			return false, err
		}
	}
	projectionSpecialized, err := refreshPreparedPlanProjectionTypes(
		ctx, plan0, originalSetOperationTypes, originalSetOperationInputTypes, paramRule)
	if err != nil {
		return false, err
	}

	// A direct SELECT parameter is part of the result-column contract. Propagate
	// its execute-time type through transparent projection/sort/distinct nodes
	// so the final visible ColDef agrees with the rewritten source expression.
	directResultSpecialized := propagatePreparedDirectResultTypes(plan0, paramVals)
	return paramRule.specialized || projectionSpecialized || directResultSpecialized || seriesSpecialized, nil
}

func propagatePreparedDirectResultTypes(plan0 *Plan, paramVals []any) bool {
	query := plan0.GetQuery()
	if query == nil || query.StmtType != plan.Query_SELECT || len(query.Steps) == 0 {
		return false
	}
	rootID := query.Steps[query.MainOutputStep()]
	if rootID < 0 || int(rootID) >= len(query.Nodes) || query.Nodes[rootID] == nil {
		return false
	}
	memo := make(map[directResultTraceKey]plan.Type)
	found := make(map[directResultTraceKey]bool)
	specialized := false
	for colPos := range query.Nodes[rootID].ProjectList {
		_, direct := propagatePreparedDirectResultTypeAt(
			query, rootID, int32(colPos), paramVals, memo, found)
		specialized = specialized || direct
	}
	return specialized
}

func propagatePreparedDirectResultTypeAt(
	query *plan.Query,
	nodeID, colPos int32,
	paramVals []any,
	memo map[directResultTraceKey]plan.Type,
	found map[directResultTraceKey]bool,
) (plan.Type, bool) {
	if query == nil || nodeID < 0 || int(nodeID) >= len(query.Nodes) || colPos < 0 {
		return plan.Type{}, false
	}
	key := directResultTraceKey{nodeID: nodeID, colPos: colPos}
	if direct, ok := found[key]; ok {
		return memo[key], direct
	}
	// Publish a negative entry before recursion so malformed cyclic plans stay
	// total instead of recursing indefinitely.
	found[key] = false
	node := query.Nodes[nodeID]
	if node == nil {
		return plan.Type{}, false
	}
	switch node.NodeType {
	case plan.Node_UNION, plan.Node_UNION_ALL,
		plan.Node_INTERSECT, plan.Node_INTERSECT_ALL,
		plan.Node_MINUS, plan.Node_MINUS_ALL:
		return plan.Type{}, false
	}

	if int(colPos) >= len(node.ProjectList) {
		if len(node.Children) != 1 {
			return plan.Type{}, false
		}
		typ, direct := propagatePreparedDirectResultTypeAt(
			query, node.Children[0], colPos, paramVals, memo, found)
		if direct {
			memo[key], found[key] = typ, true
		}
		return typ, direct
	}
	expr := node.ProjectList[colPos]
	if expr == nil {
		return plan.Type{}, false
	}
	if position, ok := preparedRuntimeSourceParamPosition(expr); ok &&
		position >= 0 && position < len(paramVals) && runtimeParamHasExplicitType(paramVals[position]) {
		memo[key], found[key] = expr.Typ, true
		return expr.Typ, true
	}
	col := expr.GetCol()
	if col == nil {
		return plan.Type{}, false
	}
	if node.NodeType == plan.Node_AGG && col.RelPos < 0 &&
		col.ColPos >= 0 && int(col.ColPos) < len(node.GroupBy) {
		groupExpr := node.GroupBy[col.ColPos]
		if position, ok := preparedRuntimeSourceParamPosition(groupExpr); ok &&
			position >= 0 && position < len(paramVals) && runtimeParamHasExplicitType(paramVals[position]) {
			expr.Typ = groupExpr.Typ
			memo[key], found[key] = groupExpr.Typ, true
			return groupExpr.Typ, true
		}
		groupCol := groupExpr.GetCol()
		if groupCol == nil || len(node.Children) != 1 {
			return plan.Type{}, false
		}
		typ, direct := propagatePreparedDirectResultTypeAt(
			query, node.Children[0], groupCol.ColPos, paramVals, memo, found)
		if !direct {
			return plan.Type{}, false
		}
		groupExpr.Typ = typ
		expr.Typ = typ
		memo[key], found[key] = typ, true
		return typ, true
	}
	childID := int32(-1)
	if col.RelPos >= 0 && int(col.RelPos) < len(node.Children) {
		childID = node.Children[col.RelPos]
	} else if len(node.Children) == 1 {
		childID = node.Children[0]
	}
	if childID < 0 {
		return plan.Type{}, false
	}
	typ, direct := propagatePreparedDirectResultTypeAt(
		query, childID, col.ColPos, paramVals, memo, found)
	if !direct {
		return plan.Type{}, false
	}
	expr.Typ = typ
	memo[key], found[key] = typ, true
	return typ, true
}

func preparedRuntimeSourceParamPosition(expr *Expr) (int, bool) {
	if expr == nil {
		return 0, false
	}
	if param := expr.GetP(); param != nil {
		return int(param.Pos), true
	}
	literal := expr.GetLit()
	if literal != nil && literal.Src != nil && literal.Src.GetP() != nil {
		return int(literal.Src.GetP().Pos), true
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil || !strings.EqualFold(fn.Func.GetObjName(), "cast") || len(fn.Args) == 0 {
		return 0, false
	}
	return preparedRuntimeSourceParamPosition(fn.Args[0])
}

func attachPreparedRuntimeParamSource(expr, source *Expr) bool {
	if expr == nil || source == nil {
		return false
	}
	if literal := expr.GetLit(); literal != nil {
		literal.Src = source
		return true
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil || !strings.EqualFold(fn.Func.GetObjName(), "cast") || len(fn.Args) == 0 {
		return false
	}
	literal := fn.Args[0].GetLit()
	if literal == nil {
		return false
	}
	literal.Src = source
	return true
}

type preparedPlanColumnTypeResolver func(*plan.ColRef, plan.Type) (plan.Type, bool)

// A projected parameter is an exact value source only through transparent
// output edges. A string-domain witness merely summarizes possible domains;
// set operations, joins and computed outputs own their values independently.
func preparedProjectedParamPosition(
	query *plan.Query, node *plan.Node, expr *plan.Expr,
	visited map[preparedSetOperationNullKey]bool,
	allowJoin bool,
) (int32, bool) {
	if expr == nil || node == nil {
		return 0, false
	}
	if param := expr.GetP(); param != nil {
		return param.Pos, true
	}
	if fn := expr.GetF(); fn != nil && expr.GetPreparedNumeric().GetProvisionalResultCast() &&
		!isExplicitPreparedCast(expr) && len(fn.Args) > 0 {
		return preparedProjectedParamPosition(query, node, fn.Args[0], visited, allowJoin)
	}
	col := expr.GetCol()
	if col == nil || col.ColPos < 0 || col.RelPos < 0 || int(col.RelPos) >= len(node.Children) {
		return 0, false
	}
	return preparedProjectedOutputParamPosition(query, node.Children[col.RelPos], col.ColPos, visited, allowJoin)
}

func preparedProjectedOutputParamPosition(
	query *plan.Query, nodeID, colPos int32,
	visited map[preparedSetOperationNullKey]bool,
	allowJoin bool,
) (int32, bool) {
	if query == nil || nodeID < 0 || int(nodeID) >= len(query.Nodes) || colPos < 0 {
		return 0, false
	}
	key := preparedSetOperationNullKey{nodeID: nodeID, colPos: colPos}
	if visited[key] {
		return 0, false
	}
	visited[key] = true
	defer delete(visited, key)
	node := query.Nodes[nodeID]
	if node == nil {
		return 0, false
	}
	switch node.NodeType {
	case plan.Node_PROJECT, plan.Node_FILTER, plan.Node_MATERIAL,
		plan.Node_PARTITION, plan.Node_SORT, plan.Node_DISTINCT, plan.Node_SAMPLE:
	case plan.Node_JOIN, plan.Node_APPLY:
		if !allowJoin {
			return 0, false
		}
	case plan.Node_AGG:
		if !allowJoin || int(colPos) >= len(node.ProjectList) {
			return 0, false
		}
		col := node.ProjectList[colPos].GetCol()
		if col == nil || col.RelPos != -1 || col.ColPos < 0 || int(col.ColPos) >= len(node.GroupBy) {
			return 0, false
		}
		return preparedProjectedParamPosition(query, node, node.GroupBy[col.ColPos], visited, allowJoin)
	default:
		return 0, false
	}
	if int(colPos) < len(node.ProjectList) && node.ProjectList[colPos] != nil {
		return preparedProjectedParamPosition(query, node, node.ProjectList[colPos], visited, allowJoin)
	}
	if len(node.Children) == 1 {
		return preparedProjectedOutputParamPosition(query, node.Children[0], colPos, visited, allowJoin)
	}
	return 0, false
}

type preparedPlanColumnParamResolver func(*plan.ColRef) (pos int32, domain, exact bool)

// PREPARE need not insert a cast when projected TEXT markers meet in the same
// value consumer. Their source domains still determine that consumer's overload.
func preparedProjectedValueOperand(name string, argIndex, argCount int) bool {
	name = canonicalPreparedResultFunctionName(strings.ToLower(name))
	if isPreparedNumericComparison(name) {
		return true
	}
	switch name {
	case "field", "greatest", "least", "coalesce":
		return true
	case "between", "not_between":
		return argCount == 3
	case "in", "not_in":
		return argIndex == 0
	case "if", "ifnull", "case":
		return preparedSQLExecuteNumericResultValueArg(name, argIndex, argCount)
	default:
		return false
	}
}

func recoverPreparedProjectedValueOperand(
	ctx context.Context,
	source *plan.Expr,
	resolveColumnParam preparedPlanColumnParamResolver,
	paramRule *ResetParamRefRule,
) (*plan.Expr, bool, error) {
	if source == nil || source.GetCol() == nil || !types.T(source.Typ.Id).IsMySQLString() {
		return source, false, nil
	}
	pos, domain, exact := resolveColumnParam(source.GetCol())
	if !domain {
		return source, false, nil
	}
	runtimeSource, known, err := paramRule.preparedRuntimeSourceExpr(int(pos), false)
	if err != nil || !known {
		return source, false, err
	}
	if exact && types.T(runtimeSource.Typ.Id) == types.T_any && runtimeSource.GetLit().GetIsnull() {
		return runtimeSource, true, nil
	}
	if types.T(runtimeSource.Typ.Id) == types.T_any {
		return source, false, nil
	}
	target := runtimeSource.Typ
	target.NotNullable = source.Typ.NotNullable
	if reflect.DeepEqual(source.Typ, target) {
		return source, false, nil
	}
	recovered, err := appendCastBeforeExpr(ctx, source, target)
	return recovered, err == nil, err
}

// refreshPreparedPlanProjectionExprType propagates execute-time source types
// through one plan expression. When an input domain changes, its enclosing
// function must be rebound too; otherwise the plan can pair a runtime vector
// with an overload selected for the PREPARE-time type.
func refreshPreparedPlanProjectionExprType(
	ctx context.Context,
	expr *plan.Expr,
	resolveColumnType preparedPlanColumnTypeResolver,
	resolveColumnParam preparedPlanColumnParamResolver,
	paramRule *ResetParamRefRule,
	correlationRefresh ...func(*plan.Expr) (bool, error),
) (bool, error) {
	if expr == nil {
		return false, nil
	}

	if (expr.GetDependent() != nil || expr.GetSlot() != nil) && len(correlationRefresh) != 0 {
		return correlationRefresh[0](expr)
	}

	changed := false
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_Col:
		typ, ok := resolveColumnType(exprImpl.Col, expr.Typ)
		if !ok {
			return false, nil
		}
		changed = !reflect.DeepEqual(expr.Typ, typ)
		expr.Typ = typ

	case *plan.Expr_F:
		if exprImpl.F == nil {
			return false, nil
		}
		functionName := ""
		if exprImpl.F.Func != nil {
			functionName = exprImpl.F.Func.GetObjName()
		}
		originalArgTypes := make([]plan.Type, len(exprImpl.F.Args))
		bitwiseAggregateSourceChanged := false
		for i, arg := range exprImpl.F.Args {
			if arg != nil {
				originalArgTypes[i] = arg.Typ
			}
			if arg != nil && i == 0 && isPreparedBitwiseAggregate(functionName) &&
				isBitwiseAggregatePrivateCast(arg) {
				// CAST4 is owned by the bitwise aggregate, not by the source
				// expression. Refresh a column-backed source here, but defer
				// rebinding the conversion until the aggregate can choose again
				// between its numeric and binary input domains.
				argChanged, err := refreshPreparedPlanProjectionExprType(
					ctx, arg.GetF().Args[0], resolveColumnType, resolveColumnParam, paramRule, correlationRefresh...)
				if err != nil {
					return false, err
				}
				changed = changed || argChanged
				bitwiseAggregateSourceChanged = bitwiseAggregateSourceChanged || argChanged
				continue
			}
			argChanged, err := refreshPreparedPlanProjectionExprType(ctx, arg, resolveColumnType, resolveColumnParam, paramRule, correlationRefresh...)
			if err != nil {
				return false, err
			}
			changed = changed || argChanged
			if !preparedProjectedValueOperand(functionName, i, len(exprImpl.F.Args)) {
				continue
			}
			recovered, recoveredChanged, err := recoverPreparedProjectedValueOperand(
				ctx, arg, resolveColumnParam, paramRule)
			if err != nil {
				return false, err
			}
			if recoveredChanged {
				exprImpl.F.Args[i] = recovered
				changed = true
			}
		}

		// This envelope was selected for an unresolved source, not requested by
		// SQL. Only a transparent projected marker can provide its runtime domain;
		// a set/common-result column must use its producer's reconciled type.
		if expr.GetPreparedNumeric().GetProvisionalResultCast() && functionName == "cast" &&
			!isExplicitPreparedCast(expr) && len(exprImpl.F.Args) == 2 {
			source, _, err := recoverPreparedProjectedValueOperand(
				ctx, exprImpl.F.Args[0], resolveColumnParam, paramRule)
			if err != nil {
				return false, err
			}
			*expr = *source
			return true, nil
		}

		// A grouped subquery may acquire its numeric domain only after the
		// projection refresh. Reconcile IFNULL's common value from those
		// refreshed sources rather than retaining PREPARE's TEXT envelopes.
		if (expr.GetPreparedNumeric().GetIfnullCommonValue() || expr.GetPreparedNumeric().GetProjectedCommonValue()) &&
			types.T(expr.Typ.Id).IsMySQLString() &&
			len(exprImpl.F.Args) == 3 {
			args := DeepCopyExprList(exprImpl.F.Args)
			for _, i := range []int{1, 2} {
				args[i] = stripIntegerSelectionReconciliation(args[i])
				if args[i].GetPreparedNumeric().GetProvisionalResultPeer() {
					var err error
					args[i], err = restorePreparedResultPeer(ctx, args[i])
					if err != nil {
						return false, err
					}
				}
			}
			bound, err := BindFuncExprImplByPlanExpr(ctx, functionName, args)
			if err != nil {
				return false, err
			}
			if !types.T(bound.Typ.Id).IsMySQLString() {
				preserveReboundFunctionMetadata(exprImpl.F, bound.GetF())
				expr.Typ = bound.Typ
				expr.Expr = bound.Expr
				return true, nil
			}
		}

		argsChanged := false
		for i, arg := range exprImpl.F.Args {
			if arg != nil && !reflect.DeepEqual(arg.Typ, originalArgTypes[i]) {
				argsChanged = true
				break
			}
		}
		staleTextIntegerCast := false
		if isIntegerArgumentCast(expr) && len(exprImpl.F.Args) == 2 && exprImpl.F.Func != nil {
			_, overload := function.DecodeOverloadID(exprImpl.F.Func.Obj)
			staleTextIntegerCast = overload == function.TextIntegerBitsCastOverload &&
				types.T(exprImpl.F.Args[0].Typ.Id) != types.T_any &&
				!types.T(exprImpl.F.Args[0].Typ.Id).IsMySQLString()
		}
		if (!changed && !argsChanged && !bitwiseAggregateSourceChanged && !staleTextIntegerCast) ||
			exprImpl.F.Func == nil || functionName == "" || (isExplicitPreparedCast(expr) && !staleTextIntegerCast) {
			return changed, nil
		}

		originalType := expr.Typ
		rebindArgs := DeepCopyExprList(exprImpl.F.Args)
		for i, arg := range rebindArgs {
			if arg.GetPreparedNumeric().GetProvisionalResultPeer() {
				if source, ok := provisionalNumericPeerSource(arg); ok {
					rebindArgs[i] = source
				} else {
					var err error
					rebindArgs[i], err = restorePreparedResultPeer(ctx, arg)
					if err != nil {
						return false, err
					}
				}
			}
		}
		if isPreparedBitwiseAggregate(functionName) && len(rebindArgs) > 0 &&
			isBitwiseAggregatePrivateCast(rebindArgs[0]) {
			// Re-run the aggregate binder against the refreshed source domain.
			// It will insert CAST4 for numeric inputs or leave binary inputs on
			// their native byte-oriented path.
			rebindArgs[0] = DeepCopyExpr(rebindArgs[0].GetF().Args[0])
		}
		if (functionName == "in" || functionName == "not_in") && len(rebindArgs) == 2 &&
			rebindArgs[1].GetVec() != nil {
			values, ok := materializeInRHSValues(rebindArgs[1], nil)
			if !ok || len(values) == 0 {
				return false, moerr.NewInternalError(ctx, "cannot decode prepared IN value list")
			}
			rebindArgs[1].Expr = &plan.Expr_List{List: &plan.ExprList{List: values}}
		}
		var rebound *plan.Expr
		var err error
		if staleTextIntegerCast {
			// A projected aggregate can change from provisional TEXT to a
			// numeric domain after its producer has been specialized. CAST7
			// is text-only; select the numeric integer conversion here.
			target := function.IntegerBitSourceTarget(types.T(rebindArgs[0].Typ.Id), plan.NumericLiteralSource(rebindArgs[0]).GetIsBin())
			rebound, err = appendIntegerArgument(ctx, rebindArgs[0], target, false)
		}
		if rebound == nil && err == nil {
			rebound, err = bindPreparedFuncExprImplByPlanExpr(ctx, expr, functionName, rebindArgs, nil)
		}
		if err != nil {
			return false, err
		}
		if rebound == nil {
			return false, moerr.NewInternalError(ctx, "prepared projection function rebind returned nil")
		}
		if reboundFn := rebound.GetF(); reboundFn != nil {
			preserveReboundFunctionMetadata(exprImpl.F, reboundFn)
		}
		expr.Typ = rebound.Typ
		expr.Expr = rebound.Expr
		return changed || !reflect.DeepEqual(expr.Typ, originalType) || argsChanged || staleTextIntegerCast, nil

	case *plan.Expr_List:
		if exprImpl.List == nil {
			return false, nil
		}
		for _, item := range exprImpl.List.List {
			itemChanged, err := refreshPreparedPlanProjectionExprType(ctx, item, resolveColumnType, resolveColumnParam, paramRule, correlationRefresh...)
			if err != nil {
				return false, err
			}
			changed = changed || itemChanged
		}

	case *plan.Expr_W:
		if exprImpl.W == nil {
			return false, nil
		}
		if exprImpl.W.WindowFunc != nil {
			windowFuncChanged, err := refreshPreparedPlanProjectionExprType(ctx, exprImpl.W.WindowFunc, resolveColumnType, resolveColumnParam, paramRule, correlationRefresh...)
			if err != nil {
				return false, err
			}
			changed = changed || windowFuncChanged
			if !reflect.DeepEqual(expr.Typ, exprImpl.W.WindowFunc.Typ) {
				expr.Typ = exprImpl.W.WindowFunc.Typ
				changed = true
			}
		}
		for _, item := range exprImpl.W.PartitionBy {
			itemChanged, err := refreshPreparedPlanProjectionExprType(ctx, item, resolveColumnType, resolveColumnParam, paramRule, correlationRefresh...)
			if err != nil {
				return false, err
			}
			changed = changed || itemChanged
		}
		for _, order := range exprImpl.W.OrderBy {
			if order == nil {
				continue
			}
			orderChanged, err := refreshPreparedPlanProjectionExprType(ctx, order.Expr, resolveColumnType, resolveColumnParam, paramRule, correlationRefresh...)
			if err != nil {
				return false, err
			}
			changed = changed || orderChanged
		}
		if exprImpl.W.Frame != nil {
			for _, bound := range []*plan.FrameBound{exprImpl.W.Frame.Start, exprImpl.W.Frame.End} {
				if bound == nil {
					continue
				}
				boundChanged, err := refreshPreparedPlanProjectionExprType(ctx, bound.Val, resolveColumnType, resolveColumnParam, paramRule, correlationRefresh...)
				if err != nil {
					return false, err
				}
				changed = changed || boundChanged
			}
		}
	}

	return changed, nil
}

type preparedSetOperationNullKey struct {
	nodeID int32
	colPos int32
}

func isPreparedBareNullLiteral(expr *plan.Expr) bool {
	if !isNullLiteralExpr(expr) {
		return false
	}
	source := expr.GetLit().GetStringSource()
	// A folded CAST(NULL AS T) is represented as a null literal whose source is
	// an expression. Do not erase that explicit type contract. Zero is the
	// legacy encoding for a source SQL literal; newer plans encode Literal as
	// StringSource + 1.
	return source == 0 || source == uint32(types.StringSourceLiteral)+1
}

func isPreparedSetOperationNode(nodeType plan.Node_NodeType) bool {
	switch nodeType {
	case plan.Node_UNION, plan.Node_UNION_ALL,
		plan.Node_INTERSECT, plan.Node_INTERSECT_ALL,
		plan.Node_MINUS, plan.Node_MINUS_ALL:
		return true
	default:
		return false
	}
}

func snapshotPreparedSetOperationOutputTypes(query *plan.Query) map[*plan.Node][]plan.Type {
	if query == nil {
		return nil
	}
	outputTypes := make(map[*plan.Node][]plan.Type)
	for _, node := range query.Nodes {
		if node == nil || !isPreparedSetOperationNode(node.NodeType) {
			continue
		}
		typesByColumn := make([]plan.Type, len(node.ProjectList))
		for colPos, expr := range node.ProjectList {
			if expr != nil {
				typesByColumn[colPos] = expr.Typ
			}
		}
		outputTypes[node] = typesByColumn
	}
	return outputTypes
}

type preparedSetOperationInputKey struct {
	node      *plan.Node
	branchIdx int
	colPos    int
}

// snapshotPreparedSetOperationInputTypes records the SQL value expression
// exposed by each set-operation branch before execute-time parameter
// replacement. A set-operation node can also be used by DML as an internal
// row-merging protocol; comparing branch inputs against this snapshot limits
// specialization to columns whose execute-time domain actually changed.
func snapshotPreparedSetOperationInputTypes(
	query *plan.Query,
	originalOutputTypes map[*plan.Node][]plan.Type,
) map[preparedSetOperationInputKey]plan.Type {
	inputTypes := make(map[preparedSetOperationInputKey]plan.Type)
	if query == nil {
		return inputTypes
	}
	for _, node := range query.Nodes {
		if node == nil || !isPreparedSetOperationNode(node.NodeType) {
			continue
		}
		for branchIdx, childID := range node.Children {
			if childID < 0 || int(childID) >= len(query.Nodes) || query.Nodes[childID] == nil {
				continue
			}
			child := query.Nodes[childID]
			for colPos, expr := range child.ProjectList {
				if expr == nil {
					continue
				}
				targetType := plan.Type{}
				if originalTypes, ok := originalOutputTypes[node]; ok && colPos < len(originalTypes) {
					targetType = originalTypes[colPos]
				}
				source := unwrapPreparedSetOperationCoercion(
					query, childID, colPos, targetType, expr)
				if source == nil {
					continue
				}
				typ := source.Typ
				metadata := source.GetPreparedNumeric()
				if metadata.GetProvisionalResultPeer() && metadata.GetProvisionalResultPeerTypeId() != 0 {
					typ.Id = metadata.ProvisionalResultPeerTypeId
					typ.Width = metadata.ProvisionalResultPeerWidth
					typ.Scale = metadata.ProvisionalResultPeerScale
				}
				inputTypes[preparedSetOperationInputKey{
					node: node, branchIdx: branchIdx, colPos: colPos,
				}] = typ
			}
		}
	}
	return inputTypes
}

func preparedSetOperationOutputIsPureNull(
	query *plan.Query,
	nodeID, colPos int32,
	memo map[preparedSetOperationNullKey]bool,
	visiting map[preparedSetOperationNullKey]bool,
) bool {
	if query == nil || nodeID < 0 || int(nodeID) >= len(query.Nodes) || colPos < 0 {
		return false
	}
	key := preparedSetOperationNullKey{nodeID: nodeID, colPos: colPos}
	if result, ok := memo[key]; ok {
		return result
	}
	if visiting[key] {
		return false
	}
	visiting[key] = true
	defer delete(visiting, key)

	node := query.Nodes[nodeID]
	if node == nil {
		return false
	}
	if isPreparedSetOperationNode(node.NodeType) {
		if len(node.Children) == 0 {
			return false
		}
		for _, childID := range node.Children {
			if !preparedSetOperationOutputIsPureNull(query, childID, colPos, memo, visiting) {
				memo[key] = false
				return false
			}
		}
		memo[key] = true
		return true
	}

	// Only follow nodes whose output can transparently preserve one child value.
	// In particular, do not look through an explicit CAST: CAST(NULL AS T) has
	// a real type contract and must participate in common-type selection.
	switch node.NodeType {
	case plan.Node_PROJECT, plan.Node_FILTER, plan.Node_ASSERT,
		plan.Node_MATERIAL, plan.Node_PARTITION, plan.Node_SORT,
		plan.Node_DISTINCT, plan.Node_SAMPLE:
	default:
		return false
	}
	if len(node.Children) != 1 {
		return false
	}
	if int(colPos) >= len(node.ProjectList) {
		result := preparedSetOperationOutputIsPureNull(
			query, node.Children[0], colPos, memo, visiting,
		)
		memo[key] = result
		return result
	}
	expr := node.ProjectList[colPos]
	if isPreparedBareNullLiteral(expr) {
		memo[key] = true
		return true
	}
	col := expr.GetCol()
	if col == nil {
		return false
	}
	result := preparedSetOperationOutputIsPureNull(
		query, node.Children[0], col.ColPos, memo, visiting,
	)
	memo[key] = result
	return result
}

func samePreparedSetOperationType(left, right plan.Type) bool {
	left.NotNullable, right.NotNullable = false, false
	left.PadSpace, right.PadSpace = false, false
	return reflect.DeepEqual(left, right)
}

func unwrapPreparedSetOperationCoercion(
	query *plan.Query,
	nodeID int32,
	colPos int,
	targetType plan.Type,
	expr *plan.Expr,
) *plan.Expr {
	if query == nil || nodeID < 0 || int(nodeID) >= len(query.Nodes) || expr == nil {
		return expr
	}
	branch := query.Nodes[nodeID]
	if branch == nil || branch.NodeType != plan.Node_PROJECT || colPos >= len(branch.ProjectList) ||
		branch.ProjectList[colPos] != expr {
		return expr
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil || strings.ToLower(fn.Func.GetObjName()) != "cast" ||
		fn.GetSyntaxExplicitCast() || len(fn.Args) != 2 || fn.Args[1] == nil || fn.Args[1].GetT() == nil {
		return expr
	}
	_, overloadID := function.DecodeOverloadID(fn.Func.GetObj())
	if overloadID != 0 && overloadID != 3 || !samePreparedSetOperationType(expr.Typ, targetType) {
		return expr
	}
	return fn.Args[0]
}

func preparedSetOperationCommonType(
	ctx context.Context,
	currentOutputType plan.Type,
	branchExprs []*plan.Expr,
	pureNullBranches []bool,
) (types.Type, bool, error) {
	argTypes := make([]types.Type, 0, len(branchExprs))
	argExprs := make([]*plan.Expr, 0, len(branchExprs))
	hasDecimalInput := false
	for branchIdx, expr := range branchExprs {
		if expr == nil || branchIdx < len(pureNullBranches) && pureNullBranches[branchIdx] {
			continue
		}
		typ := makeTypeByPlan2Expr(expr)
		if typ.Oid == types.T_any {
			continue
		}
		argTypes = append(argTypes, typ)
		argExprs = append(argExprs, expr)
		hasDecimalInput = hasDecimalInput || typ.Oid.IsDecimal()
	}
	if len(argTypes) == 0 {
		// Domainless NULLs have no common value domain to infer. Keep the
		// prepared set's physical output type so no ANY vector reaches a set
		// operator or spool; a consumer can still treat every value as NULL.
		original := makeTypeByPlan2Expr(&plan.Expr{Typ: currentOutputType})
		return original, original.Oid != types.T_any, nil
	}
	// Recompute the string domain and bound when EXECUTE replaces provisional
	// input types. A raw binary-character output still belongs to the original
	// grouping or expression producer rather than a materialized set column.
	oldType := makeTypeByPlan2Type(currentOutputType)
	if oldType.Oid.IsMySQLString() && !function.IsBinaryCharacterType(oldType) &&
		slices.ContainsFunc(argTypes, function.IsBinaryCharacterType) {
		target, err := setOperationMaterializedStringType(ctx, argExprs, currentOutputType)
		if err != nil {
			return types.Type{}, false, err
		}
		return makeTypeByPlan2Type(target), true, nil
	}
	if pureCharType, ok := setOperationPureCharCommonType(argTypes); ok {
		return pureCharType, true, nil
	}
	preserveGroupingBinary :=
		(types.T(currentOutputType.Id) == types.T_binary || types.T(currentOutputType.Id) == types.T_varbinary) &&
			(argTypes[0].Oid == types.T_binary || argTypes[0].Oid == types.T_varbinary)
	for _, typ := range argTypes[1:] {
		if typ.Oid != argTypes[0].Oid {
			preserveGroupingBinary = false
			break
		}
	}
	if hasDecimalInput {
		for i, expr := range argExprs {
			if exact, ok := setOperationIntegerLiteralDecimalType(expr); ok {
				argTypes[i] = exact
			}
		}
	}
	if mixedType, ok := function.MixedTextBinaryCommonType(argTypes); ok {
		resolved := makePlan2Type(&mixedType)
		if err := setExpressionCollation(ctx, "union", argExprs, &resolved); err != nil {
			return types.Type{}, false, err
		}
		applyMixedTextBinaryCollationType(&resolved)
		return makeTypeByPlan2Type(resolved), true, nil
	}

	coalesce, err := function.GetFunctionByName(ctx, "coalesce", argTypes)
	if err != nil {
		return types.Type{}, false, err
	}
	castTypes, _ := coalesce.ShouldDoImplicitTypeCast()
	targetType := argTypes[0]
	if len(castTypes) > 0 {
		targetType = castTypes[0]
		if targetType.Oid == types.T_datetime || targetType.Oid == types.T_time || targetType.Oid == types.T_timestamp {
			for _, typ := range argTypes {
				if typ.Scale > targetType.Scale {
					targetType.Scale = typ.Scale
				}
			}
			targetType.Width = targetType.Scale
			for i := range castTypes {
				castTypes[i].Scale = targetType.Scale
				castTypes[i].Width = targetType.Width
			}
		}
	} else if targetType.Oid == types.T_varchar || targetType.Oid == types.T_char {
		for _, typ := range argTypes {
			if targetType.Width < typ.Width {
				targetType.Width = typ.Width
			}
		}
	}

	// Grouping-set DISTINCT plans deliberately preserve matching binary input
	// domains. Ordinary set operations widen binary outputs to BLOB; retaining
	// the prepared binary output here preserves that special planner contract.
	if (targetType.Oid == types.T_binary || targetType.Oid == types.T_varbinary) && !preserveGroupingBinary {
		targetType = types.T_blob.ToType()
	} else if preserveGroupingBinary {
		targetType = argTypes[0]
		for _, typ := range argTypes[1:] {
			if targetType.Width < typ.Width {
				targetType.Width = typ.Width
			}
		}
	}
	return targetType, true, nil
}

func preparedSetOperationOutputType(
	nodeType plan.Node_NodeType,
	leftType, rightType plan.Type,
	branchExprs []*plan.Expr,
) plan.Type {
	outputType := setOperationOutputType(nodeType, leftType, rightType)
	if len(branchExprs) > 0 {
		sourceTypes := make([]types.Type, 0, len(branchExprs))
		for _, expr := range branchExprs {
			if expr != nil {
				sourceTypes = append(sourceTypes, makeTypeByPlan2Expr(expr))
			}
		}
		if pureCharType, ok := setOperationPureCharCommonType(sourceTypes); ok {
			pureCharPlanType := makePlan2Type(&pureCharType)
			pureCharPlanType.NotNullable = outputType.NotNullable
			return pureCharPlanType
		}
	}
	if types.T(outputType.Id) != types.T_varchar && types.T(outputType.Id) != types.T_text {
		return outputType
	}
	hasChar, hasVariableString := false, false
	hasPadSpaceProvenance := outputType.PadSpace
	for _, expr := range branchExprs {
		if expr == nil {
			continue
		}
		switch types.T(expr.Typ.Id) {
		case types.T_char:
			hasChar = true
		case types.T_varchar, types.T_text:
			hasVariableString = true
		}
		hasPadSpaceProvenance = hasPadSpaceProvenance || hasPadSpaceStringProvenance(expr)
	}
	if hasPadSpaceProvenance || hasChar && hasVariableString {
		outputType.PadSpace = true
	}
	return outputType
}

func nextPreparedPlanBindingTag(query *plan.Query) (int32, error) {
	maxTag := int32(-1)
	for _, node := range query.Nodes {
		if node == nil {
			continue
		}
		for _, tag := range node.BindingTags {
			if tag > maxTag {
				maxTag = tag
			}
		}
	}
	if maxTag == math.MaxInt32 {
		return 0, moerr.NewInternalErrorNoCtx("prepared plan exhausted binding tags")
	}
	return maxTag + 1, nil
}

func appendPreparedSetOperationBranchProjection(
	ctx context.Context,
	query *plan.Query,
	setNode *plan.Node,
	branchIdx int,
	childProjectLists [][]*plan.Expr,
	sourceExpressions []*plan.Expr,
	eligibleColumns []bool,
	targetTypes []types.Type,
	targetValid []bool,
	pureNullColumns []bool,
) (bool, error) {
	if branchIdx < 0 || branchIdx >= len(setNode.Children) || branchIdx >= len(childProjectLists) {
		return false, nil
	}
	childID := setNode.Children[branchIdx]
	if childID < 0 || int(childID) >= len(query.Nodes) || query.Nodes[childID] == nil {
		return false, nil
	}
	childProjects := childProjectLists[branchIdx]
	changed := false
	needsUnwrappedProjection := false
	for colPos, source := range childProjects {
		if colPos >= len(eligibleColumns) || !eligibleColumns[colPos] {
			continue
		}
		if colPos < len(sourceExpressions) && sourceExpressions[colPos] != nil && sourceExpressions[colPos] != source {
			needsUnwrappedProjection = true
			break
		}
	}
	if needsUnwrappedProjection {
		branch := query.Nodes[childID]
		if branch == nil || branch.NodeType != plan.Node_PROJECT || len(branch.ProjectList) != len(sourceExpressions) {
			return false, moerr.NewInternalErrorf(ctx,
				"prepared set-operation coercion source cannot be isolated for node %d branch %d",
				setNode.NodeId, branchIdx)
		}
		if len(query.Nodes) >= math.MaxInt32 {
			return false, moerr.NewInternalError(ctx, "prepared plan exhausted node ids")
		}
		tag, err := nextPreparedPlanBindingTag(query)
		if err != nil {
			return false, err
		}
		branchCopy := DeepCopyNode(branch)
		branchCopy.NodeId = int32(len(query.Nodes))
		branchCopy.BindingTags = []int32{tag}
		if branchCopy.Stats == nil {
			branchCopy.Stats = preparedSetOperationProjectionStats(branch.Stats)
		}
		for colPos, source := range sourceExpressions {
			if colPos < len(eligibleColumns) && eligibleColumns[colPos] &&
				source != nil && source != childProjects[colPos] {
				branchCopy.ProjectList[colPos] = DeepCopyExpr(source)
			}
		}
		query.Nodes = append(query.Nodes, branchCopy)
		setNode.Children[branchIdx] = branchCopy.NodeId
		childID = branchCopy.NodeId
		childProjects = branchCopy.ProjectList
		childProjectLists[branchIdx] = childProjects
		changed = true
	}
	needsProjection := false
	for colPos, source := range childProjects {
		if colPos >= len(eligibleColumns) || !eligibleColumns[colPos] ||
			source == nil || colPos >= len(targetTypes) || colPos >= len(targetValid) || !targetValid[colPos] {
			continue
		}
		sourceType := makeTypeByPlan2Expr(source)
		pureNull := colPos < len(pureNullColumns) && pureNullColumns[colPos]
		if sourceType.Oid == types.T_any || pureNull || !sourceType.Eq(targetTypes[colPos]) {
			needsProjection = true
			break
		}
	}
	if !needsProjection {
		return changed, nil
	}
	if len(childProjects) != len(setNode.ProjectList) {
		return false, moerr.NewInternalErrorf(ctx,
			"prepared set-operation branch width %d does not match output width %d",
			len(childProjects), len(setNode.ProjectList))
	}
	if len(query.Nodes) >= math.MaxInt32 {
		return false, moerr.NewInternalError(ctx, "prepared plan exhausted node ids")
	}
	tag, err := nextPreparedPlanBindingTag(query)
	if err != nil {
		return false, err
	}

	projects := make([]*plan.Expr, len(childProjects))
	for colPos, source := range childProjects {
		if source == nil {
			return false, moerr.NewInternalErrorf(ctx,
				"prepared set-operation branch has a nil projection at column %d", colPos)
		}
		name := ""
		if sourceCol := source.GetCol(); sourceCol != nil {
			name = sourceCol.Name
		}
		expr := plan.NewColExpr(source.Typ, 0, int32(colPos), name)
		if colPos < len(eligibleColumns) && eligibleColumns[colPos] &&
			colPos < len(targetTypes) && colPos < len(targetValid) && targetValid[colPos] {
			sourceType := makeTypeByPlan2Expr(source)
			pureNull := colPos < len(pureNullColumns) && pureNullColumns[colPos]
			if sourceType.Oid == types.T_any || pureNull {
				expr.Typ = makePlan2Type(&targetTypes[colPos])
				expr.Typ.NotNullable = source.Typ.NotNullable
			} else if !sourceType.Eq(targetTypes[colPos]) {
				targetPlanType := makePlan2Type(&targetTypes[colPos])
				if targetTypes[colPos].Oid == types.T_char {
					expr, err = appendSetOperationCastBeforeExpr(ctx, expr, targetPlanType)
				} else {
					expr, err = appendCastBeforeExpr(ctx, expr, targetPlanType)
				}
				if err != nil {
					return false, err
				}
			}
		}
		projects[colPos] = expr
	}

	projectNodeID := int32(len(query.Nodes))
	projectNode := &plan.Node{
		NodeType:    plan.Node_PROJECT,
		NodeId:      projectNodeID,
		Children:    []int32{childID},
		ProjectList: projects,
		BindingTags: []int32{tag},
		Stats:       preparedSetOperationProjectionStats(query.Nodes[childID].Stats),
	}
	query.Nodes = append(query.Nodes, projectNode)
	setNode.Children[branchIdx] = projectNodeID
	childProjectLists[branchIdx] = projects
	return true, nil
}

// preparedSetOperationProjectionStats gives a runtime-added PROJECT the same
// row/cardinality estimate as its input while keeping the operator-specific
// hash/shuffle state local to the input node. Runtime plan rewrites happen
// after the normal builder has initialized and calculated node statistics, so
// leaving Stats nil would make later DOP calculation dereference a nil map.
func preparedSetOperationProjectionStats(childStats *plan.Stats) *plan.Stats {
	stats := DefaultStats()
	if childStats == nil {
		return stats
	}
	stats.TableCnt = childStats.TableCnt
	stats.Cost = childStats.Cost
	stats.Outcnt = childStats.Outcnt
	stats.Selectivity = childStats.Selectivity
	stats.BlockNum = childStats.BlockNum
	stats.Rowsize = childStats.Rowsize
	return stats
}

func reconcilePreparedSetOperationInputs(
	ctx context.Context,
	query *plan.Query,
	node *plan.Node,
	childProjectLists [][]*plan.Expr,
	originalOutputTypes map[*plan.Node][]plan.Type,
	originalInputTypes map[preparedSetOperationInputKey]plan.Type,
	paramRule *ResetParamRefRule,
) (bool, []bool, error) {
	if !isPreparedSetOperationNode(node.NodeType) || len(node.Children) < 2 || len(node.ProjectList) == 0 {
		return false, nil, nil
	}
	targetTypes := make([]types.Type, len(node.ProjectList))
	targetValid := make([]bool, len(node.ProjectList))
	pureNullColumns := make([][]bool, len(childProjectLists))
	sourceExpressions := make([][]*plan.Expr, len(childProjectLists))
	inputTypeChanged := make([]bool, len(node.ProjectList))
	pureNullMemo := make(map[preparedSetOperationNullKey]bool)
	pureNullVisiting := make(map[preparedSetOperationNullKey]bool)
	for branchIdx, projects := range childProjectLists {
		pureNullColumns[branchIdx] = make([]bool, len(projects))
		sourceExpressions[branchIdx] = make([]*plan.Expr, len(projects))
		if branchIdx >= len(node.Children) {
			continue
		}
		for colPos := range projects {
			sourceExpressions[branchIdx][colPos] = projects[colPos]
			pureNullColumns[branchIdx][colPos] = preparedSetOperationOutputIsPureNull(
				query, node.Children[branchIdx], int32(colPos), pureNullMemo, pureNullVisiting,
			)
			if !pureNullColumns[branchIdx][colPos] && projects[colPos] != nil {
				currentOutputType := plan.Type{}
				if colPos < len(node.ProjectList) && node.ProjectList[colPos] != nil {
					currentOutputType = node.ProjectList[colPos].Typ
				}
				if originalTypes, ok := originalOutputTypes[node]; ok && colPos < len(originalTypes) {
					currentOutputType = originalTypes[colPos]
				}
				sourceExpressions[branchIdx][colPos] = unwrapPreparedSetOperationCoercion(
					query, node.Children[branchIdx], colPos, currentOutputType, projects[colPos],
				)
				source, err := restorePreparedResultPeer(ctx, sourceExpressions[branchIdx][colPos])
				if err != nil {
					return false, nil, err
				}
				sourceExpressions[branchIdx][colPos] = source
			}
			if pos, direct := paramRule.setArmParam[preparedSetOperationInputKey{
				node: node, branchIdx: branchIdx, colPos: colPos,
			}]; direct {
				if source, known, err := paramRule.preparedRuntimeSourceExpr(int(pos), false); err != nil {
					return false, nil, err
				} else if known {
					sourceExpressions[branchIdx][colPos] = source
					pureNullColumns[branchIdx][colPos] = types.T(source.Typ.Id) == types.T_any &&
						source.GetLit().GetIsnull()
				}
			}
			if colPos < len(node.ProjectList) && sourceExpressions[branchIdx][colPos] != nil {
				originalType, ok := originalInputTypes[preparedSetOperationInputKey{
					node: node, branchIdx: branchIdx, colPos: colPos,
				}]
				if ok && !reflect.DeepEqual(sourceExpressions[branchIdx][colPos].Typ, originalType) {
					inputTypeChanged[colPos] = true
				}
			}
		}
	}
	// Only columns whose unwrapped SQL input type changed are eligible for
	// execute-time reconciliation. Ineligible columns may contain an existing
	// set-operation cast or an internal DML value (for example ROWID); retain
	// their original branch expression and output contract byte-for-byte.
	for branchIdx := range sourceExpressions {
		for colPos := range sourceExpressions[branchIdx] {
			if colPos >= len(inputTypeChanged) || !inputTypeChanged[colPos] {
				sourceExpressions[branchIdx][colPos] = childProjectLists[branchIdx][colPos]
			}
		}
	}
	changed := false
	for colPos := range node.ProjectList {
		if !inputTypeChanged[colPos] {
			continue
		}
		branchExprs := make([]*plan.Expr, len(childProjectLists))
		valid := len(childProjectLists) == len(node.Children)
		for branchIdx, projects := range childProjectLists {
			if !valid || colPos >= len(projects) || projects[colPos] == nil {
				valid = false
				break
			}
			branchExprs[branchIdx] = sourceExpressions[branchIdx][colPos]
		}
		if !valid {
			continue
		}
		currentOutputType := node.ProjectList[colPos].Typ
		if originalTypes, ok := originalOutputTypes[node]; ok && colPos < len(originalTypes) {
			currentOutputType = originalTypes[colPos]
		}
		pureNullBranches := make([]bool, len(branchExprs))
		for branchIdx := range branchExprs {
			if branchIdx < len(pureNullColumns) && colPos < len(pureNullColumns[branchIdx]) {
				pureNullBranches[branchIdx] = pureNullColumns[branchIdx][colPos]
			}
		}
		targetType, ok, err := preparedSetOperationCommonType(
			ctx, currentOutputType, branchExprs, pureNullBranches,
		)
		if err != nil {
			return false, inputTypeChanged, err
		}
		if !ok {
			continue
		}
		targetTypes[colPos] = targetType
		targetValid[colPos] = true
	}
	for branchIdx := range node.Children {
		wrapped, err := appendPreparedSetOperationBranchProjection(
			ctx, query, node, branchIdx, childProjectLists, sourceExpressions[branchIdx],
			inputTypeChanged,
			targetTypes, targetValid,
			pureNullColumns[branchIdx],
		)
		if err != nil {
			return false, inputTypeChanged, err
		}
		changed = changed || wrapped
		// A wrapper replaces this branch in node.Children. Refresh the local
		// view before deriving the set output and before downstream ColRefs are
		// rebound; otherwise they retain the PREPARE-time common TEXT type.
		childID := node.Children[branchIdx]
		if childID >= 0 && int(childID) < len(query.Nodes) && query.Nodes[childID] != nil {
			childProjectLists[branchIdx] = query.Nodes[childID].ProjectList
		}
	}
	for colPos := range node.ProjectList {
		if !inputTypeChanged[colPos] {
			continue
		}
		if colPos >= len(childProjectLists[0]) || childProjectLists[0][colPos] == nil {
			continue
		}
		outputType := childProjectLists[0][colPos].Typ
		for branchIdx := 1; branchIdx < len(childProjectLists); branchIdx++ {
			if colPos >= len(childProjectLists[branchIdx]) || childProjectLists[branchIdx][colPos] == nil {
				continue
			}
			outputType = setOperationOutputType(
				node.NodeType, outputType, childProjectLists[branchIdx][colPos].Typ,
			)
		}
		if targetValid[colPos] {
			resolved := makePlan2Type(&targetTypes[colPos])
			resolved.NotNullable = outputType.NotNullable
			outputType = resolved
		}
		branchExprs := make([]*plan.Expr, len(childProjectLists))
		for branchIdx, projects := range childProjectLists {
			if colPos < len(projects) {
				branchExprs[branchIdx] = projects[colPos]
			}
		}
		if len(branchExprs) > 1 && branchExprs[0] != nil && branchExprs[1] != nil {
			outputType = preparedSetOperationOutputType(
				node.NodeType,
				branchExprs[0].Typ,
				branchExprs[1].Typ,
				branchExprs,
			)
		}
		if !reflect.DeepEqual(node.ProjectList[colPos].Typ, outputType) {
			node.ProjectList[colPos].Typ = outputType
			changed = true
		}
	}
	return changed, inputTypeChanged, nil
}

func refreshPreparedSetOperationPhysicalKeys(
	ctx context.Context,
	node *plan.Node,
	childProjectLists [][]*plan.Expr,
) error {
	switch node.NodeType {
	case plan.Node_UNION, plan.Node_INTERSECT, plan.Node_INTERSECT_ALL, plan.Node_MINUS, plan.Node_MINUS_ALL:
	default:
		return nil
	}
	required := make([]bool, len(node.ProjectList))
	anyRequired := false
	for colPos, output := range node.ProjectList {
		if output == nil || (types.T(output.Typ.Id) != types.T_varchar && types.T(output.Typ.Id) != types.T_text) {
			continue
		}
		hasChar, hasVariableString, hasPromotedChar := false, false, output.Typ.PadSpace
		for _, projects := range childProjectLists {
			if colPos >= len(projects) || projects[colPos] == nil {
				continue
			}
			expr := projects[colPos]
			switch types.T(expr.Typ.Id) {
			case types.T_char:
				hasChar = true
			case types.T_varchar, types.T_text:
				hasVariableString = true
			}
			hasPromotedChar = hasPromotedChar || hasPadSpaceStringProvenance(expr)
		}
		required[colPos] = hasPromotedChar || hasChar && hasVariableString
		anyRequired = anyRequired || required[colPos]
	}
	if !anyRequired {
		node.PhysicalEqualityKeyList = nil
		return nil
	}
	keys := make([]*plan.Expr, len(node.ProjectList))
	for colPos, expr := range node.ProjectList {
		if expr == nil {
			return moerr.NewInternalErrorf(ctx,
				"prepared set-operation output has a nil projection at column %d", colPos)
		}
		keys[colPos] = DeepCopyExpr(expr)
		if required[colPos] {
			var err error
			keys[colPos], err = appendSetOperationCastBeforeExpr(ctx, keys[colPos], keys[colPos].Typ)
			if err != nil {
				return err
			}
		}
	}
	node.PhysicalEqualityKeyList = keys
	return nil
}

// refreshPreparedPlanProjectionTypes repairs synthetic column expressions
// whose source expression changed type while a prepared plan was rebound.
// Aggregate and window nodes expose their computed values through positional
// column references; the expression visitor updates the source expression but
// cannot infer the cached type on those references. Downstream nodes must
// refresh both their nested references and the overloads of functions
// consuming those references.
func refreshPreparedPlanProjectionTypes(
	ctx context.Context,
	plan0 *Plan,
	originalSetOperationTypes map[*plan.Node][]plan.Type,
	originalSetOperationInputTypes map[preparedSetOperationInputKey]plan.Type,
	paramRule *ResetParamRefRule,
) (bool, error) {
	query := plan0.GetQuery()
	if query == nil {
		return false, nil
	}

	specialized := false
	visited := make(map[int32]bool)
	var refreshNode func(int32) error
	refreshNode = func(nodeID int32) error {
		if nodeID < 0 || int(nodeID) >= len(query.Nodes) || visited[nodeID] {
			return nil
		}
		visited[nodeID] = true
		node := query.Nodes[nodeID]
		if node == nil {
			return nil
		}
		for _, childID := range node.Children {
			if err := refreshNode(childID); err != nil {
				return err
			}
		}

		for _, source := range node.SourceStep {
			if source >= 0 && int(source) < len(query.Steps) {
				if err := refreshNode(query.Steps[source]); err != nil {
					return err
				}
			}
		}

		// Nodes keep typed ColRefs in their output projections and local
		// expressions (for example FILTER predicates and SORT keys). Refresh all
		// such references after their children, then rebind consumers bottom-up.
		childProjectLists := make([][]*plan.Expr, len(node.Children))
		for pos, childID := range node.Children {
			if childID >= 0 && int(childID) < len(query.Nodes) && query.Nodes[childID] != nil {
				childProjectLists[pos] = query.Nodes[childID].ProjectList
			}
		}
		setOperationSpecialized, _, err := reconcilePreparedSetOperationInputs(
			ctx, query, node, childProjectLists, originalSetOperationTypes,
			originalSetOperationInputTypes, paramRule,
		)
		if err != nil {
			return err
		}
		specialized = specialized || setOperationSpecialized
		childProjectSize := int32(0)
		if len(childProjectLists) == 1 {
			childProjectSize = int32(len(childProjectLists[0]))
		}
		resolveColumnType := func(col *plan.ColRef, currentType plan.Type) (plan.Type, bool) {
			if col == nil || col.ColPos < 0 {
				return plan.Type{}, false
			}
			switch node.NodeType {
			case plan.Node_FUNCTION_SCAN, plan.Node_INDEX_SEARCH_SCAN, plan.Node_VECTOR_QUERY_SOURCE:
				// These scans project their own result schema. A child supplies
				// function inputs (for example a query vector), not output columns.
				if col.RelPos == 0 && node.TableDef != nil && int(col.ColPos) < len(node.TableDef.Cols) &&
					node.TableDef.Cols[col.ColPos] != nil {
					return node.TableDef.Cols[col.ColPos].Typ, true
				}
				return plan.Type{}, false
			case plan.Node_AGG:
				switch col.RelPos {
				case -1:
					if int(col.ColPos) < len(node.GroupBy) && node.GroupBy[col.ColPos] != nil {
						return node.GroupBy[col.ColPos].Typ, true
					}
				case -2:
					aggPos := col.ColPos - int32(len(node.GroupBy))
					if aggPos >= 0 && int(aggPos) < len(node.AggList) && node.AggList[aggPos] != nil {
						return node.AggList[aggPos].Typ, true
					}
				}
			case plan.Node_WINDOW:
				if col.RelPos == -1 {
					winPos := col.ColPos - childProjectSize
					if winPos >= 0 && int(winPos) < len(node.WinSpecList) && node.WinSpecList[winPos] != nil {
						return node.WinSpecList[winPos].Typ, true
					}
				}
			case plan.Node_JOIN, plan.Node_APPLY:
				if col.RelPos >= 0 && int(col.RelPos) < len(childProjectLists) {
					childProjectList := childProjectLists[col.RelPos]
					if int(col.ColPos) < len(childProjectList) && childProjectList[col.ColPos] != nil {
						typ := childProjectList[col.ColPos].Typ
						typ.NotNullable = currentType.NotNullable
						return typ, true
					}
				}
			case plan.Node_UNION, plan.Node_UNION_ALL,
				plan.Node_INTERSECT, plan.Node_INTERSECT_ALL,
				plan.Node_MINUS, plan.Node_MINUS_ALL:
				if len(childProjectLists) == 0 || int(col.ColPos) >= len(childProjectLists[0]) ||
					childProjectLists[0][col.ColPos] == nil {
					return plan.Type{}, false
				}
				leftType := childProjectLists[0][col.ColPos].Typ
				rightType := plan.Type{}
				hasRightType := len(childProjectLists) > 1 && int(col.ColPos) < len(childProjectLists[1]) &&
					childProjectLists[1][col.ColPos] != nil
				if hasRightType {
					rightType = childProjectLists[1][col.ColPos].Typ
				}
				if (node.NodeType == plan.Node_UNION || node.NodeType == plan.Node_UNION_ALL) &&
					!hasRightType {
					return plan.Type{}, false
				}
				// A multi-target writer concatenates physical row images. A
				// UNION ALL already bound to the same packed column on both
				// sides has no cast to unpack it into a SQL CHAR vector.
				if node.NodeType == plan.Node_UNION_ALL && types.T(currentType.Id).IsRune() {
					packed := makeTypeByPlan2Type(currentType)
					if packed.Eq(makeTypeByPlan2Type(leftType)) && packed.Eq(makeTypeByPlan2Type(rightType)) {
						return setOperationOutputType(node.NodeType, leftType, rightType), true
					}
				}
				branchExprs := []*plan.Expr{childProjectLists[0][col.ColPos]}
				if hasRightType {
					branchExprs = append(branchExprs, childProjectLists[1][col.ColPos])
				}
				return preparedSetOperationOutputType(
					node.NodeType, leftType, rightType, branchExprs,
				), true
			}
			if col.RelPos < 0 || int(col.RelPos) >= len(childProjectLists) {
				return plan.Type{}, false
			}
			childProjectList := childProjectLists[col.RelPos]
			if int(col.ColPos) >= len(childProjectList) || childProjectList[col.ColPos] == nil {
				return plan.Type{}, false
			}
			return childProjectList[col.ColPos].Typ, true
		}
		resolveColumnParam := func(col *plan.ColRef) (int32, bool, bool) {
			if col == nil || col.RelPos < 0 || int(col.RelPos) >= len(node.Children) {
				return 0, false, false
			}
			key := preparedSetOperationNullKey{
				nodeID: node.Children[col.RelPos], colPos: col.ColPos,
			}
			pos, domain := paramRule.projectedParamDomain[key]
			_, exact := paramRule.exactProjectedParam[key]
			return pos, domain, exact
		}
		var refreshValue func(*plan.Expr) (bool, error)
		refreshValue = func(expr *plan.Expr) (bool, error) {
			return refreshPreparedPlanProjectionExprType(ctx, expr, resolveColumnType, resolveColumnParam, paramRule,
				func(e *plan.Expr) (bool, error) {
					return refreshPreparedCorrelationExpr(ctx, query, e, refreshValue, refreshNode, paramRule)
				})
		}
		refreshExpr := func(expr *plan.Expr) error {
			changed, err := refreshValue(expr)
			specialized = specialized || changed
			return err
		}
		refreshExprList := func(exprs []*plan.Expr) error {
			for _, expr := range exprs {
				if err := refreshExpr(expr); err != nil {
					return err
				}
			}
			return nil
		}
		// These nodes' output references depend on expressions stored in other
		// fields. Refresh those producers first so ProjectList/FilterList/OrderBy
		// consumers observe their execute-time types regardless of field order.
		switch node.NodeType {
		case plan.Node_AGG:
			if err := refreshExprList(node.GroupBy); err != nil {
				return err
			}
			if err := refreshExprList(node.AggList); err != nil {
				return err
			}
		case plan.Node_WINDOW:
			if err := refreshExprList(node.WinSpecList); err != nil {
				return err
			}
		}
		if err := refreshExprList(node.ProjectList); err != nil {
			return err
		}
		switch node.NodeType {
		case plan.Node_AGG:
			if err := refreshExprList(node.FilterList); err != nil {
				return err
			}
		case plan.Node_WINDOW:
			if err := refreshExprList(node.FilterList); err != nil {
				return err
			}
		case plan.Node_FILTER, plan.Node_ASSERT:
			if err := refreshExprList(node.FilterList); err != nil {
				return err
			}
		case plan.Node_SORT, plan.Node_PARTITION:
			for _, order := range node.OrderBy {
				if order != nil {
					if err := refreshExpr(order.Expr); err != nil {
						return err
					}
				}
			}
		case plan.Node_JOIN:
			if err := refreshExprList(node.OnList); err != nil {
				return err
			}
			if err := refreshExprList(node.FilterList); err != nil {
				return err
			}
			// ODKU assignments execute in the dedup join and may contain dependent
			// programs. Refresh their captures and outputs alongside join predicates.
			if node.DedupJoinCtx != nil {
				if err := refreshExprList(node.DedupJoinCtx.UpdateColExprList); err != nil {
					return err
				}
			}
		}
		if setOperationSpecialized {
			if err := refreshPreparedSetOperationPhysicalKeys(ctx, node, childProjectLists); err != nil {
				return err
			}
		}
		return nil
	}

	for i, step := range query.Steps {
		// Captures determine each program's slot domains before its output
		// is refreshed. Calls, rather than the step directory, own that order.
		if query.Correlation != nil && query.Correlation.StepOwners[i] != 0 {
			continue
		}
		if err := refreshNode(step); err != nil {
			return false, err
		}
	}
	return specialized, nil
}

func runtimeParamHasExplicitType(value any) bool {
	param, ok := AsParamValue(value)
	return ok && param.HasRuntimeType
}

// XXX: Any code relying on Name in ColRef, except for "explain", is bad design and practically buggy.
func (builder *QueryBuilder) addNameByColRef(tag int32, tableDef *plan.TableDef) {
	for i, col := range tableDef.Cols {
		builder.nameByColRef[[2]int32{tag, int32(i)}] = tableDef.Name + "." + col.Name
	}
}

func GetRowSizeFromTableDef(tableDef *TableDef, ignoreHiddenKey bool) float64 {
	// Column widths are protocol capacities and may use MaxLongTextLen
	// (math.MaxInt32). Accumulate in float64 and cap the planner estimate so
	// adding an ordinary column cannot wrap the old int32 accumulator negative.
	const maxPlanningRowSize = float64(math.MaxInt32)
	size := float64(0)
	for _, col := range tableDef.Cols {
		if col.Hidden && ignoreHiddenKey {
			continue
		}
		if col.Typ.Width > 0 {
			size += float64(col.Typ.Width)
		} else {
			typ := types.T(col.Typ.Id).ToType()
			if typ.Width > 0 {
				size += float64(typ.Width)
			} else {
				size += float64(typ.Size)
			}
		}
		if size >= maxPlanningRowSize {
			return maxPlanningRowSize
		}
	}
	return size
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
			return true, nil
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
				// CAST target types are structural metadata, not runtime values.
				// Keep them intact when only some arguments can fold; a wholly
				// constant CAST remains foldable through the allCanFold path above.
				if _, isTargetType := fn.Args[i].Expr.(*plan.Expr_T); isTargetType {
					continue
				}
				original := fn.Args[i]
				folded, foldErr := ConstantFold(batch.EmptyForConstFoldBatch, original, proc, false, true)
				if foldErr != nil {
					return false, foldErr
				}
				if original.GetCandidateFilter() {
					folded.CandidateFilter = true
				}
				fn.Args[i] = folded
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
					AuxId:           fn.Args[i].AuxId,
					CandidateFilter: fn.Args[i].CandidateFilter,
					Ndv:             fn.Args[i].Ndv,
					Selectivity:     fn.Args[i].Selectivity,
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
				if err := vec.InplaceSortAndCompact(proc.Mp()); err != nil {
					return err
				}
			}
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
			// Timestamp functions can choose their result precision at execution
			// time (for example NOW(?) uses the bound FSP). Storage comparisons
			// must use the same precision as the row executor for this value.
			if types.T(expr.Typ.Id) == types.T_timestamp && vec.GetType().Oid == types.T_timestamp {
				expr.Typ.Scale = vec.GetType().Scale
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

	case types.T_bf16:
		ret = types.EncodeFixed(vector.MustFixedColNoTypeCheck[types.BF16](vec)[row])
	case types.T_float16:
		ret = types.EncodeFixed(vector.MustFixedColNoTypeCheck[types.Float16](vec)[row])
	case types.T_float8:
		ret = types.EncodeFixed(vector.MustFixedColNoTypeCheck[types.Float8](vec)[row])
	case types.T_float4:
		ret = types.EncodeFixed(vector.MustFixedColNoTypeCheck[types.Float4](vec)[row])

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
		if vec.GetType().Oid.IsRune() {
			// a RuneX value is its fixed-width code points, as stored
			ret = bytes.Clone(vec.GetRawBytesAt(int(row)))
			return
		}
		can = false
	}

	return
}

// DbNameOfObjRef return subscription name of ObjectRef if exists, to avoid the mismatching of account id and db name
func DbNameOfObjRef(objRef *ObjectRef) string {
	if objRef.SubscriptionName == "" {
		return objRef.SchemaName
	}
	return objRef.SubscriptionName
}
func doResolveTimeStampInLocation(timeStamp string, loc *time.Location) (ts int64, err error) {
	const timestampWithOffsetLayout = "2006-01-02 15:04:05.999999999 -07:00"
	if t, offsetErr := time.Parse(timestampWithOffsetLayout, timeStamp); offsetErr == nil {
		return checkedUnixNano(t, timeStamp)
	}
	if loc == nil {
		loc = time.Local
	}
	if len(timeStamp) == 0 {
		return 0, moerr.NewInvalidInputNoCtx("timestamp is empty")
	}
	t, err := time.ParseInLocation("2006-01-02 15:04:05", timeStamp, loc)
	if err != nil {
		return 0, moerr.NewInvalidInputNoCtxf("invalid timestamp format: %s", timeStamp)
	}
	return checkedUnixNano(t, timeStamp)
}

// ParseTimeTravelTimestamp parses TIMESTAMP hints and PITR restore literals.
// Only unqualified inputs use the caller's default location. Recovery windows
// also emit offsets separated by a space during a repeated DST hour.
func ParseTimeTravelTimestamp(input string, loc *time.Location) (int64, error) {
	if loc == nil {
		loc = time.Local
	}
	layout := "2006-01-02 15:04:05"
	if i := strings.LastIndexAny(input, "+-Z"); i > 10 {
		if input[i-1] == ' ' {
			layout += " "
		}
		layout += "Z07:00"
		// time.Parse accepts hour 24 and minute 60, normalizing malformed offsets.
		if zone := input[i:]; len(zone) == 6 && (zone[1:3] > "23" || zone[4:] > "59") {
			return 0, moerr.NewInvalidInputNoCtxf("invalid timestamp offset: %s", zone)
		}
	}
	t, err := time.ParseInLocation(layout, input, loc)
	if err != nil {
		return 0, err
	}
	return checkedUnixNano(t, input)
}

func checkedUnixNano(t time.Time, input string) (int64, error) {
	if t.Before(time.Unix(0, math.MinInt64)) || t.After(time.Unix(0, math.MaxInt64)) {
		return 0, moerr.NewInternalErrorNoCtxf("input timestamp %q is outside the range representable by UnixNano", input)
	}
	return t.UnixNano(), nil
}

func onlyHasHiddenPrimaryKey(tableDef *TableDef) bool {
	if tableDef == nil {
		return false
	}
	pk := tableDef.GetPkey()
	return pk != nil && pk.GetPkeyColName() == catalog.FakePrimaryKeyColName
}

// isExecutionConstantExpr reports whether an expression is a value that is unknown at
// plan time but CONSTANT for the whole execution: a prepared parameter marker,
// optionally wrapped in monotone casts (`CAST(? AS DOUBLE)`).
//
// The distinction that matters is against a per-ROW expression such as a column
// reference. Both are "not a literal", but only this kind can be constant-folded once
// before a scan and used as a fixed bound; a column reference varies per row and must
// stay a residual filter. Optimizer rules that want to admit `?` where they previously
// demanded a literal should test this, never merely `GetLit() == nil`.
//
// EVERY argument of a wrapper is checked, not only the first. Some wrappers have a
// value-affecting second argument -- `round(?, digits)` -- so `round(?, per_row_col)`
// is a different value on every row even though argument 0 is a parameter. Following
// argument 0 alone reports that as constant, and the bound is then peeled into one
// scan-wide range that cannot be folded, failing the read.
//
// The expression must also actually CONTAIN a parameter: an all-literal expression is
// handled by the literal path, and reporting it here would route it down the runtime
// branch instead.
func isExecutionConstantExpr(expr *plan.Expr) bool {
	constant, hasParam := execConstantExpr(expr, 0)
	return constant && hasParam
}

// execConstantExpr returns whether expr is constant for the execution, and whether it
// contains a parameter marker at all.
func execConstantExpr(expr *plan.Expr, depth int) (constant, hasParam bool) {
	if expr == nil || depth > 8 {
		return false, false
	}
	if expr.GetP() != nil {
		return true, true
	}
	if lit := expr.GetLit(); lit != nil {
		return true, false // fixed for the execution, but not a parameter
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil || len(fn.Args) == 0 {
		return false, false
	}
	switch fn.Func.ObjName {
	case "cast":
		// Argument 1 is the TARGET TYPE, not a value, so only argument 0 carries data.
		return execConstantExpr(fn.Args[0], depth+1)
	case "round", "floor", "ceil":
		// Every argument here is a value, and every one of them affects the result:
		// round(x, digits) moves with digits. Checking argument 0 alone would accept
		// round(?, per_row_col).
		for _, arg := range fn.Args {
			argConst, argParam := execConstantExpr(arg, depth+1)
			if !argConst {
				return false, false
			}
			hasParam = hasParam || argParam
		}
		return true, hasParam
	default:
		// An unlisted function may have any arity or any per-row argument; refuse
		// rather than guess which of its arguments are value-affecting.
		return false, false
	}
}
