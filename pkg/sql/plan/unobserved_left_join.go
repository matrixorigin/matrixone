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

// A LEFT JOIN whose right side is unobserved emits every left row at least
// once and otherwise only repeats left tuples. Below a consumer that observes
// just the set of those tuples, the repetition is invisible, so the join can be
// removed without a uniqueness proof on the right side.

func leftJoinHashOnPK(node *plan.Node) bool {
	return node.Stats != nil && node.Stats.HashmapStats != nil && node.Stats.HashmapStats.HashOnPK
}

// duplicateInsensitiveChild returns the index of the child of node whose
// output multiplicity is unobservable, given that dupInsensitive holds for
// node's own output, or -1 if there is none.
func (builder *QueryBuilder) duplicateInsensitiveChild(node *plan.Node, dupInsensitive bool) int {
	if builder.isDuplicateInsensitiveAgg(node) {
		return 0
	}
	if !dupInsensitive || !duplicateTransparentNode(node) {
		return -1
	}
	switch node.NodeType {
	case plan.Node_PROJECT, plan.Node_FILTER:
		if len(node.Children) == 1 {
			return 0
		}
	case plan.Node_JOIN:
		// Duplicates in the preserved input only duplicate output rows; the
		// nullable input decides which rows exist and stays sensitive.
		if node.JoinType == plan.Node_LEFT && len(node.Children) == 2 {
			return 0
		}
	}
	return -1
}

// leftJoinOwnership reports whether a node has exactly one parent edge across
// all steps, with rootID standing for Steps[step]. The counts are built on
// first use only. Without a valid step, a rootID missing from Steps is added
// as an extra root, which can only overcount.
type leftJoinOwnership struct {
	builder *QueryBuilder
	rootID  int32
	step    int
	uses    map[int32]int
}

func (builder *QueryBuilder) newLeftJoinOwnership(rootID int32, step int) *leftJoinOwnership {
	return &leftJoinOwnership{builder: builder, rootID: rootID, step: step}
}

func (o *leftJoinOwnership) singleConsumer(id int32) bool {
	if o.uses == nil {
		roots := o.builder.qry.Steps
		switch {
		case len(roots) == 0:
			roots = []int32{o.rootID}
		case o.step >= 0 && o.step < len(roots):
			if roots[o.step] != o.rootID {
				// Earlier rewrites can replace the root before Steps is updated.
				roots = slices.Clone(roots)
				roots[o.step] = o.rootID
			}
		case !slices.Contains(roots, o.rootID):
			roots = append(slices.Clone(roots), o.rootID)
		}
		o.uses = o.builder.nodeUseCounts(roots)
	}
	return o.uses[id] == 1
}

// rewired records that a removed join's parent now reads kept directly. The
// removed join may still be read elsewhere, so kept gains an edge; no other
// count can rise. Never decrementing keeps the cache an upper bound, so a
// stale count can only reject.
func (o *leftJoinOwnership) rewired(kept int32) {
	if o.uses != nil {
		o.uses[kept]++
	}
}

// duplicateTransparentNode admits a row-wise operator that maps equal input
// tuples to equal output tuples. A volatile expression evaluated once per
// duplicate could create new distinct values, and a limit counts rows.
func duplicateTransparentNode(node *plan.Node) bool {
	if node.Limit != nil || node.Offset != nil || node.RankOption != nil ||
		node.FilterIsBarrier || node.IsEnd {
		return false
	}
	for _, list := range [][]*plan.Expr{node.ProjectList, node.FilterList, node.OnList} {
		for _, expr := range list {
			if ContainsVolatileFunction(expr) {
				return false
			}
		}
	}
	return true
}

// isDuplicateInsensitiveAgg accepts an Aggregate whose result depends only on
// the set of its input tuples: plain grouping (DISTINCT) and MIN/MAX.
func (builder *QueryBuilder) isDuplicateInsensitiveAgg(node *plan.Node) bool {
	if builder.qry.StmtType != plan.Query_SELECT || builder.isForUpdate {
		return false
	}
	if node.NodeType != plan.Node_AGG || len(node.Children) != 1 ||
		node.Limit != nil || node.Offset != nil || node.RankOption != nil ||
		len(node.GroupingFlag) != 0 || len(node.WinSpecList) != 0 ||
		node.ExtraOptions != "" || node.IsEnd {
		return false
	}
	for _, list := range [][]*plan.Expr{node.GroupBy, node.FilterList, node.ProjectList} {
		for _, expr := range list {
			if ContainsVolatileFunction(expr) {
				return false
			}
		}
	}
	for _, agg := range node.AggList {
		fn := agg.GetF()
		if fn == nil || fn.AggConfig != nil || !IsBuiltinFunction(fn, function.MIN, function.MAX) {
			return false
		}
		for _, arg := range fn.Args {
			if ContainsVolatileFunction(arg) {
				return false
			}
		}
	}
	return true
}

// unobservedLeftJoinIsEffectClosed proves that no longer evaluating the
// join's own expressions and its right subtree cannot hide an error or a
// diagnostic.
func (builder *QueryBuilder) unobservedLeftJoinIsEffectClosed(join *plan.Node) bool {
	if len(join.Children) != 2 || !countSortPrunableNodeIsEffectClosed(join) {
		return false
	}
	for _, expr := range join.ProjectList {
		if !isTruncationSafeRowExpr(expr) {
			return false
		}
	}
	for _, expr := range join.OnList {
		if !builder.leftJoinOnPredicateIsTotal(expr) {
			return false
		}
	}
	return builder.prunableSubtreeIsEffectClosed(join.Children[1])
}

// leftJoinOnPredicateIsTotal extends the shared predicate proofs with integer
// MOD by a constant divisor, the usual shape of a bucketing equi-join key.
func (builder *QueryBuilder) leftJoinOnPredicateIsTotal(expr *plan.Expr) bool {
	if isTruncationSafePredicateExpr(expr) || builder.existentialPredicateIsTotal(expr, nil) {
		return true
	}
	if expr == nil || types.T(expr.Typ.Id) != types.T_bool {
		return false
	}
	id, ok := totalOverloadID(expr)
	if !ok {
		return false
	}
	fn := expr.GetF()
	switch id {
	case function.AND:
		return len(fn.Args) == 2 && builder.leftJoinOnPredicateIsTotal(fn.Args[0]) &&
			builder.leftJoinOnPredicateIsTotal(fn.Args[1])
	case function.EQUAL, function.NOT_EQUAL, function.GREAT_THAN, function.GREAT_EQUAL,
		function.LESS_THAN, function.LESS_EQUAL:
		return len(fn.Args) == 2 && builder.leftJoinValueIsTotal(fn.Args[0]) &&
			builder.leftJoinValueIsTotal(fn.Args[1]) &&
			comparisonEvaluationIsTotal(id, fn.Args[0].Typ, fn.Args[1].Typ)
	default:
		return false
	}
}

func (builder *QueryBuilder) leftJoinValueIsTotal(expr *plan.Expr) bool {
	return builder.existentialValueIsTotal(expr, nil) || builder.integerModByConstantIsTotal(expr)
}

// integerModByConstantIsTotal admits integer MOD whose divisor is a fixed
// literal other than 0 (division-by-zero diagnostic) and -1 (signed minimum
// edge). Integer remainder by any other value cannot overflow or fail.
func (builder *QueryBuilder) integerModByConstantIsTotal(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	id, ok := totalOverloadID(expr)
	if !ok || id != function.MOD {
		return false
	}
	fn := expr.GetF()
	if len(fn.Args) != 2 || !modIntegerType(expr.Typ) ||
		!modIntegerType(fn.Args[0].Typ) || !modIntegerType(fn.Args[1].Typ) {
		return false
	}
	divisor := fn.Args[1]
	if divisor.AuxId < 0 {
		return false
	}
	value, ok := affineIntegerLiteralRange(divisor)
	if !ok || value.min != value.max || value.min == 0 || value.min == -1 {
		return false
	}
	return builder.leftJoinValueIsTotal(fn.Args[0])
}

func modIntegerType(typ plan.Type) bool {
	t := types.T(typ.Id)
	return t != types.T_bit && t.IsInteger()
}

// totalOverloadID returns the builtin id of a bound function call that can be
// folded and does not depend on the clock. It mirrors the overload checks of
// existentialPredicateIsTotal / existentialValueIsTotal and must stay in sync.
func totalOverloadID(expr *plan.Expr) (int32, bool) {
	fn := expr.GetF()
	if fn == nil || fn.Func == nil || fn.RoutineCall != nil {
		return 0, false
	}
	overload, ok := function.GetFunctionByIdWithoutError(fn.Func.Obj)
	if !ok || overload.CannotFold() || overload.IsRealTimeRelated() {
		return 0, false
	}
	id, _ := function.DecodeOverloadID(fn.Func.Obj)
	return id, true
}
