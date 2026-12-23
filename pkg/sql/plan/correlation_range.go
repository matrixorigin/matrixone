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
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// The scalar rewrite must be able to restore every missing group.
func canRestoreAggregateResults(aggregates []*plan.Expr) bool {
	for _, agg := range aggregates {
		fn := agg.GetF()
		if fn == nil || fn.Func == nil ||
			aggexec.TraitsOf(fn.Func.Obj&function.DistinctMask).EmptyResult == aggexec.EmptyResultUnsupported {
			return false
		}
	}
	return true
}

// Pull-up can evaluate a whole group before the outer row asks for it.
// Check the expressions feeding and consuming the aggregate as well as the
// operation itself. A total MIN, for example, does not make ABS(MIN(x)) total.
func (builder *QueryBuilder) aggregateEvaluationIsTotal(n *plan.Node) bool {
	if len(n.WinSpecList) != 0 {
		return false
	}
	valueTotal := func(expr *plan.Expr) bool {
		return builder.existentialValueIsTotal(expr, nil) || localCTEWidenedAbsIsTotal(expr)
	}
	for _, list := range [][]*plan.Expr{n.ProjectList, n.GroupBy} {
		for _, expr := range list {
			if !valueTotal(expr) {
				return false
			}
		}
	}
	for _, list := range [][]*plan.Expr{n.FilterList, n.OnList} {
		for _, expr := range list {
			if !builder.aggregatePredicateIsTotal(correlationProofExpr(expr)) {
				return false
			}
		}
	}
	for _, order := range n.OrderBy {
		if !valueTotal(order.Expr) {
			return false
		}
	}
	for _, agg := range n.AggList {
		fn := agg.GetF()
		if fn == nil || fn.Func == nil ||
			(!aggregateOperationIsTotal(fn.Func.Obj&function.DistinctMask, fn.Args) && !builder.groupedMeasureTotalSum(agg)) {
			return false
		}
		for _, arg := range fn.Args {
			if !valueTotal(arg) {
				return false
			}
		}
	}
	return true
}

func (builder *QueryBuilder) aggregatePredicateIsTotal(expr *plan.Expr) bool {
	// Null-safe equality has the same non-NULL operand domain as equality.
	if fn := expr.GetF(); fn != nil && fn.Func != nil && fn.Func.ObjName == "<=>" {
		return len(fn.Args) == 2 && fn.Args[0].Typ.Id == fn.Args[1].Typ.Id &&
			isTruncationSafeComparison(function.EQUAL, fn.Args)
	}
	return builder.existentialPredicateIsTotal(expr, nil) || localCTEGuardedPredicateSafe(expr)
}

// prepareCorrelatedAggregate returns true when the original relation must
// run in its invocation. Otherwise pull-up is safe, possibly after grouping
// the matching input by outer row identity.
func (builder *QueryBuilder) prepareCorrelatedAggregate(outerID int32, sub *plan.SubqueryRef, ctx *BindContext, guarded bool) bool {
	inner := builder.ctxByNode[sub.NodeId]
	scalar := sub.Typ == plan.SubqueryRef_SCALAR
	if inner == nil || (scalar && !inner.scalarizedQuantifier) || (!scalar && sub.Child == nil) {
		return false
	}

	// Follow only the child edges used by pullupCorrelatedPredicates. A
	// predicate above an independent aggregate does not cross that aggregate.
	var crossed *plan.Node
	var split, hasAggregate, correlatedAbove bool
	total := true
	var visit func(int32, *plan.Node, bool) bool
	visit = func(id int32, agg *plan.Node, paginated bool) bool {
		n := builder.qry.Nodes[id]
		paginated = paginated || n.Limit != nil || n.Offset != nil
		input := agg != nil
		if n.NodeType == plan.Node_AGG {
			agg = n
			hasAggregate = true
		}
		if n.NodeType == plan.Node_FILTER {
			for _, pred := range n.FilterList {
				if !hasCorrCol(pred) {
					continue
				}
				if agg == nil {
					correlatedAbove = true
					continue
				}
				if crossed != nil && crossed != agg {
					return true
				}
				crossed = agg
				if !collectCorrelatedPaginationPartitionKeys(pred, nil) &&
					(paginated || !predicateUsesGroupKeys(pred, agg.GroupBy)) {
					split = true
				}
			}
		}
		for _, child := range n.Children {
			if visit(child, agg, paginated) {
				return true
			}
		}
		if (crossed == nil && !correlatedAbove) || !hasAggregate {
			return false
		}
		// Only the scalar result is restored after the join. Extra
		// projections such as ORDER BY keys still run inside.
		if scalar && id == sub.NodeId && n.NodeType == plan.Node_PROJECT && len(n.ProjectList) == 1 {
			return false
		}
		// Filters below the aggregate can be pushed below a domain join.
		// Restricting group keys cannot protect a throwing input filter.
		if input {
			// A second aggregate is independent only if no predicate
			// was pulled through it on the way to the enclosing group.
			return n == crossed || !builder.aggregateEvaluationIsTotal(n)
		}
		total = total && builder.aggregateEvaluationIsTotal(n)
		return false
	}
	if visit(sub.NodeId, nil, false) {
		return true
	}
	if !hasAggregate || (crossed == nil && !correlatedAbove) {
		return false
	}
	// MARK evaluates the bound comparison, including implicit casts.
	if !scalar && total {
		comparison, err := builder.quantifiedMarkComparison(sub, inner, DeepCopyExpr(sub.Child))
		total = err == nil && builder.aggregatePredicateIsTotal(comparison)
	}
	if crossed == nil {
		return !total
	}
	if IsSortRollupOption(crossed.ExtraOptions) || hasInactiveGroupingColumn(crossed.GroupingFlag) ||
		builder.planSubtreeContainsVolatile(sub.NodeId, nil) {
		return true
	}

	// Adding keys to an implicit group loses its empty-input row. Missing
	// groups are valid only if HAVING already rejects that row.
	ownsGroup := len(crossed.BindingTags) == 2 && crossed.BindingTags[1] == inner.aggregateTag
	if !scalar && len(crossed.GroupBy) == 0 {
		if !inner.hasHaving || !ownsGroup {
			return true
		}
		empty := builder.aggregateSpineOriginalEmpty(sub.NodeId, inner)
		if empty == nil || empty.mayBePresent || empty.unknownFilter {
			return true
		}
	}
	if total && (scalar || !split) {
		return false
	}

	// Group only actual matches when a range splits groups or evaluating
	// an unmatched group could throw. Reuse the local CTE input so only
	// the identity equality crosses GROUP BY.
	if guarded || correlatedAbove || !ownsGroup || builder.qry.StmtType != plan.Query_SELECT ||
		len(crossed.Children) != 1 || len(builder.localCTERoots) != 0 {
		return true
	}
	input := crossed.Children[0]
	domain := builder.newLocalCTEDomain(outerID, ctx, sub.Typ, guarded)
	domain.collect(input)
	if domain.admit() != nil {
		return true
	}
	if !split && domain.restrictAggregateKeys(input) {
		return false
	}
	crossed.Children[0] = domain.lower(input)
	return false
}

// An equality partition can be aggregated once for all matching outer rows.
// Filter it by the outer domain without multiplying rows by the number of
// occurrences. Normal pull-up still owns the original correlation predicate.
func (d *localCTEDomain) restrictAggregateKeys(input int32) bool {
	b := d.builder
	n := b.qry.Nodes[input]
	if n.NodeType != plan.Node_FILTER || len(n.Children) != 1 ||
		b.qry.Nodes[n.Children[0]].NodeType != plan.Node_TABLE_SCAN {
		return false
	}
	var on []*plan.Expr
	for _, pred := range n.FilterList {
		if hasCorrCol(pred) {
			if !collectCorrelatedPaginationPartitionKeys(pred, nil) {
				return false
			}
			on = append(on, DeepCopyExpr(pred))
		}
	}
	if len(on) == 0 {
		return false
	}
	domain, values := d.cloneDomain()
	semi := &plan.Node{NodeType: plan.Node_JOIN, JoinType: plan.Node_SEMI,
		Children: []int32{n.Children[0], domain}, OnList: on, SpillMem: b.joinSpillMem}
	d.replace(semi, values)
	n.Children[0] = b.appendNode(semi, b.ctxByNode[input])
	return true
}

// A filter on original group keys can only keep or remove whole groups.
func predicateUsesGroupKeys(pred *plan.Expr, keys []*plan.Expr) bool {
	covered := true
	_ = plan.VisitExprTree(pred, func(e *plan.Expr) error {
		if col := e.GetCol(); col != nil {
			for _, key := range keys {
				if k := key.GetCol(); k != nil && col.RelPos == k.RelPos && col.ColPos == k.ColPos {
					return nil
				}
			}
			covered = false
		}
		return nil
	})
	return covered
}

// rangeGroupPositions drops undemanded payload columns only for synthetic
// reaggregation. Each outer occurrence has a native row identity, so removing
// the payload cannot merge duplicates. Compute positions before the join adds
// demand for its own predicate columns.
//
// The same identity determines every column that stays, so the aggregate
// hashes only the row ID: the payload, which can hold long strings, is carried
// but not hashed and compared.
func (builder *QueryBuilder) rangeGroupPositions(n *plan.Node, refs map[[2]int32]int) ([]int32, int32) {
	size := int32(len(n.GroupBy))
	aliases, synthetic := builder.scalarReaggAliases[n.NodeId]
	if !synthetic || len(n.GroupingFlag) != 0 || len(n.PhysicalEqualityKeyList) != 0 {
		return nil, size
	}
	marker := builder.findPreservedOuterRowIDColRef(n.NodeId)
	if marker == nil {
		return nil, size
	}
	if col := marker.GetCol(); col.RelPos != n.BindingTags[0] {
		// Over a CTE the row ID keeps the binding of its scan, at the same
		// position in the group key. It still identifies the group, but the
		// aliases do not follow that binding, so no column is dropped.
		if col.ColPos >= 0 && col.ColPos < size && n.GroupBy[col.ColPos].GetCol() != nil &&
			n.GroupBy[col.ColPos].GetCol().RelPos == col.RelPos && n.GroupBy[col.ColPos].GetCol().ColPos == col.ColPos &&
			!fixedWidthHashKey(n) {
			hashOnRowID(n, col.ColPos, size)
		}
		return nil, size
	}
	positions := make([]int32, size)
	positions[marker.GetCol().ColPos] = 1
	for _, alias := range aliases {
		if alias.groupPos < 0 || alias.groupPos >= size {
			return nil, size
		}
		if refs[alias.ref] > 0 {
			positions[alias.groupPos] = 1
		}
	}
	// The distribution pass has already picked its key. Keep the same
	// column and translate its ordinal, just like the physical hash keys.
	for _, pos := range n.GroupByHashKey {
		if pos < 0 || pos >= size {
			return nil, size
		}
		positions[pos] = 1
	}
	hash := n.GetStats().GetHashmapStats()
	if hash.GetShuffle() {
		if hash.ShuffleColIdx < 0 || hash.ShuffleColIdx >= size {
			return nil, size
		}
		positions[hash.ShuffleColIdx] = 1
	}
	var next int32
	for i, g := range n.GroupBy {
		if positions[i] == 0 && refs[[2]int32{n.BindingTags[0], int32(i)}] == 0 && g.GetCol() != nil {
			positions[i] = -1
			continue
		}
		positions[i] = next
		next++
	}
	rowID, keepKey := positions[marker.GetCol().ColPos], fixedWidthHashKey(n)
	if !keepKey {
		hashOnRowID(n, rowID, next)
	}
	if next == size {
		return nil, size
	}
	if keepKey {
		if int32(len(n.GroupByHashKey)) == next {
			n.GroupByHashKey = nil // All remaining columns are keys.
		}
		for i, pos := range n.GroupByHashKey {
			n.GroupByHashKey[i] = positions[pos]
		}
	}
	if hash.GetShuffle() {
		hash.ShuffleColIdx = positions[hash.ShuffleColIdx]
	}
	return positions, next
}

// fixedWidthHashKey reports whether a hash key chosen before, by the
// distribution pass or from a primary key, has only fixed-width columns. Such a
// key, for example an integer primary key, hashes as fast as the row ID or
// faster, so it stays. Without one, every group column is hashed, the row ID
// among them.
func fixedWidthHashKey(n *plan.Node) bool {
	if len(n.GroupByHashKey) == 0 {
		return false
	}
	for _, pos := range n.GroupByHashKey {
		if pos < 0 || int(pos) >= len(n.GroupBy) || !types.T(n.GroupBy[pos].Typ.Id).IsFixedLen() {
			return false
		}
	}
	return true
}

// hashOnRowID makes the row ID at position rowID the only hash key of a
// synthetic reaggregation that keeps count group columns, unless it is the only
// one. The row ID determines every other group column, a hash key chosen before
// included.
func hashOnRowID(n *plan.Node, rowID, count int32) {
	n.GroupByHashKey = nil
	if count > 1 {
		n.GroupByHashKey = []int32{rowID}
	}
}

// existentialAggregateNeedsDependent checks the filter-to-root paths used by
// pull-up. Splitting an ordinary group preserves existence when nothing above
// it can inspect its values or count its rows. Otherwise, pull-up needs an
// equality partition that preserves each group. An empty-input group must be
// evaluated for each invocation even when its correlation uses equality.
// Sharing the subquery also changes how often its volatile expressions run
// after the correlated conjunct is pulled up.
func (builder *QueryBuilder) existentialAggregateNeedsDependent(sub *plan.SubqueryRef) bool {
	if sub.Typ != plan.SubqueryRef_EXISTS && sub.Typ != plan.SubqueryRef_NOT_EXISTS {
		return false
	}

	type aggregateBoundary uint8
	const (
		noAggregate aggregateBoundary = iota
		unobservedGroup
		groupedAggregate
		invocationAggregate
	)
	type path struct {
		id              int32
		boundary        aggregateBoundary
		observesGroups  bool
		needsPagination bool
	}
	seen := make(map[path]bool)
	var crossesAggregate bool
	var visit func(path) bool
	visit = func(p path) bool {
		if seen[p] {
			return false
		}
		seen[p] = true
		n := builder.qry.Nodes[p.id]
		if n.Offset != nil {
			offset, literal := getLiteralUint64(n.Offset)
			p.needsPagination = p.needsPagination || !literal || offset != 0
		}
		if n.Limit != nil {
			_, literal := getLiteralUint64(n.Limit)
			p.needsPagination = p.needsPagination || !literal || n.RankOption != nil
		}
		p.observesGroups = p.observesGroups || len(n.FilterList) != 0
		switch n.NodeType {
		case plan.Node_PROJECT, plan.Node_SORT:
		case plan.Node_AGG:
			switch {
			case p.boundary == invocationAggregate, p.needsPagination, len(n.GroupBy) == 0,
				IsSortRollupOption(n.ExtraOptions), hasInactiveGroupingColumn(n.GroupingFlag):
				p.boundary = invocationAggregate
			case p.observesGroups:
				p.boundary = groupedAggregate
			default:
				p.boundary = unobservedGroup
			}
			// A lower aggregate's rows are inputs to this one.
			p.observesGroups = true
		case plan.Node_FILTER:
			if p.boundary != noAggregate {
				for _, pred := range n.FilterList {
					if !hasCorrCol(pred) {
						continue
					}
					if p.boundary == invocationAggregate || containsVolatileFunction(pred) ||
						p.boundary == groupedAggregate && !collectCorrelatedPaginationPartitionKeys(pred, nil) {
						return true
					}
					crossesAggregate = true
				}
			}
		default:
			p.observesGroups = true
		}
		for _, child := range n.Children {
			next := p
			next.id = child
			if visit(next) {
				return true
			}
		}
		return false
	}
	if visit(path{id: sub.NodeId}) {
		return true
	}
	if !crossesAggregate {
		return false
	}

	// Pull-up can share HAVING and other consumers above the aggregate.
	// Inspect them once, after every crossing has passed the grouping checks.
	owner := builder.ctxByNode[sub.NodeId].queryBlockOwner
	if owner == nil {
		return builder.planSubtreeContainsVolatile(sub.NodeId, nil)
	}
	demand := &existenceDemand{owner: owner}
	if builder.planSubtreeContainsVolatile(sub.NodeId, demand) {
		return true
	}

	// Only the join path relies on ordinary column pruning. Preserve the
	// discarded slots until it can compact AggList and remap HAVING together.
	if len(demand.discarded) > 0 {
		if builder.discardedExistenceAggs == nil {
			builder.discardedExistenceAggs = make(map[[2]int32]bool)
		}
		for _, ref := range demand.discarded {
			builder.discardedExistenceAggs[ref] = true
		}
	}
	return false
}

// For one-level candidates not claimed by the existing deep/dependent routing,
// select complete relation execution before pull-up can split aggregate groups
// or remove filters. A range predicate above an independent aggregate does not
// cross that aggregate and must not change its existing scalar join route.
func (builder *QueryBuilder) rangeScalarNeedsDependent(outerID int32, sub *plan.SubqueryRef, ctx *BindContext, guarded bool) bool {
	if sub.Typ != plan.SubqueryRef_SCALAR {
		return false
	}
	type shape struct{ predicate, aggregate, pagination bool }
	// Most scalar subqueries do not need pagination provenance. Collect the
	// relevant nodes in the existing walk and resolve references only afterwards.
	var orderedPagination, dynamicPagination []*plan.Node
	seen := make(map[int32]shape)
	var visit func(int32) shape
	visit = func(id int32) shape {
		if s, ok := seen[id]; ok {
			return s
		}
		if id < 0 || int(id) >= len(builder.qry.Nodes) || builder.qry.Nodes[id] == nil {
			return shape{pagination: true} // The dependent validator owns invalid references.
		}
		seen[id] = shape{} // Recursive source edges are not additional lexical predicates.
		n := builder.qry.Nodes[id]
		var s shape
		merge := func(child shape) {
			s.predicate = s.predicate || child.predicate
			s.aggregate = s.aggregate || child.aggregate
			s.pagination = s.pagination || child.pagination
		}
		for _, child := range n.Children {
			merge(visit(child))
		}
		for _, step := range n.SourceStep {
			if step < 0 || int(step) >= len(builder.qry.Steps) {
				s.pagination = true
			} else {
				merge(visit(builder.qry.Steps[step]))
			}
		}
		if n.NodeType == plan.Node_AGG && s.predicate {
			s.aggregate = true
		}
		for _, predicates := range [][]*plan.Expr{n.FilterList, n.OnList} {
			_, equality := correlatedPaginationPartitionKeys(predicates)
			s.predicate = s.predicate || !equality
		}
		hasPagination := n.Limit != nil || n.Offset != nil
		if s.predicate && (hasPagination || n.RankOption != nil) {
			s.pagination = true
		}
		if hasPagination && n.RankOption == nil {
			dynamic := false
			if n.Limit != nil {
				_, literal := getLiteralUint64(n.Limit)
				dynamic = !literal
			}
			if n.Offset != nil {
				_, literal := getLiteralUint64(n.Offset)
				dynamic = dynamic || !literal
			}
			if dynamic {
				dynamicPagination = append(dynamicPagination, n)
			}
			if len(n.OrderBy) != 0 {
				orderedPagination = append(orderedPagination, n)
			}
		}
		seen[id] = s
		return s
	}
	s := visit(sub.NodeId)
	if len(dynamicPagination) != 0 || len(orderedPagination) != 0 {
		// Binding tags are unique within a query. Cache resolved projections,
		// but not misses: a tag absent from one input may exist in another.
		resolved := make(map[[2]int32]bool)
		resolving := make(map[[2]int32]bool)
		cycles := 0
		var hasOuterRef func(*plan.Expr, []int32) bool
		hasOuterRef = func(root *plan.Expr, inputs []int32) bool {
			found := false
			_ = plan.VisitExprTree(root, func(expr *plan.Expr) error {
				if expr.GetCorr() != nil {
					found = true
					return nil
				}
				col := expr.GetCol()
				if col == nil {
					return nil
				}
				for _, binding := range ctx.bindings {
					if col.RelPos == binding.tag {
						found = true
						return nil
					}
				}
				key := [2]int32{col.RelPos, col.ColPos}
				if outer, ok := resolved[key]; ok {
					found = found || outer
					return nil
				}
				if resolving[key] {
					cycles++
					return nil
				}
				projected, children, ok := builder.findProjectedExpr(inputs, col)
				if !ok {
					return nil
				}
				before := cycles
				resolving[key] = true
				outer := hasOuterRef(projected, children)
				delete(resolving, key)
				// A negative result through a cycle is not a complete proof.
				if outer || cycles == before {
					resolved[key] = outer
				}
				found = found || outer
				return nil
			})
			return found
		}
		for _, pagination := range dynamicPagination {
			boundarySeen := make(map[int32]bool)
			var boundaryHasOuterRef func(int32) bool
			boundaryHasOuterRef = func(id int32) bool {
				if boundarySeen[id] {
					return false
				}
				boundarySeen[id] = true
				n := builder.qry.Nodes[id]
				hasOuter := false
				_ = plan.VisitExpressionsInOwner(n, func(expr *plan.Expr) error {
					if hasOuterRef(expr, n.Children) {
						hasOuter = true
					}
					return nil
				})
				if hasOuter {
					return true
				}
				for _, child := range n.Children {
					if boundaryHasOuterRef(child) {
						return true
					}
				}
				for _, step := range n.SourceStep {
					if step >= 0 && int(step) < len(builder.qry.Steps) &&
						boundaryHasOuterRef(builder.qry.Steps[step]) {
						return true
					}
				}
				return false
			}
			if boundaryHasOuterRef(pagination.NodeId) {
				return true
			}
		}
		for _, n := range orderedPagination {
			for _, order := range n.OrderBy {
				if order != nil && hasOuterRef(order.Expr, []int32{sub.NodeId}) {
					return true
				}
			}
		}
	}
	if s.pagination && !s.aggregate {
		// Projection-owned correlation has its own normalization, including
		// MARK joins and bounded per-outer-row pagination. Preserve that
		// route and its independent admission boundaries.
		for _, expr := range builder.ctxByNode[sub.NodeId].projects {
			if hasCorrCol(expr) {
				return false
			}
		}
	}
	return s.pagination || s.aggregate && !builder.canReaggregateRangeScalar(outerID, sub, ctx, guarded)
}

// This proof inspects the original relation, not a speculative rewritten copy.
// Identity and aggregate-input admission are shared with the legacy rewrite.
func (builder *QueryBuilder) canReaggregateRangeScalar(outerID int32, sub *plan.SubqueryRef, ctx *BindContext, guarded bool) bool {
	// Flattening a subquery in the comparison operand composes the outer
	// relation after this proof. Keep both operands in their demand stage.
	if sub.Child != nil && hasSubquery(sub.Child) {
		return false
	}
	var spine []*plan.Node
	id := sub.NodeId
	for range len(builder.qry.Nodes) {
		n := builder.qry.Nodes[id]
		if len(n.Children) != 1 || n.Limit != nil || n.Offset != nil || n.RankOption != nil ||
			len(n.FilterList) != 0 || len(n.OrderBy) != 0 {
			return false
		}
		spine = append(spine, n)
		if n.NodeType == plan.Node_AGG {
			if len(n.GroupBy) != 0 || len(n.BindingTags) != 2 {
				return false
			}
			break
		}
		if n.NodeType != plan.Node_PROJECT || len(n.BindingTags) != 1 {
			return false
		}
		id = n.Children[0]
	}
	subCtx := builder.ctxByNode[sub.NodeId]
	wrapped := len(subCtx.aggregates) == 0
	path := scalarAggregateProjectionFromSpine(spine, 0)
	if path == nil {
		// A direct aggregate-result expression can stay above the existing
		// reaggregation. Do not hoist aggregate work out of a demand guard,
		// or extend this proof to wrapped/row-valued relations.
		if guarded || wrapped || sub.Child != nil || len(spine) != 2 ||
			len(spine[0].ProjectList) == 0 || spine[1].NodeType != plan.Node_AGG ||
			!rangeScalarResultSupported(spine[0].ProjectList[0], spine[1].BindingTags[1], len(spine[1].AggList)) {
			return false
		}
		path = &scalarAggregateProjectionPath{aggNode: spine[1]}
	}
	if !wrapped && len(spine) > 2 || wrapped && sub.Child != nil {
		return false
	}
	if sub.Child != nil {
		for i := range subCtx.results {
			if scalarAggregateProjectionFromSpine(spine, int32(i)) == nil {
				return false
			}
		}
	}
	innerID := path.aggNode.Children[0]
	if builder.subtreeContainsAggregate(innerID) {
		return false
	}
	if _, _, err := builder.rangeScalarOuterSource(outerID, ctx, sub.Child != nil); err != nil {
		return false
	}
	marker, source, cols, err := builder.rangeScalarInnerSource(innerID)
	if err != nil {
		return false
	}
	aggregates := path.aggNode.AggList
	if wrapped {
		aggregates = aggregates[path.aggregatePos : path.aggregatePos+1]
		if !scalarWrappedAggregateArgIsNullOnNoMatch(aggregates[0]) {
			return false
		}
	}
	for _, agg := range aggregates {
		if !rangeScalarAggregateInputSupported(agg, marker.GetCol().RelPos, cols, source) {
			return false
		}
	}
	return true
}

// Result expressions may consume aggregate outputs, constants and parameters,
// but not other rows/scopes or demand/volatile effects. Require an aggregate
// reference so this does not become an independent expression-hoisting rule.
func rangeScalarResultSupported(expr *plan.Expr, tag int32, aggregates int) bool {
	if containsVolatileFunction(expr) {
		return false
	}
	found := false
	var visit func(*plan.Expr) bool
	visit = func(e *plan.Expr) bool {
		switch item := e.Expr.(type) {
		case *plan.Expr_Col:
			found = true
			return item.Col.RelPos == tag && item.Col.ColPos >= 0 && int(item.Col.ColPos) < aggregates
		case *plan.Expr_F:
			for _, arg := range item.F.Args {
				if !visit(arg) {
					return false
				}
			}
			return true
		case *plan.Expr_Lit, *plan.Expr_P, *plan.Expr_T:
			return true
		default:
			return false
		}
	}
	return visit(expr) && found
}

// The single visible binding must still denote individual outer rows. Staging
// CTE identity forwarding is read-only; only the admitted rewrite publishes it.
func (builder *QueryBuilder) rangeScalarOuterSource(nodeID int32, ctx *BindContext, rowComparison bool) (*scalarCTERowSource, []scalarOuterOutput, error) {
	if len(ctx.bindings) != 1 {
		return nil, nil, moerr.NewNYI(builder.GetContext(),
			"aggregation with non equal predicate in scalar subquery referencing multiple outer tables will be supported in future version")
	}
	binding := ctx.bindings[0]
	if rowComparison && builder.findReachableRowIDColRef(nodeID) == nil {
		return nil, nil, moerr.NewNYI(builder.GetContext(),
			"non-equality correlated aggregate with outer composition cannot be safely decorrelated")
	}
	marker := builder.findPreservedOuterRowIDColRef(nodeID)
	var source *scalarCTERowSource
	if marker == nil || marker.GetCol() == nil || marker.GetCol().RelPos != binding.tag ||
		marker.GetCol().ColPos < 0 || int(marker.GetCol().ColPos) >= len(binding.cols) ||
		int(marker.GetCol().ColPos) >= len(binding.colIsHidden) || !binding.colIsHidden[marker.GetCol().ColPos] {
		source = builder.analyzeScalarCTERowSource(binding.nodeId, len(binding.cols))
		if source == nil || source.marker.GetCol().RelPos != binding.tag || !builder.preservesScalarCTEIdentity(nodeID, source) {
			return nil, nil, moerr.NewNYI(builder.GetContext(),
				"non-equality correlated aggregate with outer composition cannot be safely decorrelated")
		}
	}
	outputs, ok := builder.collectScalarOuterOutputs(nodeID, binding.tag, int32(len(binding.cols)), ctx)
	if !ok {
		return nil, nil, moerr.NewNYI(builder.GetContext(),
			"correlated aggregate on an outer input without preserved row columns")
	}
	return source, outputs, nil
}

func (builder *QueryBuilder) rangeScalarInnerSource(innerID int32) (*plan.Expr, *scalarCTERowSource, int, error) {
	marker := builder.findReachableRowIDColRef(innerID)
	var source *scalarCTERowSource
	var cols int
	if marker == nil {
		source = builder.analyzeScalarCTERowSource(innerID, -1)
		if source != nil {
			marker = DeepCopyExpr(source.marker)
			cols = len(source.columns)
		}
	} else {
		id := innerID
		for builder.qry.Nodes[id].NodeType != plan.Node_TABLE_SCAN {
			id = builder.qry.Nodes[id].Children[0]
		}
		cols = len(builder.qry.Nodes[id].TableDef.Cols)
	}
	if cols == 0 {
		return nil, nil, 0, moerr.NewNYI(builder.GetContext(),
			"non-equality correlated aggregate requires an accessible inner row marker")
	}
	return marker, source, cols, nil
}

func rangeScalarAggregateInputSupported(agg *plan.Expr, markerTag int32, cols int, source *scalarCTERowSource) bool {
	f := agg.GetF()
	if f == nil || f.Func == nil {
		return false
	}
	fid, _ := function.DecodeOverloadID(f.Func.Obj & function.DistinctMask)
	switch fid {
	case function.STARCOUNT:
		return true
	case function.COUNT, function.SUM, function.MIN, function.MAX, function.AVG:
		if len(f.Args) != 1 {
			return false
		}
	case function.GROUP_CONCAT:
		if len(f.Args) == 0 {
			return false
		}
	default:
		return false
	}
	for _, arg := range f.Args {
		switch input := arg.Expr.(type) {
		case *plan.Expr_Col:
			if input.Col == nil || input.Col.RelPos != markerTag || input.Col.ColPos < 0 ||
				int(input.Col.ColPos) >= cols || source != nil && arg.Typ.Id != source.columns[input.Col.ColPos].Typ.Id {
				return false
			}
		case *plan.Expr_Lit:
		default:
			return false
		}
	}
	return true
}
