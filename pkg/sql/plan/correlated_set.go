// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"bytes"
	"slices"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

func isSetOperation(t plan.Node_NodeType) bool {
	switch t {
	case plan.Node_UNION, plan.Node_UNION_ALL, plan.Node_INTERSECT, plan.Node_INTERSECT_ALL, plan.Node_MINUS, plan.Node_MINUS_ALL:
		return true
	default:
		return false
	}
}

func (builder *QueryBuilder) subtreeContainsSet(root int32) bool {
	return builder.subtreeContains(root, func(node *plan.Node) bool {
		return isSetOperation(node.NodeType) || node.NodeType == plan.Node_DISTINCT
	})
}

func (builder *QueryBuilder) subtreeContains(root int32, match func(*plan.Node) bool) bool {
	seen := make(map[int32]struct{})
	var visit func(int32) bool
	visit = func(id int32) bool {
		if id < 0 || int(id) >= len(builder.qry.Nodes) {
			return false
		}
		if _, ok := seen[id]; ok {
			return false
		}
		seen[id] = struct{}{}
		node := builder.qry.Nodes[id]
		if node == nil {
			return false
		}
		if match(node) {
			return true
		}
		for _, child := range node.Children {
			if visit(child) {
				return true
			}
		}
		return false
	}
	return visit(root)
}

func correlatedSetNodeHasPullablePredicate(node *plan.Node) bool {
	if node.NodeType != plan.Node_FILTER {
		return false
	}
	for _, expr := range node.FilterList {
		if hasCorrCol(expr) {
			return true
		}
	}
	return false
}

func (builder *QueryBuilder) subtreeContainsCorrelation(root int32) bool {
	return builder.subtreeContains(root, correlatedSetNodeHasPullablePredicate)
}

// correlatedUnionExistenceInputs proves that EXISTS can be distributed over
// row-preserving UNION operands. Common keys can cross the set directly.
func (builder *QueryBuilder) correlatedUnionExistenceInputs(subID int32, kind plan.SubqueryRef_Type, allowDeep bool) (inputs []int32, preferMark, commonKeys bool) {
	return builder.correlatedExistenceInputs(subID, kind, unionExistence, allowDeep)
}

type correlatedExistenceProof struct {
	inputs                 []int32
	preferMark, commonKeys bool
}

type existenceMode uint8

const (
	unionExistence existenceMode = iota
	distinctExistence
	firstPageExistence
	unionAllCardinality
)

// The same totality proof also applies to a standalone DISTINCT, including a
// UNION whose identical inputs were folded to DISTINCT during binding.
func (builder *QueryBuilder) correlatedExistenceInputs(subID int32, kind plan.SubqueryRef_Type, mode existenceMode, allowDeep bool) (inputs []int32, preferMark, commonKeys bool) {
	if kind != plan.SubqueryRef_EXISTS && kind != plan.SubqueryRef_NOT_EXISTS {
		return nil, false, false
	}
	foundSet := false
	nonEquality := false
	singleHashKeys := true

	var collect func(int32) bool
	collect = func(id int32) bool {
		node := builder.qry.Nodes[id]
		// Cardinality is additive only for UNION ALL, including repeated arms.
		if mode == unionAllCardinality && (node.NodeType == plan.Node_UNION || node.NodeType == plan.Node_DISTINCT) {
			return false
		}
		if node.Limit != nil || node.Offset != nil || len(node.OrderBy) != 0 || node.RankOption != nil ||
			node.NotCacheable || len(node.SourceStep) != 0 {
			return false
		}
		for _, expr := range node.ProjectList {
			if hasCorrCol(expr) || !repeatableUnionExpr(expr) || (mode == unionAllCardinality && containsDynamicParam(expr)) ||
				(mysqlSpecialDisplayColumn(expr) == nil && !paginationExpressionSafeWithLiteralCasts(expr, true) && unionIntegerTextSource(expr) == nil) {
				return false
			}
		}
		switch node.NodeType {
		case plan.Node_UNION, plan.Node_UNION_ALL:
			if len(node.Children) != 2 {
				return false
			}
			foundSet = true
			first := len(inputs)
			if !collect(node.Children[0]) {
				return false
			}
			middle := len(inputs)
			if !collect(node.Children[1]) {
				return false
			}
			if mode != unionAllCardinality && middle == first+1 && len(inputs) == middle+1 &&
				builder.sameUnionExistenceInput(inputs[first], inputs[middle]) {
				inputs = inputs[:middle]
			}
		case plan.Node_DISTINCT:
			foundSet = foundSet || mode == distinctExistence
			return len(node.Children) == 1 && collect(node.Children[0])
		case plan.Node_PROJECT:
			return len(node.Children) == 1 && collect(node.Children[0])
		case plan.Node_FILTER:
			if len(node.Children) != 1 || !correlatedExistenceScan(builder.qry.Nodes[node.Children[0]]) {
				return false
			}
			filters := node.FilterList
			if mode == unionAllCardinality {
				filters = splitTotalCorrelatedConjunctions(filters)
			}
			keys := 0
			for _, expr := range filters {
				deep := !allCorrColsAtDepthOne(expr)
				if !correlatedSetExpressionSafe(expr) || (deep && (!allowDeep || exprHasColRef(expr))) {
					return false
				}
				if !hasCorrCol(expr) {
					continue
				}
				// A deep predicate gates just this arm. Only an exact, ordinary
				// equality can identify a single group for the outer row.
				keys++
				inner, nullSafe := correlatedEqualityOperand(expr)
				exact := !deep && !nullSafe && inner.GetCol() != nil && !unsafeCorrelatedSetEquality(expr)
				nonEquality = nonEquality || !exact
				integerKey := exact && types.T(inner.Typ.Id).IsInteger()
				if mode == unionAllCardinality && !integerKey {
					return false
				}
				singleHashKeys = singleHashKeys && integerKey
			}
			singleHashKeys = singleHashKeys && keys == 1
			inputs = append(inputs, id)
		case plan.Node_VALUE_SCAN:
			// SELECT without FROM contributes one row, including SELECT NULL.
			if !singleRowSetInput(node) {
				return false
			}
			inputs = append(inputs, id)
		case plan.Node_TABLE_SCAN:
			if !correlatedExistenceScan(node) {
				return false
			}
			inputs = append(inputs, id)
		default:
			return false
		}
		return true
	}
	if !collect(subID) || !foundSet {
		return nil, false, false
	}
	if mode == unionAllCardinality {
		return inputs, false, false
	}
	if !nonEquality {
		uncorrelated := false
		filters := make([][]*Expr, len(inputs))
		for i, input := range inputs {
			filters[i] = builder.qry.Nodes[input].FilterList
			uncorrelated = uncorrelated || !slices.ContainsFunc(filters[i], hasCorrCol)
		}
		if sameCorrelatedSetFilters(filters) {
			return inputs, false, true
		}
		// A first-page match can be witnessed by one non-NULL group key
		// only when each arm has a single ordinary integer equality.
		if mode == firstPageExistence && !uncorrelated && !singleHashKeys {
			return nil, false, false
		}
		return inputs, uncorrelated, false
	}
	return inputs, true, false
}

// Prefer filtered groups only when the outer keys can prune each arm.
// Otherwise a MARK join avoids grouping the entire input.
func (builder *QueryBuilder) selectiveExistenceInputs(outerID int32, inputs []int32) bool {
	// SELECT binding precedes both hint parsing and scan estimation.
	// Use the normal snapshot-aware statistics lookup, not the placeholder
	// Outcnt or a session cache that may be empty at PREPARE time.
	if builder.optimizerHints == nil {
		builder.parseOptimizeHints()
	}
	outer := builder.qry.Nodes[outerID]
	for outer.NodeType == plan.Node_FILTER && len(outer.Children) == 1 {
		outer = builder.qry.Nodes[outer.Children[0]]
	}
	if !correlatedSetScan(outer) || outer.ObjRef == nil || !builder.setProbeEnabled() {
		return false
	}
	domain, err := builder.compCtx.Stats(outer.ObjRef, outer.ScanSnapshot)
	if err != nil || domain == nil || !builder.setProbeFits(domain.TableCnt) {
		return false
	}
	for _, input := range inputs {
		arm := builder.qry.Nodes[input]
		if arm.NodeType != plan.Node_FILTER || len(arm.Children) != 1 {
			return false
		}
		scan := builder.qry.Nodes[arm.Children[0]]
		if scan.ObjRef == nil {
			return false
		}
		stats, err := builder.compCtx.Stats(scan.ObjRef, scan.ScanSnapshot)
		if err != nil || stats == nil {
			return false
		}
		for _, filter := range arm.FilterList {
			if !hasCorrCol(filter) {
				continue
			}
			key, _ := correlatedEqualityOperand(filter)
			col := key.GetCol()
			if col == nil || col.ColPos < 0 || int(col.ColPos) >= len(scan.TableDef.Cols) {
				return false
			}
			ndv := stats.NdvMap[scan.TableDef.Cols[col.ColPos].Name]
			if !selectiveSetKeys(domain.TableCnt, ndv) {
				return false
			}
		}
	}
	return true
}

// A positive existential page only asks whether the input has more than
// OFFSET rows. For UNION ALL, count each arm by its own correlation keys.
// The left joins preserve duplicate outer rows and contribute zero for a
// missing group, including a NULL key that cannot satisfy ordinary equality.
func (builder *QueryBuilder) flattenExistentialSetPage(outerID, subID int32, kind plan.SubqueryRef_Type, ctx *BindContext) (int32, *Expr, bool, error) {
	page := builder.qry.Nodes[subID]
	limit, _ := getLiteralUint64(page.Limit)
	offset, err := builder.correlatedPageOffset(page, limit)
	if err != nil {
		// Preserve the normal boundary checks and their diagnostics.
		return outerID, nil, false, nil
	}
	mode := unionAllCardinality
	if offset == 0 {
		mode = firstPageExistence
	} else if builder.qry.Nodes[page.Children[0]].NodeType != plan.Node_UNION_ALL {
		return outerID, nil, false, nil
	}
	inputs, preferMark, commonKeys := builder.correlatedExistenceInputs(page.Children[0], kind, mode, false)
	if len(inputs) == 0 || commonKeys {
		return outerID, nil, false, nil
	}
	if preferMark || offset == 0 && !builder.selectiveExistenceInputs(outerID, inputs) {
		root, result, err := builder.flattenCorrelatedSetExists(outerID, inputs, kind, ctx)
		return root, result, true, err
	}

	// Group each arm by its correlation keys. Only a positive offset
	// needs the number of matches, including duplicates and NULL rows.
	values := make([]*Expr, 0, len(inputs))
	for _, input := range inputs {
		if singleRowSetInput(builder.qry.Nodes[input]) {
			values = append(values, makePlan2Int64ConstExprWithType(1))
			continue
		}
		var value *Expr
		outerID, value, err = builder.joinUnionArm(outerID, input, kind, ctx, offset > 0)
		if err != nil {
			return 0, nil, false, err
		}
		values = append(values, value)
	}
	if offset == 0 {
		op := "or"
		if kind == plan.SubqueryRef_NOT_EXISTS {
			op = "and"
		}
		result, err := combinePlanExprsBalanced(builder.GetContext(), op, values)
		return outerID, result, true, err
	}
	total, err := combinePlanExprsBalanced(builder.GetContext(), "+", values)
	if err != nil {
		return 0, nil, false, err
	}
	op := ">"
	if kind == plan.SubqueryRef_NOT_EXISTS {
		op = "<="
	}
	result, err := BindFuncExprImplByPlanExpr(builder.GetContext(), op, []*Expr{total, makePlan2Int64ConstExprWithType(int64(offset))})
	return outerID, result, true, err
}

func (builder *QueryBuilder) newSetGroup(inner int32, countRows bool) (*plan.Node, error) {
	groupTag, aggTag := builder.genNewBindTag(), builder.genNewBindTag()
	agg := &plan.Node{
		NodeType: plan.Node_AGG, Children: []int32{inner}, BindingTags: []int32{groupTag, aggTag},
		SpillMem: builder.aggSpillMem,
	}
	if countRows {
		count, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "starcount", []*Expr{makePlan2Int64ConstExprWithType(1)})
		if err != nil {
			return nil, err
		}
		agg.AggList = []*Expr{count}
	}
	return agg, nil
}

func (builder *QueryBuilder) joinUnionArm(outerID, input int32, kind plan.SubqueryRef_Type, ctx *BindContext, countRows bool) (int32, *Expr, error) {
	inner, preds, err := builder.pullupCorrelatedPredicates(input, ctx, kind, false, predicatePullup{byteKeyBoundary: -1, preserveBoundary: -1})
	if err != nil {
		return 0, nil, err
	}
	agg, err := builder.newSetGroup(inner, countRows)
	if err != nil {
		return 0, nil, err
	}
	for _, pred := range preds {
		builder.pullupThroughAgg(ctx, agg, agg.BindingTags[0], pred)
	}
	_, on := decreaseDepthAndDispatch(preds)
	if !countRows && (len(agg.GroupBy) != 1 || len(on) != 1) {
		return 0, nil, moerr.NewInternalError(builder.GetContext(), "missing existential set match key")
	}
	if len(on) == 0 {
		on = []*Expr{constTrue}
	}
	grouped := builder.appendNode(agg, ctx)
	if len(agg.GroupBy) == 1 && len(on) == 1 {
		builder.registerSetProbeGroup(grouped, plan.Node_RIGHT)
	}
	outerID = builder.appendNode(&plan.Node{
		NodeType: plan.Node_JOIN, JoinType: plan.Node_LEFT, Children: []int32{outerID, grouped},
		OnList: on, SpillMem: builder.joinSpillMem,
	}, ctx)
	if !countRows {
		// Ordinary equality excludes NULL matches. A missing group is
		// NULL-extended by the LEFT JOIN, even for a NOT NULL source.
		key := GetColExpr(agg.GroupBy[0].Typ, agg.BindingTags[0], 0)
		key.Typ.NotNullable = false
		test := "isnotnull"
		if kind == plan.SubqueryRef_NOT_EXISTS {
			test = "isnull"
		}
		match, err := BindFuncExprImplByPlanExpr(builder.GetContext(), test, []*Expr{key})
		return outerID, match, err
	}
	ref := GetColExpr(agg.AggList[0].Typ, agg.BindingTags[1], 0)
	ref.Typ.NotNullable = false
	n, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "coalesce", []*Expr{ref, makePlan2Int64ConstExprWithType(0)})
	return outerID, n, err
}

// Only the grouped inputs created for an existential set page may receive
// a scan filter through the aggregation. Remember the join orientation that
// can discard unmatched groups after the optimizer chooses the build side.
func (builder *QueryBuilder) registerSetProbeGroup(id int32, joinType plan.Node_JoinType) {
	if builder.setProbeGroups == nil {
		builder.setProbeGroups = make(map[int32]plan.Node_JoinType)
	}
	builder.setProbeGroups[id] = joinType
}

func (builder *QueryBuilder) setGroupProbe(join, group *plan.Node) *plan.Node {
	kind, ok := builder.setProbeGroups[join.Children[0]]
	if !ok || kind != join.JoinType || len(join.OnList) != 1 ||
		len(group.GroupBy) == 0 || len(group.Children) != 1 || len(group.BindingTags) != 2 ||
		len(group.FilterList) != 0 || group.Limit != nil || group.Offset != nil ||
		builder.optimizerHints != nil && builder.optimizerHints.forceOneCN != 0 {
		return nil
	}
	scan := builder.qry.Nodes[group.Children[0]]
	col := group.GroupBy[0].GetCol()
	if !correlatedExistenceScan(scan) || col == nil || col.RelPos != scan.BindingTags[0] {
		return nil
	}
	return scan
}

// smallSetCountDomain estimates the number of keys that can survive a
// count probe. A build-side join may repeat a column but cannot invent new
// values for it. Use the source scan, not a join's fallback selectivity.
// A literal range on a unique integer key can narrow that estimate even
// when the source table itself is large.
func (builder *QueryBuilder) smallSetCountDomain(key *Expr, budget int32) bool {
	col := key.GetCol()
	if col == nil {
		return false
	}
	id, ok := builder.tag2NodeID[col.RelPos]
	if !ok {
		return false
	}
	scan := builder.qry.Nodes[id]
	if !correlatedSetScan(scan) || scan.Stats == nil || scan.Stats.TableCnt <= 0 {
		return false
	}
	if scan.Stats.TableCnt <= float64(budget) || singletonPKScan(scan, scan.FilterList, false) {
		return true
	}
	pk := scan.TableDef.Pkey
	if pk == nil || len(pk.Names) != 1 || len(scan.FilterList) != 1 {
		return false
	}
	pos, ok := scan.TableDef.Name2ColIndex[pk.PkeyColName]
	bound, literal := rangeSelectivityGroupKey(scan.FilterList[0])
	if !ok || !literal || bound.colFnName != "" || bound.relPos != col.RelPos || bound.colPos != pos ||
		!types.T(scan.TableDef.Cols[pos].Typ.Id).IsInteger() {
		return false
	}
	sel, ok := estimateConjunctiveRangeSelectivity(scan.FilterList, builder)
	return ok && sel*scan.Stats.TableCnt <= float64(budget)
}

// SELECT without FROM has a single implicit row. VALUES and filtered
// inputs cannot be replaced by one row per outer binding.
func singleRowSetInput(node *plan.Node) bool {
	return node.NodeType == plan.Node_VALUE_SCAN && node.TableDef == nil && node.RowsetData == nil &&
		len(node.Children) == 0 && len(node.FilterList) == 0 && len(node.BlockFilterList) == 0 &&
		len(node.ProjectList) == 0 && node.DirectView == "" && len(node.OriginViews) == 0 &&
		node.ExtraOptions == "" && node.QueryPublicationRef == 0 && !node.QueryPublicationBarrier
}

func correlatedExistenceScan(node *plan.Node) bool {
	if !correlatedSetScan(node) || len(node.SourceStep) != 0 {
		return false
	}
	for _, filters := range [][]*Expr{node.FilterList, node.BlockFilterList} {
		for _, expr := range filters {
			if hasCorrCol(expr) || !paginationExpressionSafeWithLiteralCasts(expr, true) {
				return false
			}
		}
	}
	return true
}

// Moving a predicate between the containing row and an existence result
// can change when the inner input runs. Require total, repeatable expressions
// and exclude operators that can observe or change that evaluation boundary.
func (builder *QueryBuilder) totalExistenceInput(id int32, witnesses bool) bool {
	node := builder.qry.Nodes[id]
	if node.Limit != nil || node.Offset != nil || node.RankOption != nil ||
		len(node.OrderBy) != 0 || len(node.SourceStep) != 0 || node.NotCacheable ||
		node.IsEnd || node.RollupFilter {
		return false
	}
	switch node.NodeType {
	case plan.Node_TABLE_SCAN:
		if !correlatedExistenceScan(node) {
			return false
		}
	case plan.Node_JOIN:
		if node.JoinType != plan.Node_MARK && !(witnesses && (node.JoinType == plan.Node_INNER || node.JoinType == plan.Node_SEMI)) {
			return false
		}
	case plan.Node_UNION, plan.Node_UNION_ALL:
		if !witnesses {
			return false
		}
	case plan.Node_FILTER, plan.Node_PROJECT:
	default:
		return false
	}
	for _, list := range [][]*Expr{node.OnList, node.FilterList, node.ProjectList} {
		for _, expr := range list {
			if hasCorrCol(expr) || !correlatedSetExpressionSafe(expr) {
				return false
			}
		}
	}
	for _, child := range node.Children {
		if !builder.totalExistenceInput(child, witnesses) {
			return false
		}
	}
	return true
}

// A MARK whose predicate only reads its right input has the same value for
// every row of its left input. Carry those marks to the enclosing scope
// before reducing the intervening EXISTS, which would hide the mark columns.
// The caller has already proved that the input and predicates are total.
func (builder *QueryBuilder) liftIndependentExistenceMarks(
	left, right int32, gates, predicates []*Expr, ctx *BindContext,
) (int32, int32, []*Expr, []*Expr, bool) {
	mappedGates, mappedPredicates := DeepCopyExprList(gates), DeepCopyExprList(predicates)
	var marks, filters []*plan.Node
	id := right
	for builder.qry.Nodes[id].NodeType != plan.Node_TABLE_SCAN {
		node := builder.qry.Nodes[id]
		_, rowBoundFilter := builder.rowBoundFilters[id]
		if len(node.OriginViews) != 0 || node.DirectView != "" || rowBoundFilter {
			return left, right, gates, predicates, false
		}
		switch node.NodeType {
		case plan.Node_PROJECT:
			if len(node.BindingTags) != 1 || len(node.Children) != 1 {
				return left, right, gates, predicates, false
			}
			if builder.isPrepareStatement {
				for _, expr := range node.ProjectList {
					hasParam := false
					_ = visitPlanExprTree(expr, func(e *Expr) error {
						hasParam = hasParam || e.GetP() != nil
						return nil
					})
					if hasParam {
						return left, right, gates, predicates, false
					}
				}
			}
			for _, list := range [][]*Expr{mappedGates, mappedPredicates} {
				for i, expr := range list {
					list[i] = replaceColRefs(expr, node.BindingTags[0], node.ProjectList)
				}
			}
		case plan.Node_FILTER:
			if len(node.Children) != 1 || len(node.ProjectList) != 0 {
				return left, right, gates, predicates, false
			}
			filters = append(filters, node)
		case plan.Node_JOIN:
			if node.JoinType != plan.Node_MARK || node.IsRightJoin || len(node.Children) != 2 || len(node.BindingTags) != 1 ||
				len(node.ProjectList) != 0 || len(node.FilterList) != 0 {
				return left, right, gates, predicates, false
			}
			rightTags := builder.collectBindingTags(builder.qry.Nodes[node.Children[1]])
			for _, pred := range node.OnList {
				if !containsOnlyTags(pred, rightTags) {
					return left, right, gates, predicates, false
				}
			}
			marks = append(marks, node)
		default:
			return left, right, gates, predicates, false
		}
		id = node.Children[0]
	}
	if len(marks) == 0 {
		return left, right, gates, predicates, false
	}
	scanTag := builder.qry.Nodes[id].BindingTags[0]
	for _, gate := range mappedGates {
		if containsTag(gate, scanTag) {
			return left, right, gates, predicates, false
		}
	}
	scanTags := map[int32]bool{scanTag: true}
	for _, node := range filters {
		for _, filter := range node.FilterList {
			if !containsOnlyTags(filter, scanTags) {
				return left, right, gates, predicates, false
			}
		}
	}
	for i := len(marks) - 1; i >= 0; i-- {
		mark := *marks[i]
		mark.Children = []int32{left, mark.Children[1]}
		left = builder.appendNode(&mark, ctx)
	}
	for i := len(filters) - 1; i >= 0; i-- {
		filter := *filters[i]
		filter.Children = []int32{id}
		id = builder.appendNode(&filter, ctx)
	}
	return left, id, mappedGates, mappedPredicates, true
}

// EXISTS distributes over UNION and ignores DISTINCT. MARK joins avoid
// materializing every match.
func (builder *QueryBuilder) flattenCorrelatedSetExists(outerID int32, inputs []int32, kind plan.SubqueryRef_Type, ctx *BindContext) (int32, *Expr, error) {
	marks := make([]*Expr, 0, len(inputs))
	hasGates := false
	for _, id := range inputs {
		inner, preds, err := builder.pullupCorrelatedPredicates(id, ctx, kind, false, predicatePullup{byteKeyBoundary: -1, preserveBoundary: -1})
		if err != nil {
			return 0, nil, err
		}
		filterPreds, joinPreds := decreaseDepthAndDispatch(preds)
		hasGates = hasGates || len(filterPreds) > 0
		joinPreds, err = builder.qualifyMarkPredicates(outerID, inner, joinPreds, true)
		if err != nil {
			return 0, nil, err
		}
		if len(joinPreds) == 0 {
			joinPreds = []*Expr{constTrue}
		}
		var mark *Expr
		outerID, mark, err = builder.insertMarkJoinWithNullablePredicates(outerID, inner, joinPreds, nil, false, true, ctx)
		if err != nil {
			return 0, nil, err
		}
		mark, err = builder.applyExistenceGates(mark, filterPreds, false)
		if err != nil {
			return 0, nil, err
		}
		marks = append(marks, mark)
	}
	result, err := combinePlanExprsBalanced(builder.GetContext(), "or", marks)
	if err != nil {
		return 0, nil, err
	}
	if hasGates {
		result = applyDistributivity(builder.GetContext(), result)
	}
	if kind == plan.SubqueryRef_NOT_EXISTS {
		result, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "not", []*Expr{result})
	}
	return outerID, result, err
}

// A predicate independent of the inner row gates a single existence result.
// In NOT EXISTS, negate the conjunction so a false or NULL gate makes the
// subquery empty rather than filtering the containing row.
func (builder *QueryBuilder) applyExistenceGates(mark *Expr, gates []*Expr, negated bool) (*Expr, error) {
	gates = splitPlanConjunctions(gates)
	predicates := make([]*Expr, len(gates)+1)
	predicates[0] = mark
	copy(predicates[1:], gates)
	for i, expr := range predicates {
		if i == 0 && mark.Typ.NotNullable {
			continue
		}
		if fn := expr.GetF(); fn != nil && fn.Func != nil && function.ProducesNoNull(fn.Func.Obj) {
			continue
		}
		predicate, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "istrue", []*Expr{expr})
		if err != nil {
			return nil, err
		}
		predicates[i] = predicate
	}
	result, err := combinePlanExprsBalanced(builder.GetContext(), "and", predicates)
	if err == nil && negated {
		return BindFuncExprImplByPlanExpr(builder.GetContext(), "not", []*Expr{result})
	}
	return result, err
}

// EXISTS reduces a MARK result to true or false, so it can keep exact nullable
// integer equalities as hash keys. Membership must retain UNKNOWN instead.
// Other predicates stay ISTRUE-qualified unless their inputs prove they cannot
// yield UNKNOWN.
func (builder *QueryBuilder) qualifyMarkPredicates(left, right int32, predicates []*Expr, existenceSemantics bool) ([]*Expr, error) {
	var leftTags, rightTags map[int32]bool
	if existenceSemantics {
		leftTags, rightTags = make(map[int32]bool), make(map[int32]bool)
		for _, tag := range builder.enumerateTags(left) {
			leftTags[tag] = true
		}
		for _, tag := range builder.enumerateTags(right) {
			rightTags[tag] = true
		}
	}
	for i, pred := range predicates {
		if (existenceSemantics && safeCorrelatedIntegerHashEquality(pred, leftTags, rightTags)) ||
			builder.markPredicatesNeverUnknown(left, right, []*Expr{pred}) {
			continue
		}
		qualified, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "istrue", []*Expr{pred})
		if err != nil {
			return nil, err
		}
		predicates[i] = qualified
	}
	return predicates, nil
}

// safeCorrelatedIntegerHashEquality restricts null-preserving MARK keys to
// exact integer equality between the outer and inner sides.
func safeCorrelatedIntegerHashEquality(expr *Expr, leftTags, rightTags map[int32]bool) bool {
	if fn := expr.GetF(); fn != nil && fn.Func != nil && fn.Func.ObjName == "istrue" && len(fn.Args) == 1 {
		expr = fn.Args[0]
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil || len(fn.Args) != 2 ||
		fn.Func.ObjName != "=" && !IsEqualFunc(fn.Func.Obj) {
		return false
	}
	if fn.Args[0] == nil || fn.Args[1] == nil {
		return false
	}
	_, _, leftOK := integerTypeWidth(types.T(fn.Args[0].Typ.Id))
	_, _, rightOK := integerTypeWidth(types.T(fn.Args[1].Typ.Id))
	if !leftOK || !rightOK || !exactHashJoinEquality(fn.Args[0], fn.Args[1]) {
		return false
	}
	firstSide := getJoinSide(fn.Args[0], leftTags, rightTags, 0)
	secondSide := getJoinSide(fn.Args[1], leftTags, rightTags, 0)
	return firstSide == JoinSideLeft && secondSide == JoinSideRight ||
		firstSide == JoinSideRight && secondSide == JoinSideLeft
}

// unionMembershipArms identifies positional UNION inputs whose bound output
// representation is already the set's common representation. No plan node
// may be shared: predicate pull-up mutates each accepted arm in place.
func (builder *QueryBuilder) unionMembershipArms(root int32) ([]int32, bool) {
	project := builder.qry.Nodes[root]
	if project.NodeType != plan.Node_PROJECT || len(project.Children) != 1 || len(project.BindingTags) != 1 ||
		project.Limit != nil || project.Offset != nil || project.RankOption != nil || len(project.ProjectList) == 0 {
		return nil, false
	}
	width := len(project.ProjectList)
	seen := make(map[int32]bool)
	var arms []int32
	sameType := func(left, right plan.Type) bool {
		// Column provenance and nullability may differ between arms.
		left.Table, left.NotNullable = right.Table, right.NotNullable
		return equalPlanType(&left, &right)
	}
	var visit func(int32) bool
	visit = func(id int32) bool {
		if id < 0 || int(id) >= len(builder.qry.Nodes) || seen[id] {
			return false
		}
		seen[id] = true
		node := builder.qry.Nodes[id]
		if node == nil || node.Limit != nil || node.Offset != nil || node.RankOption != nil ||
			node.NotCacheable || len(node.OrderBy) != 0 || len(node.SourceStep) != 0 {
			return false
		}
		if node.NodeType == plan.Node_UNION || node.NodeType == plan.Node_UNION_ALL {
			if len(node.Children) != 2 || len(node.BindingTags) != 1 || len(node.ProjectList) != width ||
				node.Children[0] < 0 || int(node.Children[0]) >= len(builder.qry.Nodes) {
				return false
			}
			if node.NodeType == plan.Node_UNION {
				// DISTINCT may select a different representative. It is safe
				// to omit only when its physical keys retain every value bit
				// relevant to the bound SQL comparison.
				if len(node.GroupByHashKey) != 0 {
					return false
				}
				for i, expr := range node.ProjectList {
					if _, special := builder.mysqlSpecialStorageByDisplayNode[[2]int32{node.NodeId, int32(i)}]; special || expr == nil {
						return false
					}
					_, canonical, err := PhysicalEqualityKey(builder.GetContext(), expr)
					if err != nil || canonical || !exactHashJoinEquality(expr, expr) {
						return false
					}
				}
			}
			left := builder.qry.Nodes[node.Children[0]]
			if left == nil || len(left.BindingTags) != 1 {
				return false
			}
			for i, expr := range node.ProjectList {
				if expr == nil || project.ProjectList[i] == nil {
					return false
				}
				col := expr.GetCol()
				if col == nil || col.RelPos != left.BindingTags[0] || col.ColPos != int32(i) ||
					!sameType(expr.Typ, project.ProjectList[i].Typ) {
					return false
				}
			}
			return visit(node.Children[0]) && visit(node.Children[1])
		}
		if node.NodeType != plan.Node_PROJECT || len(node.Children) != 1 || len(node.BindingTags) != 1 ||
			len(node.ProjectList) != width {
			return false
		}
		if node.Children[0] < 0 || int(node.Children[0]) >= len(builder.qry.Nodes) {
			return false
		}
		child := builder.qry.Nodes[node.Children[0]]
		if child == nil {
			return false
		}
		if child.NodeType == plan.Node_UNION || child.NodeType == plan.Node_UNION_ALL {
			if len(child.BindingTags) != 1 || len(child.ProjectList) != width {
				return false
			}
			for i, expr := range node.ProjectList {
				if expr == nil || child.ProjectList[i] == nil {
					return false
				}
				col := expr.GetCol()
				if col == nil || col.RelPos != child.BindingTags[0] || col.ColPos != int32(i) ||
					!sameType(expr.Typ, child.ProjectList[i].Typ) {
					return false
				}
			}
			return visit(node.Children[0])
		}
		if child.NodeType != plan.Node_FILTER && child.NodeType != plan.Node_TABLE_SCAN && builder.noFromSubqueryProject(id) == nil {
			return false
		}
		for i, expr := range node.ProjectList {
			if expr == nil || project.ProjectList[i] == nil || !sameType(expr.Typ, project.ProjectList[i].Typ) {
				return false
			}
		}
		source := node.Children[0]
		if seen[source] {
			return false
		}
		seen[source] = true
		if child.NodeType == plan.Node_FILTER {
			if len(child.Children) != 1 || seen[child.Children[0]] {
				return false
			}
			seen[child.Children[0]] = true
		}
		arms = append(arms, id)
		return true
	}
	if !visit(root) || len(arms) < 2 {
		return nil, false
	}
	return arms, true
}

// A wide VARCHAR can represent every decimal integer including its sign.
// Restrict the proof to direct columns, literals and NULL, never arbitrary text.
func unionIntegerTextSource(expr *Expr) *Expr {
	f := expr.GetF()
	if f == nil || f.Func == nil || f.Func.ObjName != "cast" || len(f.Args) != 2 ||
		types.T(expr.Typ.Id) != types.T_varchar || expr.Typ.Width < 20 {
		return nil
	}
	src := f.Args[0]
	if isNullLiteralExpr(src) || (src.GetCol() != nil || src.GetLit() != nil) && types.T(src.Typ.Id).IsInteger() {
		return src
	}
	return nil
}

// A typed NULL can promote the set to VARCHAR. The comparison's cast
// back is total only if every non-NULL arm originated in that integer type.
func (builder *QueryBuilder) unionIntegerRoundTrip(comparison *Expr, arms []int32, tag int32) bool {
	eq := comparison.GetF()
	if eq == nil || eq.Func == nil || eq.Func.ObjName != "=" || len(eq.Args) != 2 {
		return false
	}
	rhs := eq.Args[1]
	cast := rhs.GetF()
	if cast == nil || cast.Func == nil || cast.Func.ObjName != "cast" || len(cast.Args) != 2 || !types.T(rhs.Typ.Id).IsInteger() ||
		!paginationExpressionSafeWithLiteralCasts(eq.Args[0], true) {
		return false
	}
	col := cast.Args[0].GetCol()
	if col == nil || col.RelPos != tag || col.ColPos != 0 {
		return false
	}
	for _, id := range arms {
		values := builder.qry.Nodes[id].ProjectList
		if len(values) != 1 {
			return false
		}
		src := unionIntegerTextSource(values[0])
		if src == nil || !isNullLiteralExpr(src) && src.Typ.Id != rhs.Typ.Id {
			return false
		}
	}
	return true
}

// A singleton NULL arm makes the disjunction of scalar equality marks
// UNKNOWN unless some arm matches. Only the set of TRUE matches matters
// in the other arms. Negation for NOT IN is applied after the disjunction.
func (builder *QueryBuilder) unionHasNullArm(arms []int32) bool {
	for _, id := range arms {
		project := builder.noFromSubqueryProject(id)
		if project == nil || len(project.ProjectList) != 1 || !singleRowSetInput(builder.qry.Nodes[project.Children[0]]) {
			continue
		}
		value := project.ProjectList[0]
		for f := value.GetF(); f.GetFunc().GetObjName() == "cast" && len(f.Args) == 2; f = value.GetF() {
			value = f.Args[0]
		}
		if isNullLiteralExpr(value) {
			return true
		}
	}
	return false
}

// Combine exact integer equalities into one nullable hash key. serial
// returns NULL for any NULL input. This preserves TRUE but can turn FALSE
// into UNKNOWN, so the caller must already have an unconditional NULL arm.
func (builder *QueryBuilder) unionMatchKey(left, right int32, filters []*Expr, comparison *Expr) (*Expr, error) {
	leftTags := builder.collectBindingTags(builder.qry.Nodes[left])
	rightTags := builder.collectBindingTags(builder.qry.Nodes[right])
	predicates := append(filters, comparison)
	lhs, rhs := make([]*Expr, len(predicates)), make([]*Expr, len(predicates))
	for i, pred := range predicates {
		if !safeCorrelatedIntegerHashEquality(pred, leftTags, rightTags) {
			return nil, nil
		}
		fn := pred.GetF()
		if fn.Func.ObjName == "istrue" {
			fn = fn.Args[0].GetF()
		}
		a, b := fn.Args[0], fn.Args[1]
		if a.Typ.Id != b.Typ.Id {
			return nil, nil
		}
		if getJoinSide(a, leftTags, rightTags, 0) == JoinSideRight {
			a, b = b, a
		}
		lhs[i], rhs[i] = a, b
	}
	l, err := BindFuncExprImplByPlanExpr(builder.GetContext(), function.SerialFunctionName, lhs)
	if err != nil {
		return nil, err
	}
	r, err := BindFuncExprImplByPlanExpr(builder.GetContext(), function.SerialFunctionName, rhs)
	if err != nil {
		return nil, err
	}
	return BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*Expr{l, r})
}

// Quantified comparisons distribute over UNION in three-valued logic when
// duplicate elimination cannot change a comparison's result.
// Each arm keeps its own correlation predicate and already-coerced output;
// MARK joins preserve SQL three-valued membership semantics.
func (builder *QueryBuilder) flattenCorrelatedUnionMembership(
	outerID, subID int32, subquery *plan.SubqueryRef, subCtx, ctx *BindContext,
) (int32, *Expr, bool, error) {
	switch subquery.Typ {
	case plan.SubqueryRef_IN, plan.SubqueryRef_NOT_IN, plan.SubqueryRef_ANY, plan.SubqueryRef_ALL:
	default:
		return outerID, nil, false, nil
	}
	inputs, _, commonKeys := builder.correlatedUnionExistenceInputs(subID, plan.SubqueryRef_EXISTS, false)
	if len(inputs) == 0 || commonKeys || subquery.Child == nil ||
		hasCorrCol(subquery.Child) || !repeatableUnionExpr(subquery.Child) ||
		!paginationExpressionSafeWithLiteralCasts(subquery.Child, true) {
		return outerID, nil, false, nil
	}
	outerTags := make(map[int32]bool)
	for _, tag := range builder.enumerateTags(outerID) {
		outerTags[tag] = true
	}
	if !containsOnlyTags(subquery.Child, outerTags) {
		return outerID, nil, false, nil
	}
	hasUncorrelatedArm := false
	allCorrelatedArmsHaveExactKey := true
	for _, input := range inputs {
		correlated := false
		hasExactKey := false
		for _, filter := range builder.qry.Nodes[input].FilterList {
			if !hasCorrCol(filter) {
				continue
			}
			correlated = true
			for _, predicate := range splitPlanConjunctions([]*Expr{filter}) {
				if correlatedSetEquality(predicate) && !unsafeCorrelatedSetEquality(predicate) {
					hasExactKey = true
					break
				}
			}
		}
		hasUncorrelatedArm = hasUncorrelatedArm || !correlated
		allCorrelatedArmsHaveExactKey = allCorrelatedArmsHaveExactKey && (!correlated || hasExactKey)
	}
	// Keep all-correlated arms on the keyed path. Splitting an unkeyed predicate
	// into MARK joins could compare every outer row with every input row.
	if !hasUncorrelatedArm && !allCorrelatedArmsHaveExactKey {
		return outerID, nil, false, nil
	}
	arms, ok := builder.unionMembershipArms(subID)
	root := builder.qry.Nodes[subID]
	if !ok || root.BindingTags[0] != subCtx.rootTag() {
		return outerID, nil, false, nil
	}
	op := "="
	if subquery.Typ == plan.SubqueryRef_ANY || subquery.Typ == plan.SubqueryRef_ALL {
		op = subquery.Op
	}
	comparison, err := builder.generateRowComparison(op, subCtx.copyComparisonExpr(subquery.Child), subCtx, false)
	if err != nil {
		return 0, nil, false, err
	}
	if subquery.Typ == plan.SubqueryRef_ALL {
		comparison, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "not", []*Expr{comparison})
		if err != nil {
			return 0, nil, false, err
		}
	}
	if unsafeCorrelatedSetMembership(comparison) ||
		!paginationExpressionSafeWithLiteralCasts(comparison, true) && !builder.unionIntegerRoundTrip(comparison, arms, subCtx.rootTag()) {
		return outerID, nil, false, nil
	}
	nullArm := comparison.GetF().GetFunc().GetObjName() == "=" && builder.unionHasNullArm(arms)
	marks := make([]*Expr, 0, len(arms))
	for _, armID := range arms {
		arm, preds, pullErr := builder.pullupCorrelatedPredicates(armID, ctx, subquery.Typ, false, predicatePullup{byteKeyBoundary: -1, preserveBoundary: -1})
		if pullErr != nil {
			return 0, nil, false, pullErr
		}
		_, joinPreds := decreaseDepthAndDispatch(preds)
		armComparison := DeepCopyExpr(comparison)
		replaceColRefTag(armComparison, subCtx.rootTag(), builder.qry.Nodes[arm].BindingTags[0])
		if nullArm && len(joinPreds) > 0 {
			key, err := builder.unionMatchKey(outerID, arm, joinPreds, armComparison)
			if err != nil {
				return 0, nil, false, err
			}
			if key != nil {
				joinPreds, armComparison = nil, key
			}
		}
		joinPreds, err = builder.qualifyMarkPredicates(outerID, arm, joinPreds, false)
		if err != nil {
			return 0, nil, false, err
		}
		allPreds := append(slices.Clone(joinPreds), armComparison)
		armComparison.Typ.NotNullable = builder.markPredicatesNeverUnknown(outerID, arm, allPreds)
		var mark *Expr
		outerID, mark, err = builder.insertMarkJoin(outerID, arm, joinPreds, armComparison, false, ctx)
		if err != nil {
			return 0, nil, false, err
		}
		marks = append(marks, mark)
	}
	result, err := combinePlanExprsBalanced(builder.GetContext(), "or", marks)
	if err == nil && (subquery.Typ == plan.SubqueryRef_NOT_IN || subquery.Typ == plan.SubqueryRef_ALL) {
		result, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "not", []*Expr{result})
	}
	return outerID, result, true, err
}

func (builder *QueryBuilder) sameUnionExistenceInput(left, right int32) bool {
	l, leftOK := builder.collectPlanIdentity(left, false)
	r, rightOK := builder.collectPlanIdentity(right, false)
	if !leftOK || !rightOK {
		return false
	}
	leftNodes, leftOK := l.normalize(true)
	rightNodes, rightOK := r.normalize(true)
	if !leftOK || !rightOK {
		return false
	}
	// Compare equivalent correlated equalities in the same direction while
	// retaining their actual local positions, outer references, and types.
	for _, nodes := range [][]*plan.Node{leftNodes, rightNodes} {
		for _, node := range nodes {
			for i, filter := range node.FilterList {
				if normalized, ok := normalizeCorrelatedSetFilter(filter, false, func(*plan.ColRef) bool { return true }); ok {
					node.FilterList[i] = normalized
				}
			}
			if !sortTotalPlanFilters(node.FilterList) || !sortTotalPlanFilters(node.BlockFilterList) {
				return false
			}
		}
	}
	return equalPlanIdentities(leftNodes, rightNodes)
}

// Filters are conjunctive. Only reorder their proof copies when every
// expression is total and repeatable, so evaluation errors and side effects
// cannot depend on their original order.
func sortTotalPlanFilters(filters []*Expr) bool {
	if len(filters) < 2 {
		return true
	}
	type entry struct {
		expr *Expr
		key  []byte
	}
	entries := make([]entry, len(filters))
	for i, expr := range filters {
		if !paginationExpressionSafeWithLiteralCasts(expr, true) || !repeatableUnionExpr(expr) {
			return true
		}
		key, err := proto.Marshal(expr)
		if err != nil {
			return false
		}
		entries[i] = entry{expr: expr, key: key}
	}
	slices.SortFunc(entries, func(a, b entry) int { return bytes.Compare(a.key, b.key) })
	for i, item := range entries {
		filters[i] = item.expr
	}
	return true
}

// sameUngroupedSetInput proves that every aggregate operand has the same
// stable input, so all operands become empty at the same time.
func (builder *QueryBuilder) sameUngroupedSetInput(set *plan.Node) bool {
	if len(set.Children) != 2 {
		return false
	}
	var inputs [2]int32
	for i, child := range set.Children {
		for {
			node := builder.qry.Nodes[child]
			if node.Limit != nil || node.Offset != nil || node.NotCacheable || len(node.OrderBy) != 0 || len(node.SourceStep) != 0 {
				return false
			}
			if node.NodeType == plan.Node_AGG {
				if len(node.GroupBy) != 0 || len(node.Children) != 1 {
					return false
				}
				inputs[i] = node.Children[0]
				break
			}
			if node.NodeType != plan.Node_PROJECT || len(node.Children) != 1 {
				return false
			}
			child = node.Children[0]
		}
		id := inputs[i]
		for {
			node := builder.qry.Nodes[id]
			if node.Limit != nil || node.Offset != nil || node.NotCacheable || len(node.OrderBy) != 0 || len(node.SourceStep) != 0 {
				return false
			}
			for _, list := range [][]*Expr{node.FilterList, node.BlockFilterList, node.ProjectList} {
				for _, expr := range list {
					if !repeatableUnionExpr(expr) {
						return false
					}
				}
			}
			if node.NodeType == plan.Node_TABLE_SCAN {
				if !correlatedSetScan(node) {
					return false
				}
				break
			}
			if (node.NodeType != plan.Node_FILTER && node.NodeType != plan.Node_PROJECT) || len(node.Children) != 1 {
				return false
			}
			id = node.Children[0]
		}
	}
	return builder.sameUnionExistenceInput(inputs[0], inputs[1])
}

// sameCorrelatedSetFilters proves that all set inputs use the same correlated
// equality keys. Local scan binding tags are irrelevant across the operands;
// outer bindings, types, and key positions must still agree.
func sameCorrelatedSetFilters(filters [][]*Expr) bool {
	var first []*Expr
	for i, group := range filters {
		var keys []*Expr
		var ordinal int32
		for _, filter := range group {
			if !hasCorrCol(filter) {
				continue
			}
			if !allCorrColsAtDepthOne(filter) {
				return false
			}
			key, ok := normalizeCorrelatedSetFilter(filter, false, func(col *plan.ColRef) bool {
				col.RelPos, col.ColPos = 0, ordinal
				ordinal++
				return true
			})
			if !ok {
				return false
			}
			keys = append(keys, key)
		}
		if i == 0 {
			first = keys
			continue
		}
		if len(first) != len(keys) {
			return false
		}
		for j := range first {
			if !proto.Equal(first[j], keys[j]) {
				return false
			}
		}
	}
	return true
}

func normalizeCorrelatedSetFilter(expr *Expr, directProbe bool, mapColumn func(*plan.ColRef) bool) (*Expr, bool) {
	inner, nullSafe := correlatedComparisonOperand(expr, directProbe)
	if nullSafe || inner.GetCol() == nil {
		return nil, false
	}
	copy := DeepCopyExpr(expr)
	fn := copy.GetF()
	if fn.Func.ObjName == "istrue" {
		fn = fn.Args[0].GetF()
	}
	// Only equality is symmetric. Keep range operands in their original
	// order so opposite comparisons cannot acquire the same join condition.
	if !isNonEqComparison(fn.Func.ObjName) && !hasCorrCol(fn.Args[0]) {
		fn.Args[0], fn.Args[1] = fn.Args[1], fn.Args[0]
	}
	ok := true
	_ = visitPlanExprTree(copy, func(e *Expr) error {
		if col := e.GetCol(); col != nil {
			// Compare the remapped binding and type. The original arm's
			// display names do not identify the shared UNION output.
			col.Name, col.TblName, col.DbName = "", "", ""
			e.Typ.Table = ""
			if !mapColumn(col) {
				ok = false
			}
		}
		return nil
	})
	return copy, ok
}

// Inspect nested equality predicates too: the optimizer can extract a common
// conjunct from AND/OR and use it as a hash-join key.
func unsafeCorrelatedSetEquality(expr *Expr) bool {
	unsafe := false
	_ = visitPlanExprTree(expr, func(current *Expr) error {
		fn := current.GetF()
		if fn == nil || fn.Func == nil || len(fn.Args) != 2 ||
			(fn.Func.ObjName != "=" && !IsEqualFunc(fn.Func.Obj)) {
			return nil
		}
		left, right := fn.Args[0], fn.Args[1]
		if hasCorrCol(right) && !exprHasColRef(right) && !hasCorrCol(left) && exprHasColRef(left) {
			left, right = right, left
		}
		if hasCorrCol(left) && !exprHasColRef(left) && !hasCorrCol(right) && exprHasColRef(right) &&
			!exactHashJoinEquality(left, right) {
			unsafe = true
		}
		return nil
	})
	return unsafe
}

func unsafeCorrelatedSetMembership(expr *Expr) bool {
	unsafe := false
	_ = visitPlanExprTree(expr, func(current *Expr) error {
		fn := current.GetF()
		if fn != nil && fn.Func != nil && len(fn.Args) == 2 &&
			(fn.Func.ObjName == "=" || fn.Func.ObjName == "<>" || fn.Func.ObjName == "!=" || IsEqualFunc(fn.Func.Obj)) &&
			!exactHashJoinEquality(fn.Args[0], fn.Args[1]) {
			unsafe = true
		}
		return nil
	})
	return unsafe
}

// Set operators compare their bound output values, not their input expressions.
// Reuse the physical equality-key owner when it supplies a canonical key.
func (builder *QueryBuilder) correlatedSetValuesHaveExactKeys(node *plan.Node) bool {
	values := node.ProjectList
	if node.NodeType == plan.Node_DISTINCT {
		if len(node.Children) != 1 {
			return false
		}
		values = builder.qry.Nodes[node.Children[0]].ProjectList
	}
	if len(values) == 0 {
		return false
	}
	return builder.correlatedSetExprsHaveExactKeys(node, values)
}

func (builder *QueryBuilder) correlatedSetExprsHaveExactKeys(node *plan.Node, values []*Expr) bool {
	for _, value := range values {
		if value == nil {
			return false
		}
		// UNION and DISTINCT group values. Adding the outer key preserves
		// the grouping codec for floats, including signed zero and NaN.
		// A correlation predicate still needs SQL equality, checked separately.
		if (node.NodeType == plan.Node_UNION || node.NodeType == plan.Node_DISTINCT) && types.T(value.Typ.Id).IsFloat() {
			continue
		}
		_, canonical, err := PhysicalEqualityKey(builder.GetContext(), value)
		if err != nil || (!canonical && !exactHashJoinEquality(value, value)) {
			return false
		}
	}
	return true
}

// Every operator that compares values within a newly partitioned subquery
// must use equality keys with the same semantics as the SQL values. UNION ALL
// does not compare its inputs, but its children may still group or deduplicate.
func (builder *QueryBuilder) correlatedSetNodeHasExactKeys(node *plan.Node) bool {
	switch {
	case isSetOperation(node.NodeType):
		return node.NodeType == plan.Node_UNION_ALL || builder.correlatedSetValuesHaveExactKeys(node)
	case node.NodeType == plan.Node_DISTINCT:
		return builder.correlatedSetValuesHaveExactKeys(node)
	case node.NodeType == plan.Node_AGG:
		if len(node.GroupByHashKey) == 0 {
			if !builder.correlatedSetExprsHaveExactKeys(node, node.GroupBy) {
				return false
			}
		} else {
			for _, pos := range node.GroupByHashKey {
				if pos < 0 || int(pos) >= len(node.GroupBy) ||
					!builder.correlatedSetExprsHaveExactKeys(node, node.GroupBy[pos:pos+1]) {
					return false
				}
			}
		}
		for _, expr := range node.AggList {
			f := expr.GetF()
			if f == nil || f.Func == nil {
				return false
			}
			if uint64(f.Func.Obj)&function.Distinct != 0 && !builder.correlatedSetExprsHaveExactKeys(node, f.Args) {
				return false
			}
		}
	}
	return true
}

func (builder *QueryBuilder) hasCorrelatedDerivedSetBoundary(id int32) bool {
	if _, ok := builder.correlatedDerivedSetBoundary[id]; ok {
		return true
	}
	for _, child := range builder.qry.Nodes[id].Children {
		if builder.hasCorrelatedDerivedSetBoundary(child) {
			return true
		}
	}
	return false
}

func (builder *QueryBuilder) isExistentialSetPage(id int32, kind plan.SubqueryRef_Type) bool {
	if kind != plan.SubqueryRef_EXISTS && kind != plan.SubqueryRef_NOT_EXISTS {
		return false
	}
	n := builder.qry.Nodes[id]
	if n.Limit == nil || n.NodeType != plan.Node_PROJECT || len(n.Children) != 1 || n.RankOption != nil || len(n.OrderBy) != 0 {
		return false
	}
	child := builder.qry.Nodes[n.Children[0]]
	limit, literal := getLiteralUint64(n.Limit)
	// Binding folds identical UNION arms into a single DISTINCT.
	return literal && limit > 0 && (child.NodeType == plan.Node_UNION || child.NodeType == plan.Node_UNION_ALL || child.NodeType == plan.Node_DISTINCT)
}

// A common key constrains matches, not the rows scanned to build SINGLE.
// Only the direct WHERE can move to the match test. Crossing a grouping,
// page or DISTINCT boundary would change the rows counted by SINGLE.
type scalarUnionArm struct {
	project       *plan.Node
	filter, value *Expr
}

func (builder *QueryBuilder) extractScalarUnionArm(project *plan.Node) (scalarUnionArm, error) {
	arm := scalarUnionArm{project: project}
	if project.NodeType != plan.Node_PROJECT || len(project.Children) != 1 || len(project.ProjectList) == 0 {
		return arm, nil
	}
	value := project.ProjectList[0]
	if !scalarUnionExprSafe(value) {
		arm.value = value
		project.ProjectList[0] = makeTypedNull(value.Typ)
	}
	input := builder.qry.Nodes[project.Children[0]]
	if input.NodeType != plan.Node_FILTER || len(input.Children) != 1 || input.IsEnd || input.RollupFilter ||
		input.Limit != nil || input.Offset != nil || len(input.FilterList) == 0 {
		return arm, nil
	}
	var delayed, local []*Expr
	for _, pred := range splitPlanConjunctions(input.FilterList) {
		if scalarUnionExprSafe(pred) {
			local = append(local, pred)
		} else {
			delayed = append(delayed, pred)
		}
	}
	if len(delayed) == 0 {
		return arm, nil
	}
	var err error
	arm.filter, err = combinePlanExprsBalanced(builder.GetContext(), "and", delayed)
	if len(local) == 0 {
		project.Children[0] = input.Children[0]
	} else {
		input.FilterList = local
	}
	return arm, err
}

// Validate what will actually run before the match, including hidden keys,
// nested projections, ON and aggregate arguments. The domain proof may
// have stopped at the first unsupported node, leaving later arms unchecked.
func unsafeScalarUnionInput(node *plan.Node) bool {
	if !paginationNodeExpressionsSafe(node, false, scalarUnionExprSafe) {
		return true
	}
	for _, agg := range node.AggList {
		if !existsAggregatePullupTotal(agg) {
			return true
		}
	}
	return false
}

func scalarUnionExprSafe(e *Expr) bool {
	return correlatedSetExpressionSafe(e) || scalarPredicateSafe(e, false)
}

// A filtered SINGLE can deduplicate only the visible value of a final
// UNION with raw equality. Other reductions must keep their original scope.
func (builder *QueryBuilder) scalarUnionLookupInput(out *plan.Node) (union *plan.Node, probeDistinct bool) {
	if out.NodeType != plan.Node_PROJECT || len(out.Children) != 1 || len(out.ProjectList) == 0 {
		return nil, false
	}
	union = builder.qry.Nodes[out.Children[0]]
	switch union.NodeType {
	case plan.Node_UNION_ALL:
		return union, false
	case plan.Node_UNION:
		return union, unionRawEqualityType(out.ProjectList[0].Typ)
	default:
		return nil, false
	}
}

// Moving a range through a reduction would change its input. Only direct
// arms can leave the comparison to SINGLE and deduplicate the visible value.
func (builder *QueryBuilder) directScalarUnionProbe(id int32) *plan.Node {
	union, distinct := builder.scalarUnionLookupInput(builder.qry.Nodes[id])
	if union == nil || union.NodeType == plan.Node_UNION && !distinct {
		return nil
	}
	for _, child := range union.Children {
		project := builder.qry.Nodes[child]
		if project.NodeType != plan.Node_PROJECT || len(project.Children) != 1 {
			return nil
		}
		filter := builder.qry.Nodes[project.Children[0]]
		if filter.NodeType != plan.Node_FILTER || len(filter.Children) != 1 ||
			builder.qry.Nodes[filter.Children[0]].NodeType != plan.Node_TABLE_SCAN {
			return nil
		}
	}
	return union
}

// A hash key runs on every probe row, before any match or branch guard.
// Only filters already below the join constrain those rows. In particular,
// the WHERE being flattened may still be pending in the bind context.
func (builder *QueryBuilder) scalarUnionProbeRanges(id int32) integerColumnRanges {
	var filters []*Expr
	for {
		input := builder.qry.Nodes[builder.correlatedSetRowInput(id)]
		if child, ok := correlatedSetInputBeforePage(input); ok {
			id = child
			continue
		}
		if input.NodeType != plan.Node_FILTER || len(input.Children) != 1 || input.IsEnd || input.RollupFilter {
			break
		}
		filters = append(filters, input.FilterList...)
		id = input.Children[0]
	}
	return integerRangesFromFilters(splitPlanConjunctions(filters))
}

// Keep a fallible predicate inside the match, before checking cardinality,
// and a fallible value above it. Both use the same arm tag and raw operands.
// pullupThroughUnion has already aligned the correlation keys.
func (builder *QueryBuilder) prepareScalarUnionLookup(join *plan.Node, ctx *BindContext, keyCount int, directProbe *plan.Node) (*Expr, error) {
	root := join.Children[1]
	out := builder.qry.Nodes[root]
	union, probeDistinct := builder.scalarUnionLookupInput(out)
	if union == nil {
		return nil, nil
	}
	unsupported := func() (*Expr, error) {
		return nil, moerr.NewNYI(builder.GetContext(), "correlated set without a safe evaluation boundary")
	}
	var ranges integerColumnRanges
	rangeProbe := false
	for _, key := range join.OnList[:keyCount] {
		rangeProbe = rangeProbe || isNonEqComparison(key.GetF().GetFunc().GetObjName())
		if scalarUnionExprSafe(key) || union == directProbe && scalarProjectionLiftable(key) {
			continue
		}
		if ranges == nil {
			ranges = builder.scalarUnionProbeRanges(join.Children[0])
		}
		if len(ranges) == 0 || !correlatedSetExpressionSafeWithColumns(key, ranges) {
			return unsupported()
		}
	}
	width := len(out.ProjectList)
	sets := []*plan.Node{union}
	var arms []scalarUnionArm
	var hasFilter, hasValue bool
	for i := 0; i < len(sets); i++ {
		for _, child := range sets[i].Children {
			n := builder.qry.Nodes[child]
			if n.NodeType == plan.Node_UNION_ALL || n.NodeType == plan.Node_UNION {
				sets = append(sets, n)
				continue
			}
			arm, err := builder.extractScalarUnionArm(n)
			if err != nil {
				return nil, err
			}
			hasFilter = hasFilter || arm.filter != nil
			hasValue = hasValue || arm.value != nil
			arms = append(arms, arm)
		}
	}
	if builder.subtreeContains(root, unsafeScalarUnionInput) {
		return unsupported()
	}
	// A range can match several hidden keys for one visible result. As
	// with a delayed filter, only SINGLE can count the surviving values.
	if !hasFilter && !hasValue && !(rangeProbe && probeDistinct) {
		return nil, nil
	}
	ref := out.ProjectList[0].GetCol()
	if len(out.BindingTags) != 1 || out.BindingTags[0] != ctx.projectTag || ref == nil || len(union.BindingTags) != 1 ||
		ref.ColPos != 0 || ref.RelPos != union.BindingTags[0] || out.Limit != nil || out.Offset != nil {
		return unsupported()
	}
	// An outer UNION can deduplicate after filtering on the existing
	// SINGLE probe key. Never count the extra operands as DISTINCT columns.
	if union.NodeType == plan.Node_UNION {
		typ := out.ProjectList[0].Typ
		if hasValue || !probeDistinct || join.JoinType != plan.Node_SINGLE || join.SingleJoinDistinctKey != nil {
			return unsupported()
		}
		join.SingleJoinDistinctKey = GetColExpr(typ, ctx.projectTag, 0)
	}
	for _, set := range sets {
		if len(set.ProjectList) != width || set.NodeType == plan.Node_UNION && join.SingleJoinDistinctKey == nil {
			return unsupported()
		}
		set.NodeType = plan.Node_UNION_ALL
	}
	if !hasFilter && !hasValue {
		return nil, nil
	}
	for _, input := range arms {
		arm := input.project
		if arm.NodeType != plan.Node_PROJECT || len(arm.ProjectList) != width || arm.Limit != nil || arm.Offset != nil {
			return unsupported()
		}
		for _, expr := range []*Expr{input.filter, input.value} {
			if expr != nil && (!exprHasColRef(expr) || !scalarProjectionLiftable(expr)) {
				return unsupported()
			}
		}
	}
	filters, values, err := builder.exportScalarUnionOperands(out, ctx, sets, arms)
	if err != nil {
		return nil, err
	}
	if len(filters) != 0 {
		if err := builder.applyScalarUnionFilters(join, keyCount, filters); err != nil {
			return nil, err
		}
	}
	if len(values) == 0 {
		return nil, nil
	}
	typ := out.ProjectList[0].Typ
	typ.NotNullable = false
	result, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "case", append(values, GetColExpr(typ, ctx.projectTag, 0)))
	if err != nil {
		return nil, err
	}
	if !makeTypeByPlan2Expr(result).Eq(makeTypeByPlan2Expr(out.ProjectList[0])) {
		return unsupported()
	}
	result.Typ = typ
	return result, nil
}

// Export raw column leaves once per arm. Both CASE expressions read the
// same discriminator and compatible arms share typed input positions.
func (builder *QueryBuilder) exportScalarUnionOperands(out *plan.Node, ctx *BindContext, sets []*plan.Node, arms []scalarUnionArm) (filters, values []*Expr, err error) {
	width := len(out.ProjectList)
	addSlot := func(typ plan.Type) {
		pos := int32(len(out.ProjectList))
		typ.NotNullable = false
		for _, set := range sets {
			left := builder.qry.Nodes[set.Children[0]]
			set.ProjectList = append(set.ProjectList, GetColExpr(typ, left.BindingTags[0], pos))
		}
		out.ProjectList = append(out.ProjectList, GetColExpr(typ, sets[0].BindingTags[0], pos))
	}
	addSlot(makePlan2Int64ConstExprWithType(0).Typ)

	for index, input := range arms {
		arm := input.project
		if input.filter == nil && input.value == nil {
			continue
		}
		marker := makePlan2Int64ConstExprWithType(int64(index + 1))
		arm.ProjectList = append(arm.ProjectList, marker)
		match, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*Expr{
			GetColExpr(out.ProjectList[width].Typ, ctx.projectTag, int32(width)), DeepCopyExpr(marker),
		})
		if err != nil {
			return nil, nil, err
		}
		lift := scalarLeafLifter(func(col *Expr) *Expr {
			typ := col.Typ
			typ.NotNullable = false
			for len(arm.ProjectList) < len(out.ProjectList) {
				slot := out.ProjectList[len(arm.ProjectList)].Typ
				if equalPlanType(&slot, &typ) {
					break
				}
				arm.ProjectList = append(arm.ProjectList, makeTypedNull(slot))
			}
			if len(arm.ProjectList) == len(out.ProjectList) {
				addSlot(typ)
			}
			return builder.pullupThroughProj(ctx, arm, ctx.projectTag, col)
		})
		if filter := input.filter; filter != nil {
			filters = append(filters, match, lift(filter))
		}
		if value := input.value; value != nil {
			values = append(values, DeepCopyExpr(match), lift(value))
		}
	}
	for _, input := range arms {
		arm := input.project
		for _, slot := range out.ProjectList[len(arm.ProjectList):] {
			arm.ProjectList = append(arm.ProjectList, makeTypedNull(slot.Typ))
		}
	}

	return filters, values, nil
}

// The normalized equality has the outer argument first. Nulling its key
// for skipped rows keeps them out of the hash match entirely. A fallible
// guard must stay at its original evaluation point.
func (builder *QueryBuilder) applyScalarUnionFilters(join *plan.Node, keyCount int, filters []*Expr) error {
	ctx := builder.GetContext()
	keys := join.OnList[:keyCount]
	if len(join.OnList) == keyCount+1 && scalarUnionExprSafe(join.OnList[keyCount]) {
		eq := keys[0].GetF()
		if eq.GetFunc().GetObjName() == "=" && len(eq.Args) == 2 && eq.Args[0].GetCol() != nil {
			outer := eq.Args[0]
			key, err := BindFuncExprImplByPlanExpr(ctx, "case", []*Expr{join.OnList[keyCount], outer, makeTypedNull(outer.Typ)})
			if err != nil {
				return err
			}
			if makeTypeByPlan2Expr(key).Eq(makeTypeByPlan2Expr(outer)) {
				keys[0], err = BindFuncExprImplByPlanExpr(ctx, "=", []*Expr{key, eq.Args[1]})
				if err != nil {
					return err
				}
				join.OnList = keys
			}
		}
	}
	test, err := BindFuncExprImplByPlanExpr(ctx, "case", append(filters, DeepCopyExpr(constTrue)))
	if err != nil {
		return err
	}
	// Keep both inputs inside CASE. A standalone arm predicate could
	// be pushed to the scan, or run before the branch guard.
	guard, err := combinePlanExprsBalanced(ctx, "and", DeepCopyExprList(join.OnList))
	if err != nil {
		return err
	}
	residual, err := BindFuncExprImplByPlanExpr(ctx, "case", []*Expr{guard, test, DeepCopyExpr(constFalse)})
	if err != nil {
		return err
	}
	join.OnList = append(keys, residual)
	return nil
}

// A non-equality predicate can select several inner keys for one outer row.
// Deduplicating on the inner key before filtering would count those keys as
// separate scalar results. Join each set operand to the outer row domain
// before its DISTINCT or GROUP BY, and carry the row identity in the set key.
func (builder *QueryBuilder) partitionCorrelatedInput(
	outerID, subID int32, kind plan.SubqueryRef_Type, ctx *BindContext,
	selective bool, demand *Expr, strictKeys, canEvaluateAllRows bool,
) (int32, *plan.Expr, bool, bool, error) {
	// Prove the inner boundary before copying any outer input. Spectator outer
	// rows must not introduce errors or repeat side effects.
	var columns []*Expr
	columnSet := make(map[[2]int32]bool)
	needsPartitioning := false
	rootDistinct := false
	hasDistinct := false
	correlationNeedsDomain := false
	hasUngrouped := false
	foundSet, foundWindow, fallibleWindow := false, false, false
	requiresExactDomain := false
	unsafeEquality := false
	unsafeSetValues := false
	var scans []int32
	var constrainedFilters []*Expr
	guardedFilters := make(map[int32]bool)
	filtersByScan := make(map[int32][]*Expr)
	setPage := builder.isExistentialSetPage(subID, kind)
	collectColumns := func(e *Expr) bool {
		compatible := true
		_ = visitPlanExprTree(e, func(expr *Expr) error {
			if corr := expr.GetCorr(); corr != nil {
				if corr.Depth != 1 {
					compatible = false
				} else if ref := [2]int32{corr.RelPos, corr.ColPos}; !columnSet[ref] {
					columnSet[ref] = true
					columns = append(columns, DeepCopyExpr(expr))
				}
			}
			return nil
		})
		return compatible
	}
	var check func(int32, bool, bool) bool
	check = func(id int32, inSet, beforeReduction bool) bool {
		node := builder.qry.Nodes[id]
		if (node.Limit != nil || node.Offset != nil) && (id != subID || !setPage) {
			return false
		}
		if len(node.OrderBy) > 0 && node.NodeType != plan.Node_PARTITION && node.NodeType != plan.Node_SORT ||
			node.RankOption != nil || node.NotCacheable || len(node.SourceStep) > 0 {
			return false
		}
		set := isSetOperation(node.NodeType)
		distinct := node.NodeType == plan.Node_DISTINCT
		hasDistinct = hasDistinct || distinct || node.NodeType == plan.Node_UNION
		_, derivedBoundary := builder.correlatedDerivedSetBoundary[id]
		unsafeSetValues = unsafeSetValues || !builder.correlatedSetNodeHasExactKeys(node)
		switch {
		case set:
			if len(node.Children) != 2 || len(node.BindingTags) != 1 {
				return false
			}
			foundSet = true
			// The common-key pull-up handles UNION only. Membership set
			// operators must retain the per-outer-row domain as a set key.
			needsPartitioning = needsPartitioning || (node.NodeType != plan.Node_UNION && node.NodeType != plan.Node_UNION_ALL)
		case node.NodeType == plan.Node_WINDOW:
			repeatable, total := windowInputSafety(node)
			if !repeatable {
				return false
			}
			foundWindow = true
			fallibleWindow = fallibleWindow || !total
		case node.NodeType == plan.Node_SORT:
			if len(builder.ctxByNode[subID].windows) == 0 {
				return false
			}
			for _, order := range node.OrderBy {
				if paginationHasCorrCol(order.Expr) || !correlatedSetExpressionSafe(order.Expr) {
					return false
				}
			}
		case node.NodeType == plan.Node_PARTITION:
			if len(node.Children) != 1 {
				return false
			}
		case setPage && inSet && singleRowSetInput(node):
			// A constant arm has no inner key to pull up. It contributes
			// once to every binding, including those with no table matches.
			needsPartitioning = true
		case node.NodeType == plan.Node_TABLE_SCAN:
			if !correlatedSetScan(node) {
				return false
			}
			scans = append(scans, id)
		case node.NodeType == plan.Node_PROJECT || node.NodeType == plan.Node_FILTER || distinct:
			if len(node.Children) != 1 {
				return false
			}
			if distinct {
				if derivedBoundary || !inSet {
					foundSet = true
					// A direct DISTINCT can retain a proven equality key: its
					// value is fixed for each matching outer row. Non-equality
					// correlations below it will require the outer domain.
					rootDistinct = rootDistinct || (!inSet && !derivedBoundary)
					needsPartitioning = needsPartitioning || (!inSet && derivedBoundary)
				}
			}
		case node.NodeType == plan.Node_AGG:
			if len(node.Children) != 1 || len(node.BindingTags) < 2 || slices.Contains(node.GroupingFlag, false) {
				return false
			}
			ungrouped := len(node.GroupBy) == 0
			for _, agg := range node.AggList {
				if hasCorrCol(agg) {
					return false
				}
				// The accumulator itself can fail (for example, decimal SUM).
				// Group only matching rows in the existing exact domain.
				if !paginationAggregateSafe(agg) {
					if kind != plan.SubqueryRef_SCALAR || !inSet || !aggregateDomainSafe(agg) {
						return false
					}
					requiresExactDomain, needsPartitioning = true, true
				}
				if ungrouped && aggexec.GetEmptyResultKind(agg.GetF().Func.Obj&function.DistinctMask) == aggexec.EmptyResultUnsupported {
					return false
				}
			}
			hasUngrouped = hasUngrouped || ungrouped
		default:
			return false
		}
		for _, exprs := range [][]*Expr{node.ProjectList, node.GroupBy, node.BlockFilterList} {
			for _, expr := range exprs {
				if hasCorrCol(expr) {
					// A direct arm projects before DISTINCT counts the page. Its
					// domain columns are still visible through a scan or filter.
					if !setPage || !inSet || node.NodeType != plan.Node_PROJECT ||
						!correlatedSetExpressionSafe(expr) || !collectColumns(expr) {
						return false
					}
					input := builder.qry.Nodes[node.Children[0]]
					if input.NodeType == plan.Node_FILTER && len(input.Children) == 1 {
						input = builder.qry.Nodes[input.Children[0]]
					}
					if input.NodeType != plan.Node_TABLE_SCAN && input.NodeType != plan.Node_VALUE_SCAN {
						return false
					}
					correlationNeedsDomain, needsPartitioning = true, true
					continue
				}
				if mysqlSpecialDisplayColumn(expr) != nil || argumentComparisonSafe(expr) ||
					setPage && node.NodeType == plan.Node_PROJECT && unionIntegerTextSource(expr) != nil {
					continue
				}
				// A repeatable scalar arm can still fail on rows outside its
				// correlated filter. Keep its projection above the domain join.
				if kind != plan.SubqueryRef_SCALAR || !inSet || node.NodeType != plan.Node_PROJECT ||
					!exprHasColRef(expr) || !correlatedScalarDomainRepeatableExpr(expr) {
					return false
				}
				// A bounded integer projection cannot fail on an unmatched
				// row. DISTINCT can keep its equality key without copying
				// the outer page, just as it does for a bare column.
				if rootDistinct && scalarDistinctIntegerSafe(expr) {
					continue
				}
				requiresExactDomain = true
			}
		}
		guardLocal := false
		for _, filter := range node.FilterList {
			correlated := hasCorrCol(filter)
			if !correlatedSetExpressionSafe(filter) {
				if !correlated && kind == plan.SubqueryRef_SCALAR && scalarPredicateSafe(filter, false) {
					continue
				}
				if setPage && !selective && builder.isPrepareStatement && containsDynamicParam(filter) &&
					correlatedScalarDomainPredicateSafe(filter) {
					// A local comparison binds in its own arm. A mixed
					// predicate can fail on a copied outer row, just as
					// a scalar projection can.
					if !correlated {
						continue
					}
					requiresExactDomain = true
				} else if correlated {
					constrainedFilters = append(constrainedFilters, filter)
				} else if inSet && kind == plan.SubqueryRef_SCALAR && node.NodeType == plan.Node_FILTER &&
					exprHasColRef(filter) && scalarProjectionLiftable(filter) {
					guardLocal = true
				} else {
					return false
				}
			}
			if !correlated {
				continue
			}
			if !collectColumns(filter) {
				return false
			}
			unsafeEquality = unsafeEquality || unsafeCorrelatedSetEquality(filter)
			if node.NodeType != plan.Node_FILTER || !inSet ||
				builder.qry.Nodes[node.Children[0]].NodeType != plan.Node_TABLE_SCAN {
				return false
			}
			scanID := node.Children[0]
			filtersByScan[scanID] = append(filtersByScan[scanID], filter)
			correlationNeedsDomain = correlationNeedsDomain || !correlatedSetEquality(filter)
			needsPartitioning = needsPartitioning || correlationNeedsDomain
		}
		if guardLocal {
			if len(filtersByScan[node.Children[0]]) == 0 {
				return false
			}
			guardedFilters[id] = true
			needsPartitioning = needsPartitioning || beforeReduction
		}
		for _, child := range node.Children {
			if !check(child, inSet || set || distinct || node.NodeType == plan.Node_WINDOW,
				beforeReduction || distinct || node.NodeType == plan.Node_AGG) {
				return false
			}
		}
		return true
	}
	if !check(subID, false, false) || !(foundSet || foundWindow) || len(columns) == 0 {
		return subID, nil, false, false, nil
	}
	// Decide after checking every arm. DISTINCT needs the projected value
	// before SINGLE, regardless of which arm supplied the fallible expression.
	if hasDistinct && requiresExactDomain {
		needsPartitioning = true
	}
	if len(guardedFilters) != 0 {
		// Let SINGLE filter direct matches only if it can also preserve
		// every duplicate boundary, including an inner UNION under UNION ALL.
		union, probeDistinct := builder.scalarUnionLookupInput(builder.qry.Nodes[subID])
		if !needsPartitioning && union != nil && (!hasDistinct || probeDistinct) {
			return subID, nil, false, false, nil
		}
		requiresExactDomain, needsPartitioning = true, true
	}
	if requiresExactDomain {
		// A plain scan may still include rows that a pending LIMIT or
		// OFFSET will discard. A fallible arm must never see those rows.
		if !canEvaluateAllRows {
			return subID, nil, false, false, moerr.NewNYI(builder.GetContext(), "correlated set without a safe evaluation boundary")
		}
		if !foundSet || unsafeSetValues || foundWindow || builder.isForUpdate || builder.qry.StmtType != plan.Query_SELECT {
			return subID, nil, false, false, nil
		}
		// A direct lookup can defer its value until the final match. A
		// partitioned arm needs the scalar that decides demand before it
		// filters or aggregates, even though SINGLE preserves row count.
		input := builder.correlatedSetRowInput(outerID)
		if !needsPartitioning || input == outerID || demand == nil || builder.scalarDemandAvailable(input, demand) {
			outerID = input
		}
		needsPartitioning = true
	}
	if foundWindow {
		// Appending a GROUP BY key would lose the implicit empty group.
		needsPartitioning = needsPartitioning || hasUngrouped || fallibleWindow
		// An exact inner equality key needs no copy of the outer input.
		// All other correlations must filter each parameter's rows first.
		for _, filters := range filtersByScan {
			if _, ok := correlatedWindowKeys(filters); !ok {
				needsPartitioning = true
			}
		}
		if !foundSet && !needsPartitioning {
			return subID, nil, false, false, nil
		}
	}
	// Consider the input below pagination as a candidate domain. The checks
	// below must prove it safe before copying it; the final join still
	// enforces cardinality on the actual selected rows.
	outerRoot := outerID
	if input, ok := correlatedSetInputBeforePage(builder.qry.Nodes[outerID]); ok {
		outerID = input
	}
	// A domain is keyed either by one source row or by the values of all
	// correlated columns. The latter also handles joined and null-extended
	// outer inputs while preserving duplicate outer rows.
	slices.SortFunc(columns, func(a, b *Expr) int {
		if a.GetCorr().RelPos != b.GetCorr().RelPos {
			return int(a.GetCorr().RelPos) - int(b.GetCorr().RelPos)
		}
		return int(a.GetCorr().ColPos) - int(b.GetCorr().ColPos)
	})
	outerTags := make(map[int32]bool)
	for _, tag := range builder.enumerateTags(outerID) {
		outerTags[tag] = true
	}
	sourceTag := columns[0].GetCorr().RelPos
	singleSource := true
	for _, column := range columns {
		corr := column.GetCorr()
		if !outerTags[corr.RelPos] {
			return subID, nil, false, false, nil
		}
		singleSource = singleSource && corr.RelPos == sourceTag
	}
	var outerScan *plan.Node
	var outerKey *Expr
	var outerFilters []*Expr
	var scanDomain bool
	if singleSource {
		outerScan, outerKey, outerFilters, scanDomain = builder.correlatedSetScanDomain(outerID, sourceTag)
	}
	var outerPage *plan.Node
	if outerID != outerRoot {
		outerPage = builder.prepareCorrelatedSetPage(outerRoot, outerScan, outerKey, columns, requiresExactDomain)
		if requiresExactDomain && outerPage == nil {
			// Falling back to the unbounded input could evaluate a discarded row.
			return subID, nil, false, false, moerr.NewNYI(builder.GetContext(), "correlated set without a safe evaluation boundary")
		}
		if outerPage != nil {
			// The copied input owns its filters, including bound parameters.
			scanDomain, outerFilters = true, nil
		}
	}
	// A filtered scan is exact. A preserved join input can be a superset.
	// Scalar projections need distinct parameter tuples. EXISTS can use
	// the row identity directly and share repeated tuples via sharePage.
	if requiresExactDomain && outerID == outerRoot {
		input := builder.qry.Nodes[outerID]
		if input.NodeType == plan.Node_FILTER && len(input.Children) == 1 {
			input = builder.qry.Nodes[input.Children[0]]
		}
		if !scanDomain || input != outerScan || (!setPage && !columnSet[[2]int32{sourceTag, outerKey.GetCol().ColPos}]) {
			scanDomain, outerFilters = false, nil
		}
	}
	valueDomainSafe := false
	var whereFilters []*Expr
	grouped := requiresExactDomain && singleSource && sourceTag == ctx.groupTag
	if grouped {
		// WHERE already belongs to the grouping input. Reuse the aggregate
		// domain proof for the surviving group keys, HAVING and demand.
		outerTags, outerFilters, valueDomainSafe = builder.aggregateDomainFilters(outerID, ctx, columns, subID, selective, false, demand)
		if !valueDomainSafe {
			return subID, nil, false, false, nil
		}
	} else {
		whereFilters = splitPlanConjunctions(ctx.whereFilters)
	}
	if scanDomain {
		scanTags := map[int32]bool{sourceTag: true}
		// A preserved input may still be filtered by WHERE conditions on other
		// bindings. Use the actual outer relation when a semijoin can both
		// apply those conditions and avoid materializing duplicate matches.
		filters := whereFilters
		if selective && demand != nil {
			filters = append(slices.Clone(filters), demand)
		}
		externalFilter := false
		for _, filter := range filters {
			if containsOnlyTags(filter, outerTags) && !containsOnlyTags(filter, scanTags) && !hasCorrCol(filter) &&
				paginationExpressionSafeWithLiteralCasts(filter, true) {
				externalFilter = true
				break
			}
		}
		if externalFilter && builder.correlatedSetValueDomainSafe(outerID, columns) {
			var safeFilters []*Expr
			for _, filter := range filters {
				if containsOnlyTags(filter, outerTags) && !hasCorrCol(filter) &&
					paginationExpressionSafeWithLiteralCasts(filter, true) {
					safeFilters = append(safeFilters, filter)
				}
			}
			_, _, _, valueDomainSafe = builder.correlatedSetDomainSemiJoin(outerID, columns, safeFilters)
			if valueDomainSafe {
				scanDomain, outerFilters = false, nil
			}
		}
		if scanDomain {
			outerTags = scanTags
		}
	}
	// Keep bounded inputs intact. Only share a plain scan across page
	// evaluations when the parameter tuples can benefit from grouping.
	sharePage := setPage && outerID == outerRoot && scanDomain && outerScan.NodeId == outerID &&
		builder.mayRepeatSetKeys(outerScan.TableDef, columns, nil)
	if (foundWindow || sharePage) && scanDomain && !columnSet[[2]int32{sourceTag, outerKey.GetCol().ColPos}] &&
		builder.qry.StmtType == plan.Query_SELECT && !builder.isForUpdate && builder.correlatedSetValueDomainSafe(outerScan.NodeId, columns) {
		outerID, scanDomain, valueDomainSafe = outerScan.NodeId, false, true
	}
	if !scanDomain && outerKey != nil {
		ref := outerKey.GetCol()
		if !columnSet[[2]int32{ref.RelPos, ref.ColPos}] {
			// Distinct parameter tuples can be shared across source rows unless
			// the tuple already includes the source's unique identity.
			outerKey = nil
			if len(columns) == 1 && columns[0].Typ.NotNullable &&
				correlatedPaginationPartitionTypeSupported(types.T(columns[0].Typ.Id)) {
				col := columns[0].GetCorr()
				if col.ColPos >= 0 && int(col.ColPos) < len(outerScan.TableDef.Cols) &&
					outerScan.TableDef.Cols[col.ColPos] != nil &&
					outerScan.TableDef.Cols[col.ColPos].Typ.NotNullable {
					// A non-null integer's native equality is also its exact
					// parameter identity; no tuple encoding is needed.
					outerKey = DeepCopyExpr(columns[0])
				}
			}
		}
	}
	if outerKey != nil {
		if ref := outerKey.GetCol(); ref != nil {
			outerKey.Expr = &plan.Expr_Corr{Corr: &plan.CorrColRef{RelPos: ref.RelPos, ColPos: ref.ColPos, Depth: 1}}
		}
	}
	if !scanDomain {
		mode := ordinarySetDomain
		if requiresExactDomain {
			mode = exactSetDomain
		}
		if builder.isForUpdate || builder.qry.StmtType != plan.Query_SELECT ||
			(!valueDomainSafe && !builder.correlatedSetValueDomainInputSafe(outerID, columns, mode, nil)) {
			return subID, nil, false, false, nil
		}
		if outerKey == nil {
			var err error
			outerKey, err = BindFuncExprImplByPlanExpr(builder.GetContext(), function.SerialFullFunctionName, DeepCopyExprList(columns))
			if err != nil {
				return subID, nil, false, false, err
			}
			outerKey.Typ.NotNullable = true
		}
	}

	guarded := selective
	if guarded && !grouped {
		if demand != nil && !hasCorrCol(demand) && containsOnlyTags(demand, outerTags) &&
			argumentComparisonSafe(demand) {
			outerFilters = append(outerFilters, demand)
		} else {
			if strictKeys || hasUngrouped || fallibleWindow || requiresExactDomain || !correlationNeedsDomain || unsafeEquality || len(constrainedFilters) != 0 {
				return subID, nil, false, false, nil
			}
			// The existing total non-equality domain can also evaluate extra rows.
			guarded = false
		}
	}
	if !needsPartitioning && (!rootDistinct || !unsafeEquality) {
		filters := make([][]*Expr, len(scans))
		for i, scan := range scans {
			filters[i] = filtersByScan[scan]
		}
		if (!strictKeys || !unsafeEquality && !unsafeSetValues) && sameCorrelatedSetFilters(filters) && (!hasUngrouped ||
			kind == plan.SubqueryRef_SCALAR && builder.scalarSetHasSharedAggregateInput(subID)) {
			if len(constrainedFilters) == 0 {
				// The common-key input is total; only the final join must be
				// restricted to rows that demand the subquery result.
				return subID, nil, guarded, true, nil
			}
			if !selective && !slices.ContainsFunc(whereFilters, hasSubquery) {
				// A projection probes the filtered input directly. While binding
				// WHERE, apply its safe conjuncts to the domain before using
				// their bounds. The final join alone cannot enforce them.
				return subID, nil, false, false, nil
			}
		}
	}
	if unsafeEquality {
		return subID, nil, false, false, nil
	}
	if unsafeSetValues && (strictKeys || hasUngrouped || !correlationNeedsDomain) {
		return subID, nil, false, false, nil
	}

	for _, filter := range whereFilters {
		// A bound parameter is stable while repeating the original WHERE
		// within this execution, including its binder-inserted integer cast.
		safe := containsOnlyTags(filter, outerTags) && !hasCorrCol(filter) &&
			(paginationExpressionSafeWithLiteralCasts(filter, true) ||
				requiresExactDomain && correlatedScalarDomainPredicateSafe(filter))
		if (requiresExactDomain || fallibleWindow) && !safe {
			current, other := correlatedScalarDomainSubqueries(filter, subID)
			if !current || other {
				return subID, nil, false, false, nil
			}
		}
		if guarded && !safe {
			return subID, nil, false, false, moerr.NewNYI(builder.GetContext(), "conditional correlated set without a safe outer filter")
		}
		if safe && outerPage == nil && (guarded || requiresExactDomain || !scanDomain || containsTag(filter, sourceTag)) {
			outerFilters = append(outerFilters, filter)
		}
	}
	if len(constrainedFilters) != 0 {
		ranges := integerRangesFromFilters(outerFilters)
		for _, filter := range constrainedFilters {
			if !correlatedSetExpressionSafeWithColumns(filter, ranges) {
				return subID, nil, false, false, nil
			}
		}
	}
	outerDomain := func() (int32, *Expr, map[[2]int32]*Expr) {
		if !scanDomain {
			return builder.copyCorrelatedSetValueDomain(outerID, ctx, outerFilters, columns, outerKey)
		}
		var source, tag int32
		if outerPage == nil {
			filters := append(slices.Clone(outerScan.FilterList), outerFilters...)
			source = builder.copyScanForIndexPrefilter(ctx, outerScan, filters)
			tag = builder.qry.Nodes[source].BindingTags[0]
		} else {
			tags := make(map[int32]int32)
			source = builder.copyCorrelatedSetInput(outerPage.Children[0], ctx, tags)
			tag = tags[sourceTag]
			page := DeepCopyNode(outerPage)
			page.Children = []int32{source}
			for _, order := range page.OrderBy {
				remapCorrelatedSetDomainExpr(order.Expr, tags)
			}
			source = builder.appendNode(page, ctx)
			// Demand is evaluated on the selected page, not before OFFSET.
			if len(outerFilters) != 0 {
				filters := DeepCopyExprList(outerFilters)
				for _, filter := range filters {
					remapCorrelatedSetDomainExpr(filter, tags)
				}
				source = builder.appendNode(&plan.Node{NodeType: plan.Node_FILTER, Children: []int32{source}, FilterList: filters}, ctx)
			}
		}
		mapping := make(map[[2]int32]*Expr, len(columns))
		for _, column := range columns {
			corr := column.GetCorr()
			mapping[[2]int32{corr.RelPos, corr.ColPos}] = GetColExpr(column.Typ, tag, corr.ColPos)
		}
		return source, GetColExpr(outerKey.Typ, tag, outerKey.GetCorr().ColPos), mapping
	}
	var partition func(int32) (int32, *Expr, map[[2]int32]*Expr, error)
	partition = func(id int32) (int32, *Expr, map[[2]int32]*Expr, error) {
		node := builder.qry.Nodes[id]
		if node.NodeType == plan.Node_TABLE_SCAN || node.NodeType == plan.Node_VALUE_SCAN {
			source, key, mapping := outerDomain()
			if node.NodeType == plan.Node_VALUE_SCAN {
				// The constant projection can read the domain directly.
				return source, key, mapping, nil
			}
			join := builder.appendNode(&plan.Node{
				NodeType: plan.Node_JOIN,
				JoinType: plan.Node_INNER,
				Children: []int32{id, source},
				SpillMem: builder.joinSpillMem,
			}, ctx)
			return join, key, mapping, nil
		}
		left, key, mapping, err := partition(node.Children[0])
		if err != nil {
			return 0, nil, nil, err
		}
		node.Children[0] = left
		switch node.NodeType {
		case plan.Node_FILTER, plan.Node_PROJECT:
			if guardedFilters[id] {
				// Leave the correlation on the join. Evaluate the local
				// predicate in batches on matched rows before reduction.
				var late []*Expr
				early := node.FilterList[:0]
				for _, f := range node.FilterList {
					if hasCorrCol(f) || scalarUnionExprSafe(f) {
						early = append(early, f)
					} else {
						late = append(late, f)
					}
				}
				node.FilterList = early
				id = builder.appendRowBoundFilter(ctx, id, late, nil)
			}
			exprs := node.FilterList
			if node.NodeType == plan.Node_PROJECT {
				exprs = node.ProjectList
			}
			for _, input := range exprs {
				err = visitPlanExprTree(input, func(expr *Expr) error {
					if c := expr.GetCorr(); c != nil {
						col := mapping[[2]int32{c.RelPos, c.ColPos}]
						if col == nil {
							return moerr.NewInternalError(builder.GetContext(), "missing correlated set domain column")
						}
						*expr = *DeepCopyExpr(col)
					}
					return nil
				})
				if err != nil {
					return 0, nil, nil, err
				}
			}
			if node.NodeType == plan.Node_PROJECT {
				key = builder.pullupThroughProj(ctx, node, node.BindingTags[0], key)
			}
		case plan.Node_WINDOW:
			builder.addWindowPartitionKeys(node, []*Expr{key}, ctx)
		case plan.Node_AGG:
			ungrouped := len(node.GroupBy) == 0
			key = builder.pullupThroughAgg(ctx, node, node.BindingTags[0], key)
			if ungrouped {
				domainForAggregate := func() (int32, *Expr) {
					input, inputKey, _ := outerDomain()
					return input, inputKey
				}
				id, key, err = builder.completeCorrelatedSetAggregate(id, key, domainForAggregate, ctx)
				if err != nil {
					return 0, nil, nil, err
				}
			}
		default:
			if isSetOperation(node.NodeType) {
				node.Children[1], _, _, err = partition(node.Children[1])
				if err != nil {
					return 0, nil, nil, err
				}
				if setPage && node.NodeType == plan.Node_UNION {
					// Recheck the actual inputs after join ordering and projection pruning.
					builder.distinctPageUnions = append(builder.distinctPageUnions, id)
				}
				key = builder.pullupThroughProj(ctx, node, node.BindingTags[0], key)
			}
		}
		return id, key, mapping, nil
	}
	root, key, _, err := partition(subID)
	if err != nil {
		return subID, nil, false, false, err
	}
	if setPage {
		root, key, err = builder.filterExistentialSetPage(root, key, ctx)
		if err != nil {
			return 0, nil, false, false, err
		}
	}
	predicate, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*Expr{outerKey, key})
	return root, predicate, guarded, false, err
}

// UnionDistinctProbe permits local suppression of identical probe rows
// before an INNER join expands them. The parent UNION still performs the
// complete DISTINCT, so dropping this hint is always safe.
const UnionDistinctProbe = "union_distinct_probe"

// Match the direct arm again after physical orientation and column remapping.
// A LIMIT, a computed value or a residual predicate between the scan and
// UNION could observe either multiplicity or evaluation count.
func (builder *QueryBuilder) distinctProbeJoin(id int32) *plan.Node {
	plain := func(n *plan.Node) bool {
		if n.Limit != nil || n.Offset != nil || n.RankOption != nil || len(n.FilterList) != 0 ||
			len(n.OrderBy) != 0 || n.NotCacheable || n.ExtraOptions != "" {
			return false
		}
		for _, expr := range n.ProjectList {
			if expr.GetCol() == nil {
				return false
			}
		}
		return true
	}
	join := builder.qry.Nodes[id]
	if join.NodeType == plan.Node_PROJECT && len(join.Children) == 1 && plain(join) {
		join = builder.qry.Nodes[join.Children[0]]
	}
	if join.NodeType != plan.Node_JOIN || join.JoinType != plan.Node_INNER || join.IsRightJoin ||
		len(join.Children) != 2 || len(join.OnList) != 1 || !plain(join) {
		return nil
	}
	eq := join.OnList[0].GetF()
	if !IsEqualFunc(eq.GetFunc().GetObj()) || len(eq.Args) != 2 {
		return nil
	}
	for _, arg := range eq.Args {
		if arg.GetCol() == nil || !types.T(arg.Typ.Id).IsInteger() {
			return nil
		}
	}
	probe := builder.qry.Nodes[join.Children[0]]
	if !ordinarySetScan(probe) {
		return nil
	}
	for _, expr := range probe.ProjectList {
		if expr.GetCol() == nil || !types.T(expr.Typ.Id).IsInteger() {
			return nil
		}
	}
	return join
}

func (builder *QueryBuilder) canUseDistinctPageProbe() bool {
	return len(builder.qry.Steps) == 1 && builder.qry.StmtType == plan.Query_SELECT && !builder.isForUpdate
}

// A UNION (never UNION ALL) discards duplicates across the whole row.
// In a direct scan arm, equal integer inputs to both the projection and
// predicate are interchangeable. Collapse them before joining hot keys
// to the parameter domain. The UNION still removes cross-arm duplicates.
func (builder *QueryBuilder) groupDistinctSetArm(id int32) {
	// Prefer the bounded probe path over a blocking full-table DISTINCT.
	if builder.canUseDistinctPageProbe() && builder.distinctProbeJoin(id) != nil {
		return
	}
	project := builder.qry.Nodes[id]
	if project.NodeType != plan.Node_PROJECT || len(project.Children) != 1 || len(project.FilterList) != 0 {
		return
	}
	join := builder.qry.Nodes[project.Children[0]]
	if join.NodeType != plan.Node_JOIN || join.JoinType != plan.Node_INNER || len(join.OnList) == 0 || len(join.ProjectList) != 0 {
		return
	}
	// Even a small domain can repeat one hot join key across many bindings.
	// Deduplicate before that fanout. A selective domain can still filter
	// the scan on the join key, which groupSetScan collects first.
	input := join.Children[0]
	grouped := builder.groupSetScan(input, builder.ctxByNode[id], join,
		join.OnList, join.FilterList, project.ProjectList)
	if grouped != input {
		join.Children[0] = grouped
		builder.registerSetProbeGroup(grouped, plan.Node_INNER)
	}
}

// This is a cost estimate only. Runtime filter generation validates the
// final join orientation, delivery and exact key encoding independently.
func (builder *QueryBuilder) selectiveSetArm(arm *plan.Node, keyNDV float64) bool {
	if arm == nil || len(arm.OnList) != 1 {
		return false
	}
	eq := arm.OnList[0].GetF()
	if !IsEqualFunc(eq.GetFunc().GetObj()) || len(eq.Args) != 2 || eq.Args[0].GetCol() == nil || eq.Args[1].GetCol() == nil {
		return false
	}
	rows := builder.qry.Nodes[arm.Children[1]].GetStats().GetOutcnt()
	return builder.setProbeEnabled() && builder.setProbeFits(rows) && selectiveSetKeys(rows, keyNDV)
}

func (builder *QueryBuilder) setProbeEnabled() bool {
	return builder.optimizerHints == nil || builder.optimizerHints.runtimeFilter == 0 && builder.optimizerHints.forceOneCN == 0
}

func (builder *QueryBuilder) setProbeFits(rows float64) bool {
	return rows > 0 && rows <= float64(GetInFilterCardLimit(builder.compCtx.GetProcess().GetService()))
}

func selectiveSetKeys(rows, keyNDV float64) bool {
	return keyNDV > 0 && rows/keyNDV < runtimeFilterMaxBuildRatio
}

// After the complete set has applied its own duplicate semantics, a
// positive LIMIT has a witness iff more than OFFSET rows remain per key.
// Count rows (including NULL) without sorting or numbering the partition.
func (builder *QueryBuilder) filterExistentialSetPage(root int32, key *Expr, ctx *BindContext) (int32, *Expr, error) {
	page := builder.qry.Nodes[root]
	limit, _ := getLiteralUint64(page.Limit)
	offset, err := builder.correlatedPageOffset(page, limit)
	if err != nil {
		return 0, nil, err
	}
	page.Limit, page.Offset = nil, nil
	if offset == 0 {
		return root, key, nil
	}
	agg, err := builder.newSetGroup(root, true)
	if err != nil {
		return 0, nil, err
	}
	agg.GroupBy = []*Expr{key}
	ref := GetColExpr(agg.AggList[0].Typ, agg.BindingTags[1], 0)
	more, err := BindFuncExprImplByPlanExpr(builder.GetContext(), ">", []*Expr{ref, makePlan2Int64ConstExprWithType(int64(offset))})
	if err != nil {
		return 0, nil, err
	}
	// This is a HAVING condition, never a predicate on the input. Give it
	// one owner even when a semi join pushes both inferred and local filters.
	agg.FilterList = []*Expr{more}
	return builder.appendNode(agg, ctx), GetColExpr(key.Typ, agg.BindingTags[0], 0), nil
}

// Scalar UNION DISTINCT can use the common-key path if every aggregate arm
// has the same input and returns NULL when that input is empty.
func (builder *QueryBuilder) scalarSetHasSharedAggregateInput(id int32) bool {
	for {
		node := builder.qry.Nodes[id]
		if node.Limit != nil || node.Offset != nil || len(node.OrderBy) != 0 || node.RankOption != nil || node.NotCacheable {
			return false
		}
		if node.NodeType == plan.Node_UNION {
			if !builder.sameUngroupedSetInput(node) {
				return false
			}
			for _, child := range node.Children {
				if int(child) >= len(builder.ctxByNode) || builder.ctxByNode[child] == nil ||
					!scalarAggregateResultReturnsNullOnEmpty(builder.ctxByNode[child]) {
					return false
				}
			}
			return true
		}
		if node.NodeType != plan.Node_PROJECT || len(node.Children) != 1 {
			return false
		}
		for _, expr := range node.ProjectList {
			if expr.GetCol() == nil {
				return false
			}
		}
		id = node.Children[0]
	}
}

// completeCorrelatedSetAggregate restores one empty-input aggregate result
// per outer row before a set operation observes the branch's values.
func (builder *QueryBuilder) completeCorrelatedSetAggregate(id int32, groupKey *Expr, domain func() (int32, *Expr), ctx *BindContext) (int32, *Expr, error) {
	node := builder.qry.Nodes[id]
	oldTag := node.BindingTags[1]
	newTag := builder.genNewBindTag()
	node.BindingTags[1] = newTag
	builder.tag2NodeID[newTag] = id
	domainID, domainKey := domain()
	// The join and the projection above it remap column references
	// independently. Keep their copies of the parameter key separate.
	on, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*Expr{DeepCopyExpr(domainKey), groupKey})
	if err != nil {
		return 0, nil, err
	}
	joined := builder.appendNode(&plan.Node{NodeType: plan.Node_JOIN, JoinType: plan.Node_LEFT,
		Children: []int32{domainID, id}, OnList: []*Expr{on}, SpillMem: builder.joinSpillMem}, ctx)
	marker := DeepCopyExpr(groupKey)
	marker.Typ.NotNullable = false
	missing, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "isnull", []*Expr{marker})
	if err != nil {
		return 0, nil, err
	}
	values := make([]*Expr, 0, len(node.AggList)+1)
	for i, aggregate := range node.AggList {
		value := GetColExpr(aggregate.Typ, newTag, int32(i))
		value.Typ.NotNullable = false
		kind := aggexec.GetEmptyResultKind(aggregate.GetF().Func.Obj & function.DistinctMask)
		if kind != aggexec.EmptyResultNull {
			empty, err := makeAggregateEmptyResultExpr(kind, aggregate.Typ)
			if err != nil {
				return 0, nil, err
			}
			value, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "case", []*Expr{DeepCopyExpr(missing), empty, value})
			if err != nil {
				return 0, nil, err
			}
		}
		values = append(values, value)
	}
	keyPos := int32(len(values))
	values = append(values, domainKey)
	project := builder.appendNode(&plan.Node{NodeType: plan.Node_PROJECT, Children: []int32{joined},
		ProjectList: values, BindingTags: []int32{oldTag}}, ctx)
	return project, GetColExpr(domainKey.Typ, oldTag, keyPos), nil
}

func correlatedSetScan(node *plan.Node) bool {
	return len(node.BindingTags) == 1 && ordinarySetScan(node)
}

// Physical scans no longer have their logical binding tags.
func ordinarySetScan(node *plan.Node) bool {
	return node.NodeType == plan.Node_TABLE_SCAN && node.TableDef != nil &&
		node.TableDef.TableType == catalog.SystemOrdinaryRel &&
		!node.TableDef.IsTemporary && !node.TableDef.IsDynamic && node.TableDef.ViewSql == nil &&
		len(node.Children) == 0 && !node.NotCacheable &&
		node.Limit == nil && node.Offset == nil && len(node.OrderBy) == 0 && node.RankOption == nil
}
