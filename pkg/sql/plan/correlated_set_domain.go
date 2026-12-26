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

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// Scalar joins and ordinary windows preserve the input rows. Use their
// input only when the correlation and demand still bind there. In particular,
// never cross a filter, rank restriction or page to obtain a larger domain.
func (builder *QueryBuilder) correlatedSetRowInput(root int32) int32 {
	for root >= 0 && int(root) < len(builder.qry.Nodes) {
		node := builder.qry.Nodes[root]
		if node == nil || node.Limit != nil || node.Offset != nil || node.RankOption != nil ||
			node.NotCacheable || node.IsEnd || len(node.FilterList) != 0 || len(node.BlockFilterList) != 0 ||
			len(node.ProjectList) != 0 || len(node.SourceStep) != 0 || len(node.LockTargets) != 0 {
			return root
		}
		switch node.NodeType {
		case plan.Node_JOIN:
			if node.JoinType != plan.Node_SINGLE || node.IsRightJoin || len(node.Children) != 2 || len(node.OrderBy) != 0 {
				return root
			}
		case plan.Node_WINDOW, plan.Node_PARTITION:
			if len(node.Children) != 1 {
				return root
			}
		default:
			return root
		}
		root = node.Children[0]
	}
	return root
}

// A copied page must select the same rows. Preserve the original input
// (including WHERE) and the order through the unique key. For an exact
// domain only, use the scan row identity to break otherwise unspecified
// ties in both reads. Never impose an order just to optimize a total arm.
func (builder *QueryBuilder) prepareCorrelatedSetPage(root int32, scan *plan.Node, key *Expr, columns []*Expr, exact bool) *plan.Node {
	if builder.qry.StmtType != plan.Query_SELECT || builder.isForUpdate || builder.sqlCalcFoundRows || scan == nil || scan.TableDef == nil ||
		len(scan.BindingTags) != 1 {
		return nil
	}
	page := builder.qry.Nodes[builder.correlatedSetRowInput(root)]
	input, ok := correlatedSetInputBeforePage(page)
	if !ok || len(page.BindingTags) != 0 || !staticIntegerLiteral(page.Limit) ||
		page.Offset != nil && !staticIntegerLiteral(page.Offset) || blockTopLimit(page.Limit, page.Offset) == nil {
		return nil
	}
	if input != scan.NodeId {
		filter := builder.qry.Nodes[input]
		if !exact || filter.NodeType != plan.Node_FILTER || len(filter.Children) != 1 || filter.Children[0] != scan.NodeId {
			return nil
		}
	}
	if key.GetCol() == nil || scan.SampleFunc != nil || len(scan.RuntimeFilterProbeList) != 0 ||
		!builder.correlatedSetValueDomainInputSafe(input, columns, exactSetDomain, nil) {
		return nil
	}
	// For total arms, only duplicate pagination when the scan can provide
	// the order cheaply. An exact domain needs the page for correctness.
	if !exact && (len(page.OrderBy) == 0 || !canPushPrimaryKeyOrderedLimit(scan, key.GetCol())) {
		return nil
	}
	for i, order := range page.OrderBy {
		expr := order.GetExpr()
		col := expr.GetCol()
		if col == nil || col.RelPos != scan.BindingTags[0] || col.ColPos < 0 || int(col.ColPos) >= len(scan.TableDef.Cols) ||
			scan.TableDef.Cols[col.ColPos].Typ.Id != expr.Typ.Id {
			return nil
		}
		if col.ColPos == key.GetCol().ColPos {
			if i+1 == len(page.OrderBy) {
				return page
			}
			// The original sort still evaluates any trailing keys.
			ordered := *page
			ordered.OrderBy = page.OrderBy[: i+1 : i+1]
			return &ordered
		}
		if !exact || !types.T(expr.Typ.Id).IsInteger() {
			return nil
		}
	}
	page.OrderBy = append(page.OrderBy, &plan.OrderBySpec{Expr: DeepCopyExpr(key), Flag: plan.OrderBySpec_INTERNAL})
	return page
}

// The input of a plain pagination node is a superset of its output. Callers
// must prove the correlated set expressions are total before using it as a
// domain, since it may contain rows that pagination will discard.
func correlatedSetInputBeforePage(node *plan.Node) (int32, bool) {
	if node == nil || node.NodeType != plan.Node_SORT || len(node.Children) != 1 ||
		(node.Limit == nil && node.Offset == nil) || node.RankOption != nil || node.NotCacheable || node.IsEnd ||
		len(node.FilterList) != 0 || len(node.BlockFilterList) != 0 || len(node.ProjectList) != 0 ||
		len(node.OnList) != 0 || len(node.SourceStep) != 0 || len(node.LockTargets) != 0 {
		return 0, false
	}
	return node.Children[0], true
}

// correlatedSetScanDomain finds a source identity that survives the outer
// input. The boolean reports whether the scan alone is the full domain; an
// inner join can filter source rows and must remain in the copied input.
func (builder *QueryBuilder) correlatedSetScanDomain(outerID, tag int32) (*plan.Node, *Expr, []*Expr, bool) {
	scanID, ok := builder.tag2NodeID[tag]
	if !ok || !correlatedSetScan(builder.qry.Nodes[scanID]) || builder.qry.Nodes[scanID].BindingTags[0] != tag {
		return nil, nil, nil, false
	}
	scan := builder.qry.Nodes[scanID]
	// Copying a limited scan can select a different set of rows on the two
	// reads. Only an unbounded scan can provide a complete source domain.
	if scan.Limit != nil || scan.Offset != nil || scan.RankOption != nil {
		return nil, nil, nil, false
	}
	key := builder.paginationOuterIdentity(scanID)
	if key == nil {
		return nil, nil, nil, false
	}
	var filters []*Expr
	scanOnly := true
	for outerID != scanID {
		node := builder.qry.Nodes[outerID]
		// The input below pagination contains the selected source rows, even
		// when an earlier SINGLE join sits above the boundary. The caller
		// completes the safety proof before it copies this candidate domain.
		if input, ok := correlatedSetInputBeforePage(node); ok {
			outerID = input
			continue
		}
		if node.Limit != nil || node.Offset != nil || node.NotCacheable {
			return nil, nil, nil, false
		}
		if node.NodeType == plan.Node_FILTER && len(node.Children) == 1 {
			filters = append(filters, node.FilterList...)
			outerID = node.Children[0]
			continue
		}
		if node.NodeType != plan.Node_JOIN || len(node.Children) != 2 || len(node.FilterList) != 0 || len(node.ProjectList) != 0 {
			return nil, nil, nil, false
		}
		if builder.isForUpdate || builder.qry.StmtType != plan.Query_SELECT {
			return nil, nil, nil, false
		}
		chosen := -1
		for child := range 2 {
			if !slices.Contains(builder.enumerateTags(node.Children[child]), tag) || nodeNullExtendsChild(node, child) {
				continue
			}
			switch node.JoinType {
			case plan.Node_INNER:
				chosen = child
				scanOnly = false
			case plan.Node_LEFT, plan.Node_RIGHT:
				chosen = child
			case plan.Node_SINGLE, plan.Node_MARK:
				if child == 0 && !node.IsRightJoin {
					chosen = child
				}
			}
			break
		}
		if chosen < 0 {
			return nil, nil, nil, false
		}
		outerID = node.Children[chosen]
	}
	outerTags := map[int32]bool{tag: true}
	for _, list := range [][]*Expr{filters, scan.FilterList, scan.BlockFilterList} {
		for _, filter := range list {
			if !paginationExpressionSafeWithLiteralCasts(filter, true) || !containsOnlyTags(filter, outerTags) || hasCorrCol(filter) {
				scanOnly = false
			}
		}
	}
	if !scanOnly {
		filters = nil
	}
	return scan, key, filters, scanOnly
}

// A value domain is a DISTINCT tuple of the actual outer parameters. It handles
// several source bindings and null-extended rows without inventing row IDs.
// Repeating a parameter tuple is safe only when the copied input and subquery
// are total and repeatable. The regular single-scan domain remains the cheap
// path for the common case.
func (builder *QueryBuilder) correlatedSetValueDomainSafe(root int32, columns []*Expr) bool {
	return builder.correlatedSetValueDomainInputSafe(root, columns, ordinarySetDomain, nil)
}

type setDomainMode uint8

const (
	ordinarySetDomain setDomainMode = iota
	exactSetDomain
	aggregateSetDomain
)

func (builder *QueryBuilder) correlatedSetValueDomainInputSafe(root int32, columns []*Expr, mode setDomainMode, filters []*Expr) bool {
	forAggregate := mode == aggregateSetDomain
	for _, expr := range columns {
		if expr.GetCorr() == nil || !function.SerialTypeSupported(types.T(expr.Typ.Id)) {
			return false
		}
	}
	seen := make(map[int32]bool)
	seenTags := make(map[int32]bool)
	var visit func(int32) bool
	visit = func(id int32) bool {
		if id < 0 || int(id) >= len(builder.qry.Nodes) || seen[id] || builder.qry.Nodes[id] == nil {
			return false
		}
		seen[id] = true
		node := builder.qry.Nodes[id]
		for _, tag := range node.BindingTags {
			if seenTags[tag] {
				return false
			}
			seenTags[tag] = true
		}
		if node.NodeType == plan.Node_SORT && mode == exactSetDomain && len(columns) > 0 &&
			id == builder.correlatedSetRowInput(root) {
			// The branch guard needs the preceding scalar on this page.
			// Use the same boundary proof as a direct copy of the page.
			scan, key, _, _ := builder.correlatedSetScanDomain(id, columns[0].GetCorr().RelPos)
			page := builder.prepareCorrelatedSetPage(id, scan, key, columns, true)
			// A shortened order would still copy unproved trailing expressions.
			// Keep the input in this walk's shared binding and node checks.
			return page != nil && len(page.OrderBy) == len(node.OrderBy) && visit(node.Children[0])
		}
		if node.Limit != nil || node.Offset != nil || node.RankOption != nil || node.NotCacheable ||
			len(node.OrderBy) != 0 || len(node.SourceStep) != 0 || len(node.LockTargets) != 0 {
			return false
		}
		switch node.NodeType {
		case plan.Node_TABLE_SCAN:
			if !correlatedSetScan(node) || len(node.ProjectList) != 0 {
				return false
			}
		case plan.Node_FILTER:
			if len(node.Children) != 1 || len(node.BindingTags) != 0 {
				return false
			}
		case plan.Node_PROJECT:
			if len(node.Children) != 1 || len(node.BindingTags) != 1 {
				return false
			}
		case plan.Node_JOIN:
			// The branch must use the marker. Its children and predicates
			// still have to pass the usual safety checks.
			mark := forAggregate && node.JoinType == plan.Node_MARK &&
				!node.IsRightJoin && !node.IsEnd && len(node.BindingTags) == 1 &&
				len(node.FilterList) == 0 && len(node.BlockFilterList) == 0 &&
				slices.ContainsFunc(filters, func(e *Expr) bool { return containsTag(e, node.BindingTags[0]) })
			single := mode == exactSetDomain && node.JoinType == plan.Node_SINGLE &&
				!node.IsRightJoin && !node.IsEnd && node.SingleJoinDistinctKey == nil
			ordinary := len(node.BindingTags) == 0 &&
				(node.JoinType == plan.Node_INNER || node.JoinType == plan.Node_LEFT || node.JoinType == plan.Node_RIGHT || single)
			if len(node.Children) != 2 || len(node.ProjectList) != 0 || !mark && !ordinary {
				return false
			}
		case plan.Node_AGG:
			if !forAggregate || !domainGroupingSafe(builder.qry.Nodes[root], node, columns, filters) {
				return false
			}
		case plan.Node_UNION_ALL:
			if mode == ordinarySetDomain || len(node.Children) != 2 || len(node.BindingTags) != 1 || node.IsEnd ||
				len(node.OnList) != 0 || len(node.FilterList) != 0 || len(node.BlockFilterList) != 0 {
				return false
			}
		default:
			return false
		}
		for _, list := range [][]*Expr{node.OnList, node.FilterList, node.BlockFilterList, node.ProjectList} {
			for _, expr := range list {
				if expr == nil || hasCorrCol(expr) || hasSubquery(expr) {
					return false
				}
				// Parameters are fixed for this execution, including in the
				// original WHERE below an outer grouping.
				if mode != ordinarySetDomain && node.NodeType == plan.Node_FILTER {
					if !correlatedScalarDomainPredicateSafe(expr) {
						return false
					}
					continue
				}
				if !repeatableUnionExpr(expr) {
					return false
				}
				// A derived source may compute a join key. Use the same
				// integer range proof as for the outer aggregate filters.
				if forAggregate && (node.NodeType == plan.Node_PROJECT || node.NodeType == plan.Node_JOIN) {
					if !correlatedSetExpressionSafe(expr) {
						return false
					}
				} else if !paginationExpressionSafeWithLiteralCasts(expr, true) {
					return false
				}
			}
		}
		if id == root && domainNeedsOnlyGroupKeys(node, filters, columns) {
			// Match the key-only projection in copyCorrelatedDomainInput.
			// A scalar used by an aggregate can be skipped only if every
			// grouping expression still binds to the remaining input.
			if !visit(builder.correlatedSetRowInput(node.Children[0])) {
				return false
			}
			for _, key := range node.GroupBy {
				if !containsOnlyTags(key, seenTags) {
					return false
				}
			}
			return true
		}
		for _, child := range node.Children {
			if !visit(child) {
				return false
			}
		}
		if node.NodeType == plan.Node_UNION_ALL {
			left, right := builder.qry.Nodes[node.Children[0]], builder.qry.Nodes[node.Children[1]]
			// The set output is a positional projection of the left arm.
			// Both arms must supply that schema before their tags are rebound.
			if len(left.BindingTags) != 1 || len(right.BindingTags) != 1 || len(node.ProjectList) == 0 ||
				len(left.ProjectList) != len(node.ProjectList) || len(right.ProjectList) != len(node.ProjectList) {
				return false
			}
			for pos, expr := range node.ProjectList {
				col := expr.GetCol()
				typ := setOperationOutputType(node.NodeType, left.ProjectList[pos].Typ, right.ProjectList[pos].Typ)
				if col == nil || col.RelPos != left.BindingTags[0] || col.ColPos != int32(pos) || !proto.Equal(&expr.Typ, &typ) {
					return false
				}
			}
		}
		return true
	}
	return visit(root)
}

// Callers validate repeatability and supported node types before cloning.
// Every copied binding has a fresh tag; no expression or snapshot is shared
// with the original outer input.
func (builder *QueryBuilder) copyCorrelatedSetInput(id int32, ctx *BindContext, tags map[int32]int32) int32 {
	node := builder.qry.Nodes[id]
	if node.NodeType == plan.Node_TABLE_SCAN {
		copied := builder.copyScanForIndexPrefilter(ctx, node, node.FilterList)
		tags[node.BindingTags[0]] = builder.qry.Nodes[copied].BindingTags[0]
		return copied
	}
	copy := DeepCopyNode(node)
	for i, child := range node.Children {
		copy.Children[i] = builder.copyCorrelatedSetInput(child, ctx, tags)
	}
	visitDerivedExprs(copy, func(expr *Expr) {
		remapCorrelatedSetColumn(expr, tags)
	})
	for i, old := range node.BindingTags {
		// PARTITION and every WINDOW in a stack publish one logical tag.
		// A window's WindowIdx selects its slot within that shared binding.
		if _, exists := tags[old]; !exists {
			tags[old] = builder.genNewBindTag()
		}
		copy.BindingTags[i] = tags[old]
	}
	if boundary, exists := builder.queryPublicationBoundary(node); exists {
		builder.queryPublicationBoundaries[copy.BindingTags[0]] = boundary
	}
	copied := builder.appendNode(copy, ctx)
	if len(builder.likeExplicitCollation) > 0 && node.NodeType == plan.Node_PROJECT && len(node.BindingTags) > 0 {
		oldTag, newTag := node.BindingTags[0], copy.BindingTags[0]
		for i := range node.ProjectList {
			if coll, ok := builder.likeExplicitCollation[[2]int32{oldTag, int32(i)}]; ok {
				builder.setLikeExplicitCollation(newTag, int32(i), coll)
			}
		}
	}
	if key := builder.derivedDomainKeys[id]; key != nil {
		next := DeepCopyExpr(key)
		remapCorrelatedSetDomainExpr(next, tags)
		builder.derivedDomainKeys[copied] = next
	}
	return copied
}

func remapCorrelatedSetColumn(expr *Expr, tags map[int32]int32) {
	if col := expr.GetCol(); col != nil {
		if tag, ok := tags[col.RelPos]; ok {
			col.RelPos = tag
		}
	}
}

func remapCorrelatedSetDomainExpr(expr *Expr, tags map[int32]int32) {
	_ = visitPlanExprTree(expr, func(expr *Expr) error {
		remapCorrelatedSetColumn(expr, tags)
		return nil
	})
}

// After correlatedSetValueDomainSafe proves the input repeatable and total, a
// DISTINCT domain only needs to know whether each parameter tuple has a
// match. If all parameters come from one input, an inner join or a
// null-rejected outer join can use a semijoin without materializing duplicates.
func (builder *QueryBuilder) correlatedSetDomainSemiJoin(root int32, columns, domainFilters []*Expr) (int32, bool, []*Expr, bool) {
	var filters []*Expr
	for {
		node := builder.qry.Nodes[root]
		if node.NodeType != plan.Node_FILTER || len(node.Children) != 1 || len(node.BlockFilterList) != 0 ||
			len(node.ProjectList) != 0 || len(node.OnList) != 0 {
			break
		}
		filters = append(filters, node.FilterList...)
		root = node.Children[0]
	}
	join := builder.qry.Nodes[root]
	if join.NodeType != plan.Node_JOIN || join.IsRightJoin ||
		len(join.Children) != 2 || len(join.BlockFilterList) != 0 {
		return 0, false, nil, false
	}
	left, right := builder.enumerateTags(join.Children[0]), builder.enumerateTags(join.Children[1])
	allLeft, allRight := true, true
	for _, column := range columns {
		corr := column.GetCorr()
		if corr == nil {
			return 0, false, nil, false
		}
		allLeft = allLeft && slices.Contains(left, corr.RelPos)
		allRight = allRight && slices.Contains(right, corr.RelPos)
	}
	if allLeft == allRight {
		return 0, false, nil, false
	}
	switch join.JoinType {
	case plan.Node_INNER:
	case plan.Node_LEFT:
		if !allLeft {
			return 0, false, nil, false
		}
	case plan.Node_RIGHT:
		if !allRight {
			return 0, false, nil, false
		}
		left, right = right, left
	default:
		return 0, false, nil, false
	}
	if join.JoinType != plan.Node_INNER {
		publicationScope := builder.queryPublicationBoundaryBelow(root)
		leftTags, rightTags := make(map[int32]bool, len(left)), make(map[int32]bool, len(right))
		for _, tag := range left {
			leftTags[tag] = true
		}
		for _, tag := range right {
			rightTags[tag] = true
		}
		leftJoin := &plan.Node{JoinType: plan.Node_LEFT}
		for _, list := range [][]*Expr{filters, join.FilterList, domainFilters} {
			for _, filter := range list {
				if repeatableUnionExpr(filter) && builder.rejectsNullExtendedRightSide(leftJoin, filter, leftTags, rightTags, false, publicationScope) {
					return root, allRight, filters, true
				}
			}
		}
		return 0, false, nil, false
	}
	return root, allRight, filters, true
}

// A semi join needs only the filtered input. It already ignores duplicates,
// so it need not project, serialize or deduplicate parameter tuples.
func (builder *QueryBuilder) copyCorrelatedDomainInput(root int32, ctx *BindContext, filters, columns []*Expr) (int32, map[int32]int32) {
	tags := make(map[int32]int32)
	joinID, swap, joinFilters, semi := builder.correlatedSetDomainSemiJoin(root, columns, filters)
	input := root
	if semi {
		input = joinID
	}
	// Both the semi join and DISTINCT ignore duplicates. When only
	// group keys are needed, project them without repeating aggregation.
	if node := builder.qry.Nodes[input]; domainNeedsOnlyGroupKeys(node, filters, columns) {
		child := builder.copyCorrelatedSetInput(builder.correlatedSetRowInput(node.Children[0]), ctx, tags)
		keys := DeepCopyExprList(node.GroupBy)
		for _, key := range keys {
			remapCorrelatedSetDomainExpr(key, tags)
		}
		tag := builder.genNewBindTag()
		tags[node.BindingTags[0]] = tag
		input = builder.appendNode(&plan.Node{
			NodeType: plan.Node_PROJECT, Children: []int32{child}, BindingTags: []int32{tag}, ProjectList: keys,
		}, ctx)
	} else {
		input = builder.copyCorrelatedSetInput(input, ctx, tags)
	}
	if semi {
		join := builder.qry.Nodes[input]
		if swap {
			join.Children[0], join.Children[1] = join.Children[1], join.Children[0]
		}
		join.JoinType = plan.Node_SEMI
		join.OnList = append(join.OnList, join.FilterList...)
		join.FilterList = nil
		joinFilters = append(joinFilters, filters...)
		copied := DeepCopyExprList(joinFilters)
		for _, filter := range copied {
			remapCorrelatedSetDomainExpr(filter, tags)
		}
		join.OnList = append(join.OnList, copied...)
		if len(join.OnList) == 0 {
			join.OnList = []*Expr{DeepCopyExpr(constTrue)}
		}
		ReCalcNodeStats(input, builder, false, true, true)
	} else if len(filters) != 0 {
		copied := DeepCopyExprList(filters)
		for _, filter := range copied {
			remapCorrelatedSetDomainExpr(filter, tags)
		}
		input = builder.appendNode(&plan.Node{NodeType: plan.Node_FILTER, Children: []int32{input}, FilterList: copied}, ctx)
	}
	return input, tags
}

func (builder *QueryBuilder) copyCorrelatedSetValueDomain(root int32, ctx *BindContext, filters, columns []*Expr, key *Expr) (int32, *Expr, map[[2]int32]*Expr) {
	input, tags := builder.copyCorrelatedDomainInput(root, ctx, filters, columns)
	projects := make([]*Expr, 0, len(columns)+1)
	domainKey := DeepCopyExpr(key)
	_ = visitPlanExprTree(domainKey, func(expr *Expr) error {
		if corr := expr.GetCorr(); corr != nil {
			expr.Expr = &plan.Expr_Col{Col: &plan.ColRef{RelPos: tags[corr.RelPos], ColPos: corr.ColPos}}
		}
		return nil
	})
	projects = append(projects, domainKey)
	tag := builder.genNewBindTag()
	mapping := make(map[[2]int32]*Expr, len(columns))
	keyRef := key.GetCorr()
	for _, column := range columns {
		corr := column.GetCorr()
		ref := [2]int32{corr.RelPos, corr.ColPos}
		if keyRef != nil && keyRef.RelPos == corr.RelPos && keyRef.ColPos == corr.ColPos {
			mapping[ref] = GetColExpr(column.Typ, tag, 0)
			continue
		}
		mapping[ref] = GetColExpr(column.Typ, tag, int32(len(projects)))
		projects = append(projects, GetColExpr(column.Typ, tags[corr.RelPos], corr.ColPos))
	}
	// For integer parameters GROUP BY already distinguishes exactly the
	// tuples encoded by serial_full. Encode each group only once.
	grouped := input
	if domainKey.GetF().GetFunc().GetObjName() == function.SerialFullFunctionName {
		grouped = builder.groupSetScan(input, ctx, nil, projects)
	}
	project := builder.appendNode(&plan.Node{
		NodeType: plan.Node_PROJECT, Children: []int32{grouped}, BindingTags: []int32{tag}, ProjectList: projects,
	}, ctx)
	if grouped == input {
		project = builder.appendDistinctNode(ctx, project)
	}
	return project, GetColExpr(domainKey.Typ, tag, 0), mapping
}

// A high NDV for any component implies a high NDV for the tuple.
// Multiplying estimates would overstate cardinality for dependent columns.
// Missing estimates keep the original scan, without a stats fetch in binding.
func (builder *QueryBuilder) mayRepeatSetKeys(table *TableDef, columns []*Expr, arm *plan.Node) bool {
	w := builder.getStatsInfoByTableID(table.TblId)
	if w == nil || w.GetStats() == nil || w.GetStats().TableCnt <= 0 {
		return false
	}
	stats := w.GetStats()
	var keyNDV, maxRatio float64
	for i, column := range columns {
		pos := column.GetCol().GetColPos()
		if corr := column.GetCorr(); corr != nil {
			pos = corr.ColPos
		}
		if pos < 0 || int(pos) >= len(table.Cols) {
			return false
		}
		ndv := stats.NdvMap[table.Cols[pos].Name]
		ratio := safeRatio(ndv, stats.TableCnt, 1)
		if ratio <= 0 || ratio >= 1 {
			return false
		}
		if i == 0 {
			keyNDV = ndv
		}
		maxRatio = max(maxRatio, ratio)
	}
	// A nearly unique input rarely pays for a full aggregation. When an
	// arm can filter first, even a small repeated fraction can dominate
	// the matches. Only its join key determines filter selectivity.
	return maxRatio <= highNDVcolumnThreshHold || builder.selectiveSetArm(arm, keyNDV)
}

// groupSetScan collapses duplicate integer inputs where the caller has
// proved that multiplicity is irrelevant. Collect every referenced scan
// column before changing any bindings. Other inputs retain their tags.
func (builder *QueryBuilder) groupSetScan(input int32, ctx *BindContext, arm *plan.Node, lists ...[]*Expr) int32 {
	scan := builder.qry.Nodes[input]
	if !correlatedSetScan(scan) {
		return input
	}
	tag := scan.BindingTags[0]
	var groups []*Expr
	positions := make(map[int32]int32)
	var refs []*plan.ColRef
	eligible := true
	collect := func(e *Expr) error {
		c := e.GetCol()
		if c == nil || c.RelPos != tag {
			return nil
		}
		if !types.T(e.Typ.Id).IsInteger() {
			eligible = false
			return nil
		}
		if _, seen := positions[c.ColPos]; !seen {
			positions[c.ColPos] = int32(len(groups))
			groups = append(groups, DeepCopyExpr(e))
		}
		refs = append(refs, c)
		return nil
	}
	for _, exprs := range lists {
		for _, expr := range exprs {
			_ = visitPlanExprTree(expr, collect)
			if !eligible {
				return input
			}
		}
	}
	if len(groups) == 0 || !builder.mayRepeatSetKeys(scan.TableDef, groups, arm) {
		return input
	}
	// A full declared key rules out duplicate matches even when sampled
	// NDV underestimates it. Nullable UNIQUE columns can still repeat NULL
	// unless the join compares that column with ordinary equality.
	if arm != nil && coversUniqueKey(scan.TableDef, func(pos int32) bool {
		if _, used := positions[pos]; !used {
			return false
		}
		col := scan.TableDef.Cols[pos]
		if col.Typ.NotNullable || col.NotNull || slices.Contains(scan.TableDef.Pkey.GetNames(), col.Name) {
			return true
		}
		for _, cond := range arm.OnList {
			fn := cond.GetF()
			if fn.GetFunc().GetObjName() == "=" && len(fn.Args) == 2 &&
				(exprIsCol(fn.Args[0], tag, pos) || exprIsCol(fn.Args[1], tag, pos)) {
				return true
			}
		}
		return false
	}) {
		return input
	}
	groupTag := builder.genNewBindTag()
	for _, ref := range refs {
		if ref.RelPos == tag {
			ref.RelPos, ref.ColPos = groupTag, positions[ref.ColPos]
		}
	}
	return builder.appendNode(&plan.Node{
		NodeType: plan.Node_AGG, Children: []int32{input}, BindingTags: []int32{groupTag, builder.genNewBindTag()},
		GroupBy: groups, SpillMem: builder.aggSpillMem,
	}, ctx)
}
