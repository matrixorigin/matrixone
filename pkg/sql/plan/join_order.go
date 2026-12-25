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
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/options"
)

type joinEdge struct {
	leftCols  []int32
	rightCols []int32
}

type joinVertex struct {
	node                *plan.Node
	children            map[int32]bool
	parent              int32
	selectivityOnParent float64
	joined              bool
	// deferred lists dimensions of this vertex that are joined after it has
	// joined its parent, rather than in its own subtree.
	deferred []int32
}

func (builder *QueryBuilder) pushdownSemiAntiJoins(nodeID int32) int32 {
	if builder.optimizerHints != nil && builder.optimizerHints.pushDownSemiAntiJoins != 0 {
		return nodeID
	}
	// TODO: handle SEMI/ANTI joins in join order
	node := builder.qry.Nodes[nodeID]

	for i, childID := range node.Children {
		node.Children[i] = builder.pushdownSemiAntiJoins(childID)
	}

	if node.NodeType != plan.Node_JOIN || (node.JoinType != plan.Node_SEMI && node.JoinType != plan.Node_ANTI) ||
		builder.joinOwnsConstantDiagnostic(node) {
		return nodeID
	}

	var targetNode *plan.Node
	var targetSide int32

	joinNode := builder.qry.Nodes[node.Children[0]]

	semiAntiStat := builder.qry.Nodes[node.Children[1]].Stats
	semiAntiSelectivity := semiAntiStat.Selectivity
	if activeSelectivity, ok := builder.getJoinActiveDomainSelectivity(node.NodeId); ok {
		semiAntiSelectivity = activeSelectivity
	} else if keep, ok := builder.semiJoinKeepFraction(node); ok {
		semiAntiSelectivity = min(semiAntiSelectivity, keep)
	}

	for {
		if joinNode.NodeType != plan.Node_JOIN || builder.joinOwnsConstantDiagnostic(joinNode) {
			break
		}
		// A MARK join outputs a column that neither of its inputs has. A
		// condition that reads it can only be evaluated above that join.
		if exprsReadTags(node.OnList, joinNode.BindingTags) {
			break
		}

		leftTags := make(map[int32]bool)
		for _, tag := range builder.enumerateTags(joinNode.Children[0]) {
			leftTags[tag] = true
		}

		rightTags := make(map[int32]bool)
		for _, tag := range builder.enumerateTags(joinNode.Children[1]) {
			rightTags[tag] = true
		}

		var joinSide int8
		for _, cond := range node.OnList {
			joinSide |= getJoinSide(cond, leftTags, rightTags, 0)
		}

		// TODO: This logic is problematic. Use this threshold right now just for TPC-H
		ratio := 2.0
		if joinNode.JoinType == plan.Node_SEMI || joinNode.JoinType == plan.Node_ANTI {
			ratio = 1.0
		}

		if joinSide == JoinSideLeft && filtersCommuteWithLeftInput(joinNode.JoinType) {
			siblingSelectivity := builder.qry.Nodes[joinNode.Children[1]].Stats.Selectivity
			if activeSelectivity, ok := builder.getJoinActiveDomainSelectivity(joinNode.NodeId); ok {
				siblingSelectivity = activeSelectivity
			}
			if semiAntiSelectivity*ratio > siblingSelectivity {
				break
			}
			targetNode = joinNode
			targetSide = 0
			joinNode = builder.qry.Nodes[joinNode.Children[0]]
		} else if joinNode.JoinType == plan.Node_INNER && joinSide == JoinSideRight {
			siblingSelectivity := builder.qry.Nodes[joinNode.Children[0]].Stats.Selectivity
			if activeSelectivity, ok := builder.getJoinActiveDomainSelectivityOnSide(joinNode.NodeId, 0); ok {
				siblingSelectivity = activeSelectivity
			}
			if semiAntiSelectivity*ratio > siblingSelectivity {
				break
			}
			targetNode = joinNode
			targetSide = 1
			joinNode = builder.qry.Nodes[joinNode.Children[1]]
		} else {
			break
		}
	}

	if targetNode != nil {
		nodeID = node.Children[0]
		node.Children[0] = targetNode.Children[targetSide]
		targetNode.Children[targetSide] = node.NodeId
	}

	return nodeID
}

// exprsReadTags reports whether any of exprs reads a column of one of tags.
func exprsReadTags(exprs []*plan.Expr, tags []int32) bool {
	if len(tags) == 0 {
		return false
	}
	var reads func(*plan.Expr) bool
	reads = func(expr *plan.Expr) bool {
		switch e := expr.Expr.(type) {
		case *plan.Expr_Col:
			return slices.Contains(tags, e.Col.RelPos)
		case *plan.Expr_F:
			return slices.ContainsFunc(e.F.Args, reads)
		case *plan.Expr_List:
			return slices.ContainsFunc(e.List.List, reads)
		}
		return false
	}
	return slices.ContainsFunc(exprs, reads)
}

// filtersCommuteWithLeftInput reports whether filtering the left input of a
// join of this type gives the same rows as filtering its output on left
// columns. Every output row must come from a left row. A FULL OUTER or RIGHT
// join also outputs the right rows without a match: removing left rows below it
// adds such rows, and the filter is no longer above the join to reject them.
// Join types not listed are refused.
func filtersCommuteWithLeftInput(joinType plan.Node_JoinType) bool {
	switch joinType {
	case plan.Node_INNER, plan.Node_LEFT, plan.Node_SEMI, plan.Node_ANTI, plan.Node_SINGLE, plan.Node_MARK,
		plan.Node_ASOF, plan.Node_ASOF_LEFT:
		return true
	default:
		return false
	}
}

// semiJoinKeepFraction estimates the share of its left input a SEMI join
// keeps when its right input is not a single table: at most one row per
// distinct key of the right input, so the right input's rows over the NDV of
// the left key. The build input's own selectivity, which a UNION or a join
// reports as 1, says nothing about this. Unknown NDVs or rows give false.
func (builder *QueryBuilder) semiJoinKeepFraction(node *plan.Node) (float64, bool) {
	if node.JoinType != plan.Node_SEMI || len(node.Children) != 2 {
		return 0, false
	}
	build := builder.qry.Nodes[node.Children[1]].Stats
	if build == nil || !(build.Outcnt > 0) || math.IsInf(build.Outcnt, 0) {
		return 0, false
	}
	leftTags := make(map[int32]bool)
	for _, tag := range builder.enumerateTags(node.Children[0]) {
		leftTags[tag] = true
	}
	rightTags := make(map[int32]bool)
	for _, tag := range builder.enumerateTags(node.Children[1]) {
		rightTags[tag] = true
	}
	keep, found := 1.0, false
	for _, cond := range node.OnList {
		cond = DeepCopyExpr(cond) // isEquiCond orders the arguments in place
		if !isEquiCond(cond, leftTags, rightTags) {
			continue
		}
		if ndv := getExprNdv(cond.GetF().Args[0], builder); ndv >= 1 && !math.IsInf(ndv, 0) {
			keep, found = min(keep, build.Outcnt/ndv), true
		}
	}
	return keep, found
}

func (builder *QueryBuilder) IsEquiJoin(node *plan.Node) bool {
	if node.NodeType != plan.Node_JOIN {
		return false
	}

	leftTags := make(map[int32]bool)
	for _, tag := range builder.enumerateTags(node.Children[0]) {
		leftTags[tag] = true
	}

	rightTags := make(map[int32]bool)
	for _, tag := range builder.enumerateTags(node.Children[1]) {
		rightTags[tag] = true
	}

	for _, expr := range node.OnList {
		if equi := isEquiCond(expr, leftTags, rightTags); equi {
			return true
		}
	}
	return false
}

// Mixed JSON/numeric equality is a typed comparison, not a shared key domain.
// Retain it as a residual predicate; key extraction and equality propagation
// must not replace either operand with the other physical representation.
func isJSONNumericComparisonArgs(args []*plan.Expr) bool {
	return len(args) == 2 && args[0] != nil && args[1] != nil &&
		function.IsJSONNumericComparison(types.T(args[0].Typ.Id), types.T(args[1].Typ.Id))
}

func isEquiCond(expr *plan.Expr, leftTags, rightTags map[int32]bool) bool {
	if e, ok := expr.Expr.(*plan.Expr_F); ok {
		if !IsEqualFunc(e.F.Func.GetObj()) || isJSONNumericComparisonArgs(e.F.Args) {
			return false
		}

		lside, rside := getJoinSide(e.F.Args[0], leftTags, rightTags, 0), getJoinSide(e.F.Args[1], leftTags, rightTags, 0)
		if lside == JoinSideLeft && rside == JoinSideRight {
			return true
		} else if lside == JoinSideRight && rside == JoinSideLeft {
			// swap to make sure left and right is in order
			e.F.Args[0], e.F.Args[1] = e.F.Args[1], e.F.Args[0]
			return true
		}
	}

	return false
}

// IsEquiJoin2 Judge whether a join node is equi-join (after column remapping)
// Can only be used after optimizer!!!
func IsEquiJoin2(exprs []*plan.Expr) bool {
	for _, expr := range exprs {
		if IsEquiJoinCondition(expr) {
			return true
		}
	}
	return false
}

// IsEquiJoinCondition admits and orients an equality for independent left/right
// key evaluation. It must only be used after column remapping.
func IsEquiJoinCondition(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	e, ok := expr.Expr.(*plan.Expr_F)
	if !ok || e.F == nil || e.F.Func == nil || len(e.F.Args) != 2 || !IsEqualFunc(e.F.Func.GetObj()) || isJSONNumericComparisonArgs(e.F.Args) {
		return false
	}
	lpos, rpos := HasColExpr(e.F.Args[0], -1), HasColExpr(e.F.Args[1], -1)
	if lpos == 0 && rpos == 1 {
		return true
	}
	if lpos == 1 && rpos == 0 {
		// Keep the executor contract identical before and after remapping: the
		// probe/left expression is always argument 0.
		e.F.Args[0], e.F.Args[1] = e.F.Args[1], e.F.Args[0]
		return true
	}
	return false
}

func IsEqualFunc(id int64) bool {
	fid, _ := function.DecodeOverloadID(id)
	return fid == function.EQUAL
}

// HasColExpr returns a remapped input only when the entire expression belongs
// to it. A mixed subtree must not be mistaken for a column-free subtree.
func HasColExpr(expr *plan.Expr, pos int32) int32 {
	side := getJoinSideWithOuterScope(expr, map[int32]bool{0: true}, map[int32]bool{1: true}, -1)
	var rel int32
	switch side {
	case 0:
		return pos
	case JoinSideLeft:
		rel = 0
	case JoinSideRight:
		rel = 1
	default:
		return -1
	}
	if pos != -1 && pos != rel {
		return -1
	}
	return rel
}

func (builder *QueryBuilder) determineJoinOrder(nodeID int32) int32 {
	originalNodeID := nodeID
	if builder.optimizerHints != nil && builder.optimizerHints.joinOrdering != 0 {
		return nodeID
	}
	node := builder.qry.Nodes[nodeID]

	if node.NodeType != plan.Node_JOIN || node.JoinType != plan.Node_INNER || builder.joinOwnsConstantDiagnostic(node) {
		if len(node.Children) > 0 {
			for i, child := range node.Children {
				node.Children[i] = builder.determineJoinOrder(child)
			}
		}
		return nodeID
	}

	if builder.qry.Nodes[node.Children[1]].NodeType == plan.Node_FUNCTION_SCAN {
		return nodeID
	}

	leaves, conds := builder.gatherJoinLeavesAndConds(node, nil, nil)
	// Record middle: gathered leaves and conditions
	builder.optimizationHistory = append(builder.optimizationHistory,
		fmt.Sprintf("determineJoinOrder:middle (nodeID: %d, leaves: %d, conds: %d)", nodeID, len(leaves), len(conds)))
	newConds := deduceNewOnList(conds)
	conds = append(conds, newConds...)
	conds = append(conds, deduceInequalityTransitivity(conds)...)
	leaves, conds = builder.joinRecursiveStep(leaves, conds)
	vertices := builder.getJoinGraph(leaves, conds)
	builder.attachUniqueDerivedDimensions(vertices, conds)
	builder.deferUnselectiveDimensions(vertices, conds)

	subTrees := make([]*plan.Node, 0, len(leaves))
	for i, vertex := range vertices {
		// TODO handle cycles in the "dimension -> fact" DAG
		if vertex.parent == -1 {
			conds = builder.buildSubJoinTree(vertices, int32(i), conds)
			subTrees = append(subTrees, vertex.node)
		}
	}
	for _, vertex := range vertices {
		if !vertex.joined {
			subTrees = append(subTrees, vertex.node)
		}
	}

	slices.SortFunc(subTrees, func(a, b *plan.Node) int {
		return compareStats(a.Stats, b.Stats)
	})

	leafByTag := make(map[int32]int32)
	allTags := make(map[int32]bool)

	for i, leaf := range subTrees {
		tags := builder.enumerateTags(leaf.NodeId)

		for _, tag := range tags {
			leafByTag[tag] = int32(i)
			allTags[tag] = true
		}
	}

	nLeaf := int32(len(subTrees))

	adjMat := make([]bool, nLeaf*nLeaf)
	firstConnected := nLeaf
	visited := make([]bool, nLeaf)
	var joinEdges [][]int32

	for _, cond := range conds {
		hyperEdge := make(map[int32]bool)
		getHyperEdgeFromExpr(cond, leafByTag, hyperEdge)
		if len(hyperEdge) > 1 && getJoinSideWithOuterScope(cond, allTags, nil, -1) == JoinSideLeft && !builder.filterPushdownBarrier(cond) {
			edge := make([]int32, 0, len(hyperEdge))
			for leaf := range hyperEdge {
				edge = append(edge, leaf)
			}
			joinEdges = append(joinEdges, edge)
		}

		for i := range hyperEdge {
			if i < firstConnected {
				firstConnected = i
			}
			for j := range hyperEdge {
				adjMat[int32(nLeaf)*i+j] = true
			}
		}
	}

	if firstConnected < nLeaf {
		nodeID = subTrees[firstConnected].NodeId
		visited[firstConnected] = true

		eligible := adjMat[firstConnected*nLeaf : (firstConnected+1)*nLeaf]

		for {
			nextSibling := chooseNextJoinLeaf(eligible, visited, joinEdges)

			if nextSibling == nLeaf {
				break
			}

			visited[nextSibling] = true

			children := []int32{nodeID, subTrees[nextSibling].NodeId}
			if builder.isIndexTableWithoutFilters(children[1]) {
				children[0], children[1] = children[1], children[0]
			}
			nodeID, conds = builder.appendOrderedJoin(children, conds)

			for i, adj := range adjMat[nextSibling*nLeaf : (nextSibling+1)*nLeaf] {
				eligible[i] = eligible[i] || adj
			}
		}

		for i := range visited {
			if !visited[i] {
				children := []int32{nodeID, subTrees[i].NodeId}
				if builder.isIndexTableWithoutFilters(children[1]) {
					children[0], children[1] = children[1], children[0]
				}
				nodeID, conds = builder.appendOrderedJoin(children, conds)
			}
		}
	} else {
		newNode := subTrees[0]
		nodeID = newNode.NodeId

		for i := 1; i < len(subTrees); i++ {
			children := []int32{nodeID, subTrees[i].NodeId}
			if builder.isIndexTableWithoutFilters(children[1]) {
				children[0], children[1] = children[1], children[0]
			}
			nodeID, conds = builder.appendOrderedJoin(children, conds)
		}
	}

	nodeID, conds = builder.pushdownFilters(nodeID, conds, true)
	if len(conds) > 0 {
		nodeID = builder.appendNode(&plan.Node{
			NodeType:   plan.Node_FILTER,
			Children:   []int32{nodeID},
			FilterList: conds,
		}, nil)
	}
	// Record after determineJoinOrder
	if nodeID != originalNodeID {
		builder.optimizationHistory = append(builder.optimizationHistory,
			fmt.Sprintf("determineJoinOrder:after (nodeID: %d -> %d, remainingConds: %d)", originalNodeID, nodeID, len(conds)))
	} else {
		builder.optimizationHistory = append(builder.optimizationHistory,
			fmt.Sprintf("determineJoinOrder:after (nodeID: %d, no change, remainingConds: %d)", nodeID, len(conds)))
	}
	return nodeID
}

// A hyperedge makes its inputs connected, but cannot constrain a join until all
// inputs are available. Prefer the cheapest leaf that closes a predicate now;
// retain the original connectivity fallback for unavoidable Cartesian products.
func chooseNextJoinLeaf(eligible, visited []bool, joinEdges [][]int32) int32 {
	next := int32(len(eligible))
	for _, edge := range joinEdges {
		missing := int32(-1)
		for _, leaf := range edge {
			if !visited[leaf] {
				if missing != -1 {
					missing = -1
					break
				}
				missing = leaf
			}
		}
		if missing != -1 && eligible[missing] && missing < next {
			next = missing
		}
	}
	if next == int32(len(eligible)) {
		for i := range eligible {
			if !visited[i] && eligible[i] {
				return int32(i)
			}
		}
	}
	return next
}

// Flattening this join would change its logical activation inputs and lose ON
// provenance when the gathered conditions enter the second pushdown pass.
func (builder *QueryBuilder) joinOwnsConstantDiagnostic(node *plan.Node) bool {
	if node == nil || builder.compCtx == nil {
		return false
	}
	for _, expr := range node.OnList {
		if builder.containsStatementInvariantFilterDiagnostic(expr) {
			return true
		}
	}
	return false
}

func (builder *QueryBuilder) containsStatementInvariantFilterDiagnostic(expr *plan.Expr) bool {
	return containsStatementInvariantFilterDiagnostic(
		builder.compCtx.GetProcess(), expr,
		builder.preparedParameterDiagnosticsFree(),
	)
}

func (builder *QueryBuilder) subtreeOwnsConstantDiagnostic(nodeID int32) bool {
	node := builder.qry.Nodes[nodeID]
	if builder.joinOwnsConstantDiagnostic(node) {
		return true
	}
	for _, child := range node.Children {
		if builder.subtreeOwnsConstantDiagnostic(child) {
			return true
		}
	}
	return false
}

func (builder *QueryBuilder) isIndexTableWithoutFilters(nodeId int32) bool {
	node := builder.qry.Nodes[nodeId]
	if node.NodeType != plan.Node_TABLE_SCAN || node.TableDef == nil {
		return false
	}
	if len(node.FilterList) > 0 {
		return false
	}
	return strings.HasPrefix(node.TableDef.Name, catalog.PrefixIndexTableName)
}

func (builder *QueryBuilder) gatherJoinLeavesAndConds(joinNode *plan.Node, leaves []*plan.Node, conds []*plan.Expr) ([]*plan.Node, []*plan.Expr) {
	if joinNode.NodeType != plan.Node_JOIN || joinNode.JoinType != plan.Node_INNER || joinNode.Limit != nil ||
		builder.joinOwnsConstantDiagnostic(joinNode) {
		nodeID := builder.determineJoinOrder(joinNode.NodeId)
		leaves = append(leaves, builder.qry.Nodes[nodeID])
		return leaves, conds
	}

	for _, childID := range joinNode.Children {
		leaves, conds = builder.gatherJoinLeavesAndConds(builder.qry.Nodes[childID], leaves, conds)
	}

	conds = append(conds, joinNode.OnList...)

	return leaves, conds
}

func (builder *QueryBuilder) getJoinGraph(leaves []*plan.Node, conds []*plan.Expr) []*joinVertex {
	vertices := make([]*joinVertex, len(leaves))
	tag2Vert := make(map[int32]int32)

	for i, node := range leaves {
		vertices[i] = &joinVertex{
			node:                node,
			children:            make(map[int32]bool),
			parent:              -1,
			selectivityOnParent: -1,
		}

		for _, tag := range builder.enumerateTags(node.NodeId) {
			tag2Vert[tag] = int32(i)
		}
	}

	edgeMap := make(map[[2]int32]*joinEdge)

	for i := 0; i < 2; i++ {
		for _, cond := range conds {
			ok, leftCol, rightCol := checkStrictJoinPred(cond)
			if !ok {
				builder.setOneRowExprDimension(cond, tag2Vert, vertices)
				continue
			}
			var leftId, rightId int32
			if leftId, ok = tag2Vert[leftCol.RelPos]; !ok {
				continue
			}
			if rightId, ok = tag2Vert[rightCol.RelPos]; !ok {
				continue
			}

			if leftId > rightId {
				leftId, rightId = rightId, leftId
				leftCol, rightCol = rightCol, leftCol
			}

			edge := edgeMap[[2]int32{leftId, rightId}]
			if i == 0 {
				if edge == nil {
					edge = &joinEdge{}
				}
				edge.leftCols = append(edge.leftCols, leftCol.ColPos)
				edge.rightCols = append(edge.rightCols, rightCol.ColPos)
				edgeMap[[2]int32{leftId, rightId}] = edge
			}

			leftParent := vertices[leftId].parent
			if isHighNdvCols(edge.leftCols, builder.tag2Table[leftCol.RelPos], builder) ||
				builder.atMostOneRow(vertices[leftId].node.NodeId) {
				if leftParent == -1 || shouldChangeParent(leftId, leftParent, rightId, vertices) {
					if vertices[rightId].parent != leftId {
						setParent(leftId, rightId, vertices)
						builder.setSelectivityOnParent(
							leftId, rightId, edge.leftCols, edge.rightCols,
							builder.tag2Table[leftCol.RelPos],
							builder.tag2Table[rightCol.RelPos], vertices)
					} else if vertices[leftId].node.Stats.Outcnt < vertices[rightId].node.Stats.Outcnt {
						unsetParent(rightId, leftId, vertices)
						setParent(leftId, rightId, vertices)
						builder.setSelectivityOnParent(
							leftId, rightId, edge.leftCols, edge.rightCols,
							builder.tag2Table[leftCol.RelPos],
							builder.tag2Table[rightCol.RelPos], vertices)
					}
				}
			}
			rightParent := vertices[rightId].parent
			if isHighNdvCols(edge.rightCols, builder.tag2Table[rightCol.RelPos], builder) ||
				builder.atMostOneRow(vertices[rightId].node.NodeId) {
				if rightParent == -1 || shouldChangeParent(rightId, rightParent, leftId, vertices) {
					if vertices[leftId].parent != rightId {
						setParent(rightId, leftId, vertices)
						builder.setSelectivityOnParent(
							rightId, leftId, edge.rightCols, edge.leftCols,
							builder.tag2Table[rightCol.RelPos],
							builder.tag2Table[leftCol.RelPos], vertices)
					} else if vertices[rightId].node.Stats.Outcnt < vertices[leftId].node.Stats.Outcnt {
						unsetParent(leftId, rightId, vertices)
						setParent(rightId, leftId, vertices)
						builder.setSelectivityOnParent(
							rightId, leftId, edge.rightCols, edge.leftCols,
							builder.tag2Table[rightCol.RelPos],
							builder.tag2Table[leftCol.RelPos], vertices)
					}
				}
			}
		}
	}
	return vertices
}

// deferUnselectiveDimensions picks dimensions to join after their fact has
// joined its own parent. A subtree is built before it joins its parent, so a
// dimension of a dimension is joined with every row of that dimension. When the
// parent is much smaller than the dimension's distinct join keys, joining the
// parent first keeps few of the dimension's rows; a sub-dimension that filters
// nothing then costs less joined afterwards. One that filters is still joined
// first, since it may reduce the dimension more.
//
// What deferring saves is the sub-dimension's scan: the few keys left after
// the parent filter it, where the dimension's keys would not. So a
// sub-dimension stays in place when the dimension's keys already filter it
// (fewer than a tenth of its rows, the bound under which a runtime filter is
// planned) or when its table fits in one block, which no filter skips. Moved
// there, it would only lose that filter, or gain nothing (JOB 19b and 29c join
// char_name to a few cast_info rows; LDBC Interactive 10 joins place, one
// block, to person).
func (builder *QueryBuilder) deferUnselectiveDimensions(vertices []*joinVertex, conds []*plan.Expr) {
	tag2Vert := make(map[int32]int32)
	for i, vertex := range vertices {
		for _, tag := range builder.enumerateTags(vertex.node.NodeId) {
			tag2Vert[tag] = int32(i)
		}
	}
	// The most distinct values a dimension has among the keys joining its parent.
	keyNdv := make(map[int32]float64)
	for _, cond := range conds {
		ok, leftCol, rightCol := checkStrictJoinPred(cond)
		if !ok {
			continue
		}
		left, okLeft := tag2Vert[leftCol.RelPos]
		right, okRight := tag2Vert[rightCol.RelPos]
		if !okLeft || !okRight {
			continue
		}
		args := cond.GetF().Args
		if vertices[left].parent == right {
			keyNdv[left] = max(keyNdv[left], getExprNdv(args[0], builder))
		} else if vertices[right].parent == left {
			keyNdv[right] = max(keyNdv[right], getExprNdv(args[1], builder))
		}
	}

	for _, dimension := range slices.Sorted(maps.Keys(keyNdv)) {
		vertex := vertices[dimension]
		parentRows := vertices[vertex.parent].node.Stats.Outcnt
		if parentRows*10 >= keyNdv[dimension] {
			continue
		}
		for _, child := range slices.Sorted(maps.Keys(vertex.children)) {
			selectivity := vertices[child].selectivityOnParent
			if selectivity < 0 {
				selectivity = vertices[child].node.Stats.Selectivity
			}
			childStats := vertices[child].node.Stats
			if selectivity >= 0.99 && !findSelectivityInChildren(child, vertices) &&
				childStats.Outcnt > parentRows*10 &&
				vertex.node.Stats.Outcnt >= childStats.Outcnt/10 && childStats.TableCnt > float64(options.DefaultBlockMaxRows) {
				vertex.deferred = append(vertex.deferred, child)
			}
		}
	}
}

// setOneRowExprDimension makes an input that produces at most one row a
// dimension of the input it is compared with, when the equality has an
// expression on either side. A flattened scalar subquery is such a case:
// `m.id = coalesce(min(c.parent), 5)` must filter m before m joins anything
// else, but checkStrictJoinPred accepts only a column on each side.
func (builder *QueryBuilder) setOneRowExprDimension(cond *plan.Expr, tag2Vert map[int32]int32, vertices []*joinVertex) {
	f := cond.GetF()
	if f == nil || f.Func.GetObjName() != "=" || len(f.Args) != 2 || isJSONNumericComparisonArgs(f.Args) {
		return
	}
	left, ok := exprVertex(f.Args[0], tag2Vert)
	if !ok {
		return
	}
	right, ok := exprVertex(f.Args[1], tag2Vert)
	if !ok || left == right {
		return
	}
	for _, pair := range [2][2]int32{{left, right}, {right, left}} {
		dimension, fact := pair[0], pair[1]
		if !builder.atMostOneRow(vertices[dimension].node.NodeId) {
			continue
		}
		parent := vertices[dimension].parent
		if parent == -1 || parent != fact && shouldChangeParent(dimension, parent, fact, vertices) {
			setParent(dimension, fact, vertices)
		}
		return
	}
}

// exprVertex returns the one join input that an expression reads. It fails
// when the expression reads no input, more than one, a column of no input, or
// contains a kind of expression whose inputs it cannot see.
func exprVertex(expr *plan.Expr, tag2Vert map[int32]int32) (int32, bool) {
	vertex := int32(-1)
	var walk func(*plan.Expr) bool
	walk = func(e *plan.Expr) bool {
		switch impl := e.Expr.(type) {
		case *plan.Expr_Col:
			v, ok := tag2Vert[impl.Col.RelPos]
			if !ok || vertex != -1 && vertex != v {
				return false
			}
			vertex = v
		case *plan.Expr_F:
			for _, arg := range impl.F.Args {
				if !walk(arg) {
					return false
				}
			}
		case *plan.Expr_List:
			for _, item := range impl.List.List {
				if !walk(item) {
					return false
				}
			}
		case *plan.Expr_Lit, *plan.Expr_P, *plan.Expr_V, *plan.Expr_T:
		default:
			return false
		}
		return true
	}
	if !walk(expr) || vertex == -1 {
		return -1, false
	}
	return vertex, true
}

// atMostOneRow reports whether a node provably produces at most one row: an
// aggregate without grouping keys, read through nodes that only drop or keep
// rows. Such a relation is unique on every column, so joining it on an
// equality never multiplies the other side's rows.
func (builder *QueryBuilder) atMostOneRow(nodeID int32) bool {
	node := builder.qry.Nodes[nodeID]
	switch node.NodeType {
	case plan.Node_AGG:
		return len(node.GroupBy) == 0 && len(node.GroupingFlag) == 0
	case plan.Node_PROJECT, plan.Node_FILTER, plan.Node_SORT:
		return len(node.Children) == 1 && builder.atMostOneRow(node.Children[0])
	}
	return false
}

// exactlyOneRow reports whether a node always produces exactly one row: an
// aggregate without grouping keys, read through nodes that cannot discard it.
func (builder *QueryBuilder) exactlyOneRow(nodeID int32) bool {
	node := builder.qry.Nodes[nodeID]
	limit, limited, limitOK := literalPaginationValue(node.Limit)
	offset, _, offsetOK := literalPaginationValue(node.Offset)
	if len(node.FilterList) != 0 || node.RankOption != nil || !limitOK || !offsetOK || limited && limit == 0 || offset != 0 {
		return false
	}
	switch node.NodeType {
	case plan.Node_AGG:
		return len(node.GroupBy) == 0 && len(node.GroupingFlag) == 0
	case plan.Node_PROJECT, plan.Node_SORT:
		return len(node.Children) == 1 && builder.exactlyOneRow(node.Children[0])
	}
	return false
}

// hasCrossSideEquality reports whether a filter is an equality between an
// expression of the left side and one of the right side.
func hasCrossSideEquality(filters []*plan.Expr, leftTags, rightTags map[int32]bool) bool {
	for _, filter := range filters {
		f := filter.GetF()
		if f == nil || len(f.Args) != 2 || !IsEqualFunc(f.Func.GetObj()) || isJSONNumericComparisonArgs(f.Args) {
			continue
		}
		l, r := getJoinSide(f.Args[0], leftTags, rightTags, 0), getJoinSide(f.Args[1], leftTags, rightTags, 0)
		if l == JoinSideLeft && r == JoinSideRight || l == JoinSideRight && r == JoinSideLeft {
			return true
		}
	}
	return false
}

// joinConditionAlwaysTrue reports whether a join's conditions are all the
// constant TRUE, or absent.
func joinConditionAlwaysTrue(conds []*plan.Expr) bool {
	for _, cond := range conds {
		lit := cond.GetLit()
		if lit == nil || lit.Isnull || !lit.GetBval() {
			return false
		}
	}
	return true
}

func setParent(child, parent int32, vertices []*joinVertex) {
	if child == -1 || parent == -1 || child == parent {
		return
	}
	if findParent(parent, child, vertices) {
		return
	}
	unsetParent(child, vertices[child].parent, vertices)
	vertices[child].parent = parent
	vertices[child].selectivityOnParent = -1
	vertices[parent].children[child] = true
}

func unsetParent(child, parent int32, vertices []*joinVertex) {
	if child == -1 || parent == -1 {
		return
	}
	if vertices[child].parent == parent {
		vertices[child].parent = -1
		vertices[child].selectivityOnParent = -1
		delete(vertices[parent].children, child)
	}
}

func findSelectivityInChildren(self int32, vertices []*joinVertex) bool {
	return findSelectivityInChildrenWithVisited(self, vertices, make([]bool, len(vertices)))
}

func findSelectivityInChildrenWithVisited(self int32, vertices []*joinVertex, visited []bool) bool {
	if !validVertex(self, vertices) {
		return false
	}
	if visited[self] {
		return false
	}
	visited[self] = true
	if vertices[self].node.Stats.Selectivity < 0.9 {
		return true
	}
	for child := range vertices[self].children {
		if findSelectivityInChildrenWithVisited(child, vertices, visited) {
			return true
		}
	}
	return false
}

func findParent(self, target int32, vertices []*joinVertex) bool {
	visited := make([]bool, len(vertices))
	for self != -1 {
		if !validVertex(self, vertices) {
			return false
		}
		if visited[self] {
			return false
		}
		visited[self] = true

		parent := vertices[self].parent
		if parent == target {
			return true
		}
		self = parent
	}
	return false
}

func validVertex(id int32, vertices []*joinVertex) bool {
	return id >= 0 && int(id) < len(vertices)
}

func shouldChangeParent(self, currentParent, nextParent int32, vertices []*joinVertex) bool {
	selfStats := vertices[self].node.Stats
	currentParentStats := vertices[currentParent].node.Stats
	nextParentStats := vertices[nextParent].node.Stats
	if currentParentStats.Cost > selfStats.Cost && currentParentStats.Cost > nextParentStats.Cost {
		// current Parent is the biggest node
		if findParent(nextParent, currentParent, vertices) {
			return true
		}
		if findSelectivityInChildren(self, vertices) {
			return false
		}
	}
	if nextParentStats.Cost > selfStats.Cost && nextParentStats.Cost > currentParentStats.Cost {
		// next Parent is the biggest node
		if findParent(currentParent, nextParent, vertices) {
			return false
		}
		if findSelectivityInChildren(self, vertices) {
			return true
		}
	}
	// self is the biggest node
	return compareStatsValues(
		selectivityAsParent(nextParent, currentParent, self, vertices), nextParentStats.Outcnt,
		selectivityAsParent(currentParent, nextParent, self, vertices), currentParentStats.Outcnt) < 0
}

// selectivityAsParent returns how selective a parent is when it competes with
// rival for a dimension. A UNION always reports 1, so a few keys would lose to
// any lightly filtered fact table, whose rows would then all be joined before
// the keys apply. Joined on a unique key, the UNION keeps at most one dimension
// row for each of its own rows. A rival that is reduced by another dimension
// keeps its priority.
func selectivityAsParent(parent, rival, dimension int32, vertices []*joinVertex) float64 {
	node := vertices[parent].node
	if node.NodeType != plan.Node_UNION {
		return node.Stats.Selectivity
	}
	for child := range vertices[rival].children {
		if child != dimension && findSelectivityInChildren(child, vertices) {
			return node.Stats.Selectivity
		}
	}
	return min(node.Stats.Selectivity, safeSelectivityRatio(node.Stats.Outcnt, vertices[dimension].node.Stats.Outcnt))
}

// appendOrderedJoin transfers applicable predicates before appendNode computes
// statistics. A temporarily detached predicate must not make a connected
// subtree look Cartesian to the join-order comparator.
func (builder *QueryBuilder) appendOrderedJoin(children []int32, pending []*plan.Expr) (int32, []*plan.Expr) {
	left, right, available := make(map[int32]bool), make(map[int32]bool), make(map[int32]bool)
	for _, tag := range builder.enumerateTags(children[0]) {
		left[tag], available[tag] = true, true
	}
	for _, tag := range builder.enumerateTags(children[1]) {
		right[tag], available[tag] = true, true
	}
	var onList []*plan.Expr
	remaining := pending[:0]
	for _, cond := range pending {
		if containsOnlyTags(cond, available) && getJoinSideWithOuterScope(cond, left, right, -1) == JoinSideBoth && !builder.filterPushdownBarrier(cond) {
			onList = append(onList, cond)
		} else {
			remaining = append(remaining, cond)
		}
	}
	id := builder.appendNode(&plan.Node{NodeType: plan.Node_JOIN, Children: children, JoinType: plan.Node_INNER, SpillMem: builder.joinSpillMem, OnList: onList}, nil)
	return id, remaining
}

// buildSubJoinTree builds a fact table and its dimension subtrees with their predicates.
func (builder *QueryBuilder) buildSubJoinTree(vertices []*joinVertex, vid int32, conds []*plan.Expr) []*plan.Expr {
	vertex := vertices[vid]
	vertex.joined = true

	if len(vertex.children) == 0 {
		return conds
	}

	dimensions := make([]*joinVertex, 0, len(vertex.children))
	// Equal dimensions, such as scans of one table, keep the order of the query.
	for _, child := range slices.Sorted(maps.Keys(vertex.children)) {
		if vertices[child].joined || slices.Contains(vertex.deferred, child) {
			continue
		}
		conds = builder.buildSubJoinTree(vertices, child, conds)
		dimensions = append(dimensions, vertices[child])
	}
	slices.SortStableFunc(dimensions, compareJoinVertexStats)

	for _, child := range dimensions {
		var nodeID int32
		nodeID, conds = builder.appendOrderedJoin([]int32{vertex.node.NodeId, child.node.NodeId}, conds)
		vertex.node = builder.qry.Nodes[nodeID]

		for _, deferred := range child.deferred {
			if vertices[deferred].joined {
				continue
			}
			conds = builder.buildSubJoinTree(vertices, deferred, conds)
			nodeID, conds = builder.appendOrderedJoin([]int32{vertex.node.NodeId, vertices[deferred].node.NodeId}, conds)
			vertex.node = builder.qry.Nodes[nodeID]
		}
	}
	return conds
}

func (builder *QueryBuilder) setSelectivityOnParent(
	child, parent int32,
	childCols, parentCols []int32,
	childTable, parentTable *plan.TableDef,
	vertices []*joinVertex,
) {
	if !validVertex(child, vertices) || vertices[child].parent != parent ||
		!validVertex(parent, vertices) || vertices[child].node == nil ||
		vertices[child].node.Stats == nil || vertices[parent].node == nil ||
		vertices[parent].node.Stats == nil ||
		!builder.hasSingleTableBinding(vertices[child].node.NodeId) {
		return
	}
	parentNDV, ok := builder.getColsNDV(parentCols, parentTable)
	if !ok || parentNDV <= 0 {
		return
	}
	childNDV, ok := builder.getColsNDV(childCols, childTable)
	if !ok || childNDV <= 0 {
		return
	}
	// A high-NDV dimension join key is unique or close to unique. Its filtered
	// row count therefore approximates the number of parent key values retained.
	// Divide by the parent key's active NDV, not by the dimension table's full
	// row count: a date dimension can span centuries while a fact table covers
	// only a few years.
	activeDomain := min(parentNDV, childNDV, vertices[parent].node.Stats.Outcnt)
	if activeDomain <= 0 {
		return
	}
	vertices[child].selectivityOnParent = clampSelectivity(
		vertices[child].node.Stats.Outcnt/activeDomain, 1)
}

func (builder *QueryBuilder) hasSingleTableBinding(nodeID int32) bool {
	if builder == nil || builder.qry == nil || nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) {
		return false
	}
	tags := make(map[int32]struct{})
	for _, tag := range builder.enumerateTags(nodeID) {
		if builder.tag2Table[tag] != nil {
			tags[tag] = struct{}{}
		}
	}
	return len(tags) == 1
}

func (builder *QueryBuilder) getColsNDV(cols []int32, tableDef *plan.TableDef) (float64, bool) {
	if tableDef == nil || len(cols) == 0 {
		return 0, false
	}
	w := builder.getStatsInfoByTableID(tableDef.TblId)
	if w == nil || w.GetStats() == nil {
		return 0, false
	}
	stats := w.GetStats()
	if stats.TableCnt <= 0 || math.IsNaN(stats.TableCnt) || math.IsInf(stats.TableCnt, 0) {
		return 0, false
	}
	ndv := 1.0
	for _, colPos := range cols {
		if colPos < 0 || int(colPos) >= len(tableDef.Cols) || tableDef.Cols[colPos] == nil {
			return 0, false
		}
		columnNDV, exists := stats.NdvMap[tableDef.Cols[colPos].Name]
		if !exists || columnNDV <= 0 || math.IsNaN(columnNDV) || math.IsInf(columnNDV, 0) {
			return 0, false
		}
		if ndv > stats.TableCnt/columnNDV {
			ndv = stats.TableCnt
			break
		}
		ndv *= columnNDV
	}
	return min(ndv, stats.TableCnt), true
}

// getJoinActiveDomainSelectivity estimates how much the right side of a join
// filters the left side when the right join key is unique or nearly unique.
// The denominator is the key domain that is actually present on both sides,
// rather than the right table's full historical row count.
func (builder *QueryBuilder) getJoinActiveDomainSelectivity(nodeID int32) (float64, bool) {
	return builder.getJoinActiveDomainSelectivityOnSide(nodeID, 1)
}

func (builder *QueryBuilder) getJoinActiveDomainSelectivityOnSide(
	nodeID int32,
	dimensionSide int,
) (float64, bool) {
	if builder == nil || builder.qry == nil ||
		nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) {
		return 0, false
	}
	node := builder.qry.Nodes[nodeID]
	if node == nil || node.NodeType != plan.Node_JOIN || len(node.Children) != 2 ||
		(dimensionSide != 0 && dimensionSide != 1) {
		return 0, false
	}
	switch node.JoinType {
	case plan.Node_INNER, plan.Node_SEMI, plan.Node_ANTI:
	default:
		return 0, false
	}
	if node.Children[0] < 0 || int(node.Children[0]) >= len(builder.qry.Nodes) ||
		node.Children[1] < 0 || int(node.Children[1]) >= len(builder.qry.Nodes) ||
		!builder.hasSingleTableBinding(node.Children[dimensionSide]) {
		return 0, false
	}
	parent := builder.qry.Nodes[node.Children[1-dimensionSide]]
	dimension := builder.qry.Nodes[node.Children[dimensionSide]]
	if parent == nil || dimension == nil || parent.Stats == nil || dimension.Stats == nil {
		return 0, false
	}

	parentTags := make(map[int32]bool)
	for _, tag := range builder.enumerateTags(parent.NodeId) {
		parentTags[tag] = true
	}
	dimensionTags := make(map[int32]bool)
	for _, tag := range builder.enumerateTags(dimension.NodeId) {
		dimensionTags[tag] = true
	}

	var parentTable, dimensionTable *plan.TableDef
	parentCols := make([]int32, 0, len(node.OnList))
	dimensionCols := make([]int32, 0, len(node.OnList))
	seen := make(map[[4]int32]struct{})
	for _, condition := range node.OnList {
		ok, first, second := checkStrictJoinPred(condition)
		if !ok {
			continue
		}
		var parentCol, dimensionCol *plan.ColRef
		switch {
		case parentTags[first.RelPos] && dimensionTags[second.RelPos]:
			parentCol, dimensionCol = first, second
		case parentTags[second.RelPos] && dimensionTags[first.RelPos]:
			parentCol, dimensionCol = second, first
		default:
			continue
		}
		conditionParentTable := builder.tag2Table[parentCol.RelPos]
		conditionDimensionTable := builder.tag2Table[dimensionCol.RelPos]
		if conditionParentTable == nil || conditionDimensionTable == nil {
			return 0, false
		}
		if (parentTable != nil && parentTable.TblId != conditionParentTable.TblId) ||
			(dimensionTable != nil && dimensionTable.TblId != conditionDimensionTable.TblId) {
			return 0, false
		}
		parentTable, dimensionTable = conditionParentTable, conditionDimensionTable
		key := [4]int32{parentCol.RelPos, parentCol.ColPos, dimensionCol.RelPos, dimensionCol.ColPos}
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}
		parentCols = append(parentCols, parentCol.ColPos)
		dimensionCols = append(dimensionCols, dimensionCol.ColPos)
	}
	if len(parentCols) == 0 || !isHighNdvCols(dimensionCols, dimensionTable, builder) {
		return 0, false
	}
	parentNDV, parentOK := builder.getColsNDV(parentCols, parentTable)
	dimensionNDV, dimensionOK := builder.getColsNDV(dimensionCols, dimensionTable)
	if !parentOK || !dimensionOK {
		return 0, false
	}
	activeDomain := min(parentNDV, dimensionNDV, parent.Stats.Outcnt)
	if node.JoinType == plan.Node_ANTI {
		// A smaller build domain cannot cover every probe key. Measuring its
		// keys against itself would make every unfiltered unique ANTI build
		// look like a complete rejection, regardless of the probe key count.
		activeDomain = min(parentNDV, parent.Stats.Outcnt)
	}
	if activeDomain <= 0 || math.IsNaN(activeDomain) || math.IsInf(activeDomain, 0) {
		return 0, false
	}
	matchSelectivity := clampSelectivity(dimension.Stats.Outcnt/activeDomain, 1)
	if node.JoinType == plan.Node_ANTI {
		return 1 - matchSelectivity, true
	}
	return matchSelectivity, true
}

func compareJoinVertexStats(left, right *joinVertex) int {
	leftSelectivity := left.node.Stats.Selectivity
	if left.selectivityOnParent >= 0 {
		leftSelectivity = left.selectivityOnParent
	}
	rightSelectivity := right.node.Stats.Selectivity
	if right.selectivityOnParent >= 0 {
		rightSelectivity = right.selectivityOnParent
	}
	return compareStatsValues(
		leftSelectivity, left.node.Stats.Outcnt,
		rightSelectivity, right.node.Stats.Outcnt)
}

func (builder *QueryBuilder) enumerateTags(nodeID int32) []int32 {
	var tags []int32

	node := builder.qry.Nodes[nodeID]
	if len(node.BindingTags) > 0 {
		tags = append(tags, node.BindingTags...)
		//if node.NodeType != plan.Node_JOIN {
		//	return tags
		//}
	}

	for _, childID := range builder.qry.Nodes[nodeID].Children {
		tags = append(tags, builder.enumerateTags(childID)...)
	}

	return tags
}
