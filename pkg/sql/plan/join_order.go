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
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

type joinEdge struct {
	leftCols  []int32
	rightCols []int32
}

type joinVertex struct {
	node     *plan.Node
	children map[int32]bool
	parent   int32
	joined   bool
}

// A sink scan consumes its producer through a bounded stream.
func (builder *QueryBuilder) dependsOnSink(input int32, scan *Node) bool {
	if scan.NodeType != plan.Node_SINK_SCAN {
		return false
	}
	n := builder.qry.Nodes[input]
	if len(n.Children) == 0 && len(n.SourceStep) == 0 {
		return false
	}
	deps := builder.dependencyNodes(input)
	for _, step := range scan.SourceStep {
		if _, ok := deps[builder.qry.Steps[step]]; ok {
			return true
		}
	}
	return false
}

// A small exclusion set often leaves most rows alive. Keep a selective
// semi join at the scan when the exclusion set itself needs that source.
// This also leaves the positive key eligible for a runtime filter.
func (builder *QueryBuilder) keepSelectiveSemiJoin(semi *Node, exclusion int32) bool {
	if semi.JoinType != plan.Node_SEMI || semi.IsRightJoin || len(semi.OnList) != 1 {
		return false
	}
	scan, source := builder.qry.Nodes[semi.Children[0]], builder.qry.Nodes[semi.Children[1]]
	if scan.NodeType != plan.Node_TABLE_SCAN || len(scan.BindingTags) != 1 || source.NodeType != plan.Node_SINK_SCAN {
		return false
	}
	ok, probe, other := checkStrictJoinPred(semi.OnList[0])
	if !ok {
		return false
	}
	if probe.RelPos != scan.BindingTags[0] {
		probe, other = other, probe
	}
	if probe.RelPos != scan.BindingTags[0] || other.RelPos == probe.RelPos {
		return false
	}
	return selectiveSetKeys(source.Stats.Outcnt, builder.getColNdv(probe)) &&
		builder.dependsOnSink(exclusion, source)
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

	if node.NodeType != plan.Node_JOIN || (node.JoinType != plan.Node_SEMI && node.JoinType != plan.Node_ANTI) || node.WarningOrdinal != nil {
		return nodeID
	}

	// Only TRUE matches in a SEMI or ANTI join. Expose exact nullable keys for
	// hashing after join simplification: an outer join's equality does
	// not hold for its null-extended rows and cannot imply these keys.
	if node.JoinType == plan.Node_SEMI || node.JoinType == plan.Node_ANTI {
		var left, right map[int32]bool
		for i, pred := range node.OnList {
			fn := pred.GetF()
			if fn.GetFunc().GetObjName() != "istrue" || len(fn.Args) != 1 {
				continue
			}
			eq := fn.Args[0]
			if left == nil {
				left = builder.collectBindingTags(builder.qry.Nodes[node.Children[0]])
				right = builder.collectBindingTags(builder.qry.Nodes[node.Children[1]])
			}
			if isEquiCond(eq, left, right) &&
				exactHashJoinEquality(eq.GetF().Args[0], eq.GetF().Args[1]) &&
				scalarPredicateSafe(eq, false) {
				node.OnList[i] = eq
			}
		}
	}

	var targetNode *plan.Node
	var targetSide int32

	joinNode := builder.qry.Nodes[node.Children[0]]

	semiAntiStat := builder.qry.Nodes[node.Children[1]].Stats

	for {
		if joinNode.NodeType != plan.Node_JOIN {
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

		if joinSide == JoinSideLeft {
			if semiAntiStat.Selectivity*ratio > builder.qry.Nodes[joinNode.Children[1]].Stats.Selectivity {
				break
			}
			if node.JoinType == plan.Node_ANTI && builder.keepSelectiveSemiJoin(joinNode, node.Children[1]) {
				break
			}
			targetNode = joinNode
			targetSide = 0
			joinNode = builder.qry.Nodes[joinNode.Children[0]]
		} else if joinNode.JoinType == plan.Node_INNER && joinSide == JoinSideRight {
			if semiAntiStat.Selectivity*ratio > builder.qry.Nodes[joinNode.Children[0]].Stats.Selectivity {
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

// A hash key can be evaluated or replayed independently of the other input.
// Expressions with observable evaluation counts must stay out of the key.
func repeatableEquality(expr *plan.Expr) bool {
	f := expr.GetF()
	return len(f.GetArgs()) == 2 && IsEqualFunc(f.Func.GetObj()) && !evaluationCountMatters(expr)
}

func isEquiCond(expr *plan.Expr, leftTags, rightTags map[int32]bool) bool {
	if !repeatableEquality(expr) {
		return false
	}
	args := expr.GetF().Args
	left := getJoinSide(args[0], leftTags, rightTags, 0)
	right := getJoinSide(args[1], leftTags, rightTags, 0)
	if left == JoinSideRight && right == JoinSideLeft {
		args[0], args[1] = args[1], args[0]
		return true
	}
	return left == JoinSideLeft && right == JoinSideRight
}

// IsEquiJoin2 Judge whether a join node is equi-join (after column remapping)
// Can only be used after optimizer!!!
func IsEquiJoin2(exprs []*plan.Expr) bool {
	for _, expr := range exprs {
		if isEquiCond2(expr) {
			return true
		}
	}
	return false
}

// HashJoinKeySide returns the input of the first operand after remapping,
// or -1 if the predicate cannot be evaluated as two independent hash keys.
func HashJoinKeySide(expr *plan.Expr) int32 {
	if !repeatableEquality(expr) {
		return -1
	}
	args := expr.GetF().Args
	left, right := HasColExpr(args[0], -1), HasColExpr(args[1], -1)
	if (left == 0 && right == 1) || (left == 1 && right == 0) {
		return left
	}
	return -1
}

func isEquiCond2(expr *plan.Expr) bool {
	side := HashJoinKeySide(expr)
	if side == 1 {
		args := expr.GetF().Args
		args[0], args[1] = args[1], args[0]
	}
	return side >= 0
}

func IsEqualFunc(id int64) bool {
	fid, _ := function.DecodeOverloadID(id)
	return fid == function.EQUAL
}

func hashJoinEncodingCompatible(left, right *plan.Expr) bool {
	return left != nil && right != nil && hashEqualityKeySupported(&right.Typ) &&
		keycodec.ExactRuntimeFilterEncodingForPair(makeTypeByPlan2Type(left.Typ), makeTypeByPlan2Type(right.Typ)) != keycodec.ExactRuntimeFilterUnsupported
}

// Partition keys must have the same equality as the hash codec. The shared
// codec also canonicalizes floating-point signed zero. ENUM/SET comparisons
// may use member or collation semantics and need separate provenance.
func hashEqualityKeySupported(typ *plan.Type) bool {
	return typ != nil && types.T(typ.Id) != types.T_enum && !isSetPlanType(typ) &&
		keycodec.ExactRuntimeFilterEncodingForPair(makeTypeByPlan2Type(*typ), makeTypeByPlan2Type(*typ)) != keycodec.ExactRuntimeFilterUnsupported
}

// A runtime-filter encoding only guarantees no false negatives. A join key
// must also exclude false positives, such as equal bit patterns for NaNs.
func exactHashJoinEquality(left, right *Expr) bool {
	if left == nil || right == nil || !hashJoinEncodingCompatible(left, right) {
		return false
	}
	if t := types.T(left.Typ.Id); t == types.T_float32 || t == types.T_float64 {
		return false
	}
	if types.T(left.Typ.Id).IsMySQLString() {
		l, leftOK := expressionStringCollation(left)
		r, rightOK := expressionStringCollation(right)
		if !leftOK || !rightOK {
			return false
		}
		id := mergeStringCollation(l, r).identity
		return id == types.EnumCollationLegacy || id == uint32(types.CharsetBinary)
	}
	return true
}

// markPredicatesNeverUnknown proves that a MARK join cannot produce UNKNOWN.
// It checks the actual producers, including null extension, and the equality
// keys before enabling an ANTI join that may use hash equality.
func (builder *QueryBuilder) markPredicatesNeverUnknown(left, right int32, predicates []*plan.Expr) bool {
	leftTags, rightTags := make(map[int32]bool), make(map[int32]bool)
	for _, tag := range builder.enumerateTags(left) {
		leftTags[tag] = true
	}
	for _, tag := range builder.enumerateTags(right) {
		rightTags[tag] = true
	}
	valueNotNull := func(expr *plan.Expr) bool {
		switch getJoinSide(expr, leftTags, rightTags, 0) {
		case JoinSideLeft:
			return builder.exprEffectivelyNotNullableBeforeRemap(expr, left)
		case JoinSideRight:
			return builder.exprEffectivelyNotNullableBeforeRemap(expr, right)
		case JoinSideNone:
			return exprProvenNotNullableWithColResolver(expr, func(*plan.Expr) bool { return false })
		default:
			return false
		}
	}
	for _, pred := range splitPlanConjunctions(predicates) {
		if pred == nil {
			return false
		}
		fn := pred.GetF()
		if fn == nil {
			if !valueNotNull(pred) {
				return false
			}
			continue
		}
		if fn.Func == nil {
			return false
		}
		if fn.Func.ObjName == "istrue" && function.ProducesNoNull(fn.Func.Obj) {
			continue
		}
		if !IsEqualFunc(fn.Func.Obj) || len(fn.Args) != 2 ||
			!exactHashJoinEquality(fn.Args[0], fn.Args[1]) ||
			!valueNotNull(fn.Args[0]) || !valueNotNull(fn.Args[1]) {
			return false
		}
	}
	return true
}

// BatchPairFilterColumns checks the input columns and evaluation contract.
// Outer joins allow one generator in pair order. A SINGLE join can stop at
// the second match, so only batch deterministic guarded predicates there.
func BatchPairFilterColumns(expr *plan.Expr, single bool) ([2][]int32, bool) {
	var cols [2][]int32
	if single && expr.GetF().GetFunc().GetObjName() != "case" {
		return cols, false
	}
	generator := false
	var visit func(*plan.Expr) bool
	visit = func(e *plan.Expr) bool {
		if col := e.GetCol(); col != nil {
			typ := types.T(e.Typ.Id)
			if col.RelPos < 0 || col.RelPos > 1 || col.ColPos < 0 || !(typ.IsFixedLen() || typ.IsMySQLString()) {
				return false
			}
			if !slices.Contains(cols[col.RelPos], col.ColPos) {
				cols[col.RelPos] = append(cols[col.RelPos], col.ColPos)
			}
			return true
		}
		if lit := e.GetLit(); lit != nil {
			return lit.Src == nil
		}
		f := e.GetF()
		if f == nil || f.Func == nil {
			return false
		}
		id, overload := function.DecodeOverloadID(f.Func.Obj)
		switch id {
		case function.NEXTVAL, function.RANDOM, function.UUID:
			if generator || single {
				return false
			}
			generator = true
		case function.CAST:
			if len(f.Args) != 2 || f.Args[1].GetT() == nil {
				return false
			}
			// NEXTVAL returns the decimal text of a signed or unsigned integer.
			// Explicit 64-bit casts accept both domains, including signed wrap.
			src, _ := function.DecodeOverloadID(f.Args[0].GetF().GetFunc().GetObj())
			target := types.T(e.Typ.Id)
			sequenceCast := src == function.NEXTVAL && overload == 1 &&
				(target == types.T_int64 || target == types.T_uint64)
			source := types.T(f.Args[0].Typ.Id)
			// Normal and explicit string-to-VARCHAR casts copy or truncate.
			// Assignment conversions may reject truncation.
			stringCast := (overload == 0 || overload == 1) && source.IsMySQLString() &&
				target == types.T_varchar && f.Args[0].GetCol() != nil
			guardedCast := single && (overload == 0 || overload == 1) && source.IsMySQLString() &&
				target.IsInteger() && f.Args[0].GetCol() != nil
			safe := guardedCast || sequenceCast || stringCast || integerDomainContains(target, source) || paginationIntegerLiteralCastSafe(e)
			return safe && visit(f.Args[0])
		case function.MOD:
			if len(f.Args) != 2 || !types.T(e.Typ.Id).IsInteger() ||
				f.Args[1].GetLit() == nil || !isPositiveIntegerLiteral(f.Args[1].GetLit()) {
				return false
			}
		case function.CASE:
			if !single {
				return false
			}
		case function.IFF, function.COALESCE, function.AND, function.OR:
			return false
		default:
			if !paginationBooleanOperator(f.Func.ObjName) || function.EvaluationCountMatters(f.Func.Obj) {
				return false
			}
		}
		for _, arg := range f.Args {
			if !visit(arg) {
				return false
			}
		}
		return true
	}
	if !visit(expr) || !single && !generator {
		return [2][]int32{}, false
	}
	return cols, !single || len(cols[0]) > 0 && len(cols[1]) > 0
}

// CanBatchProbeFilter accepts only probe-local, repeatable predicates.
// A parameter conversion may fail, so evaluate only after the first hit.
func CanBatchProbeFilter(expr *plan.Expr) bool {
	if HasColExpr(expr, -1) != 0 {
		return false
	}
	if correlatedSetExpressionSafe(expr) {
		return true
	}
	f := expr.GetF()
	if f == nil || f.Func == nil || len(f.Args) != 2 {
		return false
	}
	if op := f.Func.ObjName; op != "=" && op != "<=>" && !isNonEqComparison(op) {
		return false
	}
	for _, arg := range f.Args {
		if paginationExpressionSafeWithLiteralCasts(arg, true) {
			continue
		}
		for arg.GetF().GetFunc().GetObjName() == "cast" && len(arg.GetF().Args) == 2 {
			arg = arg.GetF().Args[0]
		}
		if arg.GetP() == nil {
			return false
		}
	}
	return true
}

func HasColExpr(expr *plan.Expr, pos int32) int32 {
	if !collectSingleInput(expr, &pos) {
		return -1
	}
	return pos
}

// collectSingleInput keeps "no column" distinct from "multiple inputs" while
// walking an expression. A mixed expression cannot be used as a hash key for
// one side of a join.
func collectSingleInput(expr *plan.Expr, pos *int32) bool {
	if expr == nil {
		return false
	}
	switch e := expr.Expr.(type) {
	case *plan.Expr_Col:
		if e.Col == nil || e.Col.RelPos < 0 {
			return false
		}
		if *pos == -1 {
			*pos = e.Col.RelPos
		}
		return *pos == e.Col.RelPos
	case *plan.Expr_F, *plan.Expr_List:
		if expr.GetF() == nil && expr.GetList() == nil {
			return false
		}
		for _, arg := range scalarExprChildren(expr) {
			if !collectSingleInput(arg, pos) {
				return false
			}
		}
		return true
	case *plan.Expr_Lit, *plan.Expr_P, *plan.Expr_V, *plan.Expr_T,
		*plan.Expr_Vec, *plan.Expr_Max, *plan.Expr_Fold:
		return true
	default:
		return false
	}
}

func (builder *QueryBuilder) determineJoinOrder(nodeID int32) int32 {
	originalNodeID := nodeID
	if builder.hasPartialQueryPublication(nodeID) {
		return nodeID
	}
	if builder.optimizerHints != nil && builder.optimizerHints.joinOrdering != 0 {
		return nodeID
	}
	node := builder.qry.Nodes[nodeID]

	if node.NodeType != plan.Node_JOIN || node.JoinType != plan.Node_INNER {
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
	vertices := builder.getJoinGraph(leaves, conds)

	subTrees := make([]*plan.Node, 0, len(leaves))
	for i, vertex := range vertices {
		// TODO handle cycles in the "dimension -> fact" DAG
		if vertex.parent == -1 {
			builder.buildSubJoinTree(vertices, int32(i))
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

	for i, leaf := range subTrees {
		tags := builder.enumerateTags(leaf.NodeId)

		for _, tag := range tags {
			leafByTag[tag] = int32(i)
		}
	}

	nLeaf := int32(len(subTrees))

	adjMat := make([]bool, nLeaf*nLeaf)
	firstConnected := nLeaf
	visited := make([]bool, nLeaf)

	for _, cond := range conds {
		hyperEdge := make(map[int32]bool)
		getHyperEdgeFromExpr(cond, leafByTag, hyperEdge)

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
			nextSibling := nLeaf
			for i := range eligible {
				if !visited[i] && eligible[i] {
					nextSibling = int32(i)
					break
				}
			}

			if nextSibling == nLeaf {
				break
			}

			visited[nextSibling] = true

			children := []int32{nodeID, subTrees[nextSibling].NodeId}
			if builder.isIndexTableWithoutFilters(children[1]) {
				children[0], children[1] = children[1], children[0]
			}
			nodeID = builder.appendNode(&plan.Node{
				NodeType: plan.Node_JOIN,
				Children: children,
				JoinType: plan.Node_INNER,
				SpillMem: builder.joinSpillMem,
			}, nil)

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
				nodeID = builder.appendNode(&plan.Node{
					NodeType: plan.Node_JOIN,
					Children: children,
					JoinType: plan.Node_INNER,
					SpillMem: builder.joinSpillMem,
				}, nil)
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
			nodeID = builder.appendNode(&plan.Node{
				NodeType: plan.Node_JOIN,
				Children: children,
				JoinType: plan.Node_INNER,
				SpillMem: builder.joinSpillMem,
			}, nil)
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
	if joinNode.NodeType != plan.Node_JOIN || joinNode.JoinType != plan.Node_INNER || joinNode.Limit != nil {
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
			node:     node,
			children: make(map[int32]bool),
			parent:   -1,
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
			if isHighNdvCols(edge.leftCols, builder.tag2Table[leftCol.RelPos], builder) {
				if leftParent == -1 || shouldChangeParent(leftId, leftParent, rightId, vertices) {
					if vertices[rightId].parent != leftId {
						setParent(leftId, rightId, vertices)
					} else if vertices[leftId].node.Stats.Outcnt < vertices[rightId].node.Stats.Outcnt {
						unsetParent(rightId, leftId, vertices)
						setParent(leftId, rightId, vertices)
					}
				}
			}
			rightParent := vertices[rightId].parent
			if isHighNdvCols(edge.rightCols, builder.tag2Table[rightCol.RelPos], builder) {
				if rightParent == -1 || shouldChangeParent(rightId, rightParent, leftId, vertices) {
					if vertices[leftId].parent != rightId {
						setParent(rightId, leftId, vertices)
					} else if vertices[rightId].node.Stats.Outcnt < vertices[leftId].node.Stats.Outcnt {
						unsetParent(leftId, rightId, vertices)
						setParent(rightId, leftId, vertices)
					}
				}
			}
		}
	}
	return vertices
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
	vertices[parent].children[child] = true
}

func unsetParent(child, parent int32, vertices []*joinVertex) {
	if child == -1 || parent == -1 {
		return
	}
	if vertices[child].parent == parent {
		vertices[child].parent = -1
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
	return compareStats(nextParentStats, currentParentStats) < 0
}

// buildSubJoinTree build sub- join tree for a fact table and all its dimension tables
func (builder *QueryBuilder) buildSubJoinTree(vertices []*joinVertex, vid int32) {
	vertex := vertices[vid]
	vertex.joined = true

	if len(vertex.children) == 0 {
		return
	}

	dimensions := make([]*joinVertex, 0, len(vertex.children))
	for child := range vertex.children {
		if vertices[child].joined {
			continue
		}
		builder.buildSubJoinTree(vertices, child)
		dimensions = append(dimensions, vertices[child])
	}
	slices.SortFunc(dimensions, func(a, b *joinVertex) int {
		return compareStats(a.node.Stats, b.node.Stats)
	})

	for _, child := range dimensions {

		children := []int32{vertex.node.NodeId, child.node.NodeId}
		nodeID := builder.appendNode(&plan.Node{
			NodeType: plan.Node_JOIN,
			Children: children,
			JoinType: plan.Node_INNER,
			SpillMem: builder.joinSpillMem,
		}, nil)

		vertex.node = builder.qry.Nodes[nodeID]
	}
}

// coversUniqueKey requires every part of a declared key to be fixed by
// ordinary equality. NULL-safe comparisons do not prove nullable uniqueness.
func coversUniqueKey(table *plan.TableDef, fixed func(int32) bool) bool {
	covered := func(names []string) bool {
		for _, name := range names {
			pos, ok := table.Name2ColIndex[catalog.ResolveAlias(name)]
			if !ok || !fixed(pos) {
				return false
			}
		}
		return len(names) > 0
	}
	if pk := table.Pkey; pk != nil {
		names := pk.Names
		if len(names) == 0 && pk.PkeyColName != "" {
			names = []string{pk.PkeyColName}
		}
		if covered(names) {
			return true
		}
	}
	for _, idx := range table.Indexes {
		if idx.Unique && covered(idx.Parts) {
			return true
		}
	}
	return false
}

func containsAllPKs(cols []int32, tableDef *plan.TableDef) bool {
	names := tableDef.GetPkey().GetNames()
	for _, name := range names {
		pos, ok := tableDef.Name2ColIndex[name]
		if !ok || !slices.Contains(cols, pos) {
			return false
		}
	}
	return len(names) != 0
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

// In MySQL reads, a fixed path on a JSON column can only warn on
// numeric conversion. Writes can turn the same warning into an error.
func (builder *QueryBuilder) jsonReadColumn(expr *Expr) *plan.ColRef {
	doc := jsonTextColumn(expr)
	if doc == nil {
		return nil
	}
	q := builder.qry
	if q.StmtType != plan.Query_SELECT || builder.legacyDMLSource || builder.isForUpdate || len(q.Steps) != 1 ||
		q.Nodes[q.Steps[0]].ExtraOptions == PublishedViewStreamOption ||
		function.CompatibilityModeFromProcess(builder.compCtx.GetProcess()) != function.SQLCompatibilityMySQL {
		return nil
	}
	return doc
}

func (builder *QueryBuilder) jsonJoinOperand(cond *Expr) (*plan.ColRef, int) {
	f := cond.GetF()
	if len(f.GetArgs()) != 2 || !IsEqualFunc(f.Func.GetObj()) {
		return nil, 0
	}
	for i, arg := range f.Args {
		doc := builder.jsonReadColumn(arg)
		if doc == nil {
			continue
		}
		other := f.Args[1-i]
		peer := HasColExpr(other, -1)
		if peer >= 0 && peer != doc.RelPos && other.Typ.Id == arg.Typ.Id && !evaluationCountMatters(other) {
			return doc, i
		}
	}
	return nil, 0
}

// Project all numeric JSON keys together on each input. Column pruning
// has assigned physical slots, so the hash join and any spill replay see
// ordinary columns. No expressions are re-evaluated on matching pairs.
func (builder *QueryBuilder) projectJSONJoinKeys(join *Node) {
	if (join.JoinType != plan.Node_INNER && join.JoinType != plan.Node_LEFT) ||
		len(join.Children) != 2 || join.Stats.GetHashmapStats().GetShuffle() || len(join.RuntimeFilterBuildList) != 0 {
		return
	}

	var projections [2][]*Expr
	var refs map[[2]int32]int
	for _, cond := range join.OnList {
		doc, i := builder.jsonJoinOperand(cond)
		if doc == nil {
			continue
		}
		if refs == nil {
			refs = make(map[[2]int32]int)
			for _, pred := range join.OnList {
				increaseRefCnt(pred, 1, refs)
			}
			for _, output := range join.ProjectList {
				increaseRefCnt(output, 1, refs)
			}
		}
		side, slot := doc.RelPos, doc.ColPos
		if projections[side] == nil {
			cols := builder.qry.Nodes[join.Children[side]].ProjectList
			projections[side] = make([]*Expr, len(cols), len(cols)+1)
			for j, col := range cols {
				projections[side][j] = GetColExpr(col.Typ, 0, int32(j))
			}
		}

		// A projection reads the original input. The last key using a
		// document can reuse its slot unless an output or residual needs it.
		ref := [2]int32{side, slot}
		refs[ref]--
		args := cond.GetF().Args
		key := args[i]
		doc.RelPos = 0
		if refs[ref] == 0 {
			projections[side][slot] = key
		} else {
			slot = int32(len(projections[side]))
			projections[side] = append(projections[side], key)
		}
		args[i] = GetColExpr(key.Typ, side, slot)
	}

	for side, projection := range projections {
		if projection == nil {
			continue
		}
		join.Children[side] = builder.appendNode(&Node{
			NodeType:    plan.Node_PROJECT,
			Children:    []int32{join.Children[side]},
			ProjectList: projection,
		}, nil)
		builder.qry.WarningExpressionCount = max(builder.qry.WarningExpressionCount, 1)
	}
}

func jsonTextColumn(key *Expr) *plan.ColRef {
	f := key.GetF()
	if f.GetFunc().GetObjName() != function.JSONNumericKeyName || key.Typ.Id != int32(types.T_float64) ||
		len(f.Args) != 1 || !isUnquotedJSONExtract(f.Args[0]) {
		return nil
	}
	args := f.Args[0].GetF().Args[0].GetF().Args
	if len(args) != 2 || args[0].Typ.Id != int32(types.T_json) || args[0].GetCol() == nil {
		return nil
	}
	path := args[1].GetLit()
	if path == nil || path.Isnull {
		return nil
	}
	if _, err := types.ParseStringToPath(path.GetSval()); err != nil {
		return nil
	}
	return args[0].GetCol()
}
