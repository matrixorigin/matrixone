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
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// removeImpliedAntiJoins applies the set identity
//
//	(X ANTI B) ANTI A = X ANTI A, when keys(B) is a subset of keys(A).
//
// The contained ANTI is removed while the broader ANTI is retained. Depending
// on join ordering, either the inner or the outer ANTI can be the contained one.
// Any projection required by the surviving output shape is preserved.
func (builder *QueryBuilder) removeImpliedAntiJoins(nodeID int32) bool {
	if nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) {
		return false
	}
	node := builder.qry.Nodes[nodeID]
	if node == nil {
		return false
	}
	changed := false
	for _, childID := range node.Children {
		if builder.removeImpliedAntiJoins(childID) {
			changed = true
		}
	}
	for {
		if builder.impliedAntiJoin(node) {
			inner := builder.qry.Nodes[node.Children[0]]
			if len(inner.ProjectList) == 0 {
				node.Children[0] = inner.Children[0]
			} else {
				inner.NodeType = planpb.Node_PROJECT
				inner.JoinType = planpb.Node_INNER
				inner.Children = inner.Children[:1]
				inner.OnList = nil
				inner.BlockFilterList = nil
				inner.Stats = nil
			}
			changed = true
			continue
		}
		if !builder.impliedOuterAntiJoin(node) {
			break
		}
		innerID := node.Children[0]
		inner := builder.qry.Nodes[innerID]
		if len(node.ProjectList) == 0 {
			replacement := *inner
			replacement.NodeId = node.NodeId
			*node = replacement
		} else {
			node.NodeType = planpb.Node_PROJECT
			node.JoinType = planpb.Node_INNER
			node.Children = []int32{innerID}
			node.OnList = nil
			node.BlockFilterList = nil
			node.Stats = nil
		}
		changed = true
	}
	return changed
}

func (builder *QueryBuilder) impliedAntiJoin(outer *planpb.Node) bool {
	if !plainLogicalAntiJoin(outer) || outer.Children[0] < 0 ||
		int(outer.Children[0]) >= len(builder.qry.Nodes) {
		return false
	}
	inner := builder.qry.Nodes[outer.Children[0]]
	if !plainLogicalAntiJoin(inner) ||
		!builder.antiContainmentSingleTable(outer.Children[1]) ||
		!builder.antiContainmentSingleTable(inner.Children[1]) ||
		!builder.antiContainmentProjectionAvoidsBuild(inner.ProjectList, inner.Children[1]) {
		return false
	}

	// Removing the inner ANTI also removes its key comparison and the complete
	// inner witness subtree. Do not discard volatile, fallible or diagnostic
	// evaluation even when the set containment proof succeeds.
	if !antiContainmentSafePredicateList(inner.OnList) ||
		!builder.antiContainmentSafeRemovedTree(inner.Children[1]) {
		return false
	}
	return builder.containedAntiJoinBuild(outer, inner)
}

// impliedOuterAntiJoin handles the same identity after join ordering places
// the broader witness on the inner ANTI and the contained witness on the outer.
func (builder *QueryBuilder) impliedOuterAntiJoin(outer *planpb.Node) bool {
	if !plainLogicalAntiJoin(outer) || outer.Children[0] < 0 ||
		int(outer.Children[0]) >= len(builder.qry.Nodes) {
		return false
	}
	inner := builder.qry.Nodes[outer.Children[0]]
	if !plainLogicalAntiJoin(inner) ||
		!builder.antiContainmentSingleTable(outer.Children[1]) ||
		!builder.antiContainmentSingleTable(inner.Children[1]) ||
		!builder.antiContainmentProjectionAvoidsBuild(outer.ProjectList, outer.Children[1]) {
		return false
	}
	if !antiContainmentSafePredicateList(outer.OnList) ||
		!builder.antiContainmentSafeRemovedTree(outer.Children[1]) {
		return false
	}
	return builder.containedAntiJoinBuild(inner, outer)
}

func (builder *QueryBuilder) antiContainmentProjectionAvoidsBuild(
	projections []*planpb.Expr, buildID int32,
) bool {
	if !antiContainmentPassThroughProjection(projections) {
		return false
	}
	relation, ok := builder.readAntiContainmentRelation(buildID)
	if !ok || (len(relation.tagToScan) == 0 && len(projections) > 0) {
		return false
	}
	for _, projection := range projections {
		col := projection.GetCol()
		if col == nil {
			continue
		}
		if _, found := relation.tagToScan[col.RelPos]; found {
			return false
		}
	}
	return true
}

func (builder *QueryBuilder) containedAntiJoinBuild(outer, inner *planpb.Node) bool {
	if outer.Children[1] == inner.Children[1] {
		return false
	}
	outerWitness, ok := builder.readAntiContainmentWitness(outer.Children[1])
	if !ok {
		return false
	}
	innerWitness, ok := builder.readAntiContainmentWitness(inner.Children[1])
	if !ok {
		return false
	}
	outerRelation, innerRelation := outerWitness.relation, innerWitness.relation
	for _, outerTag := range antiContainmentCandidateTags(outerRelation, outer.OnList) {
		preparedOuter := antiContainmentRelationWithTag(outerRelation, outerTag)
		for _, innerTag := range antiContainmentCandidateTags(innerRelation, inner.OnList) {
			// Equal slot positions must denote the same underlying column
			// before the shared proof compares them; otherwise two
			// witnesses projecting different keys into the same slot
			// could be merged and admit rows.
			if !antiContainmentSlotsAgree(
				outerWitness, outerTag, outer.OnList,
				innerWitness, innerTag, inner.OnList,
			) {
				continue
			}
			preparedInner := antiContainmentRelationWithTag(innerRelation, innerTag)
			reader := func(nodeID int32) (*semiContainmentRelation, bool) {
				if nodeID == outer.Children[1] {
					return preparedOuter, true
				}
				if nodeID == inner.Children[1] {
					return preparedInner, true
				}
				return nil, false
			}
			if builder.containedLogicalJoinBuildWithReader(outer, inner, reader) {
				return true
			}
		}
	}
	return false
}

// readAntiContainmentRelation returns only the shared relation of a build
// side walk, for callers that do not need the recorded projection path.
func (builder *QueryBuilder) readAntiContainmentRelation(nodeID int32) (*semiContainmentRelation, bool) {
	witness, ok := builder.readAntiContainmentWitness(nodeID)
	if !ok {
		return nil, false
	}
	return witness.relation, true
}

func antiContainmentCandidateTags(
	relation *semiContainmentRelation, predicates []*planpb.Expr,
) []int32 {
	if len(relation.tagToScan) > 0 {
		return []int32{0}
	}
	tags := make(map[int32]struct{})
	for _, predicate := range predicates {
		antiContainmentCollectTags(predicate, tags)
	}
	result := make([]int32, 0, len(tags))
	for tag := range tags {
		if tag >= 0 {
			result = append(result, tag)
		}
	}
	return result
}

func antiContainmentRelationWithTag(
	relation *semiContainmentRelation, tag int32,
) *semiContainmentRelation {
	if len(relation.tagToScan) > 0 {
		return relation
	}
	cloned := *relation
	cloned.tagToScan = map[int32]int{tag: 0}
	return &cloned
}

func plainLogicalAntiJoin(node *planpb.Node) bool {
	return node != nil && node.NodeType == planpb.Node_JOIN &&
		node.JoinType == planpb.Node_ANTI && !node.NullAwareOuter && !node.NullAwareList &&
		len(node.Children) == 2 && len(node.OnList) > 0 &&
		len(node.FilterList) == 0 &&
		len(node.OrderBy) == 0 && node.Limit == nil && node.Offset == nil &&
		len(node.BindingTags) == 0 && len(node.RuntimeFilterProbeList) == 0 &&
		len(node.RuntimeFilterBuildList) == 0 && len(node.SendMsgList) == 0 &&
		len(node.RecvMsgList) == 0
}

// A projection may contain direct columns and side-effect-free literals.
// Computed expressions remain fail-closed because eliminating a join must not
// change their evaluation or lineage.
func antiContainmentPassThroughProjection(projections []*planpb.Expr) bool {
	for _, projection := range projections {
		if projection == nil || (projection.GetCol() == nil && projection.GetLit() == nil) {
			return false
		}
	}
	return true
}

// antiContainmentSlotColumn traces (tag, slot) through the recorded
// pass-through projections down to the terminal scan and returns the
// underlying column position. Fails closed on literal slots and on
// references that cannot be resolved to a real column.
func antiContainmentSlotColumn(witness *antiContainmentWitness, tag, slot int32) (int32, bool) {
	for _, layer := range witness.layers {
		if !antiContainmentNodeBindsTag(layer, tag) {
			continue
		}
		if slot < 0 || int(slot) >= len(layer.ProjectList) {
			return 0, false
		}
		column := layer.ProjectList[slot].GetCol()
		if column == nil {
			return 0, false
		}
		tag, slot = column.RelPos, column.ColPos
	}
	scan := witness.scan
	if len(scan.ProjectList) == 0 {
		return slot, true
	}
	if slot < 0 || int(slot) >= len(scan.ProjectList) {
		return 0, false
	}
	column := scan.ProjectList[slot].GetCol()
	if column == nil {
		return 0, false
	}
	return column.ColPos, true
}

func antiContainmentNodeBindsTag(node *planpb.Node, tag int32) bool {
	for _, bound := range node.BindingTags {
		if bound == tag {
			return true
		}
	}
	return false
}

// antiContainmentReferencedSlots collects the slot positions referenced
// under the given tag by the join conditions and the witness predicates.
// Only these slots can enter the shared proof's expression comparisons.
func antiContainmentReferencedSlots(tag int32, onList, predicates []*planpb.Expr) map[int32]struct{} {
	slots := make(map[int32]struct{})
	var collect func(expr *planpb.Expr)
	collect = func(expr *planpb.Expr) {
		if expr == nil {
			return
		}
		switch current := expr.Expr.(type) {
		case *planpb.Expr_Col:
			if current.Col != nil && current.Col.RelPos == tag {
				slots[current.Col.ColPos] = struct{}{}
			}
		case *planpb.Expr_Corr:
			if current.Corr != nil && current.Corr.RelPos == tag {
				slots[current.Corr.ColPos] = struct{}{}
			}
		case *planpb.Expr_Lit:
			collect(current.Lit.Src)
		case *planpb.Expr_F:
			if current.F != nil {
				for _, arg := range current.F.Args {
					collect(arg)
				}
			}
		case *planpb.Expr_List:
			if current.List != nil {
				for _, item := range current.List.List {
					collect(item)
				}
			}
		case *planpb.Expr_Sub:
			if current.Sub != nil {
				collect(current.Sub.Child)
			}
		}
	}
	for _, expr := range onList {
		collect(expr)
	}
	for _, expr := range predicates {
		collect(expr)
	}
	return slots
}

// antiContainmentSlotsAgree traces the slots both sides actually reference
// to their underlying columns and requires them to match. The shared proof
// remaps tags and then compares slot positions, which is only sound when
// an equal slot denotes the same column on both witnesses. Slots referenced
// by only one side cannot complete a comparison and stay unchecked; a slot
// referenced by both sides that cannot be resolved fails closed.
func antiContainmentSlotsAgree(
	outer *antiContainmentWitness, outerTag int32, outerOnList []*planpb.Expr,
	inner *antiContainmentWitness, innerTag int32, innerOnList []*planpb.Expr,
) bool {
	if !sameSemiContainmentScan(outer.scan, inner.scan) {
		return false
	}
	outerSlots := antiContainmentReferencedSlots(outerTag, outerOnList, outer.relation.predicates)
	innerSlots := antiContainmentReferencedSlots(innerTag, innerOnList, inner.relation.predicates)
	for slot := range outerSlots {
		if _, shared := innerSlots[slot]; !shared {
			continue
		}
		outerColumn, ok := antiContainmentSlotColumn(outer, outerTag, slot)
		if !ok {
			return false
		}
		innerColumn, ok := antiContainmentSlotColumn(inner, innerTag, slot)
		if !ok {
			return false
		}
		if outerColumn != innerColumn {
			return false
		}
	}
	return true
}

// antiContainmentWitness records the pass-through path from an ANTI build
// side to its single scan. The shared containment proof remaps tags and
// then compares slot positions; the recorded path lets those slots be
// traced to the underlying columns first, so a comparison is only trusted
// when equal slots denote the same column on both witnesses.
type antiContainmentWitness struct {
	relation *semiContainmentRelation
	layers   []*planpb.Node
	scan     *planpb.Node
}

// readAntiContainmentWitness walks a build side and records its pass-through
// projection layers and terminal scan alongside the shared relation.
func (builder *QueryBuilder) readAntiContainmentWitness(nodeID int32) (*antiContainmentWitness, bool) {
	witness := &antiContainmentWitness{
		relation: &semiContainmentRelation{tagToScan: make(map[int32]int)},
	}
	relation := witness.relation
	tags := make(map[int32]struct{})
	collectExprs := func(exprs []*planpb.Expr) {
		for _, expr := range exprs {
			antiContainmentCollectTags(expr, tags)
		}
	}
	for depth := 0; depth < 8; depth++ {
		if nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) {
			return nil, false
		}
		node := builder.qry.Nodes[nodeID]
		if node == nil {
			return nil, false
		}
		if node.Limit != nil || node.Offset != nil ||
			len(node.OrderBy) != 0 || len(node.RuntimeFilterProbeList) != 0 ||
			len(node.RuntimeFilterBuildList) != 0 || len(node.SendMsgList) != 0 ||
			len(node.RecvMsgList) != 0 {
			return nil, false
		}
		for _, tag := range node.BindingTags {
			tags[tag] = struct{}{}
		}
		switch node.NodeType {
		case planpb.Node_PROJECT:
			if len(node.Children) != 1 ||
				!antiContainmentPassThroughProjection(node.ProjectList) ||
				len(node.FilterList) != 0 || len(node.BlockFilterList) != 0 {
				return nil, false
			}
			collectExprs(node.ProjectList)
			witness.layers = append(witness.layers, node)
			nodeID = node.Children[0]
		case planpb.Node_FILTER:
			if len(node.Children) != 1 || node.FilterIsBarrier ||
				len(node.ProjectList) != 0 || len(node.BlockFilterList) != 0 {
				return nil, false
			}
			predicates := splitPlanConjunctions(node.FilterList)
			relation.predicates = append(relation.predicates, predicates...)
			nodeID = node.Children[0]
		case planpb.Node_TABLE_SCAN:
			if len(node.Children) != 0 || node.ObjRef == nil || node.TableDef == nil ||
				!antiContainmentPassThroughProjection(node.ProjectList) {
				return nil, false
			}
			collectExprs(node.ProjectList)
			predicates := splitPlanConjunctions(node.FilterList)
			relation.predicates = append(relation.predicates, predicates...)
			for tag := range tags {
				if tag < 0 {
					return nil, false
				}
			}
			relation.scans = append(relation.scans, node)
			// PROJECT and the underlying scan may use different aliases for
			// the same physical input. Use a unique tag directly; otherwise
			// containedAntiJoinBuild disambiguates candidates from the ANTI keys.
			if len(tags) == 1 {
				for tag := range tags {
					relation.tagToScan[tag] = 0
				}
			}
			witness.scan = node
			return witness, true
		default:
			return nil, false
		}
	}
	return nil, false
}

func antiContainmentCollectTags(expr *planpb.Expr, tags map[int32]struct{}) {
	if expr == nil {
		return
	}
	if col := expr.GetCol(); col != nil {
		tags[col.RelPos] = struct{}{}
		return
	}
	if fn := expr.GetF(); fn != nil {
		for _, arg := range fn.Args {
			antiContainmentCollectTags(arg, tags)
		}
		return
	}
	if list := expr.GetList(); list != nil {
		for _, item := range list.List {
			antiContainmentCollectTags(item, tags)
		}
	}
}

func (builder *QueryBuilder) antiContainmentSingleTable(nodeID int32) bool {
	relation, ok := builder.readAntiContainmentRelation(nodeID)
	return ok && len(relation.scans) == 1 &&
		relation.scans[0].NodeType == planpb.Node_TABLE_SCAN
}

func (builder *QueryBuilder) antiContainmentSafeRemovedTree(nodeID int32) bool {
	seen := make(map[int32]bool)
	var visit func(int32) bool
	visit = func(id int32) bool {
		if id < 0 || int(id) >= len(builder.qry.Nodes) || seen[id] {
			return false
		}
		seen[id] = true
		node := builder.qry.Nodes[id]
		if node == nil ||
			!antiContainmentSafePredicateList(node.FilterList) ||
			!antiContainmentSafePredicateList(node.BlockFilterList) ||
			!antiContainmentSafePredicateList(node.OnList) {
			return false
		}
		for _, childID := range node.Children {
			if !visit(childID) {
				return false
			}
		}
		return true
	}
	return visit(nodeID)
}

func antiContainmentSafePredicateList(predicates []*planpb.Expr) bool {
	for _, predicate := range predicates {
		if !antiContainmentSafePredicateExpr(predicate) {
			return false
		}
	}
	return true
}

func antiContainmentSafePredicateExpr(expr *planpb.Expr) bool {
	if !isTruncationSafePredicateExpr(expr) {
		return false
	}
	var visit func(*planpb.Expr) bool
	visit = func(current *planpb.Expr) bool {
		if current == nil {
			return false
		}
		if fn := current.GetF(); fn != nil {
			if fn.Func == nil {
				return false
			}
			overload, ok := function.GetFunctionByIdWithoutError(fn.Func.Obj)
			if !ok || overload.CannotFold() || overload.IsVolatile() ||
				overload.IsRealTimeRelated() || overload.HasRowScopedDiagnostics() {
				return false
			}
			for _, arg := range fn.Args {
				if !visit(arg) {
					return false
				}
			}
			return true
		}
		if list := current.GetList(); list != nil {
			for _, item := range list.List {
				if !visit(item) {
					return false
				}
			}
		}
		return true
	}
	return visit(expr)
}
