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
	"math"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// In a key-only positive membership, two unfiltered copies of the same
// relation need not enumerate all equal-key pairs to find two unequal values.
// Multiple occurrences of a value and NULL never create an unequal witness.
func (builder *QueryBuilder) groupUnequalWitnesses(root int32) bool {
	if builder.qry.StmtType != plan.Query_SELECT || builder.isForUpdate || builder.isPrepareStatement || builder.qry.Correlation != nil ||
		(builder.optimizerHints != nil && (builder.optimizerHints.joinOrdering != 0 || builder.optimizerHints.aggPushDown != 0 ||
			builder.optimizerHints.pushDownSemiAntiJoins != 0)) {
		return false
	}
	owners := make(map[int32]int)
	var count func(int32)
	count = func(id int32) {
		owners[id]++
		if owners[id] == 1 {
			for _, child := range builder.qry.Nodes[id].Children {
				count(child)
			}
		}
	}
	count(root)
	skipped := false
	for _, step := range builder.qry.Steps {
		if step == root && !skipped {
			skipped = true
			continue
		}
		count(step)
	}
	changed := false
	var visit func(int32)
	visit = func(id int32) {
		if owners[id] != 1 {
			return
		}
		n := builder.qry.Nodes[id]
		for _, child := range n.Children {
			visit(child)
		}
		if plainLogicalSemiJoin(n) && scalarAggPlainNode(n) && !joinNodeHasLocalSemantics(n) &&
			len(n.PhysicalEqualityKeyList) == 0 && len(n.OnList) == 1 && !builder.joinOwnsConstantDiagnostic(n) {
			changed = builder.groupUnequalWitness(n, owners) || changed
		}
	}
	visit(root)
	return changed
}

func (builder *QueryBuilder) groupUnequalWitness(semi *plan.Node, owners map[int32]int) bool {
	r, ok := builder.readSemiContainmentRelation(semi.Children[1])
	if !ok || (len(r.scans) != 2 && len(r.scans) != 3) || len(r.predicates) != len(r.scans) {
		return false
	}
	// Reject local semantics that the more general containment reader need not
	// reject. No other reader can refer to a binding removed by this rewrite.
	var oldJoins []*plan.Node
	var check func(int32) bool
	check = func(id int32) bool {
		n := builder.qry.Nodes[id]
		if owners[id] != 1 || !scalarAggPlainNode(n) || n.FilterIsBarrier || len(n.PhysicalEqualityKeyList) != 0 ||
			len(n.GroupBy) != 0 || len(n.AggList) != 0 || len(n.WinSpecList) != 0 || len(n.LockTargets) != 0 ||
			len(n.ViewPath) != 0 || len(n.BlockFilterList) != 0 {
			return false
		}
		switch n.NodeType {
		case plan.Node_TABLE_SCAN:
			return len(n.OnList) == 0 && len(n.FilterList) == 0 && n.ObjRef != nil && n.TableDef != nil &&
				n.ParentObjRef == nil && n.IndexReaderParam == nil && n.ClusterTable == nil && n.ExternScan == nil &&
				!n.IndexScanInfo.IsIndexScan && n.IndexSearchScan == nil && builder.indexHintsByScan[id] == nil &&
				(n.TableDef.TableType == "" || n.TableDef.TableType == catalog.SystemOrdinaryRel) &&
				n.ObjRef.SchemaName != catalog.MO_CATALOG
		case plan.Node_JOIN:
			if n.IsRightJoin || len(n.BindingTags) != 0 || joinNodeHasLocalSemantics(n) || builder.joinOwnsConstantDiagnostic(n) {
				return false
			}
			oldJoins = append(oldJoins, n)
		case plan.Node_FILTER:
			if len(n.BindingTags) != 0 || len(n.OnList) != 0 {
				return false
			}
		default:
			return false
		}
		for _, c := range n.Children {
			if !check(c) {
				return false
			}
		}
		return true
	}
	if !check(semi.Children[1]) {
		return false
	}
	mainKeys, ok := readSemiContainmentKeys(semi.OnList, r.tagToScan)
	if !ok || len(mainKeys) != 1 {
		return false
	}
	out, original := mainKeys[0].outer, mainKeys[0].build
	if !types.T(out.Typ.Id).IsInteger() || !sameSemiContainmentType(out.Typ, original.Typ) ||
		!slices.Contains(builder.enumerateTags(semi.Children[0]), out.GetCol().RelPos) {
		return false
	}
	lookup := func(e *plan.Expr) (*plan.Node, bool) {
		c := e.GetCol()
		if c == nil {
			return nil, false
		}
		i, ok := r.tagToScan[c.RelPos]
		if !ok {
			return nil, false
		}
		n := r.scans[i]
		if c.ColPos < 0 || int(c.ColPos) >= len(n.TableDef.Cols) {
			return nil, false
		}
		cd := n.TableDef.Cols[c.ColPos]
		return n, cd != nil && !cd.Hidden && types.T(e.Typ.Id).IsInteger() && sameSemiContainmentType(cd.Typ, e.Typ)
	}
	keys := make(map[int32]*plan.Expr)
	var vals [2]*plan.Expr
	closure := newSemiContainmentEqualities(r.predicates)
	for _, p := range r.predicates {
		f := p.GetF()
		if f == nil || f.Func == nil || len(f.Args) != 2 || !isTruncationSafePredicateExpr(p) {
			return false
		}
		a, c := f.Args[0], f.Args[1]
		na, okA := lookup(a)
		nc, okC := lookup(c)
		if !okA || !okC || na == nc || !sameSemiContainmentType(a.Typ, c.Typ) {
			return false
		}
		id, _ := function.DecodeOverloadID(f.Func.Obj)
		switch id {
		case function.NOT_EQUAL:
			if vals[0] != nil || !sameScalarAggInput(na, nc) || a.GetCol().ColPos != c.GetCol().ColPos {
				return false
			}
			vals = [2]*plan.Expr{a, c}
		case function.EQUAL:
			for _, e := range f.Args {
				k := e.GetCol()
				if prev := keys[k.RelPos]; prev != nil && prev.GetCol().ColPos != k.ColPos {
					return false
				}
				keys[k.RelPos] = e
			}
		default:
			return false
		}
	}
	if vals[0] == nil || len(keys) != len(r.scans) {
		return false
	}
	for _, k := range keys {
		if !closure.equivalent(original, k) {
			return false
		}
	}
	factKey := keys[vals[0].GetCol().RelPos]
	otherKey := keys[vals[1].GetCol().RelPos]
	if factKey.GetCol().ColPos != otherKey.GetCol().ColPos || factKey.GetCol().ColPos == vals[0].GetCol().ColPos {
		return false
	}
	fact, _ := lookup(vals[0])
	var extra *plan.Node
	for _, s := range r.scans {
		if s.BindingTags[0] != vals[0].GetCol().RelPos && s.BindingTags[0] != vals[1].GetCol().RelPos {
			extra = s
		}
	}
	// A different empty build can change which sibling is evaluated.
	if !builder.subtreeIsDeterministic(semi.Children[0], make(map[int32]bool), false) ||
		!builder.scalarRuntimeFilterSiblingIsSafeToSkip(semi.Children[0]) ||
		(extra != nil && !builder.scalarRuntimeFilterSiblingIsSafeToSkip(extra.NodeId)) {
		return false
	}
	kcopy := *factKey.GetCol()
	groups := builder.getColNdv(&kcopy)
	// Only count a direct witness-source hash build whose probe contains
	// the opposite alias. The unrelated retained relation is not saved work.
	twin, _ := lookup(vals[1])
	var oldBuildRows, extraRows float64
	for _, j := range oldJoins {
		buildID := j.Children[1]
		if buildID != fact.NodeId && buildID != twin.NodeId {
			continue
		}
		partner := fact
		if buildID == fact.NodeId {
			partner = twin
		}
		if slices.Contains(builder.enumerateTags(j.Children[0]), partner.BindingTags[0]) {
			oldBuildRows = min(j.GetStats().GetHashmapStats().GetHashmapSize(), builder.qry.Nodes[buildID].GetStats().GetOutcnt())
			break
		}
	}
	if extra != nil {
		extraRows = extra.GetStats().GetOutcnt()
		if !(extraRows > 0) {
			return false
		}
	}
	if !unequalWitnessWorthGrouping(oldBuildRows, extraRows, fact.GetStats().GetOutcnt(), groups, factKey.Typ, vals[0].Typ) {
		return false
	}
	bind := func(name string, x ...*plan.Expr) (*plan.Expr, error) {
		return BindFuncExprImplByPlanExpr(builder.GetContext(), name, x)
	}
	lo, err := bind("min", DeepCopyExpr(vals[0]))
	if err != nil {
		return false
	}
	hi, err := bind("max", DeepCopyExpr(vals[0]))
	if err != nil {
		return false
	}
	gt, at := builder.genNewBindTag(), builder.genNewBindTag()
	having, err := bind("<>", GetColExpr(lo.Typ, at, 0), GetColExpr(hi.Typ, at, 1))
	if err != nil {
		return false
	}
	byGroup, err := bind("=", DeepCopyExpr(out), GetColExpr(factKey.Typ, gt, 0))
	if err != nil {
		return false
	}
	var byExtra *plan.Expr
	if extra != nil {
		byExtra, err = bind("=", DeepCopyExpr(out), DeepCopyExpr(keys[extra.BindingTags[0]]))
		if err != nil {
			return false
		}
	}
	ctx := builder.ctxByNode[semi.NodeId]
	group := builder.appendNode(&plan.Node{NodeType: plan.Node_AGG, Children: []int32{fact.NodeId},
		BindingTags: []int32{gt, at}, GroupBy: []*plan.Expr{DeepCopyExpr(factKey)}, AggList: []*plan.Expr{lo, hi},
		FilterList: []*plan.Expr{having}, SpillMem: builder.aggSpillMem}, ctx)
	// At this stage input 0 is the logical probe even when IsRightJoin
	// records a previous *physical* costing choice. swapJoinChildren runs
	// later. Re-cost the new edges instead of inheriting the old estimate.
	semi.IsRightJoin = false
	if extra == nil {
		semi.Children[1], semi.OnList = group, []*plan.Expr{byGroup}
	} else {
		s := builder.appendNode(&plan.Node{NodeType: plan.Node_JOIN, JoinType: plan.Node_SEMI,
			Children: []int32{semi.Children[0], group}, OnList: []*plan.Expr{byGroup}, SpillMem: semi.SpillMem}, ctx)
		semi.Children, semi.OnList = []int32{s, extra.NodeId}, []*plan.Expr{byExtra}
	}
	return true
}

// Charge a second membership key per group before HAVING, the full additional
// membership input when present, and the group key plus both extrema; credit
// only the directly removed hash-build key bytes. This is a cost estimate,
// not an assertion about peak memory or a semantic proof.
func unequalWitnessWorthGrouping(oldRows, extraRows, inputRows, ndv float64, key, value plan.Type) bool {
	if !(oldRows > 0 && inputRows > 0 && ndv > 0 && ndv <= inputRows) ||
		math.IsInf(oldRows, 0) || math.IsInf(inputRows, 0) {
		return false
	}
	k, v := float64(types.T(key.Id).TypeLen()), float64(types.T(value.Id).TypeLen())
	return k > 0 && v > 0 && oldRows*k > extraRows*k+(ndv+1)*(2*k+2*v)
}
