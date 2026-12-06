// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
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
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// fuseConditionalScalarCounts replaces a product of singleton counts, not a
// join of detail rows. A joined row may count towards any number of masks.
func (builder *QueryBuilder) fuseConditionalScalarCounts(root int32) (int32, bool) {
	q := builder.qry
	if q.StmtType != pb.Query_SELECT || len(q.Steps) != 1 || q.Correlation != nil ||
		len(q.UnresolvedIndexHints) != 0 || len(builder.indexHintsByScan) != 0 {
		return root, false
	}
	nodes := q.Nodes
	counts, product := 0, false
	for _, n := range nodes {
		if isSingleCountStarConsumer(n) {
			counts++
		} else if n.NodeType == pb.Node_JOIN && n.JoinType == pb.Node_INNER && scalarAggUnconditionalJoin(n) {
			product = true
		}
		if counts >= 2 && product {
			break
		}
	}
	if counts < 2 || !product {
		return root, false
	}
	parents := make([]int, len(nodes))
	var index func(int32)
	index = func(id int32) {
		parents[id]++
		if parents[id] == 1 {
			for _, child := range nodes[id].Children {
				index(child)
			}
		}
	}
	index(root)
	replacements := make(map[[2]int32]*pb.Expr)
	var walk func(int32) int32
	walk = func(id int32) int32 {
		if parents[id] != 1 {
			return id
		}
		n := nodes[id]
		if n.JoinType == pb.Node_INNER && scalarAggUnconditionalJoin(n) {
			var leaves []int32
			var collect func(int32)
			collect = func(child int32) {
				t := nodes[child]
				if parents[child] == 1 && t.JoinType == pb.Node_INNER && scalarAggUnconditionalJoin(t) {
					for _, sub := range t.Children {
						collect(sub)
					}
				} else {
					leaves = append(leaves, child)
				}
			}
			collect(id)
			if builder.foldCountReports(leaves, parents, replacements) {
				return leaves[0]
			}
			// Do not repeatedly attempt overlapping suffixes of a rejected family.
			return id
		}
		for i, child := range n.Children {
			n.Children[i] = walk(child)
		}
		return id
	}
	root = walk(root)
	if len(replacements) == 0 {
		return root, false
	}
	builder.applyEffectlessAggRemap(root, replacements)
	return root, true
}

type scalarCountReport struct {
	agg   *pb.Node
	scans []*pb.Node
	edges []*pb.Expr
}

func (builder *QueryBuilder) readCountReport(id int32, parents []int) (scalarCountReport, bool) {
	n := builder.qry.Nodes[id]
	r := scalarCountReport{agg: n}
	if parents[id] != 1 || n.NodeType != pb.Node_AGG || len(n.BindingTags) != 2 ||
		len(n.Children) != 1 || len(n.AggList) != 1 || len(n.GroupBy) != 0 ||
		len(n.FilterList) != 0 || len(n.GroupingFlag) != 0 || !plainCountReportNode(n) {
		return r, false
	}
	f := n.AggList[0].GetF()
	if f == nil || f.Func == nil ||
		len(f.Args) != 1 || f.Args[0].GetLit() == nil || f.Args[0].GetLit().Isnull ||
		f.Args[0].GetLit().Src != nil || len(f.AggConfig) != 0 || f.AggConfigType != 0 {
		return r, false
	}
	if fid, overload := function.DecodeOverloadID(f.Func.Obj); fid != function.STARCOUNT || overload != 0 {
		return r, false
	}
	var input func(int32) bool
	input = func(child int32) bool {
		s := builder.qry.Nodes[child]
		if parents[child] != 1 || !plainCountReportNode(s) {
			return false
		}
		switch s.NodeType {
		case pb.Node_TABLE_SCAN:
			if len(s.Children) != 0 || len(s.BindingTags) != 1 || s.ObjRef == nil || s.TableDef == nil ||
				s.ParentObjRef != nil || s.IndexReaderParam != nil || s.IndexSearchScan != nil ||
				s.IndexScanInfo.IsIndexScan || s.ClusterTable != nil || s.ExternScan != nil ||
				(s.TableDef.TableType != "" && s.TableDef.TableType != catalog.SystemOrdinaryRel) ||
				s.ObjRef.SchemaName == catalog.MO_CATALOG || len(s.TableDef.Indexes) != 0 || s.TableDef.ClusterBy != nil {
				return false
			}
			for _, other := range r.scans {
				if s.BindingTags[0] == other.BindingTags[0] || objectRefEqual(s.ObjRef, other.ObjRef) {
					return false
				}
			}
			for _, p := range s.FilterList {
				if !countReportTotalPredicate(p) || !scalarAggLocalExpr(p, s.BindingTags[0]) {
					return false
				}
			}
			r.scans = append(r.scans, s)
			return true
		case pb.Node_JOIN:
			if s.JoinType != pb.Node_INNER || len(s.Children) != 2 || len(s.OnList) == 0 ||
				len(s.BindingTags) != 0 || len(s.FilterList) != 0 || len(s.BlockFilterList) != 0 {
				return false
			}
			for _, e := range s.OnList {
				eq := e.GetF()
				if eq == nil || eq.Func == nil || !IsEqualFunc(eq.Func.Obj) || len(eq.Args) != 2 ||
					eq.Args[0].GetCol() == nil || eq.Args[1].GetCol() == nil || !isTruncationSafePredicateExpr(e) {
					return false
				}
			}
			r.edges = append(r.edges, s.OnList...)
			return input(s.Children[0]) && input(s.Children[1])
		}
		return false
	}
	ok := input(n.Children[0])
	return r, ok && len(r.scans) > 1
}

func countReportTotalPredicate(p *pb.Expr) bool {
	// The simplifier can flatten boolean trees into variadic AND/OR. Their
	// operands remain individually required to be total and boolean.
	if f := p.GetF(); f != nil && f.Func != nil && types.T(p.Typ.Id) == types.T_bool {
		if id, over := function.DecodeOverloadID(f.Func.Obj); over == 0 && (id == function.AND || id == function.OR) && len(f.Args) >= 2 {
			for _, arg := range f.Args {
				if !countReportTotalPredicate(arg) {
					return false
				}
			}
			return true
		}
	}
	return isTruncationSafePredicateExpr(p)
}

func plainCountReportNode(n *pb.Node) bool {
	return scalarAggPlainNode(n) && len(n.SourceStep) == 0 && len(n.LockTargets) == 0 && len(n.ViewPath) == 0 &&
		!n.FilterIsBarrier && !n.IsRightJoin && len(n.WinSpecList) == 0 && !n.RollupFilter &&
		len(n.PhysicalEqualityKeyList) == 0 && len(n.GroupByHashKey) == 0 && n.DedupJoinCtx == nil
}

// Align one-to-one bindings by scan order; accept exactly the same inner join
// predicates, not just the same table names. A different ordering may miss a
// fusion but cannot acquire the wrong input bag.
func (r *scalarCountReport) align(base *scalarCountReport) ([][]*pb.Expr, bool) {
	if len(r.scans) != len(base.scans) || len(r.edges) != len(base.edges) {
		return nil, false
	}
	tags := make(map[int32]int32, len(r.scans))
	filters := make([][]*pb.Expr, len(r.scans))
	for i, s := range r.scans {
		first := base.scans[i]
		if !sameSemiContainmentScan(first, s) || !proto.Equal(first.TableDef, s.TableDef) {
			return nil, false
		}
		tags[s.BindingTags[0]] = first.BindingTags[0]
		for _, p := range s.FilterList {
			mapped, ok := remapSemiContainmentExpr(p, tags, true)
			if !ok {
				return nil, false
			}
			filters[i] = append(filters[i], mapped)
		}
	}
	for i, edge := range r.edges {
		e, ok := remapSemiContainmentExpr(edge, tags, true)
		if !ok || !scalarAggExprEqual(e, base.edges[i]) {
			return nil, false
		}
	}
	return filters, true
}

// The varying scan must be a unique lookup. If its filter may address its
// primary key, or its partner is searchable by the join key, separate filtered
// lookups may be cheaper. Index selection runs later, so inspect metadata.
func (r *scalarCountReport) plainDimension(i int, filters [][]*pb.Expr) bool {
	dim := r.scans[i]
	pk, ok := sqlEqualityCompatiblePrimaryKeyColumnPositions(dim.TableDef)
	if !ok || len(pk) != 1 {
		return false
	}
	for _, list := range filters {
		for _, p := range list {
			if exprUsesCol(p, dim.BindingTags[0], int32(pk[0])) {
				return false
			}
		}
	}
	found := false
	for _, e := range r.edges {
		args := e.GetF().Args
		left, right := args[0].GetCol(), args[1].GetCol()
		if right.RelPos == dim.BindingTags[0] {
			left, right = right, left
		}
		if left.RelPos != dim.BindingTags[0] {
			continue
		}
		if found || left.ColPos != int32(pk[0]) || left.RelPos == right.RelPos ||
			!sqlEqualityJoinUsesOneIdentityDomain(args[0].Typ, args[1].Typ) {
			return false
		}
		for _, s := range r.scans {
			if s.BindingTags[0] != right.RelPos {
				continue
			}
			if right.ColPos < 0 || int(right.ColPos) >= len(s.TableDef.Cols) || s.TableDef.Cols[right.ColPos] == nil {
				return false
			}
			key := s.TableDef.Pkey
			if key != nil && (len(key.Names) == 0 || key.Names[0] == s.TableDef.Cols[right.ColPos].Name) {
				return false
			}
			found = true
		}
		if !found {
			return false
		}
	}
	return found
}

func exprUsesCol(e *pb.Expr, tag, pos int32) bool {
	if c := e.GetCol(); c != nil {
		return c.RelPos == tag && c.ColPos == pos
	}
	for _, arg := range e.GetF().GetArgs() {
		if exprUsesCol(arg, tag, pos) {
			return true
		}
	}
	return false
}

func (builder *QueryBuilder) foldCountReports(ids []int32, parents []int, remap map[[2]int32]*pb.Expr) bool {
	reports := make([]scalarCountReport, len(ids))
	var predicates [][][]*pb.Expr
	varying := -1
	for j, id := range ids {
		r, ok := builder.readCountReport(id, parents)
		if !ok {
			return false
		}
		reports[j] = r
		filters, ok := r.align(&reports[0])
		if !ok {
			return false
		}
		if j == 0 {
			predicates = make([][][]*pb.Expr, len(filters))
		}
		for i, list := range filters {
			if j > 0 && !slices.EqualFunc(list, predicates[i][0], scalarAggExprEqual) {
				if varying >= 0 && varying != i {
					return false
				}
				varying = i
			}
			predicates[i] = append(predicates[i], list)
		}
	}
	base := &reports[0]
	if varying < 0 || !base.plainDimension(varying, predicates[varying]) {
		return false
	}
	ctx := builder.compCtx.GetContext()
	var masks, counts []*pb.Expr
	for _, list := range predicates[varying] {
		if len(list) == 0 {
			return false // a whole-domain arm may destroy selective lookup pruning
		}
		mask, err := combinePlanExprsBalanced(ctx, "and", list)
		if err != nil {
			return false
		}
		arg, err := BindFuncExprImplByPlanExpr(ctx, "case", []*pb.Expr{DeepCopyExpr(mask), makePlan2Int64ConstExprWithType(1), makePlan2NullConstExprWithType()})
		if err != nil {
			return false
		}
		count, err := BindFuncExprImplByPlanExpr(ctx, "count", []*pb.Expr{arg})
		if err != nil || !sameSemiContainmentType(count.Typ, base.agg.AggList[0].Typ) {
			return false
		}
		count.Typ = base.agg.AggList[0].Typ
		masks, counts = append(masks, mask), append(counts, count)
	}
	anyMask, err := combinePlanExprsBalanced(ctx, "or", masks)
	if err != nil {
		return false
	}
	// Publish only after all proofs/binding succeeded. The first branch's
	// old block filters are not a valid pruning proof for the wider union.
	dim := base.scans[varying]
	dim.FilterList, dim.BlockFilterList = []*pb.Expr{anyMask}, nil
	// Join ordering reuses leaf statistics. Re-cost the union rather than
	// leaving it the cardinality and block pruning of the first mask.
	ReCalcNodeStats(dim.NodeId, builder, false, true, true)
	base.agg.AggList = counts
	for j, report := range reports[1:] {
		remap[[2]int32{report.agg.BindingTags[1], 0}] = GetColExpr(counts[j+1].Typ, base.agg.BindingTags[1], int32(j+1))
	}
	return true
}
