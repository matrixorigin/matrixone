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
	"slices"

	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// restrictDomainBuildRows runs on freshly proved scan-sourced domains.
// For (probe1 AND build1) OR (probe2 AND build2), every match needs
// build1 OR build2. The independent filters from walkThroughDNF are cheap
// first cuts but lose correlations between build columns. Keep them and the
// full residual. Apply the necessary condition to their survivors before
// inserting keys into the domain, so fewer probes reach payload gathering.
func restrictDomainBuildRows(q *Query) {
	if len(q.Steps) != 1 {
		return
	}
	var parents []int32
	for _, d := range q.LocalRuntimeFilterDomains {
		if len(d.Targets) != 1 {
			continue
		}
		build, probe := q.Nodes[d.SourceScanNodeId], q.Nodes[d.Targets[0].ScanNodeId]
		if build.NodeType != planpb.Node_TABLE_SCAN || probe.NodeType != planpb.Node_TABLE_SCAN ||
			build.Stats.Outcnt > build.Stats.TableCnt/10 || probe.Stats.TableCnt < 4*build.Stats.TableCnt {
			continue
		}
		// Only add work on a selective source that already uses generic
		// predicates. A disjunction rules out the exact scan program.
		if !slices.ContainsFunc(build.FilterList, func(e *Expr) bool { return e.GetF().GetFunc().GetObjName() == "or" }) ||
			!LocalDomainPredicatesAreTotal(build.FilterList) {
			continue
		}
		// A scan domain proves an unshared tree with total predicates and
		// plain column projections on the join and scans.
		if parents == nil {
			parents = planParents(q)
		}
		joinID := parents[d.SourceScanNodeId]
		if joinID < 0 || parents[joinID] < 0 {
			continue
		}
		join, filter := q.Nodes[joinID], q.Nodes[parents[joinID]]
		if join.NodeType != planpb.Node_JOIN || join.JoinType != planpb.Node_INNER ||
			join.Limit != nil || join.Offset != nil ||
			join.Children[1] != d.SourceScanNodeId || join.Children[0] != d.Targets[0].ScanNodeId ||
			len(join.OnList) != 1 || join.OnList[0].GetF().GetFunc().GetObjName() != "=" ||
			filter.NodeType != planpb.Node_FILTER || len(filter.FilterList) != 1 ||
			filter.Limit != nil || filter.Offset != nil {
			continue
		}
		extra := domainBuildDisjunction(filter.FilterList[0], join, build)
		if extra != nil && !slices.ContainsFunc(build.FilterList, func(e *Expr) bool { return exprStructuralEqual(e, extra) }) {
			build.FilterList = append(build.FilterList, extra)
		}
	}
}

// domainBuildDisjunction projects a small, already bound OR of ANDs onto
// the build side. A missing arm would reject valid matches, even when only
// one of its probe terms could be true. Decline the entire rewrite instead.
func domainBuildDisjunction(pred *Expr, join, build *Node) *Expr {
	// Keep both the expression work and copied IN lists small.
	if pred.GetF().GetFunc().GetObjName() != "or" || pred.ProtoSize() > 64<<10 {
		return nil
	}
	var arms []*Expr
	flattenLogicalExpressions(pred, "or", &arms)
	if len(arms) < 2 || len(arms) > 8 {
		return nil
	}
	for i, arm := range arms {
		var terms []*Expr
		flattenLogicalExpressions(arm, "and", &terms)
		if len(terms) < 3 || len(terms) > 12 {
			return nil
		}
		kept := terms[:0]
		probe, multiple := false, false
		first := int32(-1)
		for _, term := range terms {
			pos, ok := domainBuildColumn(term, join, build)
			if !ok {
				return nil
			}
			if pos < 0 {
				probe = true
				continue
			}
			if first < 0 {
				first = pos
			}
			multiple = multiple || first != pos
			// Preserve the resolved overload, constants and collation.
			cloned := DeepCopyExpr(term)
			cloned.GetF().Args[0].GetCol().ColPos = pos
			kept = append(kept, cloned)
		}
		if !probe || !multiple {
			return nil
		}
		arms[i] = planpb.NewFunctionExpr(boolType, DeepCopyObjectRef(arm.GetF().Func), kept)
	}
	return planpb.NewFunctionExpr(boolType, DeepCopyObjectRef(pred.GetF().Func), arms)
}

// domainBuildColumn maps a direct comparison through the join and scan
// projections to a physical column. A probe-only term returns -1.
func domainBuildColumn(term *Expr, join, build *Node) (int32, bool) {
	f := term.GetF()
	if f == nil || f.Func == nil || len(f.Args) < 2 || term.AuxId < 0 || term.CandidateFilter {
		return 0, false
	}
	id, _ := function.DecodeOverloadID(f.Func.Obj)
	switch id {
	case function.EQUAL, function.NOT_EQUAL, function.GREAT_THAN, function.GREAT_EQUAL,
		function.LESS_THAN, function.LESS_EQUAL, function.BETWEEN, function.IN:
	default:
		return 0, false
	}
	for _, arg := range f.Args[1:] {
		if arg.AuxId < 0 || arg.GetVec() == nil && (arg.GetLit() == nil || arg.GetLit().Src != nil) {
			return 0, false
		}
	}
	input := f.Args[0]
	c := input.GetCol()
	if c == nil || input.AuxId < 0 || c.RelPos != 0 || c.ColPos < 0 || int(c.ColPos) >= len(join.ProjectList) {
		return 0, false
	}
	valid := func(t Type) bool {
		return sameSemiContainmentType(input.Typ, t) && input.Typ.NumericAttributes == t.NumericAttributes
	}
	out := join.ProjectList[c.ColPos]
	j := out.GetCol()
	if j == nil || !valid(out.Typ) {
		return 0, false
	}
	if j.RelPos == 0 {
		return -1, true
	}
	if j.RelPos != 1 || j.ColPos < 0 || int(j.ColPos) >= len(build.ProjectList) {
		return 0, false
	}
	scan := build.ProjectList[j.ColPos]
	s := scan.GetCol()
	if s == nil || s.RelPos != 0 || !valid(scan.Typ) || s.ColPos < 0 || int(s.ColPos) >= len(build.TableDef.Cols) || !valid(build.TableDef.Cols[s.ColPos].Typ) {
		return 0, false
	}
	return s.ColPos, true
}
