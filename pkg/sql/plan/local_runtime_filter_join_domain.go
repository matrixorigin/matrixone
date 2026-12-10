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
)

// A join-build domain collects the keys entering one join's hash build and
// rejects, in the join's probe scan, the rows whose key is not among them. Its
// LocalRuntimeFilterDomain names the JOIN node as SourceScanNodeId; the node
// type tells it apart from a scan-sourced domain.
//
// Rejection is exact for the join types admitted here: a probe row whose key is
// absent from the build matches no build row, and none of these joins outputs
// an unmatched probe row. The build keys exist only after the join's build
// input is complete, which is what a scan can wait for: the build subtree never
// depends on its own join's probe side.
func joinBuildLocalDomains(q *planpb.Query, ndv func(*planpb.Node, string) float64) []*planpb.LocalRuntimeFilterDomain {
	if q == nil || q.StmtType != planpb.Query_SELECT || len(q.Steps) != 1 || q.Correlation != nil ||
		len(q.Params) != 0 || len(q.BackgroundQueries) != 0 || len(q.SelectLockReferences) != 0 {
		return nil
	}
	tree := newRuntimeFilterTree(q, q.Steps[0], joinBuildDomainNode)
	if tree == nil {
		return nil
	}
	var domains []*planpb.LocalRuntimeFilterDomain
	for _, id := range tree.order {
		if domain := joinBuildLocalDomain(q, id, ndv); domain != nil {
			domains = append(domains, domain)
		}
	}
	return domains
}

// JoinBuildDomainMaxPass is the largest fraction of the probe's keys a
// join-build domain may pass (build keys / probe NDV) and still be worth
// probing. It is looser than a scan-sourced domain's 10%: the join's probe
// waits for the hash build anyway, so waiting for the domain costs nothing,
// and a rejected row saves its shuffle and a random hash-table lookup, both
// dearer than the Bloom-filter test that rejects it.
const JoinBuildDomainMaxPass = .5

func joinBuildLocalDomain(q *planpb.Query, id int32, ndv func(*planpb.Node, string) float64) *planpb.LocalRuntimeFilterDomain {
	n := q.Nodes[id]
	if n.NodeType != planpb.Node_JOIN || len(n.Children) != 2 || n.Stats == nil {
		return nil
	}
	switch n.JoinType {
	case planpb.Node_INNER, planpb.Node_SEMI, planpb.Node_ANTI:
	default:
		return nil
	}
	// The runtime-filter policy owns which side of a join may lose rows: it
	// admits ANTI only as a right join, since a left ANTI outputs exactly the
	// unmatched probe rows.
	if !analyzeRuntimeFilterJoinPolicy(n).eligible {
		return nil
	}
	probe := q.Nodes[n.Children[0]]
	// The planner's build-key estimate sizes the filter before the build runs.
	rows := n.Stats.HashmapStats.HashmapSize
	if build := q.Nodes[n.Children[1]]; rows <= 0 && build.Stats != nil {
		rows = build.Stats.Outcnt
	}
	if !joinBuildDomainProbe(n, probe, rows) {
		return nil
	}

	// Exactly one equality, between an integer probe column and a build column
	// of the same type: the hash build then keys on that build column alone.
	var probeCol, buildCol *planpb.Expr
	equalities := 0
	for _, expr := range n.OnList {
		fn := expr.GetF()
		if fn == nil || fn.Func == nil || fn.Func.ObjName != "=" || len(fn.Args) != 2 {
			continue
		}
		equalities++
		left, right := fn.Args[0], fn.Args[1]
		if left.GetCol() != nil && right.GetCol() != nil && left.GetCol().RelPos == 1 && right.GetCol().RelPos == 0 {
			left, right = right, left
		}
		if left.GetCol() == nil || right.GetCol() == nil || left.GetCol().RelPos != 0 || right.GetCol().RelPos != 1 ||
			left.Typ.Id != right.Typ.Id || !localDomainInteger(left.Typ.Id) {
			continue
		}
		probeCol, buildCol = left, right
	}
	if equalities != 1 || probeCol == nil {
		return nil
	}
	pos := probeCol.GetCol().ColPos
	if pos < 0 || int(pos) >= len(probe.ProjectList) {
		return nil
	}
	scanCol := probe.ProjectList[pos].GetCol()
	if scanCol == nil || scanCol.RelPos != 0 || scanCol.ColPos < 0 || int(scanCol.ColPos) >= len(probe.TableDef.Cols) ||
		probe.TableDef.Cols[scanCol.ColPos].Typ.Id != probeCol.Typ.Id {
		return nil
	}
	name := probe.TableDef.Cols[scanCol.ColPos].Name

	if !(rows > 0 && rows < 1_000_000_001) || rows > probe.Stats.Outcnt*.3 {
		return nil
	}
	probeNDV := float64(0)
	if ndv != nil {
		probeNDV = ndv(probe, name)
		// The domain rechecks the observed key count against the same bound.
		if !ValidLocalDomainNDV(probeNDV) || rows/probeNDV >= JoinBuildDomainMaxPass {
			return nil
		}
	}
	return &planpb.LocalRuntimeFilterDomain{SourceScanNodeId: id, SourceColumnName: buildCol.GetCol().Name, KeyType: buildCol.Typ.Id,
		Targets: []*planpb.LocalRuntimeFilterTarget{{ScanNodeId: n.Children[0], ColumnName: name, ProbeNdv: probeNDV}}}
}

// joinBuildDomainNode admits the plan nodes a join-build domain may sit among.
// It is the deep runtime filter's rule, which also requires an unshared tree,
// ordinary scans and no correlated expressions, except that any LEFT, RIGHT,
// SEMI or ANTI join may appear as well: a domain's wait depends on the tree
// shape, not on the other joins' semantics. Which joins may be a domain's
// source is decided by joinBuildLocalDomain.
func joinBuildDomainNode(node *planpb.Node) bool {
	if node.NodeType != planpb.Node_JOIN {
		return deepRuntimeFilterOrdinaryNode(node)
	}
	switch node.JoinType {
	case planpb.Node_INNER, planpb.Node_LEFT, planpb.Node_RIGHT, planpb.Node_SEMI, planpb.Node_ANTI:
	default:
		return false
	}
	inner := *node
	inner.JoinType, inner.IsRightJoin = planpb.Node_INNER, false
	return deepRuntimeFilterOrdinaryNode(&inner)
}

// joinBuildDomainProbe admits a scan whose rows may be rejected before its own
// predicates and projections run: neither can raise an error that the
// rejection would hide. The scan must not already be filtered by a runtime
// filter, except by join's own exact IN filters that the planner expects to
// fail open: see inFiltersExpectedToPass.
func joinBuildDomainProbe(join, probe *planpb.Node, buildKeys float64) bool {
	if probe.NodeType != planpb.Node_TABLE_SCAN || probe.TableDef == nil || probe.Stats == nil || probe.Stats.Outcnt <= 0 ||
		probe.Limit != nil || probe.Offset != nil || !inFiltersExpectedToPass(join, probe, buildKeys) ||
		!LocalDomainPredicatesAreTotal(probe.FilterList) || !LocalDomainPredicatesAreTotal(probe.BlockFilterList) {
		return false
	}
	for _, projected := range probe.ProjectList {
		if projected == nil || projected.GetCol() == nil {
			return false
		}
	}
	return true
}

// inFiltersExpectedToPass reports whether every runtime filter on probe is an
// exact IN filter from join whose build the planner expects to hold more keys
// than the filter's limit. HashBuild then publishes PASS for it and the scan
// is not filtered at all, so the join-build domain is the only filter that
// can reject its rows. Should the estimate be high and the IN filter be sent
// after all, the scan applies both, which is still exact.
func inFiltersExpectedToPass(join, probe *planpb.Node, buildKeys float64) bool {
	for _, probeSpec := range probe.RuntimeFilterProbeList {
		if !slices.ContainsFunc(join.RuntimeFilterBuildList, func(buildSpec *planpb.RuntimeFilterSpec) bool {
			return buildSpec != nil && probeSpec != nil && buildSpec.Tag == probeSpec.Tag &&
				!buildSpec.UseMembershipFilter && !buildSpec.ScalarPredicate &&
				buildSpec.UpperLimit > 0 && buildKeys > float64(buildSpec.UpperLimit)
		}) {
			return false
		}
	}
	return true
}
