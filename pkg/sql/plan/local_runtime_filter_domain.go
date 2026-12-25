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
	"cmp"
	"math"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	pb "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// A column in a finalized scan schema, independent of projected output slots.
type localDomainColumn struct {
	scan int32
	col  int32
	typ  int32
}

type localDomainProof struct {
	query   *planpb.Query
	tree    *deepRuntimeFilterTree
	parents map[localDomainColumn]localDomainColumn
	builds  map[localDomainColumn]bool
	work    int
}

func localDomainInteger(typ int32) bool {
	switch types.T(typ) {
	case types.T_int16, types.T_int32, types.T_int64, types.T_uint16, types.T_uint32, types.T_uint64:
		return true
	}
	return false
}

func (p *localDomainProof) root(col localDomainColumn) localDomainColumn {
	parent, ok := p.parents[col]
	if !ok {
		p.parents[col] = col
		return col
	}
	if parent != col {
		p.parents[col] = p.root(parent)
	}
	return p.parents[col]
}

func (p *localDomainProof) output(nodeID, pos int32, depth int) (localDomainColumn, bool) {
	p.work++
	if p.work > 4096 {
		return localDomainColumn{}, false
	}
	if depth >= 128 || nodeID < 0 || int(nodeID) >= len(p.query.Nodes) {
		return localDomainColumn{}, false
	}
	n := p.query.Nodes[nodeID]
	if n == nil || n.Limit != nil || n.Offset != nil || pos < 0 || int(pos) >= len(n.ProjectList) {
		return localDomainColumn{}, false
	}
	e := n.ProjectList[pos]
	if e == nil || e.GetCol() == nil || !localDomainInteger(e.Typ.Id) {
		return localDomainColumn{}, false
	}
	c := e.GetCol()
	if n.NodeType == planpb.Node_TABLE_SCAN {
		if n.TableDef == nil || c.RelPos != 0 || c.ColPos < 0 || int(c.ColPos) >= len(n.TableDef.Cols) ||
			n.TableDef.Cols[c.ColPos].Typ.Id != e.Typ.Id {
			return localDomainColumn{}, false
		}
		return localDomainColumn{scan: nodeID, col: c.ColPos, typ: e.Typ.Id}, true
	}
	if n.NodeType != planpb.Node_JOIN && n.NodeType != planpb.Node_PROJECT && n.NodeType != planpb.Node_FILTER {
		return localDomainColumn{}, false
	}
	if !LocalDomainPredicatesAreTotal(n.FilterList) {
		return localDomainColumn{}, false
	}
	if n.NodeType == planpb.Node_PROJECT {
		for _, projected := range n.ProjectList {
			if projected == nil || projected.GetCol() == nil {
				return localDomainColumn{}, false
			}
		}
	}
	if c.RelPos < 0 || int(c.RelPos) >= len(n.Children) {
		return localDomainColumn{}, false
	}
	column, ok := p.output(n.Children[c.RelPos], c.ColPos, depth+1)
	return column, ok && column.typ == e.Typ.Id
}

func newLocalDomainProof(q *planpb.Query, root int32) *localDomainProof {
	if q == nil || len(q.SelectLockReferences) != 0 {
		return nil
	}
	if !slices.ContainsFunc(q.Nodes, func(n *planpb.Node) bool { return n != nil && n.NodeType == planpb.Node_JOIN }) {
		return nil
	}
	// Unlike a deep filter, a domain is not planned in a tree with UNION ALL.
	tree := newSelectRuntimeFilterTree(q, root, func(n *planpb.Node) bool {
		return deepRuntimeFilterOrdinaryNode(n) || runtimeFilterWindowNode(n)
	})
	if tree == nil {
		return nil
	}
	p := &localDomainProof{query: q, tree: tree, parents: make(map[localDomainColumn]localDomainColumn), builds: make(map[localDomainColumn]bool)}
	for _, id := range tree.order {
		n := q.Nodes[id]
		// A domain can remove rows before these physical projections run.
		// Keep fallible/volatile computed projections on ordinary execution;
		// key lineage alone cannot prove their evaluation may be skipped.
		if n.NodeType == planpb.Node_TABLE_SCAN || n.NodeType == planpb.Node_JOIN || n.NodeType == planpb.Node_PROJECT {
			for _, projected := range n.ProjectList {
				if projected == nil || projected.GetCol() == nil {
					return nil
				}
			}
		}
		if n.NodeType != planpb.Node_JOIN {
			continue
		}
		if !LocalDomainPredicatesAreTotal(n.OnList) || !LocalDomainPredicatesAreTotal(n.FilterList) {
			return nil
		}
		for _, expr := range n.OnList {
			p.work++
			if p.work > 4096 {
				return nil
			}
			fn := expr.GetF()
			if fn == nil || fn.Func == nil || fn.Func.ObjName != "=" || len(fn.Args) != 2 {
				continue
			}
			left, right := fn.Args[0], fn.Args[1]
			if left.GetCol() == nil || right.GetCol() == nil || left.Typ.Id != right.Typ.Id || !localDomainInteger(left.Typ.Id) {
				continue
			}
			lc, rc := left.GetCol(), right.GetCol()
			if lc.RelPos == 1 && rc.RelPos == 0 {
				lc, rc = rc, lc
			}
			if lc.RelPos != 0 || rc.RelPos != 1 {
				continue
			}
			a, aok := p.output(n.Children[0], lc.ColPos, 0)
			b, bok := p.output(n.Children[1], rc.ColPos, 0)
			if !aok || !bok || a.typ != b.typ {
				continue
			}
			p.parents[p.root(b)] = p.root(a)
			p.builds[b] = true
		}
	}
	return p
}

func (p *localDomainProof) source(col localDomainColumn) bool {
	n := p.query.Nodes[col.scan]
	if !p.builds[col] || n.TableDef == nil || n.TableDef.Cols[col.col].Name == "" || n.TableDef.Pkey == nil || len(n.TableDef.Pkey.Names) != 1 ||
		n.TableDef.Pkey.PkeyColName != n.TableDef.Cols[col.col].Name || len(n.FilterList) == 0 ||
		len(n.RuntimeFilterProbeList) != 0 || n.Stats == nil {
		return false
	}
	for _, expr := range n.FilterList {
		if !localDomainSourcePredicate(expr) {
			return false
		}
	}
	rows, total := n.Stats.Outcnt, n.Stats.TableCnt
	return rows > 0 && rows < 1_000_000_001 && total > 0 && rows < total &&
		!math.IsNaN(rows) && !math.IsInf(rows, 0) && !math.IsNaN(total) && !math.IsInf(total, 0)
}

// Source predicates execute in full, so they may report their normal errors,
// but must not wait on another query branch or external user code. LIKE is a
// bounded built-in source predicate, not a rule for skipping it on a probe.
// localDomainPredicateIsTotal adds the valid variadic Boolean shape without
// changing the Aggregate/LIMIT truncation proof used by other optimizations.
func localDomainPredicateIsTotal(expr *planpb.Expr) bool {
	if expr == nil || types.T(expr.Typ.Id) != types.T_bool {
		return false
	}
	if fn := expr.GetF(); fn != nil && fn.Func != nil {
		id, _ := function.DecodeOverloadID(fn.Func.Obj)
		if id == function.AND || id == function.OR {
			overload, ok := function.GetFunctionByIdWithoutError(fn.Func.Obj)
			if !ok || overload.CannotFold() || overload.IsRealTimeRelated() || len(fn.Args) < 2 {
				return false
			}
			for _, arg := range fn.Args {
				if !localDomainPredicateIsTotal(arg) {
					return false
				}
			}
			return true
		}
	}
	return isTruncationSafePredicateExpr(expr)
}

// LocalDomainPredicatesAreTotal proves that membership rejection may skip these
// deterministic predicates without hiding a semantic evaluation error.
func LocalDomainPredicatesAreTotal(exprs []*planpb.Expr) bool {
	for _, expr := range exprs {
		if !localDomainPredicateIsTotal(expr) {
			return false
		}
	}
	return true
}

func localDomainSourcePredicate(expr *planpb.Expr) bool {
	if localDomainPredicateIsTotal(expr) {
		return true
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil {
		return false
	}
	id, _ := function.DecodeOverloadID(fn.Func.Obj)
	switch id {
	case function.LIKE:
		return len(fn.Args) == 2 && fn.Args[0].GetCol() != nil && fn.Args[1].GetLit() != nil
	case function.AND, function.OR:
		if len(fn.Args) < 2 {
			return false
		}
		for _, arg := range fn.Args {
			if !localDomainSourcePredicate(arg) {
				return false
			}
		}
		return true
	case function.NOT:
		return len(fn.Args) == 1 && localDomainSourcePredicate(fn.Args[0])
	}
	return false
}

// LocalRuntimeFilterDomains derives optional hints from finalized structural
// lineage and selects the ones to run. ndv supplies the planner's existing
// per-column statistics.
func LocalRuntimeFilterDomains(q *planpb.Query, ndv func(*planpb.Node, string) float64) []*planpb.LocalRuntimeFilterDomain {
	scans, builds := localRuntimeFilterDomainCandidates(q, ndv)
	return selectLocalRuntimeFilterDomains(q, scans, builds)
}

// localRuntimeFilterDomainCandidates derives every eligible scan-sourced and
// join-build domain. A nil ndv skips the statistics gates, so its candidates
// are a superset of those planned with statistics: compilation uses it to
// revalidate semantic eligibility.
func localRuntimeFilterDomainCandidates(q *planpb.Query, ndv func(*planpb.Node, string) float64) (scans, builds []*planpb.LocalRuntimeFilterDomain) {
	if q == nil {
		return nil, nil
	}
	// Each step's tree is proved on its own; see runtimeFilterTreeRoot.
	for _, step := range q.Steps {
		scans = append(scans, scanLocalDomainsInStep(q, step, ndv)...)
		builds = append(builds, joinBuildLocalDomains(q, step, ndv)...)
	}
	return scans, builds
}

func scanLocalDomainsInStep(q *planpb.Query, root int32, ndv func(*planpb.Node, string) float64) []*planpb.LocalRuntimeFilterDomain {
	p := newLocalDomainProof(q, root)
	classes := make(map[localDomainColumn][]localDomainColumn)
	if p != nil {
		for col := range p.parents {
			root := p.root(col)
			classes[root] = append(classes[root], col)
		}
	}
	var domains []*planpb.LocalRuntimeFilterDomain
	for _, columns := range classes {
		slices.SortFunc(columns, func(a, b localDomainColumn) int {
			if a.scan != b.scan {
				return int(a.scan - b.scan)
			}
			return int(a.col - b.col)
		})
		var sources []localDomainColumn
		for _, col := range columns {
			if p.source(col) {
				sources = append(sources, col)
			}
		}
		if len(sources) == 0 {
			continue
		}
		slices.SortStableFunc(sources, func(a, b localDomainColumn) int {
			return cmp.Compare(q.Nodes[a.scan].Stats.Outcnt, q.Nodes[b.scan].Stats.Outcnt)
		})
		source := sources[0]
		sourceNode := q.Nodes[source.scan]
		unsafe := false
		for _, id := range p.tree.order {
			if id != source.scan && !LocalDomainPredicatesAreTotal(q.Nodes[id].FilterList) {
				unsafe = true
				break
			}
		}
		if unsafe {
			continue
		}
		domain := &planpb.LocalRuntimeFilterDomain{SourceScanNodeId: source.scan,
			SourceColumnName: sourceNode.TableDef.Cols[source.col].Name, KeyType: source.typ}
		for _, col := range columns {
			n := q.Nodes[col.scan]
			if col.scan == source.scan || n.Stats == nil || n.Stats.Outcnt <= 0 ||
				sourceNode.Stats.Outcnt > n.Stats.Outcnt*.3 || !LocalDomainPredicatesAreTotal(n.BlockFilterList) {
				// Reader composition preserves native filtering and can reject
				// impossible keys before safe residual/payload construction.
				// Source completion and truncation safety are proved above.
				continue
			}
			name := n.TableDef.Cols[col.col].Name
			probeNDV := float64(0)
			if ndv != nil {
				probeNDV = ndv(n, name)
				if !ValidLocalDomainNDV(probeNDV) {
					continue
				}
			}
			domain.Targets = append(domain.Targets, &planpb.LocalRuntimeFilterTarget{ScanNodeId: col.scan, ColumnName: name, ProbeNdv: probeNDV})
		}
		if len(domain.Targets) != 0 {
			domains = append(domains, domain)
		}
	}
	return domains
}

// selectLocalRuntimeFilterDomains chooses among the candidates by estimated
// cost and keeps the chosen sources independent.
// ScanDomainMaxPass is the largest fraction of a target's keys a
// scan-sourced domain may pass before it switches itself off at runtime; it
// equals runtimefilter.ScanDomainMaxPass.
const ScanDomainMaxPass = .1

func selectLocalRuntimeFilterDomains(q *planpb.Query, domains, builds []*planpb.LocalRuntimeFilterDomain) []*planpb.LocalRuntimeFilterDomain {
	// A scan column needs one domain, not a scan-sourced domain and its join's
	// build domain both. Prefer the one expected to pass fewer keys: the scan
	// source's when the join builds on more keys, the join build's when the
	// build reduces the source's keys further (Q3 and Q5 build on orders
	// joined with customer). A scan-sourced domain that passes too many keys
	// also switches itself off at runtime, so it must not displace a tighter
	// join-build domain.
	//
	// When the join builds on the same keys (a selective dimension joined
	// directly, as in TPC-H Q7's nation keys), the scan source stays unless it
	// is expected to switch itself off: its keys reach ScanDomainMaxPass of
	// the target's NDV. The build domain then filters instead, as it may pass
	// up to JoinBuildDomainMaxPass. TPC-H Q3 joins orders directly with 3M
	// customer keys, about 30% of the orders' customer keys.
	//
	// A displaced target stays in its scan domain, so a column in two hints
	// means the build domain is preferred. The split needs a filter more than
	// the shared domain does, and only compilation knows whether the query's
	// domain budget holds both: when it does not, compilation keeps the
	// shared domain instead (see LocalDomainDisplaced).
	type scanColumn struct {
		scan   int32
		column string
	}
	type scanFilter struct {
		domain int
		keys   float64
	}
	scanFiltered := make(map[scanColumn]scanFilter)
	for i, d := range domains {
		keys := q.Nodes[d.SourceScanNodeId].Stats.Outcnt
		for _, target := range d.Targets {
			scanFiltered[scanColumn{target.ScanNodeId, target.ColumnName}] = scanFilter{i, keys}
		}
	}
	for _, d := range builds {
		column := scanColumn{d.Targets[0].ScanNodeId, d.Targets[0].ColumnName}
		if filter, ok := scanFiltered[column]; ok {
			// Both estimates are the row counts entering the candidates: the
			// source scan's output and the join's build input.
			build := q.Nodes[q.Nodes[d.SourceScanNodeId].Children[1]]
			if build.Stats == nil || build.Stats.Outcnt > filter.keys ||
				build.Stats.Outcnt == filter.keys && filter.keys < ScanDomainMaxPass*d.Targets[0].ProbeNdv {
				continue
			}
		}
		domains = append(domains, d)
	}
	// A scan that a join-build domain filters cannot also be a source (see
	// below), so its own scan domain would cost it that filter. Drop the scan
	// domain instead when it is only a fallback: every one of its targets has
	// a join-build domain too. In TPC-H Q3 and Q5 orders is both the probe of
	// its join with customer and the source of an orders domain for lineitem,
	// whose own join-build domain already filters lineitem.
	buildScans := make(map[int32]bool)
	buildColumns := make(map[scanColumn]bool)
	for _, d := range domains {
		if q.Nodes[d.SourceScanNodeId].NodeType == planpb.Node_JOIN {
			for _, t := range d.Targets {
				buildScans[t.ScanNodeId] = true
				buildColumns[scanColumn{t.ScanNodeId, t.ColumnName}] = true
			}
		}
	}
	domains = slices.DeleteFunc(domains, func(d *planpb.LocalRuntimeFilterDomain) bool {
		return q.Nodes[d.SourceScanNodeId].NodeType == planpb.Node_TABLE_SCAN && buildScans[d.SourceScanNodeId] &&
			!slices.ContainsFunc(d.Targets, func(t *planpb.LocalRuntimeFilterTarget) bool {
				return !buildColumns[scanColumn{t.ScanNodeId, t.ColumnName}]
			})
	})
	// Sources remain independent: none may acquire another optional domain
	// wait. A scan domain kept only as a fallback still counts as a source.
	sources := localDomainSources(domains)
	filtered := domains[:0]
	for _, d := range domains {
		d.Targets = slices.DeleteFunc(d.Targets, func(t *planpb.LocalRuntimeFilterTarget) bool { return sources[t.ScanNodeId] })
		if len(d.Targets) != 0 {
			filtered = append(filtered, d)
		}
	}
	slices.SortFunc(filtered, func(a, b *planpb.LocalRuntimeFilterDomain) int {
		if a.SourceScanNodeId != b.SourceScanNodeId {
			return int(a.SourceScanNodeId - b.SourceScanNodeId)
		}
		return cmp.Compare(a.SourceColumnName, b.SourceColumnName)
	})
	return filtered
}

// LocalDomainDisplaced reports, for each scan-sourced domain, the targets
// that a join-build domain among domains also filters: the planner prefers
// the build domain for them and keeps them in the scan domain only as the
// fallback when both cannot run. It maps the scan domain to those build
// domains.
func LocalDomainDisplaced(q *planpb.Query, domains []*planpb.LocalRuntimeFilterDomain) map[*planpb.LocalRuntimeFilterDomain][]*planpb.LocalRuntimeFilterDomain {
	type scanColumn struct {
		scan   int32
		column string
	}
	builds := make(map[scanColumn]*planpb.LocalRuntimeFilterDomain)
	for _, d := range domains {
		if q.Nodes[d.SourceScanNodeId].NodeType == planpb.Node_JOIN && len(d.Targets) == 1 {
			builds[scanColumn{d.Targets[0].ScanNodeId, d.Targets[0].ColumnName}] = d
		}
	}
	var displaced map[*planpb.LocalRuntimeFilterDomain][]*planpb.LocalRuntimeFilterDomain
	for _, d := range domains {
		if q.Nodes[d.SourceScanNodeId].NodeType == planpb.Node_JOIN {
			continue
		}
		for _, t := range d.Targets {
			if build := builds[scanColumn{t.ScanNodeId, t.ColumnName}]; build != nil {
				if displaced == nil {
					displaced = make(map[*planpb.LocalRuntimeFilterDomain][]*planpb.LocalRuntimeFilterDomain)
				}
				displaced[d] = append(displaced[d], build)
			}
		}
	}
	return displaced
}

func localDomainSources(domains []*planpb.LocalRuntimeFilterDomain) map[int32]bool {
	sources := make(map[int32]bool, len(domains))
	for _, d := range domains {
		sources[d.SourceScanNodeId] = true
	}
	return sources
}

// ValidLocalRuntimeFilterDomains returns only annotated subsets of independently
// rederived semantic domains. An annotation never authorizes a new predicate.
// The planner's choice among candidates depends on statistics compilation does
// not have, so it is not repeated here: a hint is checked against every
// candidate, and only the hints themselves must keep their sources independent.
func ValidLocalRuntimeFilterDomains(q *planpb.Query) []*planpb.LocalRuntimeFilterDomain {
	if q == nil || len(q.LocalRuntimeFilterDomains) == 0 || len(q.LocalRuntimeFilterDomains) > 4096 {
		return nil
	}
	scans, builds := localRuntimeFilterDomainCandidates(q, nil)
	proved := append(scans, builds...)
	var result []*planpb.LocalRuntimeFilterDomain
	for _, hint := range q.LocalRuntimeFilterDomains {
		if hint == nil || len(hint.Targets) == 0 || len(hint.Targets) > 4096 {
			continue
		}
		for _, proof := range proved {
			if hint.SourceScanNodeId != proof.SourceScanNodeId || hint.SourceColumnName != proof.SourceColumnName || hint.KeyType != proof.KeyType {
				continue
			}
			valid := true
			seen := make(map[int32]bool)
			for _, target := range hint.Targets {
				if target == nil || !ValidLocalDomainNDV(target.ProbeNdv) || seen[target.ScanNodeId] || !slices.ContainsFunc(proof.Targets, func(p *planpb.LocalRuntimeFilterTarget) bool {
					return p.ScanNodeId == target.ScanNodeId && p.ColumnName == target.ColumnName
				}) {
					valid = false
					break
				}
				seen[target.ScanNodeId] = true
			}
			if valid {
				result = append(result, hint)
			}
			break
		}
	}
	sources := localDomainSources(result)
	return slices.DeleteFunc(result, func(hint *planpb.LocalRuntimeFilterDomain) bool {
		return slices.ContainsFunc(hint.Targets, func(t *planpb.LocalRuntimeFilterTarget) bool { return sources[t.ScanNodeId] })
	})
}

// ValidLocalDomainNDV admits a cost hint only. Equality/source completion own
// the row-rejection proof; a stale NDV can change profitability, not results.
func ValidLocalDomainNDV(ndv float64) bool {
	return ndv > 1 && !math.IsNaN(ndv) && !math.IsInf(ndv, 0)
}

// pruneUsedNodes owns the final node-numbering change. Resolve each old endpoint
// through node identity, then re-prove the annotation against the compact tree.
// A removed endpoint cannot accidentally bind to another node that reused its ID.
func remapLocalRuntimeFilterDomains(q *planpb.Query, oldNodes []*planpb.Node) {
	if len(q.LocalRuntimeFilterDomains) == 0 {
		return
	}
	if len(q.LocalRuntimeFilterDomains) > 4096 {
		q.LocalRuntimeFilterDomains = nil
		return
	}
	// A source is a scan or, for a join-build domain, a JOIN; a target is a scan.
	newID := func(old int32, joinSource bool) (int32, bool) {
		if old < 0 || int(old) >= len(oldNodes) || oldNodes[old] == nil {
			return 0, false
		}
		node := oldNodes[old]
		id := node.NodeId
		return id, id >= 0 && int(id) < len(q.Nodes) && q.Nodes[id] == node &&
			(node.NodeType == planpb.Node_TABLE_SCAN || joinSource && node.NodeType == planpb.Node_JOIN)
	}
	remapped := make([]*planpb.LocalRuntimeFilterDomain, 0, len(q.LocalRuntimeFilterDomains))
	for _, hint := range q.LocalRuntimeFilterDomains {
		if hint == nil || len(hint.Targets) > 4096 {
			continue
		}
		source, ok := newID(hint.SourceScanNodeId, true)
		if !ok {
			continue
		}
		domain := &planpb.LocalRuntimeFilterDomain{SourceScanNodeId: source,
			SourceColumnName: hint.SourceColumnName, KeyType: hint.KeyType, BuildRows: hint.BuildRows, KeyBitmap: hint.KeyBitmap}
		for _, target := range hint.Targets {
			if target == nil {
				continue
			}
			if id, live := newID(target.ScanNodeId, false); live {
				domain.Targets = append(domain.Targets, &planpb.LocalRuntimeFilterTarget{
					ScanNodeId: id, ColumnName: target.ColumnName, ProbeNdv: target.ProbeNdv,
				})
			}
		}
		if len(domain.Targets) != 0 {
			remapped = append(remapped, domain)
		}
	}
	q.LocalRuntimeFilterDomains = remapped
	q.LocalRuntimeFilterDomains = ValidLocalRuntimeFilterDomains(q)
}

// deriveFoldedLocalDomains runs after the existing fold/compaction passes. It
// observes their literals and final node ids without evaluating expressions or
// altering join order. Direct BuildPlan keeps its earlier conservative hints.
func deriveFoldedLocalDomains(q *planpb.Query, ctx CompilerContext) []*planpb.LocalRuntimeFilterDomain {
	if ctx == nil || q == nil || q.Correlation != nil {
		return nil
	}
	if !slices.ContainsFunc(q.Nodes, func(n *planpb.Node) bool { return n != nil && n.NodeType == planpb.Node_JOIN }) {
		return nil
	}
	runtimeFilter := 0
	visitResolvedOptimizerHints(ctx, func(hint string) {
		key, value, ok := splitOptimizerHint(hint)
		if ok && key == "runtimeFilter" {
			runtimeFilter = value
		}
	})
	if runtimeFilter != 0 {
		return nil
	}
	cache := ctx.GetStatsCache()
	if cache == nil {
		return nil
	}
	return localRuntimeFilterDomainsWithStats(q, func(tableID uint64) *pb.StatsInfo {
		stats := cache.Get(tableID)
		if !stats.Exists() {
			return nil
		}
		return stats.GetStats()
	})
}
