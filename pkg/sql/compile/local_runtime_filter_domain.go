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

package compile

import (
	"math"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/connector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashjoin"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/merge"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/runtimefilter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/shuffle"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_scan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type localDomainScan struct {
	scope  *Scope
	scan   *table_scan.TableScan
	worker int
}

// localDomainBuild is a compiled hash build and the number of copies its
// scope runs: ParallelRun copies the operators of a scan, load or table
// function scope once per CPU.
type localDomainBuild struct {
	build   *hashbuild.HashBuild
	workers int
}

type localDomainJoin struct {
	*hashjoin.HashJoin
	parent *hashjoin.HashJoin
}

func (c *Compile) canBindRuntimeDomains(q *plan.Query) bool {
	return !c.isPrepare && !c.IsTpQuery() && len(q.LocalRuntimeFilterDomains) != 0 &&
		c.proc != nil && c.proc.GetMessageBoard() != nil
}

func (c *Compile) localDomainPlacement() bool {
	return len(c.cnList) == 1 && c.cnList[0].Addr == c.addr
}

// A distributed shuffle cannot install a join-build domain. Only credit
// filtering on a local placement, even when the query was classified for
// multiple CNs before scheduling. Runtime admission may still yield PASS.
func (c *Compile) probePrefixQuery(q *plan.Query) *plan.Query {
	if !c.canSpecializeLocalDomains(q) {
		return q
	}
	return plan2.WithProbePrefix(q)
}

func (c *Compile) canSpecializeLocalDomains(q *plan.Query) bool {
	if !c.canBindRuntimeDomains(q) || !c.localDomainPlacement() || c.pn.GetIsPrepare() ||
		c.pn.GetQuery() != q || c.witness != nil {
		return false
	}
	stmt := c.stmt
	switch s := stmt.(type) {
	case *tree.ExplainAnalyze:
		stmt = s.Statement
	case *tree.ExplainPhyPlan:
		stmt = s.Statement
	}
	_, direct := stmt.(*tree.Select)
	return direct
}

func (c *Compile) closeLocalRuntimeDomains() {
	for _, domain := range c.localRuntimeDomains {
		domain.Close()
	}
	c.localRuntimeDomains = nil
}

func (c *Compile) bindLocalRuntimeFilterDomains(q *plan.Query, roots []*Scope) {
	if !c.canBindRuntimeDomains(q) {
		return
	}
	domains := plan2.ValidLocalRuntimeFilterDomains(q)
	if len(domains) == 0 {
		return
	}
	if len(c.cnList) > 1 {
		c.bindDistributedJoinDomains(q, roots, domains)
		return
	}
	if !c.localDomainPlacement() {
		return
	}
	scans := make(map[int32][]localDomainScan)
	// Hash builds by join node: a join-build domain's sources.
	builds := make(map[int32][]localDomainBuild)
	// Hash joins by join node: a bound join-build domain changes them too.
	joins := make(map[int32][]localDomainJoin)
	visited := make(map[*Scope]bool)
	// Only these independently scheduled build receivers can close a local
	// source's bounded connector edge. Ambiguous registers remain inadmissible.
	receivers := make(map[*process.WaitRegister]*Scope)
	safe := true
	var walk func(*Scope)
	walk = func(s *Scope) {
		if s == nil || visited[s] {
			return
		}
		visited[s] = true
		if s.IsRemote || s.LazyPreScopes || len(s.lazyRemoteFragmentCounts) != 0 ||
			(s.Magic != Normal && s.Magic != Merge && s.Magic != Remote) ||
			(s.Magic == Normal && len(s.PreScopes) != 0) ||
			(s.NodeInfo.Addr != "" && s.NodeInfo.Addr != c.addr) || s.Proc == nil ||
			s.Proc.GetMessageBoard() != c.proc.GetMessageBoard() {
			safe = false
		}
		if _, ok := s.RootOp.(*hashbuild.HashBuild); ok && s.Proc != nil {
			for _, reg := range s.Proc.Reg.MergeReceivers {
				if prior, exists := receivers[reg]; exists && prior != s {
					receivers[reg] = nil
				} else if !exists {
					receivers[reg] = s
				}
			}
		}
		_ = vm.HandleAllOp(s.RootOp, func(parent vm.Operator, op vm.Operator) error {
			if build, ok := op.(*hashbuild.HashBuild); ok {
				workers := 1
				if s.isTableScan() || s.IsLoad || s.IsTbFunc {
					workers = max(1, s.NodeInfo.Mcpu)
				}
				id := int32(build.GetIdx())
				builds[id] = append(builds[id], localDomainBuild{build: build, workers: workers})
			}
			if join, ok := op.(*hashjoin.HashJoin); ok {
				id := int32(join.GetIdx())
				p, _ := parent.(*hashjoin.HashJoin)
				joins[id] = append(joins[id], localDomainJoin{join, p})
			}
			if scan, ok := op.(*table_scan.TableScan); ok {
				workers := 1
				if s.isTableScan() {
					workers = max(1, s.NodeInfo.Mcpu)
				}
				id := int32(scan.GetIdx())
				scans[id] = append(scans[id], localDomainScan{scope: s, scan: scan, worker: workers})
			}
			return nil
		})
		for _, child := range s.PreScopes {
			walk(child)
		}
	}
	for _, root := range roots {
		walk(root)
	}
	if !safe {
		return
	}
	// A target the planner moved from a scan domain to a join-build domain is
	// filtered there only if the build domain fits the query's domain budget
	// beside every domain admitted without it: first admit every domain as if
	// the planner preferred no join build, then add the build domains the
	// remaining budget holds. The scan domain stays bound to the moved target
	// as its fallback, because the memory available when the query runs can
	// be less than this budget (runtimefilter.LocalDomainAdmission) and the
	// build domain can end without a filter the target can use.
	displaced := plan2.LocalDomainDisplaced(q, domains)
	deferred := make(map[*plan.LocalRuntimeFilterDomain]bool)
	for _, builds := range displaced {
		for _, build := range builds {
			deferred[build] = true
		}
	}
	prepare := func(descriptor *plan.LocalRuntimeFilterDomain) localDomainAdmission {
		return prepareLocalDomain(q, descriptor, scans, builds, joins, receivers)
	}
	var reserved uint64
	// fit returns the admissions to make if they fit once freed bytes return
	// to the budget.
	fit := func(freed uint64, admissions ...localDomainAdmission) ([]localDomainAdmission, bool) {
		return fitLocalDomains(runtimefilter.LocalDomainQueryCap-reserved+freed, admissions...)
	}
	admitted := make([][]localDomainAdmission, len(domains))
	for i, descriptor := range domains {
		if deferred[descriptor] {
			continue
		}
		if a, ok := fit(0, prepare(descriptor)); ok {
			reserved += a[0].peak
			admitted[i] = a
		}
	}
	// fallbacks are the moved targets a shared domain keeps: the target of
	// build, also bound to shared.
	type fallback struct {
		shared *runtimefilter.LocalDomain
		build  *runtimefilter.LocalDomain
		target *plan.LocalRuntimeFilterTarget
	}
	var fallbacks []fallback
	var replaced [][]*runtimefilter.LocalDomain
	preferred := false
	for i, descriptor := range domains {
		moved := displaced[descriptor]
		if len(moved) == 0 {
			continue
		}
		if len(admitted[i]) != 0 {
			shared := admitted[i][0]
			split := make([]localDomainAdmission, 0, len(moved))
			for _, build := range moved {
				split = append(split, prepare(build))
			}
			// A shared domain left without a target of its own still runs as
			// their fallback if its estimate says it would filter them: a build
			// domain can give up as PASS once it is admitted, and the targets
			// must then keep the filter they have without the preference. Only
			// a shared domain expected to give up itself is replaced: it does
			// not run, and the build domains run on its reservation, which is
			// held either way, and add only what they need beyond it.
			var freed, peak uint64
			if len(moved) == len(descriptor.Targets) && !shared.domain.ExpectedProfitable() {
				freed = shared.peak
			}
			split, ok := fit(freed, split...)
			if !ok {
				continue
			}
			for _, a := range split {
				peak += a.peak
			}
			reserved += max(peak, freed) - freed
			pair := []*runtimefilter.LocalDomain{shared.domain}
			for k, a := range split {
				a.preferred = true
				admitted[i] = append(admitted[i], a)
				fallbacks = append(fallbacks, fallback{shared: shared.domain, build: a.domain, target: moved[k].Targets[0]})
				pair = append(pair, a.domain)
			}
			if freed != 0 {
				replaced = append(replaced, pair)
			}
			preferred = true
			continue
		}
		// The shared domain cannot run or does not fit: run what parts of its
		// split do.
		for _, part := range splitLocalDomain(descriptor, moved, prepare) {
			if a, ok := fit(0, part); ok {
				reserved += a[0].peak
				preferred = preferred || a[0].preferred
				admitted[i] = append(admitted[i], a[0])
			}
		}
	}
	var baseline, preferredDomains []*runtimefilter.LocalDomain
	first := len(c.localRuntimeDomains) == 0
	for _, admissions := range admitted {
		for _, a := range admissions {
			c.localRuntimeDomains = append(c.localRuntimeDomains, a.domain)
			a.bind()
			if a.preferred {
				preferredDomains = append(preferredDomains, a.domain)
			} else {
				baseline = append(baseline, a.domain)
			}
		}
	}
	for _, f := range fallbacks {
		// The fallback takes over when this filter rejects too few rows. An
		// exact bitmap rejects a few more than the bloom filter, so near that
		// limit the fallback, which may reject far more, would stay out.
		f.build.DeclineBitmap()
		probes := scans[f.target.ScanNodeId][0].scan.LocalDomainProbes
		for i := range probes {
			if probes[i].Domain == f.shared && probes[i].Column == f.target.ColumnName {
				probes[i].Unless = f.build
			}
		}
	}
	if preferred {
		admission := runtimefilter.NewLocalDomainAdmission(baseline, preferredDomains)
		for _, pair := range replaced {
			admission.Replace(pair[0], pair[1:]...)
		}
	}
	if first && c.canSpecializeLocalDomains(q) {
		planOrderedBitmap(q, domains, scans, builds)
	}
}

// Choose one domain after ordinary admission. An unbound build, a shared
// target or an active fallback must keep the ordinary filtering policy.
func planOrderedBitmap(q *plan.Query, domains []*plan.LocalRuntimeFilterDomain, scans map[int32][]localDomainScan, builds map[int32][]localDomainBuild) {
	var best runtimefilter.OrderedBitmapPlan
	var owner *runtimefilter.LocalDomain
	var id int32
	for _, descriptor := range domains {
		source := descriptor.SourceScanNodeId
		if len(builds[source]) == 0 || len(descriptor.Targets) != 1 {
			continue
		}
		d := builds[source][0].build.LocalDomain
		target := descriptor.Targets[0].ScanNodeId
		if d == nil || len(scans[target]) != 1 {
			continue
		}
		probes := scans[target][0].scan.LocalDomainProbes
		if len(probes) != 1 || probes[0].Domain != d || probes[0].Unless != nil {
			continue
		}
		lo, hi, unique := plan2.OrderedDomainRange(q, descriptor)
		if hi <= lo {
			continue
		}
		// OrderedDomainRange excludes scans likely to probe only selected
		// rows. Cost counts input rows after block pruning.
		p := d.OrderedBitmapCost(lo, hi, q.Nodes[target].GetStats().GetCost(), joinBuildDomainRows(q, descriptor), unique)
		if p.Score > best.Score || p.Score > 0 && p.Score == best.Score && source < id {
			best, owner, id = p, d, source
		}
	}
	if owner != nil {
		owner.PlanOrderedBitmap(best)
	}
}

// splitLocalDomain prepares a scan domain without the targets moved to join
// builds, if any remain, and the join-build domains that take them.
func splitLocalDomain(descriptor *plan.LocalRuntimeFilterDomain, moved []*plan.LocalRuntimeFilterDomain,
	prepare func(*plan.LocalRuntimeFilterDomain) localDomainAdmission) []localDomainAdmission {
	var split []localDomainAdmission
	rest := &plan.LocalRuntimeFilterDomain{SourceScanNodeId: descriptor.SourceScanNodeId,
		SourceColumnName: descriptor.SourceColumnName, KeyType: descriptor.KeyType}
	for _, target := range descriptor.Targets {
		if !slices.ContainsFunc(moved, func(build *plan.LocalRuntimeFilterDomain) bool {
			return build.Targets[0].ScanNodeId == target.ScanNodeId && build.Targets[0].ColumnName == target.ColumnName
		}) {
			rest.Targets = append(rest.Targets, target)
		}
	}
	if len(rest.Targets) != 0 {
		split = append(split, prepare(rest))
	}
	for _, build := range moved {
		a := prepare(build)
		a.preferred = true
		split = append(split, a)
	}
	return split
}

// localDomainAdmission is a domain ready to bind and its memory peak. A nil
// domain cannot run.
type localDomainAdmission struct {
	domain *runtimefilter.LocalDomain
	peak   uint64
	bind   func()
	// preferred marks a join-build domain that takes a target from a scan
	// domain; it is admitted after every other domain.
	preferred bool
	// estimate is the same join-build domain with its filter sized for the
	// planner's estimate instead of the headroom (joinBuildDomainKeys), to
	// admit when the headroom does not fit the budget; nil when both sizes
	// are the same.
	estimate *localDomainAdmission
}

// fitLocalDomains returns the admissions to make if their filters fit in room
// bytes and all can run: as prepared, or else with each join-build filter
// sized for the planner's estimate instead of its headroom.
func fitLocalDomains(room uint64, admissions ...localDomainAdmission) ([]localDomainAdmission, bool) {
	fits := func(admissions []localDomainAdmission) bool {
		var peak uint64
		for _, a := range admissions {
			if a.domain == nil {
				return false
			}
			peak += a.peak
		}
		return peak <= room
	}
	if fits(admissions) {
		return admissions, true
	}
	smaller := make([]localDomainAdmission, len(admissions))
	resized := false
	for i, a := range admissions {
		smaller[i] = a
		if a.estimate != nil {
			// The smaller filter is the same domain's: it keeps its place in
			// the admission order.
			smaller[i], resized = *a.estimate, true
			smaller[i].preferred = a.preferred
		}
	}
	if resized && fits(smaller) {
		return smaller, true
	}
	return nil, false
}

// prepareLocalDomain checks that a planned domain can run on the compiled
// scopes and sizes it, without binding it to any operator.
func prepareLocalDomain(q *plan.Query, descriptor *plan.LocalRuntimeFilterDomain, scans map[int32][]localDomainScan,
	builds map[int32][]localDomainBuild, joins map[int32][]localDomainJoin, receivers map[*process.WaitRegister]*Scope) localDomainAdmission {
	probes, maxProbeNDV, ok := localDomainTargets(q, descriptor, scans)
	if !ok {
		return localDomainAdmission{}
	}
	node := q.Nodes[descriptor.SourceScanNodeId]
	if node.NodeType == plan.Node_JOIN {
		sources := builds[descriptor.SourceScanNodeId]
		maxSources := joinBuildDomainSources(sources, descriptor.KeyType)
		if maxSources == 0 {
			return localDomainAdmission{}
		}
		rows := joinBuildDomainRows(q, descriptor)
		admit := func(domain *runtimefilter.LocalDomain, peak uint64) localDomainAdmission {
			domain.SetMaxPass(plan2.JoinBuildDomainMaxPass)
			if descriptor.KeyBitmap {
				domain.PlanBitmap()
				// A union of several builds can filter a scan, but cannot
				// answer a lookup for an individual partition.
				consumers := joins[descriptor.SourceScanNodeId]
				if maxSources == 1 && len(consumers) > 0 && !slices.ContainsFunc(consumers, func(j localDomainJoin) bool {
					return j.JoinMapTag != sources[0].build.JoinMapTag || !j.CanProbeExactKeySet(j.parent)
				}) {
					domain.PlanExactKeySet()
				}
			}
			return localDomainAdmission{domain: domain, peak: peak, bind: func() {
				for i, source := range sources {
					// A single build identifies its runtime copies by parallelism;
					// several builds are each one source, in compiled order.
					id, count := 0, 0
					if len(sources) > 1 {
						id, count = i, len(sources)
					}
					bindJoinBuildDomain(source.build, domain, id, count)
					// The domain filters the list of a null-aware RIGHT ANTI
					// join by its outer keys: NULL outer keys are then handled
					// as on main (see clearOuterFactUnderListFilter).
					source.build.NullAwareOuter = false
				}
				for _, join := range joins[descriptor.SourceScanNodeId] {
					join.NullAwareOuter = false
				}
				bindLocalDomainProbes(descriptor, scans, domain)
			}}
		}
		rows = joinBuildDomainFittingRows(types.T(descriptor.KeyType), rows, maxSources, probes, maxProbeNDV)
		domain, peak := runtimefilter.NewLocalDomain(types.T(descriptor.KeyType), int64(math.Ceil(rows)), maxSources, probes, maxProbeNDV)
		if domain == nil {
			return localDomainAdmission{}
		}
		estimate := admit(domain, peak)
		sized, sizedPeak := runtimefilter.NewSizedLocalDomain(types.T(descriptor.KeyType), int64(math.Ceil(rows)),
			int64(math.Ceil(joinBuildDomainKeys(rows, maxProbeNDV))), maxSources, probes, maxProbeNDV)
		if sized == nil || sizedPeak == peak {
			return estimate
		}
		a := admit(sized, sizedPeak)
		a.estimate = &estimate
		return a
	}
	source := scans[descriptor.SourceScanNodeId]
	if len(source) != 1 || len(source[0].scope.PreScopes) != 0 || source[0].scope.DataSource == nil ||
		len(source[0].scope.DataSource.RuntimeFilterSpecs) != 0 || !independentLocalDomainSource(source[0].scope, receivers) {
		return localDomainAdmission{}
	}
	if !localDomainScanColumn(q, descriptor.SourceScanNodeId, descriptor.SourceColumnName, descriptor.KeyType) {
		return localDomainAdmission{}
	}
	domain, peak := runtimefilter.NewLocalDomain(types.T(descriptor.KeyType), int64(math.Ceil(node.Stats.Outcnt)), source[0].worker, probes, maxProbeNDV)
	if domain == nil {
		return localDomainAdmission{}
	}
	return localDomainAdmission{domain: domain, peak: peak, bind: func() {
		source[0].scan.LocalDomainBuilds = append(source[0].scan.LocalDomainBuilds, runtimefilter.LocalDomainBinding{
			Domain: domain, Column: descriptor.SourceColumnName,
		})
		bindLocalDomainProbes(descriptor, scans, domain)
	}}
}

// localDomainTargets checks that every target is one compiled scan with the
// domain's key column, and returns the probe workers and the largest NDV.
func localDomainTargets(q *plan.Query, descriptor *plan.LocalRuntimeFilterDomain, scans map[int32][]localDomainScan) (int, float64, bool) {
	var targets []localDomainScan
	probes := 0
	maxProbeNDV := float64(0)
	for _, target := range descriptor.Targets {
		maxProbeNDV = max(maxProbeNDV, target.ProbeNdv)
		instances := scans[target.ScanNodeId]
		if len(instances) != 1 || !localDomainScanColumn(q, target.ScanNodeId, target.ColumnName, descriptor.KeyType) {
			return 0, 0, false
		}
		if !slices.ContainsFunc(targets, func(t localDomainScan) bool { return t.scan == instances[0].scan }) {
			targets = append(targets, instances[0])
			probes += instances[0].worker
		}
	}
	return probes, maxProbeNDV, len(targets) != 0
}

func bindJoinBuildDomain(build *hashbuild.HashBuild, domain *runtimefilter.LocalDomain, id, count int) {
	build.LocalDomain, build.LocalDomainID, build.LocalDomainSources = domain, id, count
	// The domain reads the key of every input batch of the build.
	if build.MembershipGroup != nil {
		build.MembershipGroup.PassBatches()
	}
}

func bindLocalDomainProbes(descriptor *plan.LocalRuntimeFilterDomain, scans map[int32][]localDomainScan, domain *runtimefilter.LocalDomain) {
	for _, target := range descriptor.Targets {
		scan := scans[target.ScanNodeId][0].scan
		scan.LocalDomainProbes = append(scan.LocalDomainProbes, runtimefilter.LocalDomainBinding{Domain: domain, Column: target.ColumnName, ProbeNDV: target.ProbeNdv})
	}
}

// joinBuildDomainSources admits a join's hash builds as the sources of its
// domain and returns the most sources they can run as, or 0. Each adds its
// input batches' join key, so it must key on exactly one input column of the
// domain's type. Every running build of the join must take part, or the domain
// would never complete: a single compiled build may be copied per worker, but
// several are counted one each, so none of them may be copied.
//
// A join that owns an ON diagnostic reports it once its probe has input, even
// when no key matches. Its build publishes PASS for the join's own runtime
// filter for that reason, and a domain must not empty the probe either.
func joinBuildDomainSources(builds []localDomainBuild, keyType int32) int {
	if len(builds) == 0 || len(builds) > 1<<16 {
		return 0
	}
	for _, source := range builds {
		build := source.build
		if build.JoinDiagnostic != nil {
			return 0
		}
		if !build.NeedHashMap || build.IsDedup || build.LocalDomain != nil || len(build.Conditions) != 1 ||
			build.Conditions[0].GetCol() == nil || build.Conditions[0].Typ.Id != keyType ||
			len(builds) > 1 && source.workers != 1 {
			return 0
		}
	}
	if len(builds) == 1 {
		return builds[0].workers
	}
	return len(builds)
}

func independentLocalDomainSource(s *Scope, receivers map[*process.WaitRegister]*Scope) bool {
	root := s.RootOp
	if sender, ok := root.(*connector.Connector); ok {
		if sender.Reg == nil || len(sender.Children) != 1 {
			return false
		}
		receiver := receivers[sender.Reg]
		if receiver == nil || receiver == s || receiver.Magic != Merge || receiver.IsRemote || receiver.LazyPreScopes ||
			len(receiver.PreScopes) != 1 || receiver.PreScopes[0] != s || receiver.Proc == nil ||
			len(receiver.Proc.Reg.MergeReceivers) != 1 || receiver.Proc.Reg.MergeReceivers[0] != sender.Reg {
			return false
		}
		build, ok := receiver.RootOp.(*hashbuild.HashBuild)
		if !ok || !build.NeedHashMap || len(build.Children) != 1 {
			return false
		}
		input, ok := build.Children[0].(*merge.Merge)
		if !ok || input.Partial || input.MaterializedSource != nil || len(input.Children) != 0 {
			return false
		}
		// MergeRun starts this source concurrently and runs Merge -> HashBuild
		// without probe execution. The scan publishes domain completion at EOF;
		// bounded data/terminal capacity is drained by that independent receiver.
		// No transport protocol or cancellation/cleanup owner is changed.
		root = sender.Children[0]
	}
	safe := true
	_ = vm.HandleAllOp(root, func(_ vm.Operator, op vm.Operator) error {
		switch op.OpType() {
		case vm.TableScan, vm.Projection, vm.HashBuild:
		case vm.Shuffle:
			if sh, ok := op.(*shuffle.Shuffle); !ok || sh.RuntimeFilterSpec != nil {
				safe = false
			}
		default:
			safe = false
		}
		return nil
	})
	return safe
}

func localDomainScanColumn(q *plan.Query, id int32, name string, typ int32) bool {
	if id < 0 || int(id) >= len(q.Nodes) || q.Nodes[id] == nil || q.Nodes[id].TableDef == nil {
		return false
	}
	return slices.ContainsFunc(q.Nodes[id].TableDef.Cols, func(col *plan.ColDef) bool {
		return col != nil && col.Name == name && col.Typ.Id == typ
	})
}

// joinBuildDomainRows returns the build rows a join-build domain's filter is
// sized from: the join's hashmap size, or its build input's rows when that is
// unknown, raised to the rows the planner kept for its capacity.
func joinBuildDomainRows(q *plan.Query, descriptor *plan.LocalRuntimeFilterDomain) float64 {
	return max(joinBuildEstimate(q, q.Nodes[descriptor.SourceScanNodeId]), descriptor.BuildRows)
}

func joinBuildEstimate(q *plan.Query, node *plan.Node) float64 {
	rows := node.Stats.HashmapStats.HashmapSize
	if build := q.Nodes[node.Children[1]]; rows <= 0 && build.Stats != nil {
		rows = build.Stats.Outcnt
	}
	return rows
}

// joinBuildDomainHeadroom is how many times the planner's build estimate a
// join-build domain's filter is sized for. The filter must be allocated before
// the first key arrives, and a build estimate under a filter of default
// selectivity can be an order of magnitude low: a filter sized for the
// estimate then holds a few bits per key and passes most absent keys. At 8x
// the filter keeps 10 bits per key up to eight times the estimate; it is
// folded to the keys added when the build completes, and a filter that still
// saturates is disabled then.
const joinBuildDomainHeadroom = 8

// joinBuildDomainHeadroomKeys bounds the headroom: it never grows a filter
// past 4 MiB (10 bits per key), small enough to stay cache-resident while its
// build fills it. Past that, filling and folding the larger filter costs more
// than an accurate estimate gains from it; a filter sized for a larger
// estimate keeps that size.
const joinBuildDomainHeadroomKeys = (4 << 20) * 8 / 10

// joinBuildDomainKeys returns the keys to size a join-build domain's filter
// for: headroom over the estimated build rows, but no more than the domain
// accepts, since it disables itself once its keys reach JoinBuildDomainMaxPass
// of the probe NDV, nor past joinBuildDomainHeadroomKeys.
func joinBuildDomainKeys(estimate, maxProbeNDV float64) float64 {
	return max(estimate, min(estimate*joinBuildDomainHeadroom,
		plan2.JoinBuildDomainMaxPass*maxProbeNDV, joinBuildDomainHeadroomKeys))
}

// joinBuildDomainFittingRows caps the estimated build rows at the most keys a
// domain can be sized for under its memory cap. An estimate above it may be
// wrong: the domain runs with the largest filter it can have, and disables
// itself if the build turns out to saturate it.
func joinBuildDomainFittingRows(typ types.T, rows float64, sources, probes int, maxProbeNDV float64) float64 {
	if d, _ := runtimefilter.NewLocalDomain(typ, int64(math.Ceil(rows)), sources, probes, maxProbeNDV); d != nil || rows < 2 {
		return rows
	}
	lo, hi := int64(1), int64(math.Ceil(rows))
	for lo < hi {
		mid := lo + (hi-lo+1)/2
		if d, _ := runtimefilter.NewLocalDomain(typ, mid, sources, probes, maxProbeNDV); d != nil {
			lo = mid
		} else {
			hi = mid - 1
		}
	}
	return float64(lo)
}

// addLocalDomainProbeRows tells the domains this scan probes how many rows its
// block list holds. Rows in memory are not in the list and deleted rows are
// not taken off: it is what is known about the rows to come, not their number.
func (s *Scope) addLocalDomainProbeRows() {
	scan, ok := vm.GetLeafOp(s.RootOp).(*table_scan.TableScan)
	if !ok || !slices.ContainsFunc(scan.LocalDomainProbes, func(b runtimefilter.LocalDomainBinding) bool {
		return b.Domain.WantsProbeRows()
	}) {
		return
	}
	rows := int64(0)
	switch data := s.NodeInfo.Data.(type) {
	case *readutil.ObjListRelData:
		for i := range data.Objlist {
			rows += int64(data.Objlist[i].Rows())
		}
	case *readutil.BlockListRelData:
		blocks := data.GetBlockInfoSlice()
		for i := range blocks.Len() {
			rows += int64(blocks.Get(i).MetaLocation().Rows())
		}
	default:
		return
	}
	for _, binding := range scan.LocalDomainProbes {
		binding.Domain.AddProbeRows(rows)
	}
}
