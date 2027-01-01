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
	"github.com/matrixorigin/matrixone/pkg/pb/pipeline"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/runtimefilter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_scan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

// A fragment owns one resource generation. Several RPCs on the same CN may
// share a message board but must not share a live LocalDomain.
type joinDomainFragment struct {
	root   *Scope // nil for the coordinator
	owner  string
	builds map[int32][]localDomainBuild
	scans  map[int32][]localDomainScan
}

func newJoinDomainFragment(root *Scope, owner string) *joinDomainFragment {
	return &joinDomainFragment{root: root, owner: owner,
		builds: make(map[int32][]localDomainBuild), scans: make(map[int32][]localDomainScan)}
}

// collectJoinDomainFragments follows actual RemoteRun boundaries, not CN
// identifiers alone. Only eager coordinator-to-worker fragments are admitted.
// On receipt, every scope must belong to the receiving fragment.
func (c *Compile) collectJoinDomainFragments(roots []*Scope, received bool) ([]*joinDomainFragment, bool) {
	if c.addr == "" || c.proc == nil || c.proc.GetMessageBoard() == nil {
		return nil, false
	}
	local := newJoinDomainFragment(nil, c.addr)
	fragments := []*joinDomainFragment{local}
	visited := make(map[*Scope]bool)
	var walk func(*Scope, *joinDomainFragment) bool
	walk = func(s *Scope, f *joinDomainFragment) bool {
		if s == nil || visited[s] || s.RootOp == nil || s.IsRemote != received || s.LazyPreScopes ||
			len(s.lazyRemoteFragmentCounts) != 0 || s.Proc == nil || s.Proc.GetMessageBoard() != c.proc.GetMessageBoard() ||
			(s.Magic != Merge && s.Magic != Remote && s.Magic != Normal) || (s.Magic == Normal && len(s.PreScopes) != 0) {
			return false
		}
		visited[s] = true
		if s.NodeInfo.Addr == "" && (received || f.root != nil) {
			return false
		}
		if !s.ipAddrMatch(f.owner) {
			if received || f.root != nil || s.Magic != Remote || !slices.ContainsFunc(c.cnList, func(n engine.Node) bool {
				return sameExecutionAddr(n.Addr, s.NodeInfo.Addr)
			}) {
				return false
			}
			f = newJoinDomainFragment(s, s.NodeInfo.Addr)
			fragments = append(fragments, f)
		}
		workers := 1
		if s.isTableScan() || s.IsLoad || s.IsTbFunc {
			workers = max(1, s.NodeInfo.Mcpu)
		}
		_ = vm.HandleAllOp(s.RootOp, func(_ vm.Operator, op vm.Operator) error {
			switch arg := op.(type) {
			case *hashbuild.HashBuild:
				id := int32(arg.GetIdx())
				// Even an incompatible build counts towards ambiguity.
				f.builds[id] = append(f.builds[id], localDomainBuild{build: arg, workers: workers})
			case *table_scan.TableScan:
				id := int32(arg.GetIdx())
				f.scans[id] = append(f.scans[id], localDomainScan{scope: s, scan: arg, worker: workers})
			}
			return nil
		})
		for _, pre := range s.PreScopes {
			if !walk(pre, f) {
				return false
			}
		}
		return true
	}
	for _, root := range roots {
		if !walk(root, local) {
			return nil, false
		}
	}
	return fragments, true
}

type fragmentJoinDomain struct {
	fragment *joinDomainFragment
	spec     *pipeline.LocalJoinDomain
	build    *hashbuild.HashBuild
	scan     *table_scan.TableScan
	domain   *runtimefilter.LocalDomain
	peak     uint64
}

func (f *joinDomainFragment) makeDomain(d *pipeline.LocalJoinDomain, room uint64, fallback int64) (fragmentJoinDomain, bool) {
	if d == nil {
		return fragmentJoinDomain{}, false
	}
	builds, scans := f.builds[d.BuildNode], f.scans[d.ScanNode]
	// A fragment cannot clear the NOT IN list-fact requirement on every
	// matching join, so leave a null-aware build and its probe unmodified.
	if len(builds) != 1 || len(scans) != 1 || builds[0].workers != 1 || builds[0].build.IsShuffle ||
		builds[0].build.NullAwareOuter || joinBuildDomainSources(builds, d.KeyType) != 1 {
		return fragmentJoinDomain{}, false
	}
	src := scans[0].scope.DataSource
	if src == nil || src.node == nil || src.node.NodeId != d.ScanNode || src.node.NodeType != plan.Node_TABLE_SCAN ||
		src.node.TableDef == nil || !slices.ContainsFunc(src.node.TableDef.Cols, func(col *plan.ColDef) bool {
		return col != nil && col.Name == d.Column && col.Typ.Id == d.KeyType
	}) {
		return fragmentJoinDomain{}, false
	}
	// Prefer the planner's retained capacity, but do not displace a filter
	// that would have fit at the original estimate. Only the coordinator
	// chooses a fallback; each receiver reconstructs the exact size charged.
	makeFilter := func(rows int64) (*runtimefilter.LocalDomain, uint64) {
		return runtimefilter.NewLocalDomain(types.T(d.KeyType), rows, 1, scans[0].worker, d.ProbeNdv)
	}
	domain, peak := makeFilter(d.EstimatedRows)
	if (domain == nil || peak > room) && fallback > 0 && fallback < d.EstimatedRows {
		smaller := *d
		smaller.EstimatedRows = fallback
		d = &smaller
		domain, peak = makeFilter(fallback)
	}
	if domain == nil || peak > room {
		return fragmentJoinDomain{}, false
	}
	domain.SetMaxPass(plan2.JoinBuildDomainMaxPass)
	return fragmentJoinDomain{fragment: f, spec: d, build: builds[0].build, scan: scans[0].scan, domain: domain, peak: peak}, true
}

func (c *Compile) attachFragmentJoinDomain(b fragmentJoinDomain) {
	c.localRuntimeDomains = append(c.localRuntimeDomains, b.domain)
	bindJoinBuildDomain(b.build, b.domain, 0, 1)
	b.scan.LocalDomainProbes = append(b.scan.LocalDomainProbes, runtimefilter.LocalDomainBinding{
		Domain: b.domain, Column: b.spec.Column, ProbeNDV: b.spec.ProbeNdv,
	})
}

func (c *Compile) bindDistributedJoinDomains(q *plan.Query, roots []*Scope, domains []*plan.LocalRuntimeFilterDomain) {
	if c.execType != plan2.ExecTypeAP_MULTICN || len(c.dependentSourceScopes) != 0 {
		return
	}
	fragments, ok := c.collectJoinDomainFragments(roots, false)
	if !ok {
		return
	}
	reserved := make(map[string]uint64)
	bound := make(map[*hashbuild.HashBuild]bool)
	for _, descriptor := range domains {
		node := q.Nodes[descriptor.SourceScanNodeId]
		if node.NodeType != plan.Node_JOIN || len(descriptor.Targets) != 1 {
			continue
		}
		estimate := int64(math.Ceil(joinBuildEstimate(q, node)))
		rows := joinBuildDomainRows(q, descriptor)
		if !(rows > 0 && rows < math.MaxInt64) {
			rows = float64(estimate)
		}
		target := descriptor.Targets[0]
		d := &pipeline.LocalJoinDomain{BuildNode: descriptor.SourceScanNodeId, ScanNode: target.ScanNodeId,
			Column: target.ColumnName, KeyType: descriptor.KeyType, EstimatedRows: int64(math.Ceil(rows)), ProbeNdv: target.ProbeNdv}
		var bindings []fragmentJoinDomain
		pending := make(map[string]uint64)
		valid := true
		for _, f := range fragments {
			if len(f.builds[d.BuildNode]) == 0 && len(f.scans[d.ScanNode]) == 0 {
				continue
			}
			room := runtimefilter.LocalDomainQueryCap - reserved[f.owner] - pending[f.owner]
			b, ok := f.makeDomain(d, room, estimate)
			if !ok || bound[b.build] || !c.completeBroadcastBuilds[b.build] {
				valid = false
				break
			}
			bindings = append(bindings, b)
			pending[f.owner] += b.peak
		}
		if !valid {
			continue
		}
		for _, b := range bindings {
			reserved[b.fragment.owner] += b.peak
			bound[b.build] = true
			if b.fragment.root == nil {
				c.attachFragmentJoinDomain(b)
			} else {
				// The receiver owns the live domain, not the coordinator's
				// placeholder operators or the shared CN message board.
				b.fragment.root.localJoinDomains = append(b.fragment.root.localJoinDomains, b.spec)
			}
		}
	}
}

func (c *Compile) bindRemoteJoinDomains(root *Scope) {
	if len(root.localJoinDomains) == 0 || len(root.localJoinDomains) > 4096 {
		return
	}
	descriptors := root.localJoinDomains
	root.localJoinDomains = nil
	fragments, ok := c.collectJoinDomainFragments([]*Scope{root}, true)
	if !ok || len(fragments) != 1 {
		return
	}
	var reserved uint64
	for _, d := range descriptors {
		b, ok := fragments[0].makeDomain(d, runtimefilter.LocalDomainQueryCap-reserved, 0)
		if !ok {
			continue
		}
		reserved += b.peak
		c.attachFragmentJoinDomain(b)
	}
}
