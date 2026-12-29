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
	"slices"

	"github.com/matrixorigin/matrixone/pkg/sql/colexec/external"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/runtimefilter"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm"
)

// Called only after compileBuildSideForBroadcastJoin has made its input
// complete. A lone HashBuild elsewhere is not evidence of complete keys.
func (c *Compile) noteCompleteBroadcastBuild(op vm.Operator) vm.Operator {
	build, ok := op.(*hashbuild.HashBuild)
	if !ok || build.IsShuffle {
		return op
	}
	if c.completeBroadcastBuilds == nil {
		if c.execType != plan2.ExecTypeAP_MULTICN || !build.RuntimeFilterSpec.GetScalarPredicate() {
			return op
		}
		c.completeBroadcastBuilds = make(map[vm.Operator]bool)
	}
	c.completeBroadcastBuilds[op] = true
	return op
}

func (c *Compile) completeFilterPublisher(producer *Scope, tag int32) *hashbuild.HashBuild {
	if producer.NodeInfo.Mcpu != 1 {
		return nil
	}
	var publisher *hashbuild.HashBuild
	_ = vm.HandleAllOp(producer.RootOp, func(_ vm.Operator, op vm.Operator) error {
		if build, ok := op.(*hashbuild.HashBuild); ok && build.RuntimeFilterSpec != nil && build.RuntimeFilterSpec.Tag == tag &&
			!build.IsShuffle && c.completeBroadcastBuilds[op] {
			publisher = build
		}
		return nil
	})
	return publisher
}

// runtimeFilterBoardOwners returns nil when eager startup and board ownership
// cannot be proved. The boolean distinguishes remote from local-only trees.
func (c *Compile) runtimeFilterBoardOwners(roots []*Scope) (map[*Scope]string, bool) {
	safe := len(c.dependentSourceScopes) == 0 && c.proc != nil && c.proc.GetMessageBoard() != nil
	// The coordinator has its own message board. Eager RemoteRun fragments on
	// another CN share the statement's remote execution generation and board.
	// A nested inter-CN hop (including back to the coordinator) is not proved
	// to share the board of an independently scheduled publisher.
	remoteAllowed := c.execType == plan2.ExecTypeAP_MULTICN && !c.isPrepare && c.addr != ""
	workers := make(map[string]bool, len(c.cnList))
	for _, worker := range c.cnList {
		workers[worker.Addr] = true
	}
	visited := make(map[*Scope]string)
	hasRemote := false
	var walk func(*Scope, string)
	walk = func(scope *Scope, owner string) {
		if scope == nil || !safe {
			return
		}
		addr := scope.NodeInfo.Addr
		if addr == "" && owner != c.addr {
			safe = false
			return
		}
		if addr != "" && addr != owner {
			if !remoteAllowed || owner != c.addr || scope.Magic != Remote || !workers[addr] {
				safe = false
				return
			}
			owner = addr
			hasRemote = true
		}
		if previous, ok := visited[scope]; ok {
			safe = safe && previous == owner
			return
		}
		visited[scope] = owner
		if scope.IsRemote || scope.LazyPreScopes || len(scope.lazyRemoteFragmentCounts) != 0 ||
			(scope.Magic != Normal && scope.Magic != Merge && scope.Magic != Remote) ||
			(scope.Magic == Normal && len(scope.PreScopes) != 0) ||
			(scope.Magic == Remote && scope.NodeInfo.Addr != owner) ||
			scope.Proc == nil || scope.Proc.GetMessageBoard() != c.proc.GetMessageBoard() {
			safe = false
			return
		}
		for _, child := range scope.PreScopes {
			walk(child, owner)
		}
	}
	if safe {
		for _, root := range roots {
			walk(root, c.addr)
		}
	}
	if !safe {
		return nil, false
	}
	return visited, hasRemote
}

func (c *Compile) validateDeepRuntimeFilterTopology(tags []int32, logicalSafe bool, roots []*Scope) {
	if len(tags) == 0 {
		return
	}
	topology := collectRuntimeFilterTopology(roots, tags)
	visited, hasRemote := c.runtimeFilterBoardOwners(roots)
	var serialOrder map[*Scope]int
	if c.IsTpQuery() && len(roots) == 1 {
		serialOrder = serialRunOrder(roots)
	} else if c.IsTpQuery() {
		logicalSafe = false // the steps of a TP query may start in any order
	}
	for _, tag := range tags {
		producers, consumers := topology.producers[tag], topology.consumers[tag]
		admitted := logicalSafe && visited != nil && len(producers) > 0 && len(consumers) > 0
		if admitted && hasRemote {
			// Compare actual board domains, not merely logical worker IDs.
			publishers := make(map[string]bool, len(producers))
			for _, producer := range producers {
				owner := visited[producer]
				if _, duplicate := publishers[owner]; duplicate {
					admitted = false
					break
				}
				publishers[owner] = false
			}
			for _, consumer := range consumers {
				owner := visited[consumer]
				if _, exists := publishers[owner]; !exists {
					admitted = false
					break
				}
				publishers[owner] = true
			}
			for _, matched := range publishers {
				admitted = admitted && matched
			}
		} else {
			admitted = admitted && len(producers) == 1
		}
		for _, producer := range producers {
			if !admitted {
				break
			}
			admitted = c.completeFilterPublisher(producer, tag) != nil && (serialOrder == nil || !slices.ContainsFunc(consumers, func(consumer *Scope) bool {
				return serialOrder[consumer] <= serialOrder[producer]
			}))
		}
		if !admitted {
			// This removes the publisher and installs private source-node views,
			// so initialization/remote representation cannot restore a scan wait.
			disableOptionalRuntimeFilter(tag, topology)
		}
	}
}

// serialRunOrder numbers the scopes in the order in which a TP query may run
// them, see Scope.MergeRun: the pre-scopes of a scope from last to first, then
// the scope itself, all on one goroutine. A scan that waits for a scope with a
// later number would never return.
func serialRunOrder(roots []*Scope) map[*Scope]int {
	order := make(map[*Scope]int)
	var walk func(*Scope)
	walk = func(scope *Scope) {
		if scope == nil {
			return
		}
		if _, seen := order[scope]; seen {
			return
		}
		for _, pre := range slices.Backward(scope.PreScopes) {
			walk(pre)
		}
		order[scope] = len(order)
	}
	for _, root := range roots {
		walk(root)
	}
	return order
}

// A runtime-filter message can only reach readers on its own CN. Remote
// workers receive the ordinary scan and continue independently.
func (c *Compile) enableLocalHiveRuntimeFilters(tags []int32, roots []*Scope) {
	if len(tags) == 0 {
		return
	}
	topology := collectRuntimeFilterTopology(roots, tags)
	readers := make(map[int32][]*external.External)
	// Later waves can poll a broadcast already on the board. Only a build
	// reachable independently of the wave scheduler can supply that message.
	eager := make(map[*Scope]bool)
	var walk func(*Scope, bool)
	walk = func(s *Scope, inWave bool) {
		if _, visited := eager[s]; visited || s == nil || s.IsRemote || (s.LazyPreScopes && !s.hiveCatalogWaves) ||
			(s.NodeInfo.Addr != "" && s.NodeInfo.Addr != c.addr) || s.Proc == nil || s.Proc.GetMessageBoard() != c.proc.GetMessageBoard() {
			return
		}
		inWave = inWave || s.LazyPreScopes
		eager[s] = !inWave
		_ = vm.HandleAllOp(s.RootOp, func(_ vm.Operator, op vm.Operator) error {
			if e, ok := op.(*external.External); ok && e.HiveRuntimeProbe != nil {
				readers[e.HiveRuntimeProbe.Tag] = append(readers[e.HiveRuntimeProbe.Tag], e)
			}
			return nil
		})
		for _, pre := range s.PreScopes {
			walk(pre, inWave)
		}
	}
	if c.proc != nil && c.proc.GetMessageBoard() != nil && len(c.dependentSourceScopes) == 0 {
		for _, root := range roots {
			walk(root, false)
		}
	}
	for _, tag := range tags {
		var soleLocal *Scope
		for _, s := range topology.producers[tag] {
			if s.NodeInfo.Addr != "" && s.NodeInfo.Addr != c.addr {
				continue
			}
			if soleLocal != nil || !eager[s] || s.NodeInfo.Mcpu != 1 {
				soleLocal = nil
				break
			}
			soleLocal = s
		}
		for _, s := range topology.producers[tag] {
			_ = vm.HandleAllOp(s.RootOp, func(_ vm.Operator, op vm.Operator) error {
				b, ok := op.(*hashbuild.HashBuild)
				if !ok || b.RuntimeFilterSpec == nil || b.RuntimeFilterSpec.Tag != tag ||
					b.RuntimeFilterSpec.MustApply || b.RuntimeFilterSpec.UseMembershipFilter || b.RuntimeFilterSpec.ScalarPredicate {
					return nil
				}
				if s != soleLocal || len(readers[tag]) == 0 || b.IsShuffle || !c.completeBroadcastBuilds[op] {
					// This optional Hive message has no reader on its board.
					// Suppress key materialization before remote serialization.
					b.RuntimeFilterSpec = nil
					return nil
				}
				b.OptionalRuntimeFilterMaxKeyBytes = runtimefilter.HiveMaxKeyBytes
				for _, reader := range readers[tag] {
					reader.HiveRuntimeEnabled = true
				}
				return nil
			})
		}
	}
}
