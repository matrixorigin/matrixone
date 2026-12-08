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
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/external"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/runtimefilter"
	"github.com/matrixorigin/matrixone/pkg/vm"
)

// Called only after compileBuildSideForBroadcastJoin has made its input
// complete. A lone HashBuild elsewhere is not evidence of complete keys.
func (c *Compile) noteCompleteBroadcastRuntimeFilterBuild(op vm.Operator) vm.Operator {
	build, ok := op.(*hashbuild.HashBuild)
	if !ok || build.RuntimeFilterSpec == nil || !c.deepRuntimeFilterTags[build.RuntimeFilterSpec.Tag] {
		return op
	}
	if c.completeDeepRuntimeFilterBuilds == nil {
		c.completeDeepRuntimeFilterBuilds = make(map[vm.Operator]bool)
	}
	c.completeDeepRuntimeFilterBuilds[op] = true
	return op
}

func (c *Compile) validateDeepRuntimeFilterTopology(tags []int32, logicalSafe bool, roots []*Scope) {
	if len(tags) == 0 {
		return
	}
	topology := collectRuntimeFilterTopology(roots, tags)
	safe := logicalSafe && !c.IsTpQuery() && len(c.dependentSourceScopes) == 0 && c.proc != nil && c.proc.GetMessageBoard() != nil
	visited := make(map[*Scope]bool)
	var walk func(*Scope)
	walk = func(scope *Scope) {
		if scope == nil || visited[scope] {
			return
		}
		visited[scope] = true
		if scope.IsRemote || scope.LazyPreScopes || len(scope.lazyRemoteFragmentCounts) != 0 ||
			(scope.Magic != Normal && scope.Magic != Merge && scope.Magic != Remote) ||
			(scope.Magic == Normal && len(scope.PreScopes) != 0) ||
			(scope.NodeInfo.Addr != "" && scope.NodeInfo.Addr != c.addr) ||
			(scope.Magic == Remote && scope.NodeInfo.Addr != c.addr) ||
			scope.Proc == nil || scope.Proc.GetMessageBoard() != c.proc.GetMessageBoard() {
			safe = false
		}
		for _, child := range scope.PreScopes {
			walk(child)
		}
	}
	if safe {
		for _, root := range roots {
			walk(root)
		}
	}
	for _, tag := range tags {
		admitted := safe && len(topology.producers[tag]) == 1 && len(topology.consumers[tag]) > 0
		if admitted {
			producer := topology.producers[tag][0]
			complete := false
			if producer.NodeInfo.Mcpu == 1 {
				_ = vm.HandleAllOp(producer.RootOp, func(_ vm.Operator, op vm.Operator) error {
					if build, ok := op.(*hashbuild.HashBuild); ok && build.RuntimeFilterSpec != nil &&
						build.RuntimeFilterSpec.Tag == tag && !build.IsShuffle && c.completeDeepRuntimeFilterBuilds[op] {
						complete = true
					}
					return nil
				})
			}
			admitted = complete
		}
		if !admitted {
			// This removes the publisher and installs private source-node views,
			// so initialization/remote representation cannot restore a scan wait.
			disableOptionalRuntimeFilter(tag, topology)
		}
	}
}

// A runtime-filter message can only reach readers on its own CN. Remote
// workers receive the ordinary scan and continue independently.
func (c *Compile) enableLocalHiveRuntimeFilters(tags []int32, roots []*Scope) {
	if len(tags) == 0 {
		return
	}
	topology := collectRuntimeFilterTopology(roots, tags)
	readers := make(map[int32][]*external.External)
	seen := make(map[*Scope]bool)
	var walk func(*Scope)
	walk = func(s *Scope) {
		if s == nil || seen[s] || s.IsRemote || s.LazyPreScopes ||
			(s.NodeInfo.Addr != "" && s.NodeInfo.Addr != c.addr) || s.Proc == nil || s.Proc.GetMessageBoard() != c.proc.GetMessageBoard() {
			return
		}
		seen[s] = true
		_ = vm.HandleAllOp(s.RootOp, func(_ vm.Operator, op vm.Operator) error {
			if e, ok := op.(*external.External); ok && e.HiveRuntimeProbe != nil {
				readers[e.HiveRuntimeProbe.Tag] = append(readers[e.HiveRuntimeProbe.Tag], e)
			}
			return nil
		})
		for _, pre := range s.PreScopes {
			walk(pre)
		}
	}
	if c.proc != nil && c.proc.GetMessageBoard() != nil && len(c.dependentSourceScopes) == 0 {
		for _, root := range roots {
			walk(root)
		}
	}
	for _, tag := range tags {
		var soleLocal *Scope
		for _, s := range topology.producers[tag] {
			if s.NodeInfo.Addr != "" && s.NodeInfo.Addr != c.addr {
				continue
			}
			if soleLocal != nil || !seen[s] || s.NodeInfo.Mcpu != 1 {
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
				if s != soleLocal || len(readers[tag]) == 0 || b.IsShuffle || !c.completeDeepRuntimeFilterBuilds[op] {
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
