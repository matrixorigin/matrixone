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

package compile

import (
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

// Walk roots and their pre-scopes in producer attachment order. A shared
// dependency belongs to the first referencing scope, not to each consumer.
func walkScopes(roots []*Scope, visit func(*Scope) bool) bool {
	seen := make(map[*Scope]bool, len(roots))
	stack := make([]*Scope, 0, len(roots))
	push := func(scopes []*Scope) {
		for i := len(scopes) - 1; i >= 0; i-- {
			stack = append(stack, scopes[i])
		}
	}
	push(roots)
	for len(stack) > 0 {
		last := len(stack) - 1
		s := stack[last]
		stack = stack[:last]
		if s == nil || seen[s] {
			continue
		}
		seen[s] = true
		if visit(s) {
			return true
		}
		push(s.PreScopes)
	}
	return false
}

// Dependencies belong to the producing stage. In particular, a window
// must execute on a legal owner but its finished batches can be sent on.
// Collect once per input before costing or altering the scope graph.
type inputDependencies struct {
	window, recursive bool
	pinned            *engine.Node
	pinnedRemote      bool
}

func (c *Compile) inputDependencies(scopes []*Scope) inputDependencies {
	var d inputDependencies
	walkScopes(scopes, func(s *Scope) bool {
		_ = vm.HandleAllOp(s.RootOp, func(_ vm.Operator, op vm.Operator) error {
			switch op.OpType() {
			case vm.Window:
				d.window = true
			case vm.MergeRecursive:
				d.recursive = true
			}
			if isPinnedSource(op) {
				if d.pinned == nil {
					d.pinned = &s.NodeInfo
				}
				d.pinnedRemote = d.pinnedRemote || !sameExecutionAddr(s.NodeInfo.Addr, c.addr)
			}
			return nil
		})
		return false
	})
	return d
}

func completeInput(s *Scope) bool {
	return s != nil && s.RootOp != nil && s.NodeInfo.Mcpu > 0 &&
		!s.IsEnd && !s.HasPartialResults && !s.LazyPreScopes
}

// Traffic is charged per actual CN, not per pipeline or possible worker.
// This unordered set cannot prove a reusable bucket layout.
func stageOwners(scopes []*Scope, workers engine.Nodes) (map[string]bool, bool) {
	owners := make(map[string]bool, len(workers))
	seen := make(map[*Scope]bool, len(scopes))
	for _, s := range scopes {
		if !completeInput(s) || seen[s] {
			return nil, false
		}
		seen[s] = true
		owner := ""
		for _, w := range workers {
			if sameExecutionNode(w, s.NodeInfo) {
				// sameExecutionNode permits either ID or address for
				// attachment. Conflicting evidence cannot certify placement.
				if owner != "" || w.Id == "" || (s.NodeInfo.Id != "" && s.NodeInfo.Id != w.Id) ||
					w.Addr == "" || !sameExecutionAddr(w.Addr, s.NodeInfo.Addr) {
					return nil, false
				}
				owner = w.Id
			}
		}
		if owner == "" {
			return nil, false
		}
		owners[owner] = true
	}
	return owners, len(owners) > 0
}

// laneLayout describes only placement, not equal keys. The scheduler
// determines the worker order. A packed scope, an already consumed lane
// or a lazy UNION cannot serve as an independent shuffle receiver.
type laneLayout struct {
	perWorker int
}

// deliveredLanes reports a regular worker-major delivery. An ordinary
// repartition only needs transportable streams. Reusing a distribution
// additionally requires the expected layout and a separate key proof.
func deliveredLanes(scopes []*Scope, workers engine.Nodes) laneLayout {
	if len(workers) == 0 || len(scopes) == 0 || len(scopes)%len(workers) != 0 {
		return laneLayout{}
	}
	n := len(scopes) / len(workers)
	seen := make(map[*Scope]struct{}, len(scopes))
	for i, s := range scopes {
		if !completeInput(s) || s.NodeInfo.Mcpu != 1 ||
			!sameExecutionNode(s.NodeInfo, workers[i/n]) {
			return laneLayout{}
		}
		if _, duplicate := seen[s]; duplicate {
			return laneLayout{}
		}
		seen[s] = struct{}{}
	}
	return laneLayout{perWorker: n}
}

func (l laneLayout) matches(expected int) bool {
	return expected > 0 && l.perWorker == expected
}
