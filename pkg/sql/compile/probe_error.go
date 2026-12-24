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
	"context"
	"slices"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/connector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/dispatch"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/merge"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/mergecte"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/mergerecursive"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/mergetop"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// probeSkipper is a join that can end without reading its probe input when its
// build is empty.
type probeSkipper interface {
	EmptyBuildSkipsProbe() bool
	OnProbeDecision(func(skipped bool))
}

// probeErrors holds the failures of the pre-scopes below the probe of a join in
// this scope until the join decides. Such a pre-scope, for example a partial
// aggregate, starts before the join knows whether its build is empty. One worker
// would run the same operators inside the scope, after the build, and an empty
// build would skip them. So a join that skips its probe drops the failure, and
// one that reads it cancels the scope with the failure at once. Only errors
// about values are held: a canceled query, a memory limit, I/O or a retry
// cancels the scope without waiting for the join. The same holds for the failure
// of a build below the pre-scope: one worker starts all builds of its scope at
// once and reports their failures even if another join skips its probe.
type probeErrors struct {
	joins  []probeSkipper
	addr   string                          // of this CN
	edges  map[*process.WaitRegister][]int // the joins above each receiver
	cancel func(error) error

	mu        sync.Mutex // the pre-scopes and the join run concurrently
	decisions []probeDecision
	held      []heldProbeError
}

type probeDecision uint8

const (
	probeUndecided probeDecision = iota
	probeRead
	probeSkipped
)

type heldProbeError struct {
	edge *process.WaitRegister
	err  error
}

// newProbeErrors returns nil when no join of the scope can skip an input of the
// scope, or when an error must not wait. Call it before the pre-scopes start, and
// release after the scope's run.
func newProbeErrors(s *Scope, addr string) *probeErrors {
	// A scope with clones runs copies of its operators, and a lazy scope starts
	// its branches itself.
	if s.RootOp == nil || s.Proc == nil || s.LazyPreScopes || s.NodeInfo.Mcpu > 1 {
		return nil
	}
	p := &probeErrors{addr: addr, cancel: s.cancelMergeSiblingsOnError}
	p.collect(s.RootOp, s.Proc.Reg.MergeReceivers, nil)
	// Checked for all pre-scopes together: a shuffle feeder that reads the sink
	// hangs below one of the scopes that it feeds.
	if len(p.edges) == 0 || slices.ContainsFunc(s.PreScopes, readsLiveSink) {
		return nil
	}
	p.decisions = make([]probeDecision, len(p.joins))
	for i, join := range p.joins {
		join.OnProbeDecision(func(skipped bool) { p.decide(i, skipped) })
	}
	return p
}

// collect maps every receiver below op to the joins whose probe it feeds.
func (p *probeErrors) collect(op vm.Operator, receivers []*process.WaitRegister, above []int) {
	switch leaf := op.(type) {
	case *merge.Merge:
		if leaf.Partial {
			receivers = receivers[leaf.StartIDX:leaf.EndIDX]
		}
		p.addEdges(receivers, above)
		return
	case *mergetop.MergeTop:
		if leaf.OrderedStreams { // it reads the receivers itself
			p.addEdges(receivers, above)
			return
		}
	}
	base := op.GetOperatorBase()
	for i := range base.NumChildren() {
		joins := above
		if join, ok := op.(probeSkipper); ok && i == 0 && join.EmptyBuildSkipsProbe() {
			joins = append(slices.Clone(above), len(p.joins))
			p.joins = append(p.joins, join)
		}
		p.collect(base.GetChildren(i), receivers, joins)
	}
}

func (p *probeErrors) addEdges(receivers []*process.WaitRegister, joins []int) {
	if len(joins) == 0 {
		return
	}
	if p.edges == nil {
		p.edges = make(map[*process.WaitRegister][]int, len(receivers))
	}
	for _, edge := range receivers {
		p.edges[edge] = joins
	}
}

// hold reports whether the failure of pre must not cancel the scope now: a join
// above it has skipped its probe or can still do so.
func (p *probeErrors) hold(pre *Scope, err error) bool {
	if p == nil || !isValueError(err) || pre.failedInBuild(p.addr) {
		return false
	}
	conn, ok := pre.RootOp.(*connector.Connector)
	if !ok || len(p.edges[conn.Reg]) == 0 {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	switch p.decision(conn.Reg) {
	case probeRead:
		return false
	case probeUndecided:
		p.held = append(p.held, heldProbeError{edge: conn.Reg, err: err})
	}
	return true
}

// decision combines the joins above edge: one that skips its probe is enough to
// drop the edge, and all have to read theirs to need it.
func (p *probeErrors) decision(edge *process.WaitRegister) probeDecision {
	result := probeRead
	for _, join := range p.edges[edge] {
		switch p.decisions[join] {
		case probeSkipped:
			return probeSkipped
		case probeUndecided:
			result = probeUndecided
		}
	}
	return result
}

func (p *probeErrors) decide(join int, skipped bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.decisions[join] = probeRead
	if skipped {
		p.decisions[join] = probeSkipped
		return
	}
	for _, held := range p.held {
		if p.decision(held.edge) == probeRead {
			_ = p.cancel(held.err)
			return
		}
	}
}

// resolve drops the failure of a pre-scope if a join above it skipped its probe.
func (p *probeErrors) resolve(result scopeRunResult) scopeRunResult {
	if p == nil || result.scope == nil || !isValueError(result.err) || result.scope.failedInBuild(p.addr) {
		return result
	}
	if conn, ok := result.scope.RootOp.(*connector.Connector); ok && len(p.edges[conn.Reg]) > 0 {
		p.mu.Lock()
		defer p.mu.Unlock()
		if p.decision(conn.Reg) == probeSkipped {
			result.err = nil
		}
	}
	return result
}

// isBuildFailure reports whether err, the value error of the pre-scope pre, comes
// from a join build. Call it before err cancels s.
func (s *Scope) isBuildFailure(pre *Scope, err error, addr string) bool {
	if !isValueError(err) {
		return false
	}
	if s.readsFrom(pre) {
		return pre.failedInBuild(addr)
	}
	// A build that another failure canceled returns the cause itself. One that
	// failed may have told its join first, which cancels s with a copy of err.
	return err != context.Cause(s.Proc.Ctx)
}

// failedInBuild reports whether the failure of s can come from a join build in
// its tree. A remote CN reports only the error, so there any build counts.
func (s *Scope) failedInBuild(addr string) bool {
	return s.buildFailed || s.Magic == Remote && !s.ipAddrMatch(addr) && s.hasBuild()
}

func (s *Scope) hasBuild() bool {
	return slices.ContainsFunc(s.PreScopes, func(pre *Scope) bool {
		return !s.readsFrom(pre) || pre.hasBuild()
	})
}

// readsFrom reports whether the operators of s read the output of pre. With one
// worker they would run in one scope. The other pre-scopes are builds.
func (s *Scope) readsFrom(pre *Scope) bool {
	if s.Proc == nil {
		return false
	}
	switch root := pre.RootOp.(type) {
	case *connector.Connector:
		return slices.Contains(s.Proc.Reg.MergeReceivers, root.Reg)
	case *dispatch.Dispatch:
		return slices.ContainsFunc(root.LocalRegs, func(reg *process.WaitRegister) bool {
			return slices.Contains(s.Proc.Reg.MergeReceivers, reg)
		})
	}
	return false
}

// readsLiveSink reports whether s reads a sink that streams to its readers. The
// sink runs in another step, blocks when one reader stops, and may also feed the
// join's build. Only the end of the whole query stops it, so a failed reader
// cannot wait. A materialized sink has no such dependency.
func readsLiveSink(s *Scope) bool {
	live := false
	_ = vm.HandleAllOp(s.RootOp, func(_, op vm.Operator) error {
		switch op := op.(type) {
		case *merge.Merge:
			live = live || op.SinkScan && op.MaterializedSource == nil
		case *mergecte.MergeCTE, *mergerecursive.MergeRecursive:
			live = true
		}
		return nil
	})
	return live || slices.ContainsFunc(s.PreScopes, readsLiveSink)
}

func (p *probeErrors) release() {
	if p == nil {
		return
	}
	for _, join := range p.joins {
		join.OnProbeDecision(nil)
	}
}

// isValueError reports whether err says that an expression cannot evaluate its
// input: the numeric and function group of moerr. The invalid-input group does
// not count, because readers and spill files report damaged data with it. Neither
// does an internal error, nor a joined error, which can hide another failure.
func isValueError(err error) bool {
	code, ok := moerr.GetMoErrCode(err)
	return ok && code >= moerr.ErrDivByZero && code < moerr.ErrBadConfig
}
