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
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/connector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/merge"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// probeSkipper is a join that ends without reading its probe input when its
// build is empty. The flag outlives the operator's Reset, because the scope
// reads it after the pipeline's cleanup.
type probeSkipper interface {
	EmptyBuildSkipsProbe() bool
	ProbeSkipped() bool
	ClearProbeSkipped()
}

// probeErrors holds the failures of the pre-scopes that feed the probe of a
// join in this scope. Such a pre-scope, for example a partial aggregate, starts
// before the join knows whether its build is empty. One worker would run the
// same operators inside the scope, after the build, and an empty build would
// skip them. So a failure must not cancel the scope at once: it waits on the
// pre-scope's edge, where the join meets it if it reads its probe, and is
// dropped if the join skipped its probe. Only errors about values wait: a
// canceled query, a memory limit, I/O or a retry stops the scope at once.
type probeErrors struct {
	joins     []probeSkipper
	receivers []*process.WaitRegister
}

// newProbeErrors returns nil when no join of the scope can skip the scope's
// receivers.
func newProbeErrors(s *Scope) *probeErrors {
	// A scope with clones runs copies of its operators, and a lazy scope starts
	// its branches itself.
	if s.RootOp == nil || s.Proc == nil || s.LazyPreScopes || s.NodeInfo.Mcpu > 1 {
		return nil
	}
	var joins []probeSkipper
	op := s.RootOp
	for {
		if op.OpType() == vm.MergeRecursive {
			return nil // a join reads a recursive probe even without a build
		}
		if join, ok := op.(probeSkipper); ok && join.EmptyBuildSkipsProbe() {
			joins = append(joins, join)
		}
		base := op.GetOperatorBase()
		if base.NumChildren() == 0 {
			break
		}
		op = base.GetChildren(0)
	}
	leaf, ok := op.(*merge.Merge)
	if !ok || len(joins) == 0 {
		return nil
	}
	receivers := s.Proc.Reg.MergeReceivers
	if leaf.Partial {
		receivers = receivers[leaf.StartIDX:leaf.EndIDX]
	}
	for _, join := range joins {
		join.ClearProbeSkipped()
	}
	return &probeErrors{joins: joins, receivers: receivers}
}

// defers reports whether the failure of pre has to wait for the join.
func (p *probeErrors) defers(pre *Scope, err error) bool {
	if p == nil || !isValueError(err) {
		return false
	}
	conn, ok := pre.RootOp.(*connector.Connector)
	return ok && slices.Contains(p.receivers, conn.Reg)
}

// isValueError reports whether err says that an expression cannot evaluate its
// input: the numeric, function and invalid-input groups of moerr. A joined
// error can hide another failure and does not count. Neither does an internal
// error: some functions report bad input as one, but it can also be a defect.
func isValueError(err error) bool {
	code, ok := moerr.GetMoErrCode(err)
	return ok && code >= moerr.ErrDivByZero && code < moerr.ErrInvalidState
}

// resolve drops a deferred failure if a join skipped its probe. Call it only
// after the scope's own pipeline has ended.
func (p *probeErrors) resolve(result scopeRunResult) scopeRunResult {
	if result.probeError && slices.ContainsFunc(p.joins, probeSkipper.ProbeSkipped) {
		result.err = nil
	}
	return result
}
