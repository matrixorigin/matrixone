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

package frontend

import (
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
)

// A reusable plan retains ParamRefs. Its dependencies, proofs and binary result
// metadata describe that same binding and always travel with it.
type preparedSpecialization struct {
	key                string
	plan               *plan.Plan
	stats              planStatsDependencies
	diagnostics        []*plan.Expr
	decimalFloatProofs []plan2.PreparedDecimalFloatProof
	rangeProofs        []plan2.PreparedRangeProof
	colDefData         [][]byte
}

// Only the binding attempt can offer a replacement. It owns no physical state.
type pendingSpecialization struct {
	owner *PrepareStmt
	preparedSpecialization
}

// Each handle retains at most one specialization. An AP hit still needs a
// fresh physical placement and scan state. Only TP can retain a Compile.
type preparedRuntime struct {
	preparedSpecialization
	compile *compile.Compile
}

func (prepareStmt *PrepareStmt) preparedStatsChanged(service string, seed *plan.Prepare, ctx plan2.CompilerContext) (bool, error) {
	p, deps := seed.Plan, prepareStmt.statsDeps
	if p.GetQuery() != nil && len(seed.ParamTypes) > 0 && prepareStmt.runtime.plan != nil {
		p, deps = prepareStmt.runtime.plan, prepareStmt.runtime.stats
	}
	// An explicit ANALYZE can change distribution at unchanged cardinality.
	if !optimizerStatsVersionsCurrent(service, deps.versions) {
		return true, nil
	}
	return plan2.CachedPlanStatsChanged(p, ctx, deps.domains...)
}

func (prepareStmt *PrepareStmt) probeRuntime(cwft *TxnComputationWrapper, key string, fields *plan2.PreparedFieldTypes, binary bool) (bool, error) {
	r := &prepareStmt.runtime
	if r.plan == nil || key != r.key || !planReuse(false, r.plan, preparedLogicalPlan).reusable ||
		fields.NeedsReprepare(cwft.paramBindings, cwft.paramVals) ||
		!plan2.MatchPreparedDecimalFloatProofs(r.decimalFloatProofs, cwft.paramBindings, cwft.paramVals) ||
		!plan2.MatchPreparedRangeProofs(r.rangeProofs, cwft.paramBindings, cwft.paramVals) {
		return false, nil
	}
	var proof func(*plan.Expr) bool
	if binary {
		proof = func(expr *plan.Expr) bool { return preparedBinaryIntegerCastDiagnosticFree(prepareStmt, expr, true) }
	}
	return plan2.ProbePreparedDiagnosticCandidatesWithProof(cwft.proc, r.diagnostics, proof)
}

func (prepareStmt *PrepareStmt) canCacheSpecialization(ses FeSession, bound *plan2.PreparedExecutionPlan) bool {
	// A procedure may execute its caller's handle in a background session.
	// Neither that process nor its compiler callbacks can outlive the session.
	if ses.IsBackgroundSession() || !bound.DiagnosticFree || bound.ValueDependent ||
		prepareStmt.hasPaginationParams || prepareStmt.hasPercentileParams || prepareStmt.hasEwmParams {
		return false
	}
	switch prepareStmt.PrepareStmt.(type) {
	case *tree.ExplainStmt, *tree.ExplainAnalyze, *tree.ExplainPhyPlan:
		return false
	}
	return !planDependsOnPropertyGraph(bound.Plan.GetQuery()) && planReuse(false, bound.Plan, ordinaryPlanGeneration).reusable
}

func (cwft *TxnComputationWrapper) discardRuntimeCacheCandidate() {
	if cwft.pendingRuntime.owner != nil {
		cwft.pendingRuntime = pendingSpecialization{}
	}
}

// Always consume the attempt, even if no usable Compile was produced. The
// caller owns any uninstalled Compile and all AP physical state.
func (cwft *TxnComputationWrapper) completeRuntimeCacheCandidate(c *compile.Compile, compileErr error) bool {
	if cwft.pendingRuntime.owner == nil {
		return false
	}
	candidate := cwft.pendingRuntime
	cwft.discardRuntimeCacheCandidate()
	if compileErr != nil || c == nil || candidate.key == "" || candidate.plan == nil {
		return false
	}
	retired := candidate.owner.installRuntimeSpecializationCache(candidate.preparedSpecialization, c)
	if retired != nil {
		// NewCompile has already installed state on the shared Process.
		// Freeing the displaced compile here would erase it before Run.
		cwft.runtimeCacheRetiredCompiles = append(cwft.runtimeCacheRetiredCompiles, retiredRuntimeCompile{owner: candidate.owner, compile: retired})
	}
	return true
}

func (prepareStmt *PrepareStmt) installRuntimeSpecializationCache(next preparedSpecialization, c *compile.Compile) *compile.Compile {
	if c != nil {
		if c.IsTpQuery() {
			c.SetIsPrepare(true)
		} else {
			c = nil
		}
	}
	old := prepareStmt.runtime.compile
	prepareStmt.runtime = preparedRuntime{preparedSpecialization: next, compile: c}
	if old == c {
		return nil
	}
	return old
}

func (prepareStmt *PrepareStmt) clearRuntimeSpecializationCache() {
	old := prepareStmt.runtime.compile
	prepareStmt.runtime = preparedRuntime{}
	prepareStmt.releaseRuntimeCompile(old)
}

type retiredRuntimeCompile struct {
	owner   *PrepareStmt
	compile *compile.Compile
}

func (prepareStmt *PrepareStmt) releaseRuntimeCompile(runtimeCompile *compile.Compile) {
	if runtimeCompile == nil || prepareStmt.compiles.owns(runtimeCompile) {
		return
	}
	// Compile/operator release resets execution-owned process state. Keep the
	// current COM_STMT parameter generation detached while replacing an older
	// runtime category, then restore it for the candidate that is about to run.
	// Without this guard, a successful category replacement can publish the new
	// compile but execute it with an empty prepare-parameter vector.
	if prepareStmt.proc != nil {
		prepareParams := prepareStmt.proc.DetachPrepareParams()
		defer prepareStmt.proc.RestorePrepareParams(prepareParams)
	}
	runtimeCompile.FreeOperator()
	runtimeCompile.SetIsPrepare(false)
	runtimeCompile.Release()
}

func (cwft *TxnComputationWrapper) releaseRuntimeCacheRetiredCompiles() {
	for _, retired := range cwft.runtimeCacheRetiredCompiles {
		retired.owner.releaseRuntimeCompile(retired.compile)
	}
	cwft.runtimeCacheRetiredCompiles = nil
}
