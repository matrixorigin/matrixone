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

package plan

import (
	"slices"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// PreparedAggregateGuard allows a reusable pipeline to substitute empty
// readers for a rejected branch. The aggregate still emits an empty-input
// row, so the predicates preceding the guard must be safe on that row.
func PreparedAggregateGuard(n *Node, nodes []*Node) (guard *Node, deferCompile bool) {
	for i := len(n.FilterList) - 1; i >= 0; i-- {
		f := n.FilterList[i]
		if f.GetLit() != nil || !function.CanProbeRuntimeConstant(f) {
			continue
		}
		if !canSkipAggregateInput(nodes[n.Children[0]], nodes, true) {
			return nil, true
		}
		for _, prior := range n.FilterList[:i] {
			if !function.CanProbeRuntimeConstant(prior) && !scalarPredicateSafe(prior, true) {
				return nil, true
			}
		}
		return n, false
	}
	return nil, false
}

// RejectsGlobalAggregate checks the guards in filter order. A failed
// probe leaves evaluation to the original filter, which may never reach it.
func RejectsGlobalAggregate(n *Node, proc *process.Process) bool {
	if n.NodeType != plan.Node_AGG || len(n.GroupBy) != 0 || len(n.Children) != 1 ||
		n.QueryPublicationBarrier || n.QueryPublicationRef != 0 || n.IsEnd ||
		len(n.SourceStep) != 0 || len(n.LockTargets) != 0 ||
		!slices.ContainsFunc(n.FilterList, function.CanProbeRuntimeConstant) {
		return false
	}
	for _, f := range n.FilterList {
		if exprHasColRef(f) {
			if evaluationCountMatters(f) || scalarResultMayChangeWhenRepeated(f) {
				return false
			}
			// A conversion on a parameter in an earlier row comparison
			// must not be hidden by a later rejection.
			if containsDynamicParam(f) {
				if proc == nil || proc.GetPrepareParams() == nil {
					return false
				}
				bound, err := ConstantFold(batch.EmptyForConstFoldBatch, DeepCopyExpr(f), proc, true, false)
				if err != nil || containsDynamicParam(bound) {
					return false
				}
			}
			continue
		}
		if !function.CanProbeRuntimeConstant(f) {
			return false
		}
		pass, ok := evalAggregateGuard(f, proc)
		if !ok {
			return false
		}
		if !pass {
			return true
		}
	}
	return false
}

func evalAggregateGuard(f *Expr, proc *process.Process) (pass, ok bool) {
	if lit := f.GetLit(); lit != nil {
		return !lit.Isnull && !IsFalseExpr(f), types.T(f.Typ.Id) == types.T_bool
	}
	if proc == nil || proc.GetPrepareParams() == nil && containsDynamicParam(f) {
		return false, false
	}
	// Speculative evaluation must neither emit a warning nor discard one.
	var warnings *process.WarningDiagnosticBatch
	if evaluationCountMatters(f) {
		warnings = process.NewWarningProbe()
		child := proc.NewNoContextChildProc(0)
		child.Ctx = proc.Ctx
		child.SetWarningDiagnosticBatch(warnings)
		proc = child
	}
	v, free, err := colexec.GetReadonlyResultFromNoColumnExpression(proc, f)
	if err != nil {
		return false, false
	}
	defer free()
	if warnings != nil && warnings.Warned() || v.Length() != 1 || v.GetType().Oid != types.T_bool {
		return false, false
	}
	return !v.IsNull(0) && vector.GetFixedAtNoTypeCheck[bool](v, 0), true
}

// CanSkipAggregateInput excludes independent producers, locks and materialized
// effects. Otherwise an unused aggregate does not need its relational input.
func CanSkipAggregateInput(n *Node, nodes []*Node) bool {
	return canSkipAggregateInput(n, nodes, false)
}

// Empty readers suffice only if the entire input becomes empty. A values
// source or an inner reduction may still produce rows without reading a table.
func canSkipAggregateInput(n *Node, nodes []*Node, emptyReaders bool) bool {
	if n.QueryPublicationBarrier || n.QueryPublicationRef != 0 || n.ExtraOptions == SequencePublication || n.IsEnd || len(n.SourceStep) > 0 ||
		len(n.LockTargets) > 0 || n.WarningOrdinal != nil || n.RankOption != nil || n.SampleFunc != nil {
		return false
	}
	switch n.NodeType {
	case plan.Node_TABLE_SCAN:
		// A scan's WHERE clause runs only if the branch needs input. A
		// publication or a stateful projection has its own obligations.
		return n.ObjRef.GetPubInfo() == nil && !slices.ContainsFunc(n.ProjectList, mustEvaluate)
	case plan.Node_VALUE_SCAN:
		return !emptyReaders && n.RowsetData == nil
	case plan.Node_AGG:
		if emptyReaders {
			return false
		}
	case plan.Node_JOIN:
		switch n.JoinType {
		case plan.Node_INNER, plan.Node_LEFT, plan.Node_RIGHT, plan.Node_OUTER, plan.Node_SEMI, plan.Node_ANTI:
		default:
			return false
		}
	case plan.Node_FILTER, plan.Node_PROJECT, plan.Node_SORT, plan.Node_DISTINCT,
		plan.Node_UNION, plan.Node_UNION_ALL, plan.Node_INTERSECT, plan.Node_INTERSECT_ALL, plan.Node_MINUS, plan.Node_MINUS_ALL:
	default:
		return false
	}
	if !paginationNodeExpressionsSafe(n, false, func(e *Expr) bool { return !mustEvaluate(e) }) {
		return false
	}
	for _, agg := range n.AggList {
		for _, arg := range agg.GetF().GetArgs() {
			if mustEvaluate(arg) {
				return false
			}
		}
	}
	for _, id := range n.Children {
		if !canSkipAggregateInput(nodes[id], nodes, emptyReaders) {
			return false
		}
	}
	return true
}
