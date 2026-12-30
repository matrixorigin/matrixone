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

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// totalProbePrefix admits only the constant-pattern general_ci path of LIKE.
// tryGeneralCIPrefixLike compares weights even for malformed input and preserves
// NULL. This matters on misses when a domain passes through all probe rows.
func totalProbePrefix(expr *planpb.Expr) bool {
	fn := expr.GetF()
	if !hasNonNilFunctionArgs(fn, 2) || fn.RoutineCall != nil || fn.Func.Obj != function.EncodeOverloadID(function.LIKE, 1) ||
		expr.AuxId < 0 || expr.PreparedNumeric != nil || expr.Typ.Id != int32(types.T_bool) ||
		fn.AggConfig != nil || fn.SyntaxExplicitCast || len(fn.ReturnTypes) != 0 || fn.ValueIndex != 0 {
		return false
	}
	for _, arg := range fn.Args {
		if arg.AuxId < 0 || arg.PreparedNumeric != nil || arg.Typ.Id != int32(types.T_varchar) ||
			arg.Typ.Charset != uint32(types.CharsetUTF8) || arg.Typ.CollationMergeConflict {
			return false
		}
	}
	col, lit := fn.Args[0].GetCol(), fn.Args[1].GetLit()
	if col == nil || col.RelPos != 0 || col.ColPos < 0 || lit == nil || lit.Isnull ||
		lit.Src != nil || lit.IsBin || lit.IsSerialized ||
		(lit.LiteralForm != 0 && lit.LiteralForm != planpb.StringLiteralForm_STRING_LITERAL_TEXT) ||
		(lit.StringSource != 0 && lit.StringSource != uint32(types.StringSourceLiteral)+1) {
		return false
	}
	return function.IsGeneralCIPrefixPattern([]byte(lit.GetSval()))
}

// WithProbePrefix replaces a string crossing a shuffle with the only
// value consumed from it, a nullable CASE condition. The join still supplies
// all matching rows, including duplicates. Leave the entire SUM and its
// decimal arithmetic above the join. Call only for a scheduled local query
// with join-build filter support. The three changed owners are private to
// this compilation, so a distributed retry still sees the original query.
func WithProbePrefix(q *planpb.Query) *planpb.Query {
	if q.GetStmtType() != planpb.Query_SELECT || len(q.Steps) != 1 || len(q.LocalRuntimeFilterDomains) != 1 || q.Correlation != nil {
		return q
	}
	domain := q.LocalRuntimeFilterDomains[0]
	if domain == nil || len(domain.Targets) != 1 || domain.Targets[0] == nil ||
		domain.SourceScanNodeId < 0 || int(domain.SourceScanNodeId) >= len(q.Nodes) {
		return q
	}
	joinID, target := domain.SourceScanNodeId, domain.Targets[0]
	join := q.Nodes[joinID]
	if join.GetNodeType() != planpb.Node_JOIN || join.JoinType != planpb.Node_INNER ||
		join.IsRightJoin || len(join.Children) != 2 || join.Children[0] != target.ScanNodeId ||
		target.ScanNodeId < 0 || int(target.ScanNodeId) >= len(q.Nodes) ||
		!probePrefixShuffle(join) || !groupExpressionHasHashKey(join.OnList) {
		return q
	}
	// The local scan applies its join-build domain before projecting.
	// Estimate survivors from build coverage and only move LIKE if we
	// expect no increase in the number of calls.
	probe := q.Nodes[target.ScanNodeId]
	rows := max(join.Stats.HashmapStats.HashmapSize, domain.BuildRows)
	if probe.GetNodeType() != planpb.Node_TABLE_SCAN || !groupExpressionOrdinaryNode(probe) ||
		!finitePositive(rows) || !ValidLocalDomainNDV(target.ProbeNdv) ||
		!finitePositive(probe.GetStats().GetOutcnt()) || !finitePositive(join.Stats.Outcnt) ||
		probe.Stats.Outcnt/target.ProbeNdv > join.Stats.Outcnt/rows {
		return q
	}
	// A cached annotation does not by itself prove a single owner.
	if len(ValidLocalRuntimeFilterDomains(q)) != 1 {
		return q
	}
	aggID := planParents(q)[joinID]
	if aggID < 0 {
		return q
	}
	agg := q.Nodes[aggID]
	if agg.NodeType != planpb.Node_AGG || len(agg.Children) != 1 || !groupExpressionOrdinaryNode(agg) {
		return q
	}
	for _, node := range []*planpb.Node{join, probe} {
		for _, expr := range node.ProjectList {
			if expr.GetCol() == nil || expr.PreparedNumeric != nil || expr.AuxId < 0 {
				return q
			}
		}
	}
	for i, sum := range agg.AggList {
		fn := sum.GetF()
		if !IsBuiltinFunction(fn, function.SUM) || !hasNonNilFunctionArgs(fn, 1) ||
			sum.PreparedNumeric != nil || sum.AuxId < 0 || fn.AggConfig != nil {
			continue
		}
		operand := fn.Args[0]
		cond := operand.GetF()
		if !IsBuiltinFunction(cond, function.CASE) || !hasNonNilFunctionArgs(cond, 3) ||
			operand.PreparedNumeric != nil || operand.AuxId < 0 || !totalProbePrefix(cond.Args[0]) {
			continue
		}
		guard := cond.Args[0]
		input := guard.GetF().Args[0]
		outPos := input.GetCol().ColPos
		if int(outPos) >= len(join.ProjectList) {
			continue
		}
		output := join.ProjectList[outPos]
		col := output.GetCol()
		if col.RelPos != 0 || col.ColPos < 0 || int(col.ColPos) >= len(probe.ProjectList) ||
			!proto.Equal(&input.Typ, &output.Typ) || !proto.Equal(&output.Typ, &probe.ProjectList[col.ColPos].Typ) {
			continue
		}

		// Each replaced column must have just the one known reference,
		// including ON, other aggregates, and hidden provenance.
		if uses, ok := groupExpressionReferences(join, 0, col.ColPos); !ok || uses != 1 {
			return q
		}
		if uses, ok := groupExpressionReferences(agg, 0, outPos); !ok || uses != 1 {
			return q
		}

		j, a, p := *join, *agg, *probe
		a.AggList = slices.Clone(a.AggList)
		a.AggList[i] = DeepCopyExpr(sum)
		a.AggList[i].GetF().Args[0].GetF().Args[0] = GetColExpr(guard.Typ, 0, outPos)
		j.ProjectList = slices.Clone(j.ProjectList)
		j.ProjectList[outPos] = GetColExpr(guard.Typ, 0, col.ColPos)
		p.ProjectList = slices.Clone(p.ProjectList)
		moved := DeepCopyExpr(guard)
		moved.GetF().Args[0] = DeepCopyExpr(p.ProjectList[col.ColPos])
		p.ProjectList[col.ColPos] = moved

		// Re-prove the same filter before publishing the three slots.
		next := *q
		next.Nodes = slices.Clone(q.Nodes)
		next.Nodes[aggID], next.Nodes[joinID], next.Nodes[target.ScanNodeId] = &a, &j, &p
		if len(ValidLocalRuntimeFilterDomains(&next)) == 1 {
			return &next
		}
		return q
	}
	return q
}

// The matching, expression-free specs are the shuffle dependency created by
// generateNodeRuntimeFilterInTree. Keep both tags. No actual scan-filter edge is allowed.
func probePrefixShuffle(join *planpb.Node) bool {
	if !join.GetStats().GetHashmapStats().GetShuffle() ||
		len(join.RuntimeFilterBuildList) != 1 || len(join.RuntimeFilterProbeList) != 1 {
		return false
	}
	tag := join.RuntimeFilterBuildList[0].GetTag()
	dependency := MakeRuntimeFilter(tag, false, 0, nil, false)
	if tag <= 0 || !proto.Equal(join.RuntimeFilterBuildList[0], dependency) ||
		!proto.Equal(join.RuntimeFilterProbeList[0], dependency) {
		return false
	}
	ordinary := *join
	ordinary.RuntimeFilterBuildList, ordinary.RuntimeFilterProbeList = nil, nil
	return groupExpressionOrdinaryNode(&ordinary)
}
