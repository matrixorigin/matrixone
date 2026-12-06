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
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

const equalityRowBoundAttempts = 4

// tightenIndexedEquality uses a snapshot observation for costing. It leaves the
// actual row predicate and runtime filter budgets authoritative.
func (builder *QueryBuilder) tightenIndexedEquality(node *plan.Node, expr *plan.Expr, tableRows float64) float64 {
	selection := expr.Selectivity
	if bounded, found := builder.equalityRowBounds[expr]; found {
		return min(selection, bounded)
	}
	if tableRows < 50000 || selection < 0.1 ||
		len(builder.equalityRowBounds) >= equalityRowBoundAttempts ||
		node.TableDef == nil || len(node.TableDef.Indexes) == 0 ||
		node.ObjRef == nil || node.ObjRef.PubInfo != nil || node.ObjRef.SubscriptionName != "" ||
		node.ObjRef.Obj <= 0 || uint64(node.ObjRef.Obj) != node.TableDef.TblId || node.TableDef.TableType != catalog.SystemOrdinaryRel ||
		node.ScanSnapshot.GetTS() != nil || node.ObjRef.Snapshot.GetTS() != nil ||
		node.TableDef.IsTemporary || node.TableDef.IsDynamic || node.TableDef.Partition != nil ||
		node.TableDef.FeatureFlag&(features.Partitioned|features.Partition) != 0 ||
		catalog.IsSystemTable(node.TableDef.TblId) || len(node.BindingTags) != 1 {
		return selection
	}
	provider, ok := builder.compCtx.(interface {
		BoundEqualityRows(*plan.TableDef, *plan.ColDef, []byte, types.Type) (candidates, total uint64)
	})
	fn := expr.GetF()
	if !ok || builder.isReusablePlan() || fn == nil || fn.Func == nil || fn.Func.ObjName != "=" || len(fn.Args) != 2 {
		return selection
	}
	left, right := fn.Args[0], fn.Args[1]
	if left.GetCol() == nil {
		left, right = right, left
	}
	col, lit := left.GetCol(), right.GetLit()
	if col == nil || lit == nil || lit.Isnull || col.RelPos != node.BindingTags[0] ||
		col.ColPos < 0 || int(col.ColPos) >= len(node.TableDef.Cols) {
		return selection
	}
	def := node.TableDef.Cols[col.ColPos]
	oid := types.T(left.Typ.Id)
	// These direct comparisons have the same byte/integer ordering as the
	// ordinary reader's equality zonemap checks.
	if def == nil || def.Primary || def.Typ.Id != left.Typ.Id || left.Typ.Id != right.Typ.Id ||
		(!oid.IsInteger() && oid != types.T_varchar && oid != types.T_varbinary) {
		return selection
	}
	if pos, ok := node.TableDef.Name2ColIndex[def.Name]; !ok || pos != col.ColPos {
		return selection
	}
	if (oid == types.T_varchar || oid == types.T_varbinary) && (len(lit.GetSval()) > 256 ||
		types.IsUnicodeCollation(uint8(def.Typ.Charset)) || types.IsUnicodeCollation(uint8(right.Typ.Charset))) {
		return selection
	}
	if !builder.scanHintsForceIndexes(node) && hasOrderedPrimaryKey(node.TableDef) && hasPrimaryKeyEquality(node) {
		return selection
	}
	if !builder.leadingRegularIndexEquality(builder.filterRegularIndexesByScanHints(node, node.TableDef.Indexes), node.TableDef, def.Name, fn) {
		return selection
	}
	proc := builder.compCtx.GetProcess()
	if proc == nil || proc.Base == nil || proc.Mp() == nil {
		return selection
	}
	if builder.equalityRowBounds == nil {
		builder.equalityRowBounds = make(map[*plan.Expr]float64)
	}
	budget := 257 // One scalar plus at most 256 bytes copied from the literal.
	scalar, ok, _ := evaluateIndexCostScalar(builder.GetContext(), proc, right, &budget)
	if !ok || scalar.null || scalar.typ.Oid != oid || types.IsUnicodeCollation(scalar.typ.Charset) {
		builder.equalityRowBounds[expr] = selection
		return selection
	}
	// Prefix observation is deferred until a candidate-local index scan has
	// derived its ordinary stats. Never fetch index stats from this cheap path.
	bound, snapshotRows := provider.BoundEqualityRows(node.TableDef, def, scalar.value, scalar.typ)
	if bound < snapshotRows {
		// Cached global statistics can lag this snapshot. A difference in
		// table size alone must never make the predicate look more selective.
		selection = min(selection, float64(max(bound, 1))/min(tableRows, float64(snapshotRows)))
	}
	builder.equalityRowBounds[expr] = selection
	return selection
}

// deferredIndexedEqualityRows evaluates one already-admitted prefix candidate
// in an isolated builder. Ordinary candidate construction owns stats and
// snapshot establishment; this observation only reuses those products and
// never publishes into the caller's plan.
func (builder *QueryBuilder) deferredIndexedEqualityRows(node *plan.Node, idxDef *plan.IndexDef, filterIdx []int32, scanSnapshot *plan.Snapshot) (uint64, uint64, bool) {
	if node == nil || idxDef == nil || len(filterIdx) == 0 || builder.qry == nil || builder.isReusablePlan() {
		return 0, 0, false
	}
	provider, ok := builder.compCtx.(interface {
		ObserveIndexPrefixRows(*BorrowedTable, []byte, types.Type, *statsinfo.StatsInfo, *int) (uint64, uint64, bool)
	})
	if !ok {
		return 0, 0, false
	}
	trial := NewQueryBuilder(builder.qry.StmtType, builder.compCtx, builder.isPrepareStatement, false)
	trial.qry.ExecutionDependentAccess = builder.qry.ExecutionDependentAccess
	trial.planningInput = builder.planningInput
	trial.optimizerHints = builder.optimizerHints
	trial.nextBindTag = builder.nextBindTag
	base := DeepCopyNode(node)
	base.NodeId = 0
	base.Children = nil
	base.Stats = nil
	trial.appendNode(base, NewBindContext(trial, nil))
	var resolution TableResolution
	_, idxNodeID := trial.applyIndexJoinWithResolution(idxDef, base, EqualIndexCondition, filterIdx, scanSnapshot, true, &resolution, true)
	if idxNodeID < 0 || resolution.Borrow == nil {
		return 0, 0, false
	}
	idxNode := trial.qry.Nodes[idxNodeID]
	if idxNode == nil || idxNode.TableDef == nil || len(idxNode.FilterList) != 1 {
		return 0, 0, false
	}
	fn := idxNode.FilterList[0].GetF()
	if fn == nil || fn.Func == nil || fn.Func.ObjName != "prefix_eq" || len(fn.Args) != 2 {
		return 0, 0, false
	}
	stats := trial.getStatsInfoByTableID(idxNode.TableDef.TblId)
	if stats == nil || stats.GetStats() == nil {
		return 0, 0, false
	}
	proc := builder.compCtx.GetProcess()
	if proc == nil {
		return 0, 0, false
	}
	budget := engine.MaxIndexPlanningWork
	scalar, ok, _ := evaluateIndexCostScalar(builder.GetContext(), proc, fn.Args[1], &budget)
	if !ok || scalar.null {
		return 0, 0, false
	}
	return provider.ObserveIndexPrefixRows(resolution.Borrow, scalar.value, scalar.typ, stats.GetStats(), &budget)
}

// deferredPrefixCandidateWork replaces only the observed leading-prefix
// selectivity. Residual predicates keep their original estimates and participate
// in the same scorer. The copied node is scoring state, never an executable plan.
func deferredPrefixCandidateWork(node *plan.Node, costCtx *encodedRegularIndexCostContext, candidate regularIndexAccessCandidate, idxDef *IndexDef, candidates, total uint64) (float64, bool) {
	if node == nil || node.Stats == nil || costCtx == nil || !costCtx.valid || len(candidate.filterIdx) == 0 ||
		candidates >= total || total == 0 || candidates > 1<<53 || total > 1<<53 || node.Stats.TableCnt <= 0 {
		return 0, false
	}
	scoringNode := DeepCopyNode(node)
	stats := *node.Stats
	scoringNode.Stats = &stats
	seen := make(map[int32]struct{}, len(candidate.filterIdx))
	originalLeading := 1.0
	for _, pos := range candidate.filterIdx {
		if pos < 0 || int(pos) >= len(scoringNode.FilterList) {
			return 0, false
		}
		if _, ok := seen[pos]; ok {
			return 0, false
		}
		seen[pos] = struct{}{}
		originalLeading = andSelectivity(originalLeading, node.FilterList[pos].Selectivity)
		scoringNode.FilterList[pos].Selectivity = 1
	}
	if originalLeading <= 0 || originalLeading > 1 {
		return 0, false
	}
	residual := 1.0
	for i, filter := range scoringNode.FilterList {
		if _, ok := seen[int32(i)]; ok {
			continue
		}
		if filter == nil || filter.Selectivity < 0 || filter.Selectivity > 1 {
			return 0, false
		}
		residual = andSelectivity(residual, filter.Selectivity)
	}
	ratio := float64(max(candidates, 1)) / min(node.Stats.TableCnt, float64(total))
	leading := min(originalLeading, ratio)
	outputSelectivity := andSelectivity(leading, residual)
	outputRows := outputSelectivity * node.Stats.TableCnt
	scoringNode.FilterList[candidate.filterIdx[0]].Selectivity = leading
	scoringNode.Stats.Selectivity = outputSelectivity
	scoringNode.Stats.Outcnt = outputRows
	scoring := *costCtx
	scoring.node = scoringNode
	scoring.outputRows = outputRows
	work, skip, valid := scoring.scoreWithEstimateAndKeySet(idxDef, candidate.filterIdx, candidate.residualLeadingPos, candidate.shape, nil, candidate.keySetSize)
	return work, valid && !skip && work < costCtx.baseWork
}

func (builder *QueryBuilder) applyDeferredPrefixIndexJoin(nodeID int32, node *plan.Node, idxDef *IndexDef, candidate regularIndexAccessCandidate, scanSnapshot *Snapshot, costCtx *encodedRegularIndexCostContext) (int32, int32, bool) {
	candidates, total, ok := builder.deferredIndexedEqualityRows(node, idxDef, candidate.filterIdx, scanSnapshot)
	if !ok {
		return nodeID, -1, false
	}
	if _, ok := deferredPrefixCandidateWork(node, costCtx, candidate, idxDef, candidates, total); !ok {
		return nodeID, -1, false
	}
	// A resolver failure after the trial must still decline to the base scan.
	retID, idxNodeID := builder.applyIndexJoinWithResolution(idxDef, node, candidate.filterType, candidate.filterIdx, scanSnapshot, true, nil, true)
	if idxNodeID == -1 {
		return nodeID, -1, false
	}
	return retID, idxNodeID, true
}

func (builder *QueryBuilder) leadingRegularIndexEquality(indexes []*plan.IndexDef, table *plan.TableDef, name string, fn *plan.Function) bool {
	return builder.leadingRegularIndexForEquality(indexes, table, name, fn) != nil
}

func (builder *QueryBuilder) leadingRegularIndexForEquality(indexes []*plan.IndexDef, table *plan.TableDef, name string, fn *plan.Function) *plan.IndexDef {
	for _, idx := range indexes {
		if !usableRegularHintIndex(idx) || len(idx.Parts) == 0 || (!idx.Unique && len(idx.Parts) < 2) ||
			catalog.ResolveAlias(idx.Parts[0]) != name || indexUnsafeForRead(idx, table) {
			continue
		}
		prefixLengths, err := catalog.IndexPrefixLengthsFromParamsWithError(idx.IndexAlgoParams)
		if err == nil && prefixLengths[name] == 0 && builder.regularIndexEqualityUsable(idx, table, fn, 0) {
			return idx
		}
	}
	return nil
}
