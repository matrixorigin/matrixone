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
	"github.com/cespare/xxhash/v2"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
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
		len(builder.equalityRowBounds) >= equalityRowBoundAttempts || builder.isPrepareStatement ||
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
		BoundEqualityRows(*plan.TableDef, *plan.ColDef, *plan.Expr, uint64) (candidates, total uint64)
	})
	fn := expr.GetF()
	if !ok || fn == nil || fn.Func == nil || fn.Func.ObjName != "=" || len(fn.Args) != 2 {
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
	if def == nil || ColRefColumnName(col) != def.Name || def.Primary || def.Typ.Id != left.Typ.Id || left.Typ.Id != right.Typ.Id ||
		(!oid.IsInteger() && oid != types.T_varchar && oid != types.T_varbinary) {
		return selection
	}
	if (oid == types.T_varchar || oid == types.T_varbinary) && len(lit.GetSval()) > 256 {
		return selection
	}
	forced := builder.scanHintsForceIndexes(node)
	if !forced && hasOrderedPrimaryKey(node.TableDef) && hasPrimaryKeyEquality(node) {
		return selection
	}
	if !leadingRegularIndexEquality(builder.filterRegularIndexesByScanHints(node, node.TableDef.Indexes), node.TableDef, def.Name, fn) {
		return selection
	}
	if builder.equalityRowBounds == nil {
		builder.equalityRowBounds = make(map[*plan.Expr]float64)
	}
	if bound, snapshotRows, observed := builder.observedIndexedEqualityRows(node, def, expr); observed && bound < snapshotRows {
		tightened := min(selection, float64(max(bound, 1))/min(tableRows, float64(snapshotRows)))
		if tightened < selection {
			builder.equalityRowBounds[expr] = tightened
			return tightened
		}
	}
	// Mutations need base rows even when a SELECT could use a covering
	// index. Only consider a metadata read if the index join is too broad.
	var probeLimit uint64
	switch builder.qry.GetStmtType() {
	case plan.Query_DELETE, plan.Query_UPDATE:
		if selection >= InFilterSelectivityLimit && !forced {
			probeLimit = uint64(min(tableRows*InFilterSelectivityLimit, InFilterCardLimitPK))
		}
	}
	bound, snapshotRows := provider.BoundEqualityRows(node.TableDef, def, expr, probeLimit)
	if bound < snapshotRows {
		// Cached global statistics can lag this snapshot. A difference in
		// table size alone must never make the predicate look more selective.
		selection = min(selection, float64(max(bound, 1))/min(tableRows, float64(snapshotRows)))
	}
	builder.equalityRowBounds[expr] = selection
	return selection
}

// observedIndexedEqualityRows reads the same immutable ANALYZE prefix summary
// used by point-index ranking. Bounds remain conservative for untracked keys.
func (builder *QueryBuilder) observedIndexedEqualityRows(node *plan.Node, def *plan.ColDef, expr *plan.Expr) (uint64, uint64, bool) {
	reader, ok := builder.compCtx.(interface {
		IndexPrefixStats(table *plan.TableDef) engine.IndexPrefixFrequencies
	})
	if !ok {
		return 0, 0, false
	}
	dist := reader.IndexPrefixStats(node.TableDef)[def.Name]
	if dist == nil || dist.Rows == 0 || !dist.ValidFrequencies() {
		return 0, 0, false
	}
	fn := expr.GetF()
	if fn == nil || len(fn.Args) != 2 {
		return 0, 0, false
	}
	literal := fn.Args[1]
	if literal.GetCol() != nil {
		literal = fn.Args[0]
	}
	if literal.GetLit() == nil || literal.GetLit().Isnull {
		return 0, 0, false
	}
	key, err := bindFuncExprAndConstFold(builder.GetContext(), builder.compCtx.GetProcess(), "serial_full", []*plan.Expr{literal})
	if err != nil || key.GetLit() == nil || key.GetLit().Isnull {
		return 0, 0, false
	}
	packed, ok := key.GetLit().Value.(*plan.Literal_Sval)
	if !ok {
		return 0, 0, false
	}
	_, upper := dist.Bounds(xxhash.Sum64String(packed.Sval))
	return upper, dist.Rows, true
}

func leadingRegularIndexEquality(indexes []*plan.IndexDef, table *plan.TableDef, name string, fn *plan.Function) bool {
	for _, idx := range indexes {
		if !usableRegularHintIndex(idx) || len(idx.Parts) == 0 || (!idx.Unique && len(idx.Parts) < 2) ||
			catalog.ResolveAlias(idx.Parts[0]) != name {
			continue
		}
		prefixLengths, err := catalog.IndexPrefixLengthsFromParamsWithError(idx.IndexAlgoParams)
		if err == nil && prefixLengths[name] == 0 && regularIndexEqualityUsable(idx, table, fn, 0) {
			return true
		}
	}
	return false
}
