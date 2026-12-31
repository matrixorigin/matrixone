// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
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
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// CompactPhysicalGroupKeys preserves visible output slots and appends only
// equality representations that differ at the same ordinal. Set operators keep
// their complete physical tuple; aggregate retention owns this compaction.
func CompactPhysicalGroupKeys(visible, physical []*pbplan.Expr) ([]*pbplan.Expr, []int32, error) {
	if len(physical) == 0 {
		return visible, nil, nil
	}
	if len(visible) != len(physical) {
		return nil, nil, moerr.NewInternalErrorNoCtx("physical equality key shape does not match grouped row")
	}
	for i := range visible {
		if visible[i] == nil || physical[i] == nil {
			return nil, nil, moerr.NewInternalErrorNoCtx("physical equality key contains a nil expression")
		}
	}
	sameKey := func(visible, physical *pbplan.Expr) bool {
		comparisonKey := physical
		if visibleCol, physicalCol := visible.GetCol(), physical.GetCol(); visibleCol != nil && physicalCol != nil {
			// DISTINCT binding can enrich diagnostic names on the visible
			// column. Identity and every type/provenance field stay exact.
			exprCopy, colCopy := *physical, *physicalCol
			colCopy.Name, colCopy.TblName, colCopy.DbName = visibleCol.Name, visibleCol.TblName, visibleCol.DbName
			exprCopy.Expr = &pbplan.Expr_Col{Col: &colCopy}
			comparisonKey = &exprCopy
		}
		return proto.Equal(visible, comparisonKey)
	}
	positional := true
	for i, key := range physical {
		if !sameKey(visible[i], key) {
			positional = false
			break
		}
	}
	if positional {
		return visible, nil, nil
	}
	groups := slices.Clone(visible)
	hashKeys := make([]int32, 0, len(physical))
	for ordinal, key := range physical {
		pos := -1
		if sameKey(groups[ordinal], key) {
			pos = ordinal
		} else {
			for i, group := range groups {
				if sameKey(group, key) {
					pos = i
					break
				}
			}
		}
		if pos < 0 {
			pos = len(groups)
			groups = append(groups, DeepCopyExpr(key))
		}
		hashKeys = append(hashKeys, int32(pos))
	}
	slices.Sort(hashKeys)
	hashKeys = slices.Compact(hashKeys)
	allVisible := len(groups) == len(visible) && len(hashKeys) == len(visible)
	if allVisible {
		for i, key := range hashKeys {
			allVisible = allVisible && key == int32(i)
		}
	}
	if allVisible {
		return visible, nil, nil
	}
	// Executors and spill reload require an ascending subset of retained slots.
	return groups, hashKeys, nil
}

// Only a direct, built-in IS NOT NULL row predicate proves a scan key
// non-NULL. A block filter alone cannot guarantee this for individual rows.
func scanRejectsNullKey(scan *pbplan.Node, key *pbplan.ColRef) bool {
	if key == nil {
		return false
	}
	for _, filter := range scan.FilterList {
		fn := filter.GetF()
		if IsBuiltinFunction(fn, function.ISNOTNULL) && len(fn.Args) == 1 && exprIsCol(fn.Args[0], key.RelPos, key.ColPos) {
			return true
		}
	}
	return false
}

// determineGroupByHashKeys records a minimal physical equality key for each
// ordinary aggregate. GroupBy remains unchanged because it defines the logical
// output; GroupByHashKey is only an executor hint proven from table metadata.
func (builder *QueryBuilder) determineGroupByHashKeys(nodeID int32) {
	node := builder.qry.Nodes[nodeID]
	for _, childID := range node.Children {
		builder.determineGroupByHashKeys(childID)
	}
	builder.determineGroupByHashKey(node)
}

// determineGroupByHashKey proves the physical equality key for one aggregate.
// Keep this separate from the tree walk because optimizer rewrites can create a
// new aggregate after the initial annotation pass.
func (builder *QueryBuilder) determineGroupByHashKey(node *pbplan.Node) {
	// Sort rollup uses the visible grouping-list prefix as its aggregation
	// hierarchy. A uniqueness-derived subset key is valid for hash equality,
	// but it cannot replace a visible rollup level (the omitted value must still
	// be emitted on the detail row). Keep the sort path fail-closed; the
	// appendAggNode pad-space key, when present, is an explicit equality key and
	// is preserved by the early return below.
	if IsSortRollupOption(node.ExtraOptions) {
		return
	}
	// Some semantic rewrites provide an explicit physical key that differs from
	// the user-visible grouping value. Preserve that stronger proof.
	if len(node.GroupByHashKey) > 0 {
		return
	}
	node.GroupByHashKey = nil
	if node.NodeType != pbplan.Node_AGG || len(node.GroupBy) < 2 || hasInactiveGroupingColumn(node.GroupingFlag) {
		return
	}

	// Direct base-table column references are deliberately required here. This
	// keeps the proof local and makes derived expressions remain hash keys.
	groupedColumns := make(map[int32]map[int32]struct{})
	for _, expr := range node.GroupBy {
		if col := expr.GetCol(); col != nil {
			tableDef := builder.tag2Table[col.RelPos]
			if tableDef == nil || col.ColPos < 0 || int(col.ColPos) >= len(tableDef.Cols) ||
				tableDef.Cols[col.ColPos] == nil ||
				!sqlEqualityJoinUsesOneIdentityDomain(expr.Typ, tableDef.Cols[col.ColPos].Typ) {
				// A direct column reference is a uniqueness proof only while its
				// recorded type remains in the concrete table column's identity
				// domain. Stale expression metadata must retain every hash key.
				continue
			}
			columns := groupedColumns[col.RelPos]
			if columns == nil {
				columns = make(map[int32]struct{})
				groupedColumns[col.RelPos] = columns
			}
			columns[col.ColPos] = struct{}{}
		}
	}

	determinedTables := make(map[int32]map[int32]struct{})
	for tag, grouped := range groupedColumns {
		tableDef := builder.tag2Table[tag]
		pkColumns, ok := sqlEqualityCompatiblePrimaryKeyColumnPositions(tableDef)
		if !ok {
			continue
		}
		allGrouped := true
		for _, colPos := range pkColumns {
			if _, exists := grouped[colPos]; !exists {
				allGrouped = false
				break
			}
		}
		if allGrouped {
			pkSet := make(map[int32]struct{}, len(pkColumns))
			for _, colPos := range pkColumns {
				pkSet[colPos] = struct{}{}
			}
			determinedTables[tag] = pkSet
		}
	}

	if len(determinedTables) == 0 {
		return
	}

	hashKey := make([]int32, 0, len(node.GroupBy))
	for i, expr := range node.GroupBy {
		col := expr.GetCol()
		if col == nil {
			hashKey = append(hashKey, int32(i))
			continue
		}
		tableDef := builder.tag2Table[col.RelPos]
		pkSet, determined := determinedTables[col.RelPos]
		_, isPrimaryKey := pkSet[col.ColPos]
		if !determined || col.ColPos < 0 || int(col.ColPos) >= len(tableDef.Cols) || isPrimaryKey {
			hashKey = append(hashKey, int32(i))
		}
	}

	// Empty means the legacy "all columns" behavior on the wire. A valid PK
	// proof always leaves at least one key, but keep this guard explicit.
	if len(hashKey) > 0 && len(hashKey) < len(node.GroupBy) {
		node.GroupByHashKey = hashKey
	}
}

// boundDeterminedGroupNDVs caps the NDV of each group key that a grouped
// single-column primary key determines at that key's NDV: a column determined
// by one column cannot have more distinct values. ANALYZE estimates each
// column's NDV from its own sample, so a dependent can come out above its key,
// and the group shuffle would then distribute on the dependent instead of the
// key a join below may already partition on. A key is capped only when it is
// left out of GroupByHashKey and the primary key of its own table instance is
// a grouped physical key; that key determines every column of its row. A
// composite key is left alone: a dependent may have more values than any one
// of its columns.
//
// The group shuffle distributes on the key with the highest NDV, so a cap can
// change that key. It must not change it to a CHAR key: the exchange hashes a
// CHAR value's stored bytes while the group compares CHAR values without their
// trailing spaces (#34197). When the caps would put a CHAR key first that was
// not first before, they are all undone and the keys keep their estimates.
func (builder *QueryBuilder) boundDeterminedGroupNDVs(node *pbplan.Node) {
	if len(node.GroupByHashKey) == 0 {
		return
	}
	before := highestNDVGroupKey(node)
	var uncapped []float64
	defer func() {
		if uncapped == nil {
			return
		}
		after := highestNDVGroupKey(node)
		if after < 0 || after == before {
			return
		}
		if _, typ := GetHashColumn(node.GroupBy[after]); types.T(typ) != types.T_char {
			return
		}
		for i, expr := range node.GroupBy {
			expr.Ndv = uncapped[i]
		}
	}()
	for i, expr := range node.GroupBy {
		col := expr.GetCol()
		if col == nil || isPhysicalGroupByKey(node, i) {
			continue
		}
		pkColumns, ok := sqlEqualityCompatiblePrimaryKeyColumnPositions(builder.tag2Table[col.RelPos])
		if !ok || len(pkColumns) != 1 {
			continue
		}
		for j, keyExpr := range node.GroupBy {
			key := keyExpr.GetCol()
			if key == nil || key.RelPos != col.RelPos || key.ColPos != pkColumns[0] || !isPhysicalGroupByKey(node, j) {
				continue
			}
			if keyExpr.Ndv > 1 && expr.Ndv > keyExpr.Ndv {
				if uncapped == nil {
					uncapped = make([]float64, len(node.GroupBy))
					for k, groupBy := range node.GroupBy {
						uncapped[k] = groupBy.Ndv
					}
				}
				expr.Ndv = keyExpr.Ndv
			}
			break
		}
	}
}

// highestNDVGroupKey returns the first active group key with the highest NDV,
// the key determineShuffleForGroupBy starts from, or -1 when none is active.
func highestNDVGroupKey(node *pbplan.Node) int {
	idx := -1
	for i, expr := range node.GroupBy {
		if i < len(node.GroupingFlag) && !node.GroupingFlag[i] {
			continue
		}
		if idx < 0 || expr.Ndv > node.GroupBy[idx].Ndv {
			idx = i
		}
	}
	return idx
}

func hasInactiveGroupingColumn(flags []bool) bool {
	for _, flag := range flags {
		if !flag {
			return true
		}
	}
	return false
}

// Apply only to physical equality after distribution is chosen. Retain
// every visible group value and at least one physical key for empty input.
func (builder *QueryBuilder) dropConstantHashKeys(n *pbplan.Node) {
	if len(n.GroupBy) < 2 || len(n.Children) != 1 || len(n.GroupByHashKey) != 0 || len(n.PhysicalEqualityKeyList) != 0 ||
		hasInactiveGroupingColumn(n.GroupingFlag) || IsSortRollupOption(n.ExtraOptions) {
		return
	}
	var keep []int32
	for i, key := range n.GroupBy {
		if key.GetCol() != nil && types.T(key.Typ.Id).IsInteger() && builder.groupedSumKeyIsConstant(n.Children[0], key) {
			if keep == nil {
				keep = make([]int32, i, len(n.GroupBy))
				for j := range keep {
					keep[j] = int32(j)
				}
			}
		} else if keep != nil {
			keep = append(keep, int32(i))
		}
	}
	if len(keep) > 0 {
		n.GroupByHashKey = keep
	}
}

func isPhysicalGroupByKey(node *pbplan.Node, groupByPos int) bool {
	if len(node.GroupingFlag) > 0 {
		if len(node.GroupingFlag) != len(node.GroupBy) ||
			groupByPos < 0 || groupByPos >= len(node.GroupingFlag) ||
			!node.GroupingFlag[groupByPos] {
			return false
		}
	}
	if len(node.GroupByHashKey) == 0 {
		return true
	}
	for _, pos := range node.GroupByHashKey {
		if int(pos) == groupByPos {
			return true
		}
	}
	return false
}
