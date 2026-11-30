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
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// applyScanOrder considers a bounded Sort together with its input before filter-only
// access selection. A sorted block can supply its own winners. The final Top still
// merges overlapping blocks, concurrent readers, and unflushed transactions.
func (builder *QueryBuilder) applyScanOrder(sort *plan.Node, refs map[[2]int32]int, remap map[[2]int32]*plan.Expr, singleConsumer func(int32) bool) (int32, error) {
	if builder.qry.StmtType != plan.Query_SELECT || builder.isForUpdate || builder.sqlCalcFoundRows || sort.RankOption != nil ||
		len(sort.Children) != 1 || len(sort.OrderBy) == 0 || len(sort.ProjectList) != 0 || len(sort.FilterList) != 0 {
		return sort.NodeId, nil
	}
	input := builder.qry.Nodes[sort.Children[0]]
	scan := input
	var project *plan.Node
	if input.NodeType == plan.Node_PROJECT {
		if len(input.Children) != 1 || len(input.BindingTags) != 1 || !preservesOrderedCandidates(input) {
			return sort.NodeId, nil
		}
		project, scan = input, builder.qry.Nodes[input.Children[0]]
	}
	if scan.NodeType != plan.Node_TABLE_SCAN || scan.TableDef == nil || scan.TableDef.Pkey == nil ||
		len(scan.BindingTags) != 1 || scan.IndexScanInfo.IsIndexScan || builder.isScanProtected(scan.NodeId) ||
		scan.Limit != nil || scan.Offset != nil || scan.SampleFunc != nil || len(scan.OrderBy) != 0 ||
		len(scan.ProjectList) != 0 || len(scan.RuntimeFilterProbeList) != 0 ||
		sort.Limit == nil && len(scan.FilterList) == 0 || len(scan.FilterList) != 0 && !indexRangeFiltersAreTotal(scan) {
		return sort.NodeId, nil
	}
	positions := make([]int32, 0, len(sort.OrderBy))
	allFixed := len(scan.FilterList) > 0
	physicalOrder := true
	desc := sort.OrderBy[0].GetFlag()&plan.OrderBySpec_DESC != 0
	for _, spec := range sort.OrderBy {
		col := spec.GetExpr().GetCol()
		if project != nil && col != nil && col.RelPos == project.BindingTags[0] && col.ColPos >= 0 && int(col.ColPos) < len(project.ProjectList) {
			col = project.ProjectList[col.ColPos].GetCol()
		}
		if col == nil || col.RelPos != scan.BindingTags[0] || col.ColPos < 0 || int(col.ColPos) >= len(scan.TableDef.Cols) {
			return sort.NodeId, nil
		}
		column := scan.TableDef.Cols[col.ColPos]
		if column == nil || !isSameColumnType(column.Typ, spec.Expr.Typ) {
			return sort.NodeId, nil
		}
		allFixed = allFixed && filterListHasConstEqualityOnCol(scan.FilterList, scan.BindingTags[0], col.ColPos)
		positions = append(positions, col.ColPos)
		physicalOrder = physicalOrder && (spec.Flag&plan.OrderBySpec_DESC != 0) == desc && packedOrderMatchesColumn(spec, column.Typ)
	}
	if allFixed {
		if !singleConsumer(input.NodeId) || !singleConsumer(scan.NodeId) {
			return sort.NodeId, nil
		}
		input.Limit, input.Offset = sort.Limit, sort.Offset
		if project != nil {
			builder.pushdownLimitToTableScan(project.NodeId)
		}
		return input.NodeId, nil
	}
	if !physicalOrder {
		return sort.NodeId, nil
	}
	best := builder.orderedCoveringIndex(scan, sort, positions, refs)
	if best == nil || !singleConsumer(input.NodeId) || !singleConsumer(scan.NodeId) {
		return sort.NodeId, nil
	}
	id, err := builder.tryCoveringIndexScan(best, scan, refs, remap)
	if id < 0 || err != nil {
		return sort.NodeId, err
	}
	index := builder.qry.Nodes[id]
	key := GetColExpr(index.TableDef.Cols[0].Typ, index.BindingTags[0], 0)
	key.GetCol().Name = index.TableDef.Cols[0].Name
	if project == nil {
		sort.Children[0] = id
	} else {
		project.Children[0] = id
		key = builder.projectIndexSortKey(project, key)
	}
	// Any suffix refines SQL ties. Comparing the same packed key at Top and scan
	// also lets the existing TopValue channel discard blocks using their zonemaps.
	sort.OrderBy = sort.OrderBy[:1]
	sort.OrderBy[0].Expr = key
	return sort.NodeId, nil
}

// An early reader limit can cross only a row-preserving, unbounded projection.
func preservesOrderedCandidates(project *plan.Node) bool {
	if project.Limit != nil || project.Offset != nil || len(project.FilterList) != 0 ||
		project.RankOption != nil || project.ExtraOptions != "" {
		return false
	}
	for _, expr := range project.ProjectList {
		if expr.GetCol() == nil {
			return false
		}
	}
	return true
}

// A per-block budget at or above the maximum block cardinality saves no work.
// It must not displace the scan cutoff used by deep pagination.
func blockTopLimit(limit, offset *plan.Expr) *plan.Expr {
	if offset != nil {
		limit, _ = buildCandidateLimit(limit, offset)
	}
	if n, ok := getLiteralUint64(limit); ok && n > 0 && n < uint64(objectio.BlockMaxRows) {
		return limit
	}
	return nil
}

func (builder *QueryBuilder) orderedCoveringIndex(scan, sort *plan.Node, positions []int32, refs map[[2]int32]int) *plan.IndexDef {
	if len(scan.TableDef.Indexes) == 0 || GetSortOrder(scan.TableDef, positions[0]) == 0 {
		return nil
	}
	n, ok := getLiteralUint64(blockTopLimit(sort.Limit, sort.Offset))
	if !ok {
		return nil
	}
	// In the absence of block pruning every block contributes up to N packed keys.
	// A large page or an already selective lookup is cheaper on its normal path.
	hints := builder.indexHintsByScan[scan.NodeId]
	forced := hints != nil && hints.order.forceSpecified
	if forced && indexAllowedByHintScope(PrimaryKeyName, hints.order) ||
		!forced && (!hasKnownScanCardinality(scan.Stats) || scan.Stats.TableCnt <= float64(objectio.BlockMaxRows) ||
			!(float64(n)*float64(max(1, scan.Stats.BlockNum)) < min(scan.Stats.Outcnt, scan.Stats.TableCnt))) {
		return nil
	}
	for _, filter := range scan.FilterList {
		col := indexComparisonColumn(filter.GetF()).GetCol()
		if col == nil || col.RelPos != scan.BindingTags[0] || col.ColPos != positions[0] {
			return nil
		}
	}
	var best *plan.IndexDef
	for _, idx := range scan.TableDef.Indexes {
		if !usableRegularHintIndex(idx) || !indexLeadingColumnsMatch(idx, scan.TableDef, positions) ||
			best != nil && len(idx.Parts) >= len(best.Parts) || !regularIndexHasFullValueParts(idx) ||
			!hintedIndexScanComplete(idx, scan) || !indexCoversScan(idx, scan, refs) {
			continue
		}
		if hints != nil &&
			(!indexAllowedByHintScope(idx.IndexName, hints.order) || !indexAllowedByHintScope(idx.IndexName, hints.scan) || !indexAllowedByHintScope(idx.IndexName, hints.join)) {
			continue
		}
		best = idx
	}
	return best
}

func (builder *QueryBuilder) projectIndexSortKey(project *plan.Node, key *plan.Expr) *plan.Expr {
	name := key.GetCol().Name
	tag, pos := project.BindingTags[0], int32(len(project.ProjectList))
	project.ProjectList = append(project.ProjectList, key)
	builder.nameByColRef[[2]int32{tag, pos}] = name
	ref := GetColExpr(key.Typ, tag, pos)
	ref.GetCol().Name = name
	return ref
}

func packedOrderMatchesColumn(spec *plan.OrderBySpec, typ plan.Type) bool {
	if !encodedOrderMatchesSQLOrder(spec.Expr) {
		return false
	}
	desc := spec.Flag&plan.OrderBySpec_DESC != 0
	if !typ.NotNullable && (desc && spec.Flag&plan.OrderBySpec_NULLS_FIRST != 0 ||
		!desc && spec.Flag&plan.OrderBySpec_NULLS_LAST != 0) {
		return false
	}
	// Tuple integer, temporal, decimal and byte-string encodings preserve order.
	// Other SQL comparators need their own proof before substituting packed bytes.
	t := types.T(typ.Id)
	return t.IsInteger() || t.IsDateRelate() || t.IsDecimal() || t.IsMySQLString() ||
		t == types.T_bool || t == types.T_enum || t == types.T_uuid
}

// The block reader must qualify the complete physical-key range before truncation.
func canPushPrimaryKeyOrderedLimit(scanNode *plan.Node, orderByCol *plan.ColRef) bool {
	if scanNode == nil || scanNode.TableDef == nil || !hasOrderedPrimaryKey(scanNode.TableDef) ||
		orderByCol == nil || len(scanNode.BindingTags) == 0 || scanNode.Limit != nil || scanNode.Offset != nil ||
		scanNode.SampleFunc != nil || len(scanNode.RuntimeFilterProbeList) != 0 {
		return false
	}
	name := scanNode.TableDef.Pkey.PkeyColName
	pkPos, ok := scanNode.TableDef.Name2ColIndex[name]
	if !ok || orderByCol.RelPos != scanNode.BindingTags[0] || orderByCol.ColPos != pkPos ||
		pkPos < 0 || int(pkPos) >= len(scanNode.TableDef.Cols) {
		return false
	}
	if len(scanNode.FilterList) == 0 {
		return true
	}
	// One complete reader range on the packed PK. A second SQL predicate
	// can reject range hits after the read, even when it uses the same key.
	if !scanNode.IndexScanInfo.IsIndexScan || name != catalog.IndexTableIndexColName || len(scanNode.FilterList) != 1 {
		return false
	}
	fn := scanNode.FilterList[0].GetF()
	if fn == nil || fn.Func == nil || !(fn.Func.ObjName == "prefix_between" && len(fn.Args) == 3 || fn.Func.ObjName == "prefix_in_range" && len(fn.Args) == 4) {
		return false
	}
	col := fn.Args[0].GetCol()
	if col == nil || col.RelPos != orderByCol.RelPos || col.ColPos != pkPos {
		return false
	}
	for _, arg := range fn.Args[1:] {
		if lit := arg.GetLit(); lit != nil && !lit.Isnull && lit.Src == nil {
			continue
		}
		// Prepared values and folded-literal provenance can change on reuse.
		parts := serialFullArgs(arg)
		if len(parts) == 0 {
			return false
		}
		for _, part := range parts {
			if !staticIntegerLiteral(part) {
				return false
			}
		}
	}
	return true
}
