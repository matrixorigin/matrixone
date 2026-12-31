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
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// lateGroupFetchMinDeferredBytes is the smallest declared width of the
// deferred columns. Narrower columns cost less to carry than to fetch.
const lateGroupFetchMinDeferredBytes = 32

// lateGroupFetchRowsPerLimit is the table size, per row of the LIMIT, below
// which the rule stays off: the fetch reads up to LIMIT blocks, and at
// 2 x 8192 rows per LIMIT row that is at most half of the blocks the first
// scan reads.
const lateGroupFetchRowsPerLimit = 2 * 8192

// fetchGroupColumnsLate reads the wide group columns of a table after the
// top N groups are chosen instead of carrying them through the joins and the
// aggregate.
//
//	PROJECT                          PROJECT
//	  SORT keys LIMIT n                SORT keys                (no limit)
//	    AGG by D.pk, D.wide, ...  =>     JOIN D2.pk = D.pk      (exact filter of n keys)
//	      ... inner joins ...              TABLE_SCAN D2        (wide columns)
//	        TABLE_SCAN D                   SORT keys LIMIT n    (main's node)
//	                                         AGG by D.pk, ...   (main's node, fewer columns)
//
// The complete primary key of D decides every other column of D, and inner
// joins never make it NULL, so grouping by the key alone gives the same groups.
// The second scan reads D in the same statement snapshot and finds exactly the
// row of each group. It runs after the join sides, the distribution and the
// runtime filters are decided, so it keeps all of them.
func (builder *QueryBuilder) fetchGroupColumnsLate(rootID int32) {
	if builder.optimizerHints != nil && builder.optimizerHints.lateGroupFetch != 0 {
		return
	}
	if builder.isForUpdate || builder.sqlCalcFoundRows || len(builder.qry.Steps) != 1 {
		return
	}
	project := builder.qry.Nodes[rootID]
	if project.NodeType != plan.Node_PROJECT || len(project.Children) != 1 {
		return
	}
	sortID := project.Children[0]
	sortNode := builder.qry.Nodes[sortID]
	if sortNode.NodeType != plan.Node_SORT || len(sortNode.Children) != 1 || len(sortNode.OrderBy) == 0 {
		return
	}
	// The sort above the fetch evaluates the sort keys again. A column is
	// read again; an expression (a function with side effects, a volatile
	// one, or a costly one) must not run twice, so only columns qualify.
	for _, o := range sortNode.OrderBy {
		if o == nil || o.Expr == nil || o.Expr.GetCol() == nil {
			return
		}
	}
	limit, ok := getLiteralUint64(sortNode.Limit)
	if !ok || limit == 0 {
		return
	}
	if sortNode.Offset != nil {
		if _, ok := getLiteralUint64(sortNode.Offset); !ok {
			return
		}
	}
	aggID := sortNode.Children[0]
	agg := builder.qry.Nodes[aggID]
	if !lateGroupFetchAggIsPlain(agg) || len(agg.GroupBy) < 2 {
		return
	}
	groupTag := agg.BindingTags[0]

	scanID, pkPos, deferred, ok := builder.lateGroupFetchTable(agg)
	if !ok {
		return
	}
	scan := builder.qry.Nodes[scanID]
	if !builder.lateGroupFetchScanIsPlain(scanID) {
		return
	}
	if scan.Stats == nil || scan.Stats.TableCnt < lateGroupFetchRowsPerLimit*float64(limit) {
		return
	}
	if limit > uint64(GetInFilterCardLimitOnPK(builder.compCtx.GetProcess().GetService(), scan.Stats.TableCnt)) {
		return
	}
	if !builder.lateGroupFetchColumnsUnusedBelow(agg, sortNode, scanID, groupTag, deferred) {
		return
	}
	if agg.Stats != nil && agg.Stats.HashmapStats != nil && agg.Stats.HashmapStats.Shuffle {
		if _, isDeferred := deferred[agg.Stats.HashmapStats.ShuffleColIdx]; isDeferred {
			return
		}
	}

	// The group list without the deferred columns; references to them move
	// to the second scan of D.
	newPos := make([]int32, len(agg.GroupBy))
	groupBy := make([]*plan.Expr, 0, len(agg.GroupBy)-len(deferred))
	var groupingFlag []bool
	for i, expr := range agg.GroupBy {
		if _, isDeferred := deferred[int32(i)]; isDeferred {
			newPos[i] = -1
			continue
		}
		newPos[i] = int32(len(groupBy))
		groupBy = append(groupBy, expr)
		if len(agg.GroupingFlag) == len(agg.GroupBy) {
			groupingFlag = append(groupingFlag, agg.GroupingFlag[i])
		}
	}

	fetchTag := builder.genNewBindTag()
	fetch := lateGroupFetchScan(scan, fetchTag)

	pkType := agg.GroupBy[pkPos].Typ
	pkCol := agg.GroupBy[pkPos].GetCol()
	cond, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*plan.Expr{
		{Typ: pkType, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: fetchTag, ColPos: pkCol.ColPos, Name: pkCol.Name}}},
		{Typ: pkType, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: groupTag, ColPos: newPos[pkPos], Name: pkCol.Name}}},
	})
	if err != nil {
		return
	}

	// The exact filter of LIMIT keys is the last condition: without it the
	// second scan reads the whole table. The scan and the join are appended to
	// try it, and taken back when it cannot be made, before anything of main's
	// plan has changed.
	nodeCount := len(builder.qry.Nodes)
	builder.registerGroupFetchScan(scan, fetch)
	fetchID := builder.appendNode(fetch, builder.ctxByNode[scanID])
	joinID := builder.appendNode(&plan.Node{
		NodeType: plan.Node_JOIN,
		JoinType: plan.Node_INNER,
		Children: []int32{fetchID, sortID},
		OnList:   []*plan.Expr{cond},
	}, builder.ctxByNode[sortID])
	builder.generateNodeRuntimeFilter(joinID, float64(limit))
	if len(builder.qry.Nodes[joinID].RuntimeFilterBuildList) != 1 ||
		len(builder.qry.Nodes[fetchID].RuntimeFilterProbeList) != 1 {
		builder.qry.Nodes = builder.qry.Nodes[:nodeCount]
		builder.ctxByNode = builder.ctxByNode[:nodeCount]
		delete(builder.tag2NodeID, fetchTag)
		delete(builder.tag2Table, fetchTag)
		delete(builder.scanTableAliasByTag, fetchTag)
		for i := range fetch.TableDef.Cols {
			delete(builder.nameByColRef, [2]int32{fetchTag, int32(i)})
		}
		return
	}

	// Commit: shorten the group list and point every reference above the
	// aggregate at the new group positions or at the second scan.
	replace := make(map[[2]int32]*plan.Expr, len(agg.GroupBy))
	names := make([]string, len(agg.GroupBy))
	for i, expr := range agg.GroupBy {
		key := [2]int32{groupTag, int32(i)}
		names[i] = builder.nameByColRef[key]
		delete(builder.nameByColRef, key)
		if newPos[i] < 0 {
			col := expr.GetCol()
			replace[key] = plan.NewColExpr(expr.Typ, fetchTag, col.ColPos, col.Name)
		} else if newPos[i] != int32(i) {
			replace[key] = plan.NewColExpr(expr.Typ, groupTag, newPos[i], names[i])
		}
	}
	for i, name := range names {
		if newPos[i] >= 0 {
			builder.nameByColRef[[2]int32{groupTag, newPos[i]}] = name
		}
	}
	agg.GroupBy = groupBy
	agg.GroupingFlag = groupingFlag
	if len(agg.GroupByHashKey) > 0 {
		hashKey := make([]int32, 0, len(agg.GroupByHashKey))
		for _, pos := range agg.GroupByHashKey {
			if newPos[pos] >= 0 {
				hashKey = append(hashKey, newPos[pos])
			}
		}
		if len(hashKey) == len(groupBy) {
			hashKey = nil
		}
		agg.GroupByHashKey = hashKey
	}
	if agg.Stats != nil && agg.Stats.HashmapStats != nil && agg.Stats.HashmapStats.Shuffle {
		agg.Stats.HashmapStats.ShuffleColIdx = newPos[agg.Stats.HashmapStats.ShuffleColIdx]
	}
	replaceColumnsForExprList(agg.FilterList, replace)
	for _, o := range sortNode.OrderBy {
		o.Expr = replaceColumnsForExpr(o.Expr, replace)
	}
	replaceColumnsForExprList(project.ProjectList, replace)

	upperID := builder.appendSortNode(builder.ctxByNode[sortID], joinID, DeepCopyOrderBySpecList(sortNode.OrderBy))
	project.Children[0] = upperID
}

func lateGroupFetchScan(scan *plan.Node, fetchTag int32) *plan.Node {
	fetch := DeepCopyNode(scan)
	fetch.BindingTags = []int32{fetchTag}
	fetch.Children = nil
	fetch.FilterList = nil
	fetch.BlockFilterList = nil
	fetch.RuntimeFilterProbeList = nil
	fetch.RuntimeFilterBuildList = nil
	fetch.Limit, fetch.Offset = nil, nil
	fetch.ProjectList = nil
	fetch.SendMsgList, fetch.RecvMsgList = nil, nil
	// Its columns stand for group outputs: result metadata does not trace them
	// to the table, as it does not trace a group output.
	fetch.LateGroupFetch = true
	return fetch
}

func (builder *QueryBuilder) registerGroupFetchScan(scan, fetch *plan.Node) {
	fetchTag := fetch.BindingTags[0]
	// The second scan is named as the first, alias included.
	scanTag := scan.BindingTags[0]
	builder.inheritScanTableAlias(scanTag, fetchTag)
	builder.tag2Table[fetchTag] = fetch.TableDef
	for i := range fetch.TableDef.Cols {
		if name, ok := builder.nameByColRef[[2]int32{scanTag, int32(i)}]; ok {
			builder.nameByColRef[[2]int32{fetchTag, int32(i)}] = name
		}
	}
}

// lateGroupFetchAggIsPlain accepts a hash aggregate without grouping sets,
// rollup or other options that give group positions a meaning.
func lateGroupFetchAggIsPlain(agg *plan.Node) bool {
	if agg.NodeType != plan.Node_AGG || len(agg.Children) != 1 || len(agg.BindingTags) < 2 ||
		len(agg.GroupBy) == 0 || agg.ExtraOptions != "" || agg.RollupFilter ||
		len(agg.PhysicalEqualityKeyList) > 0 || hasInactiveGroupingColumn(agg.GroupingFlag) {
		return false
	}
	for _, flag := range agg.GroupingFlag {
		if !flag {
			return false
		}
	}
	return true
}

// lateGroupFetchTable finds, in group-list order, the first table whose
// complete single-column primary key is a group column, together with the
// other group columns of that table, when they are wide enough to defer.
func (builder *QueryBuilder) lateGroupFetchTable(agg *plan.Node) (scanID int32, pkPos int32, deferred map[int32]struct{}, ok bool) {
	for i, expr := range agg.GroupBy {
		col := expr.GetCol()
		if col == nil {
			continue
		}
		id, found := builder.tag2NodeID[col.RelPos]
		if !found {
			continue
		}
		scan := builder.qry.Nodes[id]
		if scan.NodeType != plan.Node_TABLE_SCAN || scan.TableDef == nil {
			continue
		}
		pkCols, pkOK := sqlEqualityCompatiblePrimaryKeyColumnPositions(builder.tag2Table[col.RelPos])
		if !pkOK || len(pkCols) != 1 || pkCols[0] != col.ColPos ||
			!builder.lateGroupFetchDirectColumn(expr) {
			continue
		}
		deferred = make(map[int32]struct{})
		var types []plan.Type
		for j, other := range agg.GroupBy {
			oc := other.GetCol()
			if j == i || oc == nil || oc.RelPos != col.RelPos || oc.ColPos == col.ColPos ||
				!builder.lateGroupFetchColumnKeepsType(other) {
				continue
			}
			deferred[int32(j)] = struct{}{}
			types = append(types, other.Typ)
		}
		if len(deferred) == 0 {
			return 0, 0, nil, false
		}
		if size, sized := MaterializedDeclaredRowSize(types); sized && size < lateGroupFetchMinDeferredBytes {
			return 0, 0, nil, false
		}
		return id, int32(i), deferred, true
	}
	return 0, 0, nil, false
}

// lateGroupFetchDirectColumn requires the group expression to be the table's
// own column in its declared type.
func (builder *QueryBuilder) lateGroupFetchDirectColumn(expr *plan.Expr) bool {
	col := expr.GetCol()
	tableDef := builder.tag2Table[col.RelPos]
	return tableDef != nil && col.ColPos >= 0 && int(col.ColPos) < len(tableDef.Cols) &&
		tableDef.Cols[col.ColPos] != nil &&
		sqlEqualityJoinUsesOneIdentityDomain(expr.Typ, tableDef.Cols[col.ColPos].Typ)
}

// lateGroupFetchColumnKeepsType requires a deferred group expression to be the
// table's own column with the column's type, so the fetched column can stand
// in for the group output. Deferred columns are never compared, so their
// equality domain does not matter.
func (builder *QueryBuilder) lateGroupFetchColumnKeepsType(expr *plan.Expr) bool {
	col := expr.GetCol()
	tableDef := builder.tag2Table[col.RelPos]
	if tableDef == nil || col.ColPos < 0 || int(col.ColPos) >= len(tableDef.Cols) || tableDef.Cols[col.ColPos] == nil {
		return false
	}
	typ := tableDef.Cols[col.ColPos].Typ
	return expr.Typ.Id == typ.Id && expr.Typ.Width == typ.Width && expr.Typ.Scale == typ.Scale
}

// lateGroupFetchScanIsPlain accepts an ordinary table that main reads whole:
// no filter of any kind, no lock, no index or vector role, not partitioned.
func (builder *QueryBuilder) lateGroupFetchScanIsPlain(scanID int32) bool {
	scan := builder.qry.Nodes[scanID]
	def := scan.TableDef
	return len(scan.BindingTags) == 1 && def != nil && scan.ObjRef != nil && !scan.LateGroupFetch &&
		def.TableType == catalog.SystemOrdinaryRel && def.Partition == nil &&
		len(scan.FilterList) == 0 && len(scan.BlockFilterList) == 0 &&
		len(scan.RuntimeFilterProbeList) == 0 && scan.Limit == nil && scan.Offset == nil &&
		len(scan.AggList) == 0 && len(scan.OrderBy) == 0 && scan.IndexReaderParam == nil &&
		!scan.IndexScanInfo.IsIndexScan && scan.IndexSearchScan == nil &&
		!builder.isScanProtected(scanID) && !builder.isVectorRowFetchScan(scanID)
}

// lateGroupFetchColumnsUnusedBelow checks that the deferred columns reach the
// aggregate only as group columns: only inner joins lie between the scan and
// the aggregate, nothing below the aggregate reads them, and neither HAVING
// nor the sort keys use the group outputs they become.
func (builder *QueryBuilder) lateGroupFetchColumnsUnusedBelow(agg, sortNode *plan.Node, scanID, groupTag int32, deferred map[int32]struct{}) bool {
	above := make(map[[2]int32]int)
	increaseRefCntForExprList(agg.FilterList, 1, above)
	for _, o := range sortNode.OrderBy {
		increaseRefCnt(o.Expr, 1, above)
	}
	for pos := range deferred {
		if above[[2]int32{groupTag, pos}] > 0 {
			return false
		}
	}
	return builder.groupLabelsUnusedBelow(agg, scanID, deferred)
}

func (builder *QueryBuilder) groupLabelsUnusedBelow(agg *plan.Node, scanID int32, deferred map[int32]struct{}) bool {
	if !builder.lateGroupFetchInnerPath(agg.Children[0], scanID) {
		return false
	}
	scanTag := builder.qry.Nodes[scanID].BindingTags[0]
	cols := make(map[[2]int32]int)
	for pos := range deferred {
		cols[[2]int32{scanTag, agg.GroupBy[pos].GetCol().ColPos}] = 0
	}
	reads := make(map[[2]int32]int)
	builder.lateGroupFetchCountBelow(agg.Children[0], scanID, reads)
	increaseRefCntForExprList(agg.AggList, 1, reads)
	for key := range cols {
		if reads[key] > 0 {
			return false
		}
	}
	// A deferred column listed twice in the group list stays decided by the
	// key, but the same column of D under another group position that is not
	// deferred would still read it below.
	for i, expr := range agg.GroupBy {
		if _, isDeferred := deferred[int32(i)]; isDeferred {
			continue
		}
		if col := expr.GetCol(); col != nil {
			if _, read := cols[[2]int32{col.RelPos, col.ColPos}]; read {
				return false
			}
		} else {
			counts := make(map[[2]int32]int)
			increaseRefCnt(expr, 1, counts)
			for key := range cols {
				if counts[key] > 0 {
					return false
				}
			}
		}
	}
	return true
}

// lateGroupFetchInnerPath reports whether the scan is reached from nodeID
// through plain inner joins only.
func (builder *QueryBuilder) lateGroupFetchInnerPath(nodeID, scanID int32) bool {
	if nodeID == scanID {
		return true
	}
	node := builder.qry.Nodes[nodeID]
	if node.NodeType != plan.Node_JOIN || node.JoinType != plan.Node_INNER || len(node.Children) != 2 ||
		len(node.DedupKeyExprs) > 0 || node.DedupJoinCtx != nil {
		return false
	}
	for _, childID := range node.Children {
		if builder.lateGroupFetchContains(childID, scanID) {
			return builder.lateGroupFetchInnerPath(childID, scanID)
		}
	}
	return false
}

func (builder *QueryBuilder) lateGroupFetchContains(nodeID, scanID int32) bool {
	if nodeID == scanID {
		return true
	}
	for _, childID := range builder.qry.Nodes[nodeID].Children {
		if builder.lateGroupFetchContains(childID, scanID) {
			return true
		}
	}
	return false
}

// lateGroupFetchCountBelow counts the column references of every node below
// the aggregate except the scan's own.
func (builder *QueryBuilder) lateGroupFetchCountBelow(nodeID, scanID int32, reads map[[2]int32]int) {
	node := builder.qry.Nodes[nodeID]
	if nodeID != scanID {
		countNodeColRefs(node, reads)
	}
	for _, childID := range node.Children {
		builder.lateGroupFetchCountBelow(childID, scanID, reads)
	}
}
