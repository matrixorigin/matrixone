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
package plan

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
)

// minRecursiveLookupRows is the smallest table worth looking keys up in. A
// lookup opens a reader, about a millisecond; hashing this many rows once
// costs about as much.
const minRecursiveLookupRows = 100_000

// maxRecursiveLookupFraction is the part of a table, as 1/n of its rows, from
// which a round does not look its keys up but reads the whole table. It is the
// hashedFraction of lookupjoin.
const maxRecursiveLookupFraction = 8

// RecursiveLookup describes a join of a recursive CTE's previous round with a
// table whose scan can be restricted to the keys of that round.
type RecursiveLookup struct {
	// ProbeKey is the key over the recursive side's output.
	ProbeKey *plan.Expr
	// TableKey is the key column in the scan's TableDef.Cols.
	TableKey *plan.Expr
	// NotOnPk tells that TableKey is not the complete primary key.
	NotOnPk bool
	// NonLeading requires a tight budget on candidate blocks and probe rows.
	NonLeading bool
	// MatchPrefix selects a packed secondary key by its first component.
	MatchPrefix bool
}

// FindRecursiveLookup returns how the rounds of join can look up its right
// child. The plan must have its final column positions. The caller proves that
// the left child is the recursive side.
func FindRecursiveLookup(ctx context.Context, service string, nodes []*plan.Node, join *plan.Node) (RecursiveLookup, bool) {
	if join.NodeType != plan.Node_JOIN || join.JoinType != plan.Node_INNER || join.IsRightJoin ||
		len(join.RuntimeFilterBuildList) != 0 || len(join.Children) != 2 ||
		join.Stats != nil && join.Stats.HashmapStats != nil && join.Stats.HashmapStats.Shuffle {
		return RecursiveLookup{}, false
	}
	scan := nodes[join.Children[1]]
	if !canLookUpScan(scan) {
		return RecursiveLookup{}, false
	}
	// A lookup evaluates the scan's and the join's expressions on fewer rows,
	// so none of them may fail or have a side effect.
	if !areTruncationSafePredicates(scan.FilterList) {
		return RecursiveLookup{}, false
	}
	for _, expr := range scan.ProjectList {
		if !isTruncationSafeRowExpr(expr) {
			return RecursiveLookup{}, false
		}
	}
	for _, cond := range join.OnList {
		if !isTruncationSafePredicateExpr(cond) {
			return RecursiveLookup{}, false
		}
	}
	for _, cond := range join.OnList {
		if lookup, ok := recursiveLookupKey(ctx, service, scan, cond, len(join.OnList) == 1); ok {
			// Low fanout favors a long chain. Delaying the ordinary build
			// until its first probe loses parallelism even with zero reads.
			// A unique covering index instead has an exact point lookup.
			index := scan.IndexScanInfo
			if lookup.NonLeading && (index.IndexTableName == "" || !index.IsUnique) {
				probes := nodes[join.Children[0]].GetStats().GetOutcnt()
				if !(probes > 0 && join.GetStats().GetOutcnt() >= 2*probes) {
					return RecursiveLookup{}, false
				}
				// Packed prefixes can span several blocks per probe. Leave
				// room for four blocks per attempt under the 1/8 cap.
				if index.IndexTableName != "" && scan.Stats.TableCnt < 1<<20 {
					return RecursiveLookup{}, false
				}
			}
			return lookup, true
		}
	}
	return RecursiveLookup{}, false
}

func canLookUpScan(scan *plan.Node) bool {
	return !scan.IndexScanInfo.IsIndexScan && scan.NodeType == plan.Node_TABLE_SCAN && scan.TableDef != nil && scan.ObjRef != nil &&
		scan.Stats != nil && scan.Stats.TableCnt >= minRecursiveLookupRows &&
		!features.IsPartitioned(scan.TableDef.FeatureFlag) &&
		scan.Limit == nil && scan.Offset == nil && len(scan.OrderBy) == 0 && len(scan.AggList) == 0 &&
		len(scan.RuntimeFilterProbeList) == 0 && len(scan.RecvMsgList) == 0 && len(scan.SendMsgList) == 0 &&
		scan.IndexReaderParam == nil
}

// recursiveLookupKey matches cond as recursive key = table column. A leading
// key is always preferred. Only a single equality may use an unsorted column.
func recursiveLookupKey(ctx context.Context, service string, scan *plan.Node, cond *plan.Expr, single bool) (RecursiveLookup, bool) {
	fn := cond.GetF()
	if fn == nil || fn.Func.GetObjName() != "=" || len(fn.Args) != 2 {
		return RecursiveLookup{}, false
	}
	probe, build := fn.Args[0], fn.Args[1]
	if isJoinSideExpr(probe, 1) && isJoinSideExpr(build, 0) {
		probe, build = build, probe
	}
	if !isJoinSideExpr(probe, 0) || build.GetCol() == nil || build.GetCol().RelPos != 1 {
		return RecursiveLookup{}, false
	}
	pos := build.GetCol().ColPos
	if pos < 0 || int(pos) >= len(scan.ProjectList) {
		return RecursiveLookup{}, false
	}
	column := scan.ProjectList[pos].GetCol()
	if column == nil || column.ColPos < 0 || int(column.ColPos) >= len(scan.TableDef.Cols) {
		return RecursiveLookup{}, false
	}
	col := scan.TableDef.Cols[column.ColPos]
	nonLeading := util.GetSortOrder(scan.TableDef, column.ColPos) != 0
	if nonLeading && (!single || probe.GetCol() == nil || !canFilterRecursiveScan(scan)) {
		return RecursiveLookup{}, false
	}
	if col.Typ.PadSpace || probe.Typ.PadSpace || col.Typ.CollationVersion != 0 || probe.Typ.CollationVersion != 0 {
		return RecursiveLookup{}, false
	}
	encoding, ok := exactRuntimeFilterPlanEncoding(exactFilterEnv{ctx: ctx, service: service},
		makeTypeByPlan2Type(col.Typ), makeTypeByPlan2Expr(probe), false)
	if !ok || encoding != keycodec.ExactRuntimeFilterRaw {
		return RecursiveLookup{}, false
	}
	return RecursiveLookup{
		ProbeKey:   DeepCopyExpr(probe),
		TableKey:   &plan.Expr{Typ: col.Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: column.ColPos, Name: col.Name}}},
		NonLeading: nonLeading,
		NotOnPk:    nonLeading || scan.TableDef.Pkey == nil || col.Name != scan.TableDef.Pkey.PkeyColName,
	}, true
}

// Without a leading key, pruning depends on the actual values in the block
// zone maps. Try it only on a large, narrow scan of integer columns. At this
// point TableDef contains just the columns that the scan reads.
func canFilterRecursiveScan(scan *plan.Node) bool {
	if scan.ScanSnapshot.GetTS() != nil || scan.Stats.BlockNum < 32 || len(scan.TableDef.Cols) > 2 || len(scan.FilterList) != 0 || scan.SampleFunc != nil {
		return false
	}
	for _, col := range scan.TableDef.Cols {
		if !types.T(col.Typ.Id).IsInteger() {
			return false
		}
	}
	return true
}

// isJoinSideExpr reports whether expr is a column of one join input, or a cast
// of one.
func isJoinSideExpr(expr *plan.Expr, side int32) bool {
	if fn := expr.GetF(); fn != nil && fn.Func.GetObjName() == "cast" && len(fn.Args) == 2 {
		expr = fn.Args[0]
	}
	col := expr.GetCol()
	return col != nil && col.RelPos == side
}

// Record an optional covering index for filtered rounds. Keep IsIndexScan
// false and the original scan and join expressions intact: a large round
// should build on the base columns without decoding every index key.
func (builder *QueryBuilder) considerRecursiveIndex(join *plan.Node, refs map[[2]int32]int) {
	if len(builder.recursiveCTEOwners) == 0 {
		return
	}
	scan := builder.qry.Nodes[join.Children[1]]
	if len(scan.GetTableDef().GetIndexes()) == 0 || join.JoinType != plan.Node_INNER || join.IsRightJoin || len(join.OnList) != 1 ||
		!canLookUpScan(scan) || len(scan.BindingTags) != 1 || len(scan.FilterList) != 0 || scan.SampleFunc != nil ||
		scan.TableDef.Pkey == nil || len(scan.TableDef.Pkey.Names) != 1 || len(join.RuntimeFilterBuildList) != 0 ||
		join.Stats != nil && join.Stats.HashmapStats != nil && join.Stats.HashmapStats.Shuffle ||
		scan.QueryPublicationRef != 0 || scan.ObjRef.PubInfo != nil || scan.TableDef.IsTemporary || scan.ScanSnapshot.GetTS() != nil || builder.qry.StmtType != plan.Query_SELECT || builder.isForUpdate ||
		builder.isScanProtected(scan.NodeId) || builder.isVectorRowFetchScan(scan.NodeId) || !builder.hasRecursiveScan(builder.qry.Nodes[join.Children[0]]) {
		return
	}
	ok, left, right := checkStrictJoinPred(join.OnList[0])
	if !ok || left.RelPos == right.RelPos {
		return
	}
	if left.RelPos == scan.BindingTags[0] {
		right = left
	}
	if right.RelPos != scan.BindingTags[0] || right.ColPos < 0 || int(right.ColPos) >= len(scan.TableDef.Cols) ||
		util.GetSortOrder(scan.TableDef, right.ColPos) == 0 {
		return
	}
	args := join.OnList[0].GetF().Args
	if !types.T(args[0].Typ.Id).IsInteger() || args[0].Typ.Id != args[1].Typ.Id {
		return
	}
	indexes := builder.filterRegularIndexesByScanHints(scan, scan.TableDef.Indexes)
	for _, idx := range builder.filterRegularIndexesByJoinHints(scan, indexes) {
		visible, _ := catalog.GetIndexVisibility(idx)
		if !visible || !usableRegularHintIndex(idx) || indexUnsafeForRead(idx, scan.TableDef) ||
			!hintedIndexContainsQualifyingRows(idx, scan) || !indexCoversScan(idx, scan, refs) || !indexLeadingColumnsMatch(idx, scan.TableDef, []int32{right.ColPos}) ||
			(idx.Unique && len(idx.Parts) != 1) ||
			(!idx.Unique && (len(idx.Parts) != 2 || catalog.ResolveAlias(idx.Parts[1]) != scan.TableDef.Pkey.PkeyColName)) {
			continue
		}

		scan.IndexScanInfo = plan.IndexScanInfo{
			IndexName: idx.IndexName, IndexTableName: idx.IndexTableName,
			BelongToTable: scan.TableDef.Name, IsUnique: idx.Unique, Parts: idx.Parts,
		}
		return
	}
}

// CoveringScan projects the same integers as the original scan. The
// non-unique index stores SERIAL_FULL(value, primary key). SERIAL of
// a non-NULL integer selects its prefix, then the unchanged hash join
// checks the original equality and preserves multiplicities.
func (l *RecursiveLookup) CoveringScan(ctx context.Context, base *plan.Node, hidden *plan.TableDef) *plan.Node {
	info := base.IndexScanInfo
	if !l.NonLeading || info.IndexTableName == "" || len(info.Parts) == 0 || info.Parts[0] != l.TableKey.GetCol().Name ||
		hidden == nil || hidden.Name != info.IndexTableName || len(hidden.Cols) < 2 ||
		hidden.Cols[0].Name != catalog.IndexTableIndexColName || hidden.Cols[1].Name != catalog.IndexTablePrimaryColName {
		return nil
	}
	// The base scan admits at most two integers (8 bytes each). A packed
	// index also embeds the primary key, even after projection drops it.
	// Apply the same per-component limit before opening either index reader.
	pk := hidden.Cols[1].Typ
	pkType := types.T(pk.Id)
	shortBinary := (pkType == types.T_binary || pkType == types.T_varbinary) &&
		pk.Width > 0 && int(pk.Width) <= types.T_int64.TypeLen()
	if !types.T(l.TableKey.Typ.Id).IsInteger() || (!pkType.IsInteger() && !shortBinary) {
		return nil
	}
	key := GetColExpr(hidden.Cols[0].Typ, 0, 0)
	key.GetCol().Name = catalog.IndexTableIndexColName
	value, probe := key, l.ProbeKey
	if info.IsUnique {
		if key.Typ.Id != l.TableKey.Typ.Id {
			return nil
		}
	} else {
		var err error
		value, err = MakeSerialExtractExpr(ctx, DeepCopyExpr(key), l.TableKey.Typ, 0)
		if err != nil {
			return nil
		}
		probe, err = BindFuncExprImplByPlanExpr(ctx, "serial", []*plan.Expr{DeepCopyExpr(probe)})
		if err != nil {
			return nil
		}
	}
	projection := make([]*plan.Expr, len(base.ProjectList))
	for i, expr := range base.ProjectList {
		col := expr.GetCol()
		if col == nil || col.ColPos < 0 || int(col.ColPos) >= len(base.TableDef.Cols) {
			return nil
		}
		switch base.TableDef.Cols[col.ColPos].Name {
		case info.Parts[0]:
			projection[i] = value
		case base.TableDef.Pkey.PkeyColName:
			projection[i] = GetColExpr(hidden.Cols[1].Typ, 0, 1)
		default:
			return nil
		}
		if projection[i].Typ.Id != expr.Typ.Id {
			return nil
		}
	}
	l.ProbeKey, l.TableKey = probe, key
	l.MatchPrefix, l.NotOnPk = !info.IsUnique, !info.IsUnique
	info.IsIndexScan = true
	return &plan.Node{
		NodeType: plan.Node_TABLE_SCAN, NodeId: base.NodeId, Stats: base.Stats,
		ObjRef:      &plan.ObjectRef{SchemaName: base.ObjRef.SchemaName, ObjName: hidden.Name, Obj: int64(hidden.TblId)},
		TableDef:    &plan.TableDef{Name: hidden.Name, TblId: hidden.TblId, Cols: hidden.Cols[:2], Pkey: hidden.Pkey},
		ProjectList: projection, IndexScanInfo: info,
	}
}
