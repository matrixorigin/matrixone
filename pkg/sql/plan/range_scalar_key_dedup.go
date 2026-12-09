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
	"math"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// Wait until binding finishes so subsequent scalar binding continues to see
// the original occurrence-preserving aggregate and its row identity. Admit
// only a single unfiltered SELECT spine; a consumer cannot restrict the
// demand on the additional copy of the scan.
func (builder *QueryBuilder) deduplicateRangeScalarKeys() {
	if len(builder.rangeScalarDedupCandidates) == 0 || len(builder.qry.Steps) != 1 ||
		builder.qry.StmtType != plan.Query_SELECT {
		return
	}
	for id := builder.qry.Steps[0]; ; {
		node := builder.qry.Nodes[id]
		if (node.NodeType != plan.Node_PROJECT && node.NodeType != plan.Node_AGG) ||
			len(node.Children) != 1 || len(node.SourceStep) != 0 || len(node.FilterList) != 0 ||
			len(node.OrderBy) != 0 || node.Limit != nil || node.Offset != nil || node.RankOption != nil {
			return
		}
		if slices.Contains(builder.rangeScalarDedupCandidates, id) {
			builder.deduplicateRangeScalarAggregate(node)
			return
		}
		id = node.Children[0]
	}
}

func (builder *QueryBuilder) deduplicateRangeScalarAggregate(agg *plan.Node) {
	join := builder.qry.Nodes[agg.Children[0]]
	if len(agg.BindingTags) != 2 || len(agg.AggList) != 1 || len(builder.scalarReaggAliases[agg.NodeId]) != 0 ||
		join.NodeType != plan.Node_JOIN || join.JoinType != plan.Node_LEFT || len(join.Children) != 2 {
		return
	}
	outer, inner := builder.qry.Nodes[join.Children[0]], builder.qry.Nodes[join.Children[1]]
	if !rangeScalarDedupScan(outer) || !rangeScalarDedupScan(inner) || outer.BindingTags[0] != agg.BindingTags[0] {
		return
	}
	outerPK, outerUnique := sqlEqualityCompatiblePrimaryKeyColumnPositions(outer.TableDef)
	innerPK, innerUnique := sqlEqualityCompatiblePrimaryKeyColumnPositions(inner.TableDef)
	if !outerUnique || !innerUnique || len(outerPK) != 1 || len(innerPK) != 1 {
		return
	}
	outerTag, innerTag := outer.BindingTags[0], inner.BindingTags[0]
	outerIDType, innerKeyType := outer.TableDef.Cols[outerPK[0]].Typ, inner.TableDef.Cols[innerPK[0]].Typ
	if !rangeScalarInt64Key(outerIDType) || !rangeScalarInt64Key(innerKeyType) {
		return
	}

	preds := splitPlanConjunctions(join.OnList)
	key, width, ok := rangeScalarDedupBounds(preds, outerTag, innerTag, innerPK[0])
	if !ok || key < 0 || int(key) >= len(outer.TableDef.Cols) || key == outerPK[0] {
		return
	}
	keyType := outer.TableDef.Cols[key].Typ
	// The proper half-open range has at most width rows because its inner
	// key is unique. With width <= MaxInt32, every partial sum of BIGINT
	// inputs fits DECIMAL(38,0), regardless of accumulation order.
	if !rangeScalarInt64Key(keyType) || !rangeScalarDedupSum(agg.AggList[0], innerTag) {
		return
	}
	maxSafe := int64(math.MaxInt64) - width
	if !builder.rangeScalarDedupPays(outer, inner, key, maxSafe) {
		return
	}

	ctx := builder.ctxByNode[agg.NodeId]
	scan := DeepCopyNode(outer)
	builder.rebindScanNode(scan)
	scanTag := scan.BindingTags[0]
	domainTag, summaryTag := builder.genNewBindTag(), builder.genNewBindTag()
	scanKey := GetColExpr(keyType, scanTag, key)
	outerKey := GetColExpr(keyType, outerTag, key)
	scanOccurrence := builder.rangeScalarOccurrence(scanKey, GetColExpr(outerIDType, scanTag, outerPK[0]), maxSafe)
	outerOccurrence := builder.rangeScalarOccurrence(outerKey, GetColExpr(outerIDType, outerTag, outerPK[0]), maxSafe)
	if scanOccurrence == nil || outerOccurrence == nil {
		return
	}
	groups := []*plan.Expr{GetColExpr(keyType, domainTag, 0), GetColExpr(outerIDType, domainTag, 1)}
	keyEq, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*plan.Expr{
		outerKey, GetColExpr(keyType, summaryTag, 0),
	})
	if err != nil {
		return
	}
	occurrenceEq, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*plan.Expr{
		outerOccurrence, GetColExpr(outerIDType, summaryTag, 1),
	})
	if err != nil {
		return
	}

	domain := builder.appendNode(&plan.Node{
		NodeType: plan.Node_AGG, Children: []int32{builder.appendNode(scan, ctx)},
		GroupBy: []*plan.Expr{scanKey, scanOccurrence}, BindingTags: []int32{domainTag, builder.genNewBindTag()}, SpillMem: builder.aggSpillMem,
	}, ctx)
	rangeJoin := DeepCopyNode(join)
	rangeJoin.Children[0] = domain
	for _, pred := range rangeJoin.OnList {
		_ = plan.VisitExprTree(pred, func(e *plan.Expr) error {
			if col := e.GetCol(); col != nil && col.RelPos == outerTag {
				col.RelPos, col.ColPos = domainTag, 0
			}
			return nil
		})
	}
	summary := builder.appendNode(&plan.Node{
		NodeType: plan.Node_AGG, Children: []int32{builder.appendNode(rangeJoin, ctx)},
		GroupBy: groups, AggList: agg.AggList, BindingTags: []int32{summaryTag, agg.BindingTags[1]},
		SpillMem: builder.aggSpillMem,
	}, ctx)
	// Keep the outer scan's original tag and the aggregate's result tag.
	// The original aggregate used to masquerade as the outer scan's tag.
	builder.qry.Nodes[agg.NodeId] = &plan.Node{
		NodeId: agg.NodeId, NodeType: plan.Node_JOIN, JoinType: plan.Node_LEFT,
		Children: []int32{outer.NodeId, summary}, OnList: []*plan.Expr{keyEq, occurrenceEq},
		ViewPath: agg.ViewPath, SpillMem: builder.joinSpillMem,
	}
	if builder.tag2NodeID[outerTag] == agg.NodeId {
		builder.tag2NodeID[outerTag] = outer.NodeId
	}
	delete(builder.scalarReaggAliases, agg.NodeId)
}

func rangeScalarDedupScan(n *plan.Node) bool {
	return n.NodeType == plan.Node_TABLE_SCAN && n.ObjRef != nil && n.TableDef != nil &&
		(n.TableDef.TableType == "" || n.TableDef.TableType == catalog.SystemOrdinaryRel) &&
		n.TableDef.Partition == nil && !IsSnapshotValid(n.ScanSnapshot) &&
		len(n.BindingTags) == 1 && len(n.Children) == 0 && len(n.SourceStep) == 0 &&
		len(n.FilterList) == 0 && len(n.BlockFilterList) == 0 && n.Limit == nil && n.Offset == nil
}

func rangeScalarInt64Key(typ plan.Type) bool {
	return typ.Id == int32(types.T_int64) && typ.NotNullable
}

func rangeScalarDedupBounds(preds []*plan.Expr, outerTag, innerTag, innerPos int32) (key int32, width int64, ok bool) {
	if len(preds) != 2 {
		return 0, 0, false
	}
	var lower, upper *plan.Expr
	for _, p := range preds {
		f := p.GetF()
		if f == nil || f.Func == nil || len(f.Args) != 2 || f.Args[0].Typ.Id != int32(types.T_int64) ||
			f.Args[1].Typ.Id != int32(types.T_int64) {
			return 0, 0, false
		}
		inner := f.Args[0].GetCol()
		if inner == nil || inner.RelPos != innerTag || inner.ColPos != innerPos {
			return 0, 0, false
		}
		fid, _ := function.DecodeOverloadID(f.Func.Obj)
		switch fid {
		case function.GREAT_EQUAL:
			lower = f.Args[1]
		case function.LESS_THAN:
			upper = f.Args[1]
		default:
			return 0, 0, false
		}
	}
	if lower == nil || upper == nil {
		return 0, 0, false
	}
	col, plus := lower.GetCol(), upper.GetF()
	if col == nil || col.RelPos != outerTag || plus == nil || plus.Func == nil || len(plus.Args) != 2 ||
		plus.Args[0].Typ.Id != int32(types.T_int64) || plus.Args[1].Typ.Id != int32(types.T_int64) {
		return 0, 0, false
	}
	id, _ := function.DecodeOverloadID(plus.Func.Obj)
	addend, lit := plus.Args[0].GetCol(), plus.Args[1].GetLit()
	if id != function.PLUS || addend == nil || addend.RelPos != outerTag || addend.ColPos != col.ColPos ||
		lit == nil || lit.Isnull || lit.Src != nil || plus.Args[1].GetPreparedNumeric() != nil {
		return 0, 0, false
	}
	width = lit.GetI64Val()
	return col.ColPos, width, width > 0 && width <= math.MaxInt32
}

func rangeScalarDedupSum(agg *plan.Expr, innerTag int32) bool {
	f := agg.GetF()
	if f == nil || f.Func == nil || len(f.Args) != 1 || agg.Typ.Id != int32(types.T_decimal128) ||
		agg.Typ.Scale != 0 || agg.Typ.Width < 29 {
		return false
	}
	id, _ := function.DecodeOverloadID(f.Func.Obj & function.DistinctMask)
	if id != function.SUM || f.Func.Obj&function.DistinctMask != f.Func.Obj {
		return false
	}
	// The legacy rewrite wraps the original argument in an unmatched-row
	// mask. Reuse that mask verbatim; admit only its raw BIGINT column arm.
	mask := f.Args[0].GetF()
	if mask == nil || len(mask.Args) != 3 || mask.Args[2].Typ.Id != int32(types.T_int64) {
		return false
	}
	col := mask.Args[2].GetCol()
	return col != nil && col.RelPos == innerTag
}

func (builder *QueryBuilder) rangeScalarOccurrence(key, id *plan.Expr, maxSafe int64) *plan.Expr {
	unsafe, err := BindFuncExprImplByPlanExpr(builder.GetContext(), ">", []*plan.Expr{
		DeepCopyExpr(key), makePlan2Int64ConstExprWithType(maxSafe),
	})
	if err != nil {
		return nil
	}
	// Preserve every occurrence for keys that can raise overflow. On the
	// safe keys, the constant cannot collide with another key's identity
	// because the correlation key is also part of DISTINCT and join-back.
	expr, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "case", []*plan.Expr{
		unsafe, id, makePlan2Int64ConstExprWithType(0),
	})
	if err != nil || expr.Typ.Id != int32(types.T_int64) {
		return nil
	}
	expr.Typ.NotNullable = true
	return expr
}

func (builder *QueryBuilder) rangeScalarDedupPays(outer, inner *plan.Node, key int32, maxSafe int64) bool {
	// This rule runs before the optimizer refreshes scan estimates. Read
	// the same table-version statistics used by ordinary scan costing
	// rather than taking the placeholder cardinalities from the binder.
	stats, err := statsForTableDef(builder.compCtx, outer.ObjRef, outer.TableDef, outer.ScanSnapshot)
	if err != nil || !StatsInfoUsableForCache(stats) || !finitePositive(stats.TableCnt) {
		return false
	}
	name := outer.TableDef.Cols[key].Name
	ndv, high := stats.NdvMap[name], stats.MaxValMap[name]
	// Stats choose the plan only; they never prove arithmetic safety. If the
	// high tail may be populated, the extra per-row groups are uncosted.
	if _, known := stats.MaxValMap[name]; !known || math.IsNaN(high) ||
		high >= math.Nextafter(float64(maxSafe), math.Inf(-1)) || math.IsInf(high, 0) || !finitePositive(ndv) {
		return false
	}
	outerRows := stats.TableCnt
	if ndv > outerRows/4 {
		return false
	}
	innerStats, err := statsForTableDef(builder.compCtx, inner.ObjRef, inner.TableDef, inner.ScanSnapshot)
	return err == nil && StatsInfoUsableForCache(innerStats) && finitePositive(innerStats.TableCnt) &&
		(outerRows-ndv)*innerStats.TableCnt > 8*outerRows+4*ndv
}
