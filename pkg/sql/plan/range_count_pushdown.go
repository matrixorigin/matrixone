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
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// A range can span multiple keys of the same group. Join partial counts,
// then sum them within the original group. The outer Row_ID guarantees
// that each group counts a disjoint subset of one input scan, so no
// intermediate exceeds the original COUNT's range.
func (builder *QueryBuilder) pushRangeCount(agg, join *plan.Node, parents map[int32]int, outputs map[[2]int32]*plan.Expr) bool {
	if len(agg.AggList) != 1 || len(join.OnList) == 0 || builder.qry.StmtType != plan.Query_SELECT || builder.isForUpdate ||
		len(builder.scalarReaggAliases[agg.NodeId]) != 0 || len(join.BlockFilterList) != 0 || !scalarAggPlainNode(join) {
		return false
	}
	count := agg.AggList[0]
	f := count.GetF()
	if f == nil || f.Func == nil || len(f.Args) != 1 || uint64(f.Func.Obj)&function.Distinct != 0 ||
		len(f.AggConfig) != 0 || f.AggConfigType != plan.AggregateConfigType_AGG_CONFIG_NONE ||
		types.T(count.Typ.Id) != types.T_int64 || !count.Typ.NotNullable {
		return false
	}
	id, _ := function.DecodeOverloadID(f.Func.Obj)
	if id != function.COUNT && id != function.STARCOUNT {
		return false
	}

	// A LEFT join always preserves its left input. An INNER join can have
	// been reordered, so resolve the occurrence key from the actual scans.
	for side, child := range join.Children {
		if side == 0 && join.JoinType == plan.Node_LEFT {
			continue
		}
		input, outer := builder.qry.Nodes[child], builder.qry.Nodes[join.Children[1-side]]
		if parents[child] != 1 || parents[outer.NodeId] != 1 || !outerCountPlainScan(outer) || !outerCountPlainScan(input) {
			return false
		}
		marker := builder.findRowIDColRef(outer.NodeId)
		if marker == nil || !hasGroupColumn(agg.GroupBy, marker.GetCol()) {
			continue
		}
		if id == function.STARCOUNT {
			if join.JoinType != plan.Node_INNER || !leftJoinCountCanonicalStarcount(count, count.Typ) {
				return false
			}
		} else if c := f.Args[0].GetCol(); c == nil || c.RelPos != input.BindingTags[0] {
			return false
		}

		keys := builder.rangeCountKeys(agg, join, input.BindingTags[0], outer.BindingTags[0])
		if len(keys) == 0 || !builder.rangeCountPays(input, outer, keys) {
			return false
		}
		return builder.applyRangeCount(agg, join, side, keys, outputs)
	}
	return false
}

func hasGroupColumn(groups []*plan.Expr, column *plan.ColRef) bool {
	for _, g := range groups {
		if c := g.GetCol(); c != nil && c.RelPos == column.RelPos && c.ColPos == column.ColPos {
			return true
		}
	}
	return false
}

// Rows with identical inputs to both the join predicate and GROUP BY are
// interchangeable. Only move exact keys and expressions proven total.
func (builder *QueryBuilder) rangeCountKeys(agg, join *plan.Node, inputTag, outerTag int32) []*plan.Expr {
	var keys []*plan.Expr
	safe := true
	collect := func(e *plan.Expr) error {
		c := e.GetCol()
		if c == nil || c.RelPos == outerTag {
			return nil
		}
		if c.RelPos != inputTag || e.PreparedNumeric != nil || !(types.T(e.Typ.Id).IsInteger() || validDecimalPlanType(e.Typ)) {
			safe = false
		} else if !hasGroupColumn(keys, c) {
			keys = append(keys, DeepCopyExpr(e))
		}
		return nil
	}
	for _, pred := range join.OnList {
		f := pred.GetF()
		if f == nil || f.Func == nil || len(f.Args) != 2 {
			return nil
		}
		id, _ := function.DecodeOverloadID(f.Func.Obj)
		if !isTruncationSafeOrdering(id) || !comparisonEvaluationIsTotal(id, f.Args[0].Typ, f.Args[1].Typ) {
			return nil
		}
		for _, arg := range f.Args {
			if !isTruncationSafeRowExpr(arg) {
				if _, ok := exactAffineIntegerRange(builder.GetContext(), arg); !ok {
					return nil
				}
			}
			_ = plan.VisitExprTree(arg, collect)
		}
	}
	if len(keys) == 0 {
		return nil
	}
	for _, g := range agg.GroupBy {
		if g.GetCol() == nil {
			return nil
		}
		_ = collect(g)
	}
	if !safe {
		return nil
	}
	return keys
}

func (builder *QueryBuilder) rangeCountPays(input, outer *plan.Node, keys []*plan.Expr) bool {
	rows := input.GetStats().GetOutcnt()
	if !finitePositive(rows) || rows <= 1 || outer.GetStats().GetOutcnt() <= 1 {
		return false
	}
	positions := make([]int32, len(keys))
	groups := 1.0
	unknown := false
	for i, key := range keys {
		positions[i] = key.GetCol().ColPos
		ndv := builder.getColNdv(key.GetCol())
		if ndv < 0 {
			unknown = true
			continue
		}
		if !finitePositive(ndv) {
			return false
		}
		groups *= ndv
	}
	// With missing column statistics, limit speculative grouping to an
	// estimated single batch. A declared unique key or known high NDV
	// rules out useful compression even when other estimates are missing.
	return groups*2 < rows && (!unknown || rows <= colexec.DefaultBatchSize) && !scanUniqueOn(input, positions)
}

func (builder *QueryBuilder) applyRangeCount(agg, join *plan.Node, side int, keys []*plan.Expr, outputs map[[2]int32]*plan.Expr) bool {
	count := agg.AggList[0]
	groupTag, partialTag := builder.genNewBindTag(), builder.genNewBindTag()
	refs := make(map[[2]int32]*plan.Expr, len(keys))
	for i, key := range keys {
		c := key.GetCol()
		refs[[2]int32{c.RelPos, c.ColPos}] = GetColExpr(key.Typ, groupTag, int32(i))
	}
	ctx := builder.GetContext()
	arg := GetColExpr(count.Typ, partialTag, 0)
	if join.JoinType == plan.Node_LEFT {
		// Restore zero on the unmatched row here, before another outer join
		// can legitimately null-extend the aggregate result.
		arg.Typ.NotNullable = false
		var err error
		arg, err = BindFuncExprImplByPlanExpr(ctx, "coalesce", []*plan.Expr{arg, makePlan2Int64ConstExprWithType(0)})
		if err != nil {
			return false
		}
	}
	sum, err := BindFuncExprImplByPlanExpr(ctx, "sum", []*plan.Expr{arg})
	if err != nil {
		return false
	}
	// SUM(BIGINT) widens to DECIMAL. All consumers, including HAVING,
	// must continue to observe COUNT's original type.
	restored, err := appendCastBeforeExpr(ctx, GetColExpr(sum.Typ, agg.BindingTags[1], 0), count.Typ)
	if err != nil {
		return false
	}
	restored.Typ = count.Typ

	join.Children[side] = builder.appendNode(&plan.Node{
		NodeType: plan.Node_AGG, Children: []int32{join.Children[side]}, GroupBy: keys, AggList: []*plan.Expr{count},
		BindingTags: []int32{groupTag, partialTag}, SpillMem: builder.aggSpillMem,
	}, builder.ctxByNode[agg.NodeId])
	replaceColumnsForExprList(join.OnList, refs)
	replaceColumnsForExprList(agg.GroupBy, refs)
	agg.AggList[0] = sum
	outputs[[2]int32{agg.BindingTags[1], 0}] = restored
	return true
}
