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
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// joinCountInputs describes the joins between an ungrouped COUNT(*) and the
// scans whose rows can be counted before those joins.
type joinCountInputs struct {
	// leaves are the inputs of the INNER joins.
	leaves []*plan.Node
	// joins are the INNER joins and the ANTI joins above them.
	joins []*plan.Node
	// innerConds are the conditions of the INNER joins.
	innerConds []*plan.Expr
}

// pushDownJoinCounts rewrites an ungrouped COUNT(*) over joins into the sum of
// the counts of one scan's rows per join key. Rows of that scan with equal
// values in every column the joins read are interchangeable, so the joins only
// have to carry one of them and its count. It runs before join ordering, which
// then places the small aggregate like any other input.
func (builder *QueryBuilder) pushDownJoinCounts(rootID int32) int32 {
	if builder.qry.StmtType != plan.Query_SELECT || builder.isForUpdate || builder.qry.Correlation != nil ||
		(builder.optimizerHints != nil && builder.optimizerHints.aggPushDown != 0) {
		return rootID
	}
	var owners map[int32]int
	var visit func(int32) int32
	visit = func(id int32) int32 {
		node := builder.qry.Nodes[id]
		for i, child := range node.Children {
			node.Children[i] = visit(child)
		}
		if !builder.isPlainUngroupedStarcount(node) {
			return id
		}
		if owners == nil {
			owners = builder.countNodeOwners(rootID)
		}
		return builder.pushDownJoinCount(node, owners)
	}
	return visit(rootID)
}

// countNodeOwners counts the parents of every node that the current root and
// the other steps reach. A node with two parents must not be changed for one.
func (builder *QueryBuilder) countNodeOwners(rootID int32) map[int32]int {
	owners := make(map[int32]int)
	var count func(int32)
	count = func(id int32) {
		owners[id]++
		if owners[id] == 1 {
			for _, child := range builder.qry.Nodes[id].Children {
				count(child)
			}
		}
	}
	count(rootID)
	for _, step := range builder.qry.Steps {
		if step != rootID {
			count(step)
		}
	}
	return owners
}

func (builder *QueryBuilder) isPlainUngroupedStarcount(agg *plan.Node) bool {
	return agg.NodeType == plan.Node_AGG && len(agg.Children) == 1 && len(agg.BindingTags) == 2 &&
		len(agg.GroupBy) == 0 && len(agg.GroupingFlag) == 0 && len(agg.AggList) == 1 &&
		len(agg.FilterList) == 0 && len(agg.BlockFilterList) == 0 && len(agg.PhysicalEqualityKeyList) == 0 &&
		scalarAggPlainNode(agg) && len(builder.scalarReaggAliases[agg.NodeId]) == 0 &&
		types.T(agg.AggList[0].Typ.Id) == types.T_int64 && agg.AggList[0].Typ.NotNullable &&
		leftJoinCountCanonicalStarcount(agg.AggList[0], agg.AggList[0].Typ)
}

func (builder *QueryBuilder) pushDownJoinCount(agg *plan.Node, owners map[int32]int) int32 {
	var in joinCountInputs
	if owners[agg.NodeId] != 1 || !builder.gatherJoinCountInputs(agg.Children[0], owners, &in) || len(in.leaves) < 2 {
		return agg.NodeId
	}
	rows, ok := builder.joinCountRows(&in)
	if !ok {
		return agg.NodeId
	}
	var source *plan.Node
	var keys []*plan.Expr
	var saved float64
	for _, leaf := range in.leaves {
		if !outerCountPlainScan(leaf) {
			continue
		}
		leafKeys := joinCountKeys(&in, leaf.BindingTags[0])
		if len(leafKeys) == 0 {
			continue
		}
		if s := builder.joinCountSaving(leaf, leafKeys, rows); s > saved {
			source, keys, saved = leaf, leafKeys, s
		}
	}
	// The early aggregate reads its whole input, also when another input turns
	// out to be empty. Nothing below it may fail or depend on being evaluated
	// once per row.
	if source == nil || !builder.scalarRuntimeFilterSiblingIsSafeToSkip(agg.Children[0]) {
		return agg.NodeId
	}
	return builder.applyJoinCount(agg, &in, source, keys)
}

// gatherJoinCountInputs walks the joins that repeat or drop whole rows of the
// counted scan: ANTI joins from their left input, then the INNER joins below.
func (builder *QueryBuilder) gatherJoinCountInputs(id int32, owners map[int32]int, in *joinCountInputs) bool {
	node := builder.qry.Nodes[id]
	for node.NodeType == plan.Node_JOIN && node.JoinType == plan.Node_ANTI {
		if !builder.joinCountPlainJoin(node, owners) {
			return false
		}
		in.joins = append(in.joins, node)
		node = builder.qry.Nodes[node.Children[0]]
	}
	var gather func(*plan.Node) bool
	gather = func(node *plan.Node) bool {
		if node.NodeType != plan.Node_JOIN || node.JoinType != plan.Node_INNER {
			in.leaves = append(in.leaves, node)
			return owners[node.NodeId] == 1
		}
		if !builder.joinCountPlainJoin(node, owners) {
			return false
		}
		in.joins = append(in.joins, node)
		in.innerConds = append(in.innerConds, splitPlanConjunctions(node.OnList)...)
		return gather(builder.qry.Nodes[node.Children[0]]) && gather(builder.qry.Nodes[node.Children[1]])
	}
	return gather(node)
}

func (builder *QueryBuilder) joinCountPlainJoin(join *plan.Node, owners map[int32]int) bool {
	return owners[join.NodeId] == 1 && len(join.Children) == 2 && !join.IsRightJoin &&
		!joinNodeHasLocalSemantics(join) && scalarAggPlainNode(join) && !join.FilterIsBarrier &&
		len(join.BlockFilterList) == 0 && !builder.joinOwnsConstantDiagnostic(join)
}

// joinCountRows estimates the rows of the INNER joins as the product of their
// inputs, reduced by the larger number of distinct values of every equality.
// The node estimates bound a join by its larger input and miss the fan-out of
// many-to-many joins, which is the whole cost here.
func (builder *QueryBuilder) joinCountRows(in *joinCountInputs) (float64, bool) {
	rows := 1.0
	leafByTag := make(map[int32]*plan.Node)
	for _, leaf := range in.leaves {
		if leaf.Stats == nil || IsDefaultStats(leaf.Stats) || !finitePositive(leaf.Stats.Outcnt) {
			return 0, false
		}
		rows *= leaf.Stats.Outcnt
		for _, tag := range builder.enumerateTags(leaf.NodeId) {
			leafByTag[tag] = leaf
		}
	}
	for _, cond := range in.innerConds {
		fn := cond.GetF()
		if fn == nil || fn.Func == nil || len(fn.Args) != 2 {
			return 0, false
		}
		if id, _ := function.DecodeOverloadID(fn.Func.Obj); id == function.NOT_EQUAL {
			continue
		}
		if !IsEqualFunc(fn.Func.Obj) {
			return 0, false
		}
		var distinct float64
		for _, arg := range fn.Args {
			col := arg.GetCol()
			if col == nil || leafByTag[col.RelPos] == nil {
				return 0, false
			}
			ndv := estimateNDVAfterSelection(builder.getColNdv(col), leafByTag[col.RelPos].Stats)
			if !finitePositive(ndv) {
				return 0, false
			}
			distinct = max(distinct, ndv)
		}
		rows /= max(distinct, 1)
	}
	return rows, finitePositive(rows)
}

// joinCountKeys returns the columns of one scan that the joins read, or nil
// when grouping by them could merge rows that a join condition tells apart.
func joinCountKeys(in *joinCountInputs, tag int32) []*plan.Expr {
	var keys []*plan.Expr
	exact := true
	for _, join := range in.joins {
		for _, cond := range join.OnList {
			_ = plan.VisitExprTree(cond, func(e *plan.Expr) error {
				col := e.GetCol()
				if col == nil || col.RelPos != tag {
					return nil
				}
				if !types.T(e.Typ.Id).IsInteger() || e.PreparedNumeric != nil {
					exact = false
				} else if !hasGroupColumn(keys, col) {
					keys = append(keys, DeepCopyExpr(e))
				}
				return nil
			})
		}
	}
	if !exact {
		return nil
	}
	return keys
}

// joinCountSaving returns the joined rows that counting this scan first
// avoids, or zero when they do not clearly pay for the extra aggregation.
func (builder *QueryBuilder) joinCountSaving(scan *plan.Node, keys []*plan.Expr, joined float64) float64 {
	input, groups := scan.Stats.Outcnt, 1.0
	positions := make([]int32, len(keys))
	for i, key := range keys {
		ndv := estimateNDVAfterSelection(builder.getColNdv(key.GetCol()), scan.Stats)
		if !finitePositive(ndv) {
			return 0
		}
		groups *= max(ndv, 1)
		positions[i] = key.GetCol().ColPos
	}
	if groups >= input || scanUniqueOn(scan, positions) {
		return 0
	}
	remaining := joined * groups / input
	if joined <= 2*(input+remaining) {
		return 0
	}
	return joined - input - remaining
}

func (builder *QueryBuilder) applyJoinCount(agg *plan.Node, in *joinCountInputs, source *plan.Node, keys []*plan.Expr) int32 {
	ctx := builder.GetContext()
	count := agg.AggList[0]
	groupTag, partialTag, sumTag := builder.genNewBindTag(), builder.genNewBindTag(), builder.genNewBindTag()
	sum, err := BindFuncExprImplByPlanExpr(ctx, "sum", []*plan.Expr{GetColExpr(count.Typ, partialTag, 0)})
	if err != nil {
		return agg.NodeId
	}
	// SUM widens BIGINT to DECIMAL and is NULL without input; COUNT is neither.
	final, err := appendCastBeforeExpr(ctx, GetColExpr(sum.Typ, sumTag, 0), count.Typ)
	if err != nil {
		return agg.NodeId
	}
	final.Typ.NotNullable = false
	final, err = BindFuncExprImplByPlanExpr(ctx, "coalesce", []*plan.Expr{final, makePlan2Int64ConstExprWithType(0)})
	if err != nil || !isSameColumnType(final.Typ, count.Typ) {
		return agg.NodeId
	}
	final.Typ = count.Typ

	bindCtx := builder.ctxByNode[agg.NodeId]
	partialID := builder.appendNode(&plan.Node{
		NodeType: plan.Node_AGG, Children: []int32{source.NodeId}, BindingTags: []int32{groupTag, partialTag},
		GroupBy: keys, AggList: []*plan.Expr{count}, SpillMem: builder.aggSpillMem,
	}, bindCtx)
	refs := make(map[[2]int32]*plan.Expr, len(keys))
	for i, key := range keys {
		col := key.GetCol()
		ref := [2]int32{col.RelPos, col.ColPos}
		refs[ref] = GetColExpr(key.Typ, groupTag, int32(i))
		builder.nameByColRef[[2]int32{groupTag, int32(i)}] = builder.nameByColRef[ref]
	}
	for _, join := range in.joins {
		for i, child := range join.Children {
			if child == source.NodeId {
				join.Children[i] = partialID
			}
		}
		replaceColumnsForExprList(join.OnList, refs)
	}

	// The projection takes over the tag of the original count, so nothing
	// above it changes.
	countTag := agg.BindingTags[1]
	agg.BindingTags[1], agg.AggList[0] = sumTag, sum
	builder.tag2NodeID[sumTag] = agg.NodeId
	builder.nameByColRef[[2]int32{partialTag, 0}] = "count(*)"
	builder.nameByColRef[[2]int32{sumTag, 0}] = "sum(count(*))"
	return builder.appendNode(&plan.Node{
		NodeType: plan.Node_PROJECT, Children: []int32{agg.NodeId},
		BindingTags: []int32{countTag}, ProjectList: []*plan.Expr{final},
	}, bindCtx)
}
