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
	"strings"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// splitAvgAggregates finishes AVG(col) from SUM(col) and a count of the rows
// where col is not NULL that its node already computes. The AVG slot loses
// its readers and remap prunes it, so its executor, which repeats that count,
// no longer runs. TPC-H Q1 is the case: COUNT(*) sits beside AVG(l_quantity),
// AVG(l_extendedprice) and AVG(l_discount).
//
// The rewrite adds no aggregate. It needs a count that the query reads
// anyway: adding one, or keeping one that remap would prune, would replace
// one executor with two. It reuses SUM(col) or adds it, but adds it only when
// SUM accumulates in the type AVG does, so that it costs no more than the AVG
// it replaces. The argument must be a bare column, so that sharing it
// evaluates nothing twice. _avg_from_sum applies AVG's own finalization to
// SUM's result, so the value and type are AVG's.
//
// Each group is finalized once, as AVG finalizes it. The call goes into the
// one expression that reads the AVG when that expression runs once for each
// of the aggregate's rows (readsOncePerGroup). Otherwise a PROJECT above the
// aggregate computes it and every reader takes that column: several readers
// would each finalize the group, and a reader above a join would finalize it
// once per joined row. The aggregate filters before it projects, so a HAVING
// that reads such an AVG moves to a FILTER above the PROJECT.
//
// It splits only an AVG that AvgSplitsAsDivision accepts: the embedded Sirius
// export sends _avg_from_sum as a decimal division, and any other split would
// leave it a call or a SUM it declines where it accepted the AVG.
//
// It runs after the last pass that matches an aggregate against its parent,
// or inlines a projection into a node above, so those passes see the AVG they
// see without it and none moves a call. lastStep says that rootID's output is
// the query's.
//
// A node takes the new columns of the aggregates below it before the pass
// looks at the node itself. An aggregate that gets a PROJECT therefore reads
// the PROJECT of an aggregate below it, and still reads its own outputs in
// the HAVING it keeps.
func (builder *QueryBuilder) splitAvgAggregates(rootID int32, lastStep bool) int32 {
	remap := make(map[[2]int32]*plan.Expr)
	// Remap prunes the columns that nothing reads, by rules of its own for
	// each node. The pass therefore bounds the readers from both sides:
	// every reference there is, and the references remap is sure to keep.
	readers := make(map[[2]int32]int)
	builder.countColRefs(rootID, readers)
	demanded := make(map[[2]int32]int)
	builder.countDemandedColRefs(rootID, lastStep, demanded)
	tops := make(map[int32]int32)
	var visit func(int32, []*plan.Node) int32
	visit = func(id int32, above []*plan.Node) int32 {
		if top, ok := tops[id]; ok {
			return top
		}
		node := builder.qry.Nodes[id]
		for i, child := range node.Children {
			node.Children[i] = visit(child, append(above, node))
		}
		if len(remap) > 0 {
			replaceColumnsForNode(node, remap)
		}
		top := id
		if node.NodeType == plan.Node_AGG && len(node.BindingTags) == 2 {
			top = builder.splitAvgsOfAgg(node, above, readers, demanded, remap)
		}
		tops[id] = top
		return top
	}
	return visit(rootID, nil)
}

// countDemandedColRefs counts column references under nodeID that remap is
// sure to keep: those of a FILTER, SORT or JOIN and of an aggregate's keys
// and HAVING, which always run, and those of the outputs of a PROJECT, an
// AGG, a WINDOW or a set operation that such a reference reads. output says
// that all of nodeID's outputs are read. A reference from any other node is
// left out, so the count is a lower bound.
func (builder *QueryBuilder) countDemandedColRefs(nodeID int32, output bool, demanded map[[2]int32]int) {
	node := builder.qry.Nodes[nodeID]
	read := func(tag int32, i int) bool {
		return output || demanded[[2]int32{tag, int32(i)}] > 0
	}
	switch {
	case output && !isSetOperation(node.NodeType),
		node.NodeType == plan.Node_FILTER, node.NodeType == plan.Node_SORT, node.NodeType == plan.Node_JOIN:
		countNodeColRefs(node, demanded)
	case node.NodeType == plan.Node_PROJECT && len(node.BindingTags) == 1:
		for i, expr := range node.ProjectList {
			if read(node.BindingTags[0], i) {
				increaseRefCnt(expr, 1, demanded)
			}
		}
	case node.NodeType == plan.Node_AGG && len(node.BindingTags) == 2:
		increaseRefCntForExprList(node.FilterList, 1, demanded)
		increaseRefCntForExprList(node.GroupBy, 1, demanded)
		for i, agg := range node.AggList {
			if read(node.BindingTags[1], i) {
				increaseRefCnt(agg, 1, demanded)
			}
		}
	case node.NodeType == plan.Node_WINDOW && len(node.BindingTags) == 1:
		increaseRefCntForExprList(node.FilterList, 1, demanded)
		if read(node.BindingTags[0], int(node.GetWindowIdx())) {
			increaseRefCntForExprList(node.WinSpecList, 1, demanded)
		}
	case isSetOperation(node.NodeType) && len(node.BindingTags) == 1 && len(node.Children) == 2:
		// Each input feeds the output at the same position, and only
		// UNION ALL can drop a column.
		for _, childID := range node.Children {
			input := builder.setOperationInput(childID)
			if len(input.BindingTags) != 1 {
				continue
			}
			for i := range node.ProjectList {
				if node.NodeType != plan.Node_UNION_ALL || read(node.BindingTags[0], i) {
					demanded[[2]int32{input.BindingTags[0], int32(i)}]++
				}
			}
		}
	}
	for _, childID := range node.Children {
		builder.countDemandedColRefs(childID, false, demanded)
	}
}

// splitAvgsOfAgg splits the AVGs of the aggregate node, whose ancestors are
// above, nearest last. It returns the node that now stands for the aggregate
// and records in remap what replaces its outputs in the nodes above.
func (builder *QueryBuilder) splitAvgsOfAgg(
	node *plan.Node, above []*plan.Node, readers, demanded map[[2]int32]int, remap map[[2]int32]*plan.Expr,
) int32 {
	aggTag := node.BindingTags[1]
	canProject := builder.canProjectAboveAgg(node)
	inline := func(slot int32) bool {
		return readsOncePerGroup(node, above, [2]int32{aggTag, slot}, readers)
	}
	avgs := builder.splitAvgInAgg(node, demanded, func(slot int32) bool {
		return readers[[2]int32{aggTag, slot}] > 0 && (canProject || inline(slot))
	})
	if len(avgs) == 0 {
		return node.NodeId
	}
	for slot := range avgs {
		if !inline(slot) {
			return builder.projectAboveAgg(node, avgs, remap)
		}
	}
	calls := make(map[[2]int32]*plan.Expr, len(avgs))
	for slot, avg := range avgs {
		calls[[2]int32{aggTag, slot}] = avg
		remap[[2]int32{aggTag, slot}] = avg
	}
	replaceColumnsForExprList(node.FilterList, calls)
	return node.NodeId
}

// readsOncePerGroup reports whether col, an output of the aggregate node, has
// one reader and that reader runs once for each of node's rows: it is node's
// HAVING, or a PROJECT, FILTER, SORT, WINDOW or AGG above it with only
// FILTERs, SORTs and WINDOWs in between, which pass each row on at most
// once. Any other node in between, such as a join, can repeat the
// aggregate's rows.
func readsOncePerGroup(node *plan.Node, above []*plan.Node, col [2]int32, readers map[[2]int32]int) bool {
	if readers[col] != 1 {
		return false
	}
	reads := func(n *plan.Node) bool {
		refs := make(map[[2]int32]int)
		countNodeColRefs(n, refs)
		return refs[col] > 0
	}
	having := make(map[[2]int32]int)
	increaseRefCntForExprList(node.FilterList, 1, having)
	if having[col] > 0 {
		return true
	}
	for i := len(above) - 1; i >= 0; i-- {
		switch above[i].NodeType {
		case plan.Node_PROJECT, plan.Node_AGG:
			return reads(above[i])
		case plan.Node_FILTER, plan.Node_SORT, plan.Node_WINDOW:
			if reads(above[i]) {
				return true
			}
		default:
			return false
		}
	}
	return false
}

// canProjectAboveAgg reports whether a PROJECT of node's outputs, with its
// HAVING in a FILTER above, stands for node: node has the two tags of a plain
// aggregate, no grouping set that leaves a key out, whose output it retypes,
// no rollup option, no output aliases, and no limit, which it applies after
// HAVING.
func (builder *QueryBuilder) canProjectAboveAgg(node *plan.Node) bool {
	return len(node.BindingTags) == 2 && len(node.ProjectList) == 0 &&
		!hasInactiveGroupingColumn(node.GroupingFlag) && node.ExtraOptions == "" &&
		node.Limit == nil && node.Offset == nil &&
		len(builder.scalarReaggAliases[node.NodeId]) == 0
}

// projectAboveAgg puts a PROJECT above the aggregate node that passes on its
// group and aggregate outputs, with avgs[slot] in place of each split AVG. It
// returns the node that now stands for the aggregate and records in remap the
// column that replaces each output for the nodes above.
func (builder *QueryBuilder) projectAboveAgg(
	node *plan.Node, avgs map[int32]*plan.Expr, remap map[[2]int32]*plan.Expr,
) int32 {
	groupTag, aggTag := node.BindingTags[0], node.BindingTags[1]
	projectTag := builder.genNewBindTag()
	project := make([]*plan.Expr, 0, len(node.GroupBy)+len(node.AggList))
	pass := func(tag, pos int32, typ plan.Type, expr *plan.Expr) {
		out := int32(len(project))
		if expr == nil {
			expr = GetColExpr(typ, tag, pos)
		}
		project = append(project, expr)
		// EXPLAIN names the column as it named the aggregate's.
		builder.nameByColRef[[2]int32{projectTag, out}] = builder.nameByColRef[[2]int32{tag, pos}]
		remap[[2]int32{tag, pos}] = GetColExpr(typ, projectTag, out)
	}
	for i, group := range node.GroupBy {
		pass(groupTag, int32(i), group.Typ, nil)
	}
	for i, agg := range node.AggList {
		pass(aggTag, int32(i), agg.Typ, avgs[int32(i)])
	}
	ctx := builder.ctxByNode[node.NodeId]
	top := builder.appendNode(&plan.Node{
		NodeType:    plan.Node_PROJECT,
		Children:    []int32{node.NodeId},
		ProjectList: project,
		BindingTags: []int32{projectTag},
	}, ctx)

	having := make(map[[2]int32]int)
	increaseRefCntForExprList(node.FilterList, 1, having)
	for slot := range avgs {
		if having[[2]int32{aggTag, slot}] == 0 {
			continue
		}
		// The FILTER is above the PROJECT, so it reads the PROJECT's columns.
		replaceColumnsForExprList(node.FilterList, remap)
		top = builder.appendNode(&plan.Node{
			NodeType:   plan.Node_FILTER,
			Children:   []int32{top},
			FilterList: node.FilterList,
		}, ctx)
		node.FilterList = nil
		break
	}
	return top
}

// splitAvgInAgg returns, by AVG slot, the _avg_from_sum call that finishes
// each AVG of node that it can split and that wants selects. It adds to node
// the SUMs those calls read. demanded counts the readers of node's outputs
// that remap is sure to keep.
func (builder *QueryBuilder) splitAvgInAgg(
	node *plan.Node, demanded map[[2]int32]int, wants func(slot int32) bool,
) map[int32]*plan.Expr {
	var avgs map[int32]*plan.Expr
	aggTag := node.BindingTags[1]
	rowCount := -1
	for i, agg := range node.AggList {
		if f := plainAggregate(agg, "starcount"); f != nil {
			rowCount = i
			break
		}
	}
	for i, agg := range node.AggList {
		f := plainAggregate(agg, "avg")
		if f == nil || len(f.Args) != 1 || f.Args[0].GetCol() == nil || !wants(int32(i)) {
			continue
		}
		arg := f.Args[0]
		argType := makeTypeByPlan2Expr(arg)
		if !AvgSplitsAsDivision(argType) {
			continue
		}
		count := findColumnAggregate(node.AggList, "count", arg)
		if count < 0 && rowCount >= 0 && builder.aggInputColumnNotNull(node, arg.GetCol()) {
			count = rowCount
		}
		// A count that remap would prune would run only for this AVG.
		if count < 0 || demanded[[2]int32{aggTag, int32(count)}] == 0 {
			continue
		}
		var newSum *plan.Expr
		sum := findColumnAggregate(node.AggList, "sum", arg)
		if sum < 0 {
			if !aggexec.SumSharesAvgAccumulator(argType) {
				continue
			}
			var err error
			if newSum, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "sum",
				[]*plan.Expr{DeepCopyExpr(arg)}); err != nil {
				continue
			}
		}
		var sumType plan.Type
		if newSum != nil {
			sum, sumType = len(node.AggList), newSum.Typ
		} else {
			sumType = node.AggList[sum].Typ
		}
		null := &plan.Expr{
			Typ:  arg.Typ,
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}},
		}
		null.Typ.NotNullable = false
		avg, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "_avg_from_sum", []*plan.Expr{
			GetColExpr(sumType, aggTag, int32(sum)),
			GetColExpr(node.AggList[count].Typ, aggTag, int32(count)),
			null,
		})
		if err != nil || avg.Typ.Id != agg.Typ.Id || avg.Typ.Width != agg.Typ.Width ||
			avg.Typ.Scale != agg.Typ.Scale {
			continue
		}
		if newSum != nil {
			node.AggList = append(node.AggList, newSum)
			// EXPLAIN names aggregate outputs by the call that bound them.
			avgName := builder.nameByColRef[[2]int32{aggTag, int32(i)}]
			sumName := "sum(" + arg.GetCol().Name + ")"
			if len(avgName) > 3 && strings.EqualFold(avgName[:3], "avg") {
				sumName = "sum" + avgName[3:]
			}
			builder.nameByColRef[[2]int32{aggTag, int32(sum)}] = sumName
		}
		if avgs == nil {
			avgs = make(map[int32]*plan.Expr)
		}
		avgs[int32(i)] = avg
	}
	return avgs
}

// AvgSplitsAsDivision reports whether the planner splits AVG over arg: arg is
// a decimal, AvgFromSum finishes AVG with one exact division of SUM's result
// by the count (aggexec.AvgFromSumDivides), and AVG's result scale is one a
// decimal division can bind (function.MaxDecimalDivisionScale). The embedded
// Sirius export sends exactly those _avg_from_sum calls as a division. AVG
// over DECIMAL(38,30) has scale 34, so it stays whole. So does BIGINT: its
// split adds a SUM(BIGINT), which the export declines.
func AvgSplitsAsDivision(arg types.Type) bool {
	return arg.Oid.IsDecimal() && aggexec.AvgFromSumDivides(arg) &&
		aggexec.AvgReturnType([]types.Type{arg}).Scale <= function.MaxDecimalDivisionScale
}

// plainAggregate returns agg's function when agg is a non-DISTINCT call of name.
func plainAggregate(agg *plan.Expr, name string) *plan.Function {
	f := agg.GetF()
	if f == nil || f.Func == nil || f.Func.ObjName != name ||
		uint64(f.Func.Obj)&function.Distinct != 0 {
		return nil
	}
	return f
}

// findColumnAggregate returns the position of a non-DISTINCT name(col) over
// the same column of the same type as arg, or -1.
func findColumnAggregate(aggs []*plan.Expr, name string, arg *plan.Expr) int {
	col := arg.GetCol()
	for i, agg := range aggs {
		f := plainAggregate(agg, name)
		if f == nil || len(f.Args) != 1 {
			continue
		}
		other := f.Args[0].GetCol()
		if other != nil && other.RelPos == col.RelPos && other.ColPos == col.ColPos &&
			f.Args[0].Typ.Id == arg.Typ.Id && f.Args[0].Typ.Width == arg.Typ.Width &&
			f.Args[0].Typ.Scale == arg.Typ.Scale {
			return i
		}
	}
	return -1
}

// aggInputColumnNotNull reports whether col can never be NULL in the input of
// the aggregate node: its child is the table scan col comes from and the
// table declares the column NOT NULL, as RewriteCountNotNullColToStarcount
// requires. No join or projection can reach the aggregate in between.
func (builder *QueryBuilder) aggInputColumnNotNull(node *plan.Node, col *plan.ColRef) bool {
	if len(node.Children) != 1 {
		return false
	}
	scan := builder.qry.Nodes[node.Children[0]]
	if scan.NodeType != plan.Node_TABLE_SCAN || scan.TableDef == nil ||
		len(scan.BindingTags) == 0 || col.RelPos != scan.BindingTags[0] {
		return false
	}
	pos := int(col.ColPos)
	return pos >= 0 && pos < len(scan.TableDef.Cols) && scan.TableDef.Cols[pos].Typ.NotNullable
}
