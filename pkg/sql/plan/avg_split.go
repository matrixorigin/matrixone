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
// its reader and remap prunes it, so its executor, which repeats that count,
// no longer runs. TPC-H Q1 is the case: COUNT(*) sits beside AVG(l_quantity),
// AVG(l_extendedprice) and AVG(l_discount).
//
// The rewrite never adds work. It needs a count to reuse: adding one would
// replace one executor with two. It reuses SUM(col) or adds it, but adds it
// only when SUM accumulates in the type AVG does, so that it costs no more
// than the AVG it replaces. The argument must be a bare column, so that
// sharing it evaluates nothing twice. _avg_from_sum applies AVG's own
// finalization to SUM's result, so the value and type are AVG's.
//
// Each group is finalized once, as AVG finalizes it. This pass takes the AVG
// that one expression reads and puts _avg_from_sum in that expression. An AVG
// with more readers waits for shareSplitAvgAggregates.
//
// It splits only an AVG that AvgSplitsAsDivision accepts: the embedded Sirius
// export sends _avg_from_sum as a decimal division, and any other split would
// leave it a call or a SUM it declines where it accepted the AVG.
func (builder *QueryBuilder) splitAvgAggregates(rootID int32) {
	remap := make(map[[2]int32]*plan.Expr)
	colRefCnt := make(map[[2]int32]int)
	builder.countColRefs(rootID, colRefCnt)
	var visit func(int32)
	visit = func(id int32) {
		node := builder.qry.Nodes[id]
		for _, child := range node.Children {
			visit(child)
		}
		if node.NodeType != plan.Node_AGG || len(node.BindingTags) != 2 {
			return
		}
		aggTag := node.BindingTags[1]
		for slot, avg := range builder.splitAvgInAgg(node, func(slot int32) bool {
			return colRefCnt[[2]int32{aggTag, slot}] == 1
		}) {
			remap[[2]int32{aggTag, slot}] = avg
		}
	}
	visit(rootID)
	if len(remap) > 0 {
		builder.applyEffectlessAggRemap(rootID, remap)
	}
}

// shareSplitAvgAggregates splits the AVGs that more than one expression
// reads, such as an AVG in both HAVING and ORDER BY. Putting _avg_from_sum in
// each reader would finalize a group once per reader, so a PROJECT above the
// aggregate computes it once and every reader takes that column. The
// aggregate filters before it projects, so a HAVING that reads such an AVG
// moves to a FILTER above the PROJECT.
//
// It runs after the last pass that matches an aggregate against its parent
// or inlines a projection, so those passes see the AVG they see without it.
func (builder *QueryBuilder) shareSplitAvgAggregates(rootID int32) int32 {
	remap := make(map[[2]int32]*plan.Expr)
	colRefCnt := make(map[[2]int32]int)
	builder.countColRefs(rootID, colRefCnt)
	// The aggregates and their PROJECTs keep reading the aggregate's tags.
	below := make(map[int32]bool)
	tops := make(map[int32]int32)
	var visit func(int32) int32
	visit = func(id int32) int32 {
		if top, ok := tops[id]; ok {
			return top
		}
		node := builder.qry.Nodes[id]
		for i, child := range node.Children {
			node.Children[i] = visit(child)
		}
		top := id
		if node.NodeType == plan.Node_AGG && builder.canProjectAboveAgg(node) {
			aggTag := node.BindingTags[1]
			avgs := builder.splitAvgInAgg(node, func(slot int32) bool {
				return colRefCnt[[2]int32{aggTag, slot}] > 1
			})
			if len(avgs) > 0 {
				top = builder.projectAboveAgg(node, avgs, remap, below)
			}
		}
		tops[id] = top
		return top
	}
	rootID = visit(rootID)
	if len(remap) == 0 {
		return rootID
	}
	var apply func(int32)
	apply = func(id int32) {
		node := builder.qry.Nodes[id]
		if !below[id] {
			replaceColumnsForNode(node, remap)
		}
		for _, child := range node.Children {
			apply(child)
		}
	}
	apply(rootID)
	return rootID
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
// returns the node that now stands for the aggregate, records in remap the
// column that replaces each output, and marks in below the nodes that keep
// the aggregate's own columns.
func (builder *QueryBuilder) projectAboveAgg(
	node *plan.Node, avgs map[int32]*plan.Expr, remap map[[2]int32]*plan.Expr, below map[int32]bool,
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
	below[node.NodeId], below[top] = true, true

	having := make(map[[2]int32]int)
	increaseRefCntForExprList(node.FilterList, 1, having)
	for slot := range avgs {
		if having[[2]int32{aggTag, slot}] == 0 {
			continue
		}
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
// the SUMs those calls read.
func (builder *QueryBuilder) splitAvgInAgg(node *plan.Node, wants func(slot int32) bool) map[int32]*plan.Expr {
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
		if count < 0 {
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
