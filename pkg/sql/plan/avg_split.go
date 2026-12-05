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
// its consumers and remap prunes it, so its executor, which repeats that
// count, no longer runs. TPC-H Q1 is the case: COUNT(*) sits beside
// AVG(l_quantity), AVG(l_extendedprice) and AVG(l_discount).
//
// The rewrite never adds work. It needs a count to reuse: adding one would
// replace one executor with two. The AVG must have one consumer: remap copies
// _avg_from_sum into every expression that reads the slot, and each copy
// finalizes again where AVG finalized once, so an AVG read by both HAVING and
// ORDER BY stays whole. It reuses SUM(col) or adds it, but adds it
// only when SUM accumulates in the type AVG does, so that it costs no more
// than the AVG it replaces. The argument must be a bare column, so that
// sharing it evaluates nothing twice. _avg_from_sum applies AVG's own
// finalization to SUM's result, so the value and type are AVG's.
//
// It splits only an AVG that AvgSplitsAsDivision accepts: the embedded Sirius
// export sends _avg_from_sum as a decimal division, and any other split would
// leave it a call or a SUM it declines where it accepted the AVG.
func (builder *QueryBuilder) splitAvgAggregates(rootID int32) bool {
	remap := make(map[[2]int32]*plan.Expr)
	colRefCnt := make(map[[2]int32]int)
	builder.countColRefs(rootID, colRefCnt)
	var visit func(int32)
	visit = func(id int32) {
		node := builder.qry.Nodes[id]
		for _, child := range node.Children {
			visit(child)
		}
		if node.NodeType == plan.Node_AGG && len(node.BindingTags) == 2 {
			builder.splitAvgInAgg(node, colRefCnt, remap)
		}
	}
	visit(rootID)
	if len(remap) == 0 {
		return false
	}
	builder.applyEffectlessAggRemap(rootID, remap)
	return true
}

func (builder *QueryBuilder) splitAvgInAgg(node *plan.Node, colRefCnt map[[2]int32]int, remap map[[2]int32]*plan.Expr) {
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
		if f == nil || len(f.Args) != 1 || f.Args[0].GetCol() == nil ||
			colRefCnt[[2]int32{aggTag, int32(i)}] != 1 {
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
		remap[[2]int32{aggTag, int32(i)}] = avg
	}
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
