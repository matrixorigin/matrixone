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
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// splitAvgAggregates finishes AVG(col) from aggregates its node already
// computes: SUM(col) and a count of the rows where col is not NULL. The AVG
// slot loses its consumers and remap prunes it, so its executor, which
// repeats that sum and count, no longer runs. TPC-H Q1 is the case:
// SUM(l_quantity) and COUNT(*) sit beside AVG(l_quantity).
//
// The rewrite only removes work: an AVG whose sum or count is missing is
// kept, because adding them would replace one executor with two. Its
// argument must be a bare column, so that sharing it evaluates nothing
// twice. _avg_from_sum applies AVG's own finalization to SUM's result, so the
// value and type are AVG's.
func (builder *QueryBuilder) splitAvgAggregates(rootID int32) bool {
	remap := make(map[[2]int32]*plan.Expr)
	var visit func(int32)
	visit = func(id int32) {
		node := builder.qry.Nodes[id]
		for _, child := range node.Children {
			visit(child)
		}
		if node.NodeType == plan.Node_AGG && len(node.BindingTags) == 2 {
			builder.splitAvgInAgg(node, remap)
		}
	}
	visit(rootID)
	if len(remap) == 0 {
		return false
	}
	builder.applyEffectlessAggRemap(rootID, remap)
	return true
}

func (builder *QueryBuilder) splitAvgInAgg(node *plan.Node, remap map[[2]int32]*plan.Expr) {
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
		if f == nil || len(f.Args) != 1 || f.Args[0].GetCol() == nil {
			continue
		}
		arg := f.Args[0]
		if !aggexec.AvgFromSumSupported(makeTypeByPlan2Expr(arg)) {
			continue
		}
		sum := findColumnAggregate(node.AggList, "sum", arg)
		count := findColumnAggregate(node.AggList, "count", arg)
		if count < 0 && rowCount >= 0 && builder.aggInputColumnNotNull(node, arg.GetCol()) {
			count = rowCount
		}
		if sum < 0 || count < 0 {
			continue
		}
		null := &plan.Expr{
			Typ:  arg.Typ,
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}},
		}
		null.Typ.NotNullable = false
		avg, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "_avg_from_sum", []*plan.Expr{
			GetColExpr(node.AggList[sum].Typ, aggTag, int32(sum)),
			GetColExpr(node.AggList[count].Typ, aggTag, int32(count)),
			null,
		})
		if err != nil || avg.Typ.Id != agg.Typ.Id || avg.Typ.Width != agg.Typ.Width ||
			avg.Typ.Scale != agg.Typ.Scale {
			continue
		}
		remap[[2]int32{aggTag, int32(i)}] = avg
	}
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
