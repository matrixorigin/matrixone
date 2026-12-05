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

package substrait

import (
	"context"

	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	planbuilder "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// restoreSplitAvg returns q with every AVG that the planner split, and that
// the export does not send as a division (lowersSplitAvg), restored.
//
// The planner finishes AVG(x) as _avg_from_sum(SUM(x), count, NULL) when its
// aggregate already counts x, and drops the AVG measure. Where Sirius has no
// equivalent of that call, the export puts AVG(x) back on the aggregate that
// computes SUM(x), passes it up column by column, and replaces the call with
// a reference to it. The result is the plan the planner had before the split,
// plus the SUM and count measures, which it keeps.
//
// MO keeps executing the split plan: the restored query is a copy, made only
// when q has such a split AVG. Only the nodes the export reads, those
// reachable from q's steps, are restored. If a split AVG there cannot be
// traced to its aggregate, q is returned as is, and the export declines
// _avg_from_sum as before.
func restoreSplitAvg(q *planpb.Query, profile EmbeddedExportProfile) *planpb.Query {
	reachable := reachableNodes(q)
	if !queryHasSplitAvg(q, reachable, profile) {
		return q
	}
	r := avgRestorer{
		profile:  profile,
		query:    planbuilder.DeepCopyQuery(q),
		columns:  make(map[[2]int32]avgRef),
		measures: make(map[[2]int32]avgRef),
	}
	for _, id := range reachable {
		n := r.query.Nodes[id]
		restored := forEachNodeExpr(n, func(x *planpb.Expr, own, view bool) bool {
			return r.restoreExpr(n, x, own, view)
		})
		if !restored {
			return q
		}
	}
	return r.query
}

// reachableNodes returns the ids of the nodes reachable from q's steps, each
// once. A planner rewrite can leave nodes that no step reaches; the export
// never reads them.
func reachableNodes(q *planpb.Query) []int32 {
	var ids []int32
	seen := make(map[int32]bool)
	var visit func(int32)
	visit = func(id int32) {
		if id < 0 || int(id) >= len(q.Nodes) || q.Nodes[id] == nil || seen[id] {
			return
		}
		seen[id] = true
		ids = append(ids, id)
		for _, child := range q.Nodes[id].Children {
			visit(child)
		}
	}
	for _, root := range q.Steps {
		visit(root)
	}
	return ids
}

// queryHasSplitAvg reports whether a node of ids holds a split AVG that the
// export restores.
func queryHasSplitAvg(q *planpb.Query, ids []int32, profile EmbeddedExportProfile) bool {
	found := false
	for _, id := range ids {
		forEachNodeExpr(q.Nodes[id], func(x *planpb.Expr, _, _ bool) bool {
			found = exprHasSplitAvg(x, profile)
			return !found
		})
		if found {
			return true
		}
	}
	return false
}

func exprHasSplitAvg(x *planpb.Expr, profile EmbeddedExportProfile) bool {
	if l := x.GetList(); l != nil {
		for _, item := range l.List {
			if exprHasSplitAvg(item, profile) {
				return true
			}
		}
		return false
	}
	f := x.GetF()
	if f == nil {
		return false
	}
	if isSplitAvg(f) && !lowersSplitAvg(profile, f, &x.Typ) {
		return true
	}
	for _, arg := range f.Args {
		if exprHasSplitAvg(arg, profile) {
			return true
		}
	}
	return false
}

func isSplitAvg(f *planpb.Function) bool {
	if f.Func == nil {
		return false
	}
	id, _ := function.DecodeOverloadID(f.Func.Obj)
	return id == function.AVG_FROM_SUM
}

// forEachNodeExpr calls visit on each expression of n that the export reads,
// until visit returns false, and reports whether it never did. own is true
// for an aggregate's FilterList and ProjectList, whose columns are its own
// groups followed by its measures; every other expression reads n's children.
// view is true for a ProjectList.
func forEachNodeExpr(n *planpb.Node, visit func(x *planpb.Expr, own, view bool) bool) bool {
	visitAll := func(xs []*planpb.Expr, own, view bool) bool {
		for _, x := range xs {
			if x != nil && !visit(x, own, view) {
				return false
			}
		}
		return true
	}
	if n.NodeType == planpb.Node_AGG {
		if !visitAll(n.GroupBy, false, false) {
			return false
		}
		for _, agg := range n.AggList {
			if f := agg.GetF(); f != nil && !visitAll(f.Args, false, false) {
				return false
			}
		}
		return visitAll(n.FilterList, true, false) && visitAll(n.ProjectList, true, true)
	}
	for _, order := range n.OrderBy {
		if order != nil && order.Expr != nil && !visit(order.Expr, false, false) {
			return false
		}
	}
	return visitAll(n.OnList, false, false) && visitAll(n.FilterList, false, false) &&
		visitAll(n.ProjectList, false, true)
}

type avgRestorer struct {
	profile EmbeddedExportProfile
	query   *planpb.Query
	// columns maps a node and the output column holding a SUM to the output
	// column holding the restored AVG.
	columns map[[2]int32]avgRef
	// measures maps an aggregate node and its SUM measure to its AVG measure.
	measures map[[2]int32]avgRef
}

// avgRef is where a restored AVG is, and whether its measure is NOT NULL.
type avgRef struct {
	pos         int32
	notNullable bool
}

// restoreExpr replaces each _avg_from_sum in x, an expression of n, with a
// column of n's input that holds the AVG it finishes. view is true when x is
// in a ProjectList.
//
// The column is typed as the planner types a reference to the AVG it split:
// in a ProjectList it keeps the nullable view _avg_from_sum has, and in a
// filter or sort key it has the AVG measure's own type. The functions over
// that reference were bound to that type before the split, and the export
// checks them against it.
func (r *avgRestorer) restoreExpr(n *planpb.Node, x *planpb.Expr, own, view bool) bool {
	if l := x.GetList(); l != nil {
		for _, item := range l.List {
			if !r.restoreExpr(n, item, own, view) {
				return false
			}
		}
		return true
	}
	f := x.GetF()
	if f == nil {
		return true
	}
	for _, arg := range f.Args {
		if !r.restoreExpr(n, arg, own, view) {
			return false
		}
	}
	if !isSplitAvg(f) || lowersSplitAvg(r.profile, f, &x.Typ) {
		return true
	}
	if len(f.Args) != 3 || f.Args[0] == nil || f.Args[0].GetCol() == nil || f.Args[2] == nil {
		return false
	}
	sum := f.Args[0].GetCol()
	argType, avgType := f.Args[2].Typ, x.Typ
	var col *planpb.ColRef
	var avg avgRef
	if own {
		if sum.RelPos != -2 {
			return false
		}
		measure, ok := r.avgMeasure(n, sum.ColPos-int32(len(n.GroupBy)), argType, avgType)
		if !ok {
			return false
		}
		avg = measure
		col = &planpb.ColRef{RelPos: -2, ColPos: int32(len(n.GroupBy)) + measure.pos}
	} else {
		child, ok := childForRelPos(n, sum.RelPos)
		if !ok {
			return false
		}
		if avg, ok = r.avgColumn(child, sum.ColPos, argType, avgType); !ok {
			return false
		}
		col = &planpb.ColRef{RelPos: sum.RelPos, ColPos: avg.pos}
	}
	if !view {
		x.Typ.NotNullable = avg.notNullable
	}
	x.Expr = &planpb.Expr_Col{Col: col}
	return true
}

// avgColumn returns the output column of node id that holds the AVG over the
// argument of the SUM in its output column sum, adding the column to id and
// the nodes below it on the way to the aggregate. Those columns have the
// ProjectList view's type, avgType.
func (r *avgRestorer) avgColumn(id, sum int32, argType, avgType planpb.Type) (avgRef, bool) {
	key := [2]int32{id, sum}
	if avg, ok := r.columns[key]; ok {
		return avg, true
	}
	if id < 0 || int(id) >= len(r.query.Nodes) || r.query.Nodes[id] == nil || sum < 0 {
		return avgRef{}, false
	}
	n := r.query.Nodes[id]
	var avg avgRef
	switch {
	case n.NodeType == planpb.Node_AGG:
		measureCol := sum
		if len(n.ProjectList) > 0 {
			if int(sum) >= len(n.ProjectList) {
				return avgRef{}, false
			}
			src := n.ProjectList[sum].GetCol()
			if src == nil || src.RelPos != -2 {
				return avgRef{}, false
			}
			measureCol = src.ColPos
		}
		measure, ok := r.avgMeasure(n, measureCol-int32(len(n.GroupBy)), argType, avgType)
		if !ok {
			return avgRef{}, false
		}
		avg = avgRef{pos: int32(len(n.GroupBy)) + measure.pos, notNullable: measure.notNullable}
		if len(n.ProjectList) > 0 {
			n.ProjectList = append(n.ProjectList, avgColRef(-2, avg.pos, avgType))
			avg.pos = int32(len(n.ProjectList) - 1)
		}
	case len(n.ProjectList) == 0:
		// A pass-through FILTER or SORT outputs its child's columns.
		if (n.NodeType != planpb.Node_FILTER && n.NodeType != planpb.Node_SORT) || len(n.Children) != 1 {
			return avgRef{}, false
		}
		var ok bool
		if avg, ok = r.avgColumn(n.Children[0], sum, argType, avgType); !ok {
			return avgRef{}, false
		}
	default:
		switch n.NodeType {
		case planpb.Node_PROJECT, planpb.Node_FILTER, planpb.Node_SORT, planpb.Node_JOIN:
		default:
			return avgRef{}, false
		}
		if int(sum) >= len(n.ProjectList) {
			return avgRef{}, false
		}
		src := n.ProjectList[sum].GetCol()
		if src == nil {
			return avgRef{}, false
		}
		child, ok := childForRelPos(n, src.RelPos)
		if !ok {
			return avgRef{}, false
		}
		below, ok := r.avgColumn(child, src.ColPos, argType, avgType)
		if !ok {
			return avgRef{}, false
		}
		n.ProjectList = append(n.ProjectList, avgColRef(src.RelPos, below.pos, avgType))
		avg = avgRef{pos: int32(len(n.ProjectList) - 1), notNullable: below.notNullable}
	}
	r.columns[key] = avg
	return avg, true
}

// avgMeasure returns the position in n's AggList of AVG over the argument of
// its SUM measure sum, appending it bound as the planner binds AVG. It fails
// unless that binding has the argument and result types of the split.
func (r *avgRestorer) avgMeasure(n *planpb.Node, sum int32, argType, avgType planpb.Type) (avgRef, bool) {
	key := [2]int32{n.NodeId, sum}
	if measure, ok := r.measures[key]; ok {
		return measure, true
	}
	if sum < 0 || int(sum) >= len(n.AggList) {
		return avgRef{}, false
	}
	f := n.AggList[sum].GetF()
	if f == nil || f.Func == nil || len(f.Args) != 1 || f.Args[0] == nil || len(f.AggConfig) != 0 ||
		uint64(f.Func.Obj)&function.Distinct != 0 {
		return avgRef{}, false
	}
	if id, _ := function.DecodeOverloadID(f.Func.Obj); id != function.SUM {
		return avgRef{}, false
	}
	arg := f.Args[0]
	if !sameScalarType(arg.Typ, argType) {
		return avgRef{}, false
	}
	avg, err := planbuilder.BindFuncExprImplByPlanExpr(context.Background(), "avg",
		[]*planpb.Expr{planbuilder.DeepCopyExpr(arg)})
	if err != nil || avg.GetF() == nil || len(avg.GetF().Args) != 1 ||
		!sameScalarType(avg.GetF().Args[0].Typ, arg.Typ) || !sameScalarType(avg.Typ, avgType) {
		return avgRef{}, false
	}
	n.AggList = append(n.AggList, avg)
	measure := avgRef{pos: int32(len(n.AggList) - 1), notNullable: avg.Typ.NotNullable}
	r.measures[key] = measure
	return measure, true
}

func childForRelPos(n *planpb.Node, relPos int32) (int32, bool) {
	switch {
	case relPos == 0 && len(n.Children) >= 1:
		return n.Children[0], true
	case relPos == 1 && n.NodeType == planpb.Node_JOIN && len(n.Children) == 2:
		return n.Children[1], true
	}
	return 0, false
}

func sameScalarType(a, b planpb.Type) bool {
	return a.Id == b.Id && a.Width == b.Width && a.Scale == b.Scale
}

func avgColRef(relPos, colPos int32, typ planpb.Type) *planpb.Expr {
	return &planpb.Expr{Typ: typ, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: relPos, ColPos: colPos}}}
}
