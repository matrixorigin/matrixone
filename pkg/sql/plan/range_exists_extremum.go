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

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// Capture WHERE ownership before pushdown erases the filter and marker.
type rangeExistsCandidate struct {
	root, parent, semi, outer, innerProject, inner int32
	innerArg                                       *plan.Expr
	predicate                                      *plan.Expr
	innerSlot, innerColumn                         int
	outerColumns                                   int
	extremum                                       string
}

func (builder *QueryBuilder) captureRangeExists(rootID int32) *rangeExistsCandidate {
	if len(builder.qry.Steps) != 1 || !builder.canOptimizeUncorrelatedExistence() {
		return nil
	}
	nodes := builder.qry.Nodes
	root := nodes[rootID]
	owner := builder.ctxByNode[rootID]
	if owner == nil || owner.hasHaving || root.NodeType != plan.Node_PROJECT ||
		len(root.Children) != 1 || !plainUnboundedInputNode(root) || root.SampleFunc != nil {
		return nil
	}
	parent := root
	var agg *plan.Node
	if child := nodes[parent.Children[0]]; child.NodeType == plan.Node_AGG {
		if !plainUnboundedInputNode(child) || !plainCountReportNode(child) || len(child.Children) != 1 ||
			len(child.BindingTags) != 2 || len(child.GroupBy) != 0 || len(child.GroupingFlag) != 0 {
			return nil
		}
		parent, agg = child, child
	} else if builder.sessionSelectLimitMayStopEarly {
		return nil
	}
	filter := nodes[parent.Children[0]]
	if filter.NodeType != plan.Node_FILTER || !plainCountReportNode(filter) || len(filter.Children) != 1 ||
		len(filter.BindingTags) != 0 || len(filter.FilterList) != 1 ||
		!slices.Equal(owner.whereFilters, filter.FilterList) {
		return nil
	}
	mark := nodes[filter.Children[0]]
	if mark.NodeType != plan.Node_JOIN || mark.JoinType != plan.Node_MARK || !mark.MarkExistenceOnly ||
		!plainCountReportNode(mark) || len(mark.FilterList) != 0 || len(mark.OnList) != 1 ||
		len(mark.Children) != 2 || len(mark.BindingTags) != 1 {
		return nil
	}
	truth := filter.FilterList[0].GetF()
	if !IsBuiltinFunction(truth, function.ISTRUE) || len(truth.Args) != 1 ||
		!existsLocalColumn(truth.Args[0], mark.BindingTags[0]) || truth.Args[0].GetCol().ColPos != 0 {
		return nil
	}
	outerID, innerProjectID := mark.Children[0], mark.Children[1]
	innerProject, innerOwner := nodes[innerProjectID], builder.ctxByNode[innerProjectID]
	if innerOwner == nil || innerOwner.hasHaving || innerOwner.queryBlockOwner == owner.queryBlockOwner ||
		innerProject.NodeType != plan.Node_PROJECT || !plainUnboundedInputNode(innerProject) ||
		innerProject.SampleFunc != nil || len(innerProject.Children) != 1 || len(innerProject.BindingTags) != 1 {
		return nil
	}
	innerID := innerProject.Children[0]
	if !builder.isPlainOrdinaryScan(outerID, owner) || !builder.isPlainOrdinaryScan(innerID, innerOwner) {
		return nil
	}
	outer, inner := nodes[outerID], nodes[innerID]
	for _, expr := range innerProject.ProjectList {
		if !rangeExistsLiteral(expr) && !rangeExistsScanColumn(expr, inner) {
			return nil
		}
	}

	predicate := mark.OnList[0]
	cmp := predicate.GetF()
	op, builtin := BuiltinFunctionID(cmp)
	if !builtin || !isTruncationSafeOrdering(op) || len(cmp.Args) != 2 ||
		predicate.PreparedNumeric != nil || !comparisonEvaluationIsTotal(op, cmp.Args[0].Typ, cmp.Args[1].Typ) {
		return nil
	}
	innerSlot := 0
	if existsLocalColumn(cmp.Args[1], innerProject.BindingTags[0]) {
		innerSlot = 1
	}
	innerRef, outerArg := cmp.Args[innerSlot], cmp.Args[1-innerSlot]
	if !existsLocalColumn(innerRef, innerProject.BindingTags[0]) || !rangeExistsScanColumn(outerArg, outer) {
		return nil
	}
	pos := innerRef.GetCol().ColPos
	if pos < 0 || int(pos) >= len(innerProject.ProjectList) {
		return nil
	}
	innerArg := innerProject.ProjectList[pos]
	if !rangeExistsScanColumn(innerArg, inner) || !types.T(innerArg.Typ.Id).IsInteger() ||
		!isSameColumnType(innerArg.Typ, innerRef.Typ) ||
		!isSameColumnType(innerArg.Typ, outerArg.Typ) {
		return nil
	}
	extremum := "min"
	if existentialHavingDirection(op, function.MAX, innerSlot) {
		extremum = "max"
	}
	if !rangeExistsReport(root, agg, outer) {
		return nil
	}
	refs := make(map[[2]int32]int)
	builder.countColRefs(rootID, refs)
	if refs[[2]int32{mark.BindingTags[0], 0}] != 1 {
		return nil
	}
	uses := builder.nodeUseCounts([]int32{rootID})
	for _, id := range []int32{parent.NodeId, filter.NodeId, mark.NodeId, outerID, innerProjectID, innerID} {
		if uses[id] != 1 {
			return nil
		}
	}
	var outerColumns int
	for ref := range refs {
		if ref[0] == outer.BindingTags[0] {
			outerColumns++
		}
	}
	return &rangeExistsCandidate{
		root: rootID, parent: parent.NodeId, semi: mark.NodeId, outer: outerID, innerProject: innerProjectID, inner: innerID,
		innerArg: proto.Clone(innerArg).(*plan.Expr), predicate: proto.Clone(predicate).(*plan.Expr), innerSlot: innerSlot, innerColumn: int(pos),
		outerColumns: outerColumns, extremum: extremum,
	}
}

func rangeExistsLiteral(expr *plan.Expr) bool {
	lit := expr.GetLit()
	return lit != nil && lit.Src == nil && expr.PreparedNumeric == nil
}

func rangeExistsScanColumn(expr *plan.Expr, scan *plan.Node) bool {
	if !existsLocalColumn(expr, scan.BindingTags[0]) {
		return false
	}
	pos := expr.GetCol().ColPos
	if pos < 0 || int(pos) >= len(scan.TableDef.Cols) {
		return false
	}
	col := scan.TableDef.Cols[pos]
	return col != nil && col.GeneratedCol == nil && !col.Hidden && isSameColumnType(expr.Typ, col.Typ)
}

func rangeExistsReport(project, agg, outer *plan.Node) bool {
	for _, expr := range project.ProjectList {
		if rangeExistsLiteral(expr) {
			continue
		}
		if agg == nil {
			if !rangeExistsScanColumn(expr, outer) || !types.T(expr.Typ.Id).IsInteger() {
				return false
			}
		} else if !existsLocalColumn(expr, agg.BindingTags[1]) ||
			expr.GetCol().ColPos < 0 || int(expr.GetCol().ColPos) >= len(agg.AggList) {
			return false
		}
	}
	if agg == nil {
		return true
	}
	for _, expr := range agg.AggList {
		f := expr.GetF()
		id, ok := BuiltinFunctionID(f)
		if !ok || uint64(f.Func.Obj)&function.Distinct != 0 || f.AggConfig != nil ||
			len(f.Args) != 1 || expr.PreparedNumeric != nil {
			return false
		}
		switch id {
		case function.STARCOUNT:
			if !isPlainExistsStarCount(expr) {
				return false
			}
		case function.COUNT:
			arg := f.Args[0]
			if !rangeExistsLiteral(arg) &&
				(!types.T(arg.Typ.Id).IsInteger() || !rangeExistsScanColumn(arg, outer)) {
				return false
			}
		case function.SUM:
			if !rangeExistsScanColumn(f.Args[0], outer) || !types.T(f.Args[0].Typ.Id).IsInteger() {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func (builder *QueryBuilder) rangeExistsRows(id int32) (uint64, bool) {
	rows, ok := builder.estimatedNodeRows(id)
	stats := builder.qry.Nodes[id].Stats
	return rows, ok && rows != 0 && rows < math.MaxUint32 && stats.Outcnt == stats.TableCnt
}

func rangeExistsWorthwhile(outer, inner uint64, columns int) bool {
	const batch = uint64(colexec.DefaultBatchSize)
	rangeWork := outer * min(inner, batch)
	extremumWork := 2*inner + (inner+batch-1)/batch + 1 + (3+uint64(columns))*outer + 3*batch
	// Charge only the first range join batch and require an eightfold margin.
	return rangeWork > 0 && extremumWork <= (rangeWork-1)/8
}

// Recheck the edges and comparison after MARK-to-SEMI conversion. The new
// branches preserve both scans and replace one edge only after binding succeeds.
func (builder *QueryBuilder) rewriteRangeExists(rootID int32, candidate *rangeExistsCandidate) error {
	if candidate == nil {
		return nil
	}
	if err := builder.checkPlanningCanceled(); err != nil {
		return err
	}
	c := candidate
	nodes := builder.qry.Nodes
	parent, semi, innerProject := nodes[c.parent], nodes[c.semi], nodes[c.innerProject]
	if rootID != c.root || len(parent.Children) != 1 || parent.Children[0] != c.semi ||
		semi.JoinType != plan.Node_SEMI || len(semi.FilterList) != 0 ||
		!slices.Equal(semi.Children, []int32{c.outer, c.innerProject}) ||
		len(innerProject.Children) != 1 || innerProject.Children[0] != c.inner ||
		!plainUnboundedInputNode(innerProject) ||
		len(semi.OnList) != 1 || !proto.Equal(semi.OnList[0], c.predicate) ||
		c.innerColumn >= len(innerProject.ProjectList) ||
		!proto.Equal(innerProject.ProjectList[c.innerColumn], c.innerArg) ||
		!builder.isPlainOrdinaryScan(c.outer, builder.ctxByNode[c.parent]) ||
		!builder.isPlainOrdinaryScan(c.inner, builder.ctxByNode[c.innerProject]) {
		return nil
	}
	outerRows, outerKnown := builder.rangeExistsRows(c.outer)
	innerRows, innerKnown := builder.rangeExistsRows(c.inner)
	if !outerKnown || !innerKnown || !rangeExistsWorthwhile(outerRows, innerRows, c.outerColumns) {
		return nil
	}

	ctx := builder.GetContext()
	arg := proto.Clone(c.innerArg).(*plan.Expr)
	extremum, err := BindFuncExprImplByPlanExpr(ctx, c.extremum, []*plan.Expr{arg})
	if err != nil || !isSameColumnType(extremum.Typ, arg.Typ) || len(extremum.GetF().GetArgs()) != 1 ||
		!proto.Equal(extremum.GetF().Args[0], c.innerArg) {
		return builder.checkPlanningCanceled()
	}
	extremum.Typ.NotNullable = false
	ref := &plan.Expr{Typ: extremum.Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{}}}
	cmp := c.predicate.GetF()
	args := proto.Clone(c.predicate).(*plan.Expr).GetF().Args
	args[c.innerSlot] = ref
	comparison, err := BindFuncExprImplByPlanExpr(ctx, cmp.Func.ObjName, args)
	bound := comparison.GetF()
	if err != nil || len(bound.GetArgs()) != 2 || bound.GetFunc().GetObj() != cmp.Func.Obj ||
		!proto.Equal(bound.Args[c.innerSlot], ref) ||
		!proto.Equal(bound.Args[1-c.innerSlot], cmp.Args[1-c.innerSlot]) ||
		comparison.Typ.NotNullable {
		return builder.checkPlanningCanceled()
	}

	groupTag, aggTag := builder.genNewBindTag(), builder.genNewBindTag()
	comparison.GetF().Args[c.innerSlot].GetCol().RelPos = aggTag
	agg := builder.appendNode(&plan.Node{
		NodeType: plan.Node_AGG, Children: []int32{c.inner},
		BindingTags: []int32{groupTag, aggTag}, AggList: []*plan.Expr{extremum}, SpillMem: builder.aggSpillMem,
	}, builder.ctxByNode[c.innerProject])
	join := builder.appendNode(&plan.Node{
		NodeType: plan.Node_JOIN, JoinType: plan.Node_LEFT,
		Children: []int32{c.outer, agg}, SpillMem: semi.SpillMem,
	}, builder.ctxByNode[c.parent])
	parent.Children[0] = builder.appendNode(&plan.Node{
		NodeType: plan.Node_FILTER, Children: []int32{join}, FilterList: []*plan.Expr{comparison},
	}, builder.ctxByNode[c.parent])
	ReCalcNodeStats(rootID, builder, true, false, true)
	return nil
}
