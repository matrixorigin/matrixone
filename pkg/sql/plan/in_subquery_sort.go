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
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

type inSubquerySortCandidate struct {
	mark, left, result, sort int32
	outerTag, outerSlot      int32
}

// Only the directly consumed positive IN binder can establish this origin.
func (builder *QueryBuilder) recordInSubquerySort(markID, resultID int32, outer *plan.Expr) {
	col := outer.GetCol()
	result := builder.qry.Nodes[resultID]
	if col == nil || result.NodeType != plan.Node_PROJECT || len(result.Children) != 1 {
		return
	}
	sortID := result.Children[0]
	if builder.qry.Nodes[sortID].NodeType == plan.Node_SORT {
		builder.inSubquerySorts = append(builder.inSubquerySorts, inSubquerySortCandidate{
			mark: markID, left: builder.qry.Nodes[markID].Children[0], result: resultID, sort: sortID,
			outerTag: col.RelPos, outerSlot: col.ColPos,
		})
	}
}

// Positive IN observes which values the right side produces, including NULL,
// but observes no order among them. Bypass only the unbounded Sort, keeping
// both projections until normal projection removal and column pruning.
func (builder *QueryBuilder) removeInSubquerySorts() {
	if builder.qry.StmtType != plan.Query_SELECT || builder.isForUpdate || builder.sqlCalcFoundRows ||
		builder.subqueryPredicatePlanningDisabled() {
		return
	}
	var uses map[int32]int
	for _, candidate := range builder.inSubquerySorts {
		keys, scan, ok := builder.inSubquerySortInput(candidate)
		if !ok {
			continue
		}
		if uses == nil {
			uses = builder.nodeUseCounts(builder.qry.Steps)
			// Binding a derived SELECT restores isForUpdate on exit. Its live
			// LockOp still captures the locking requirement for the query.
			for id := range uses {
				if builder.qry.Nodes[id].NodeType == plan.Node_LOCK_OP {
					return
				}
			}
		}
		if uses[candidate.mark] == 1 && uses[candidate.result] == 1 && uses[candidate.sort] == 1 &&
			uses[keys.NodeId] == 1 && uses[scan.NodeId] == 1 {
			builder.qry.Nodes[candidate.result].Children[0] = keys.NodeId
		}
	}
}

func (builder *QueryBuilder) inSubquerySortInput(candidate inSubquerySortCandidate) (keys, scan *plan.Node, ok bool) {
	nodes := builder.qry.Nodes
	mark := nodes[candidate.mark]
	if mark.NodeType != plan.Node_JOIN || mark.JoinType != plan.Node_MARK ||
		len(mark.Children) != 2 || mark.Children[0] != candidate.left ||
		mark.Children[1] != candidate.result || len(mark.OnList) != 1 {
		return
	}
	result, sort := nodes[candidate.result], nodes[candidate.sort]
	if !countSortUnionInputProjection(result) || len(result.BindingTags) != 1 ||
		len(result.ProjectList) != 1 || result.Children[0] != candidate.sort ||
		!countSortPlainInput(sort) {
		return
	}
	predicate := mark.OnList[0]
	eq := predicate.GetF()
	if eq == nil || eq.Func == nil || !IsEqualFunc(eq.Func.Obj) || len(eq.Args) != 2 ||
		!inSubquerySortColumn(eq.Args[0], candidate.outerTag, candidate.outerSlot) ||
		!inSubquerySortColumn(eq.Args[1], result.BindingTags[0], 0) ||
		!isSameColumnType(eq.Args[1].Typ, result.ProjectList[0].GetTyp()) ||
		!isTruncationSafePredicateExpr(predicate) {
		return
	}

	keys = nodes[sort.Children[0]]
	if !countSortUnionInputProjection(keys) || len(keys.BindingTags) != 1 ||
		!inSubquerySortProjectColumn(result.ProjectList[0], keys) {
		return
	}
	scan = nodes[keys.Children[0]]
	if scan.NodeType != plan.Node_TABLE_SCAN || scan.GetTableDef().GetTableType() != catalog.SystemOrdinaryRel ||
		len(scan.BindingTags) != 1 || len(scan.Children) != 0 || len(scan.ProjectList) != 0 ||
		scan.Limit != nil || scan.Offset != nil || scan.RankOption != nil || scan.SampleFunc != nil ||
		scan.IndexReaderParam != nil || len(scan.SourceStep) != 0 || len(scan.LockTargets) != 0 ||
		len(scan.SendMsgList) != 0 || len(scan.RecvMsgList) != 0 ||
		len(scan.OrderBy) != 0 || len(scan.FilterList) != 0 || len(scan.WinSpecList) != 0 {
		return
	}

	// Validate the actual expressions behind the sort's column references.
	// A hidden key can have its own projection slot for a failing expression.
	for _, expr := range keys.ProjectList {
		col := expr.GetCol()
		if col == nil || col.RelPos != scan.BindingTags[0] || col.ColPos < 0 || int(col.ColPos) >= len(scan.TableDef.Cols) {
			return
		}
		column := scan.TableDef.Cols[col.ColPos]
		if column == nil || !isSameColumnType(expr.Typ, column.Typ) {
			return
		}
	}
	for _, order := range sort.OrderBy {
		expr := order.GetExpr()
		if expr == nil || !countSortKeyTypeIsTotal(expr.Typ) || !inSubquerySortProjectColumn(expr, keys) {
			return
		}
	}
	ok = true
	return
}

func inSubquerySortColumn(expr *plan.Expr, tag, slot int32) bool {
	col := expr.GetCol()
	return col != nil && col.RelPos == tag && col.ColPos == slot
}

func inSubquerySortProjectColumn(expr *plan.Expr, project *plan.Node) bool {
	col := expr.GetCol()
	if col == nil || col.RelPos != project.BindingTags[0] || col.ColPos < 0 || int(col.ColPos) >= len(project.ProjectList) {
		return false
	}
	input := project.ProjectList[col.ColPos]
	return input != nil && isSameColumnType(expr.Typ, input.Typ)
}
