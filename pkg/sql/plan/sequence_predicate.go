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
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// ContainsSequenceFunction reports whether expr contains a bound sequence
// function.  The executable plan has already resolved function overloads, so
// use the function id rather than SQL text: a user-defined name or an
// unresolved/prepared placeholder must not accidentally change placement.
func ContainsSequenceFunction(expr *planpb.Expr) bool {
	return sequenceAccess(expr, true, true)
}

func sequenceAccess(expr *planpb.Expr, read, write bool) bool {
	if expr == nil {
		return false
	}
	found := false
	_ = planpb.VisitExprTree(expr, func(candidate *planpb.Expr) error {
		if found {
			return nil
		}
		fn := candidate.GetF()
		if fn == nil || fn.Func == nil {
			return nil
		}
		fid, _ := function.DecodeOverloadID(fn.Func.Obj & function.DistinctMask)
		switch fid {
		case function.NEXTVAL, function.SETVAL:
			found = write
		case function.CURRVAL, function.LASTVAL:
			found = read
		}
		return nil
	})
	return found
}

// QueryContainsSequenceFunction reports whether any expression in the bound
// query can evaluate a session sequence function. It walks only executable
// plan fields (including supplemental operator fields) and then lets
// VisitExprTree descend through nested function/list/window expressions.
func QueryContainsSequenceFunction(qry *planpb.Query) bool {
	if qry == nil {
		return false
	}
	if anyExecutionExpr(ContainsSequenceFunction, qry.Params...) {
		return true
	}

	// Only nodes reachable from a query step execute.  A few tests and plan
	// fragments omit Steps while constructing a query by hand; in that case
	// conservatively inspect all nodes.  Do not use VisitExpressionsInOwner on
	// the whole Query here: it also descends into TableDef/ColDef metadata,
	// where a default expression is stored even when the scan only reads an
	// already-materialized value.
	if len(qry.Steps) == 0 {
		for _, node := range qry.Nodes {
			if containsSequenceNodeExpressions(node) {
				return true
			}
		}
	} else {
		seen := make(map[int32]struct{}, len(qry.Nodes))
		var visitNode func(int32) bool
		visitNode = func(nodeID int32) bool {
			if nodeID < 0 || int(nodeID) >= len(qry.Nodes) {
				return false
			}
			if _, ok := seen[nodeID]; ok {
				return false
			}
			seen[nodeID] = struct{}{}
			node := qry.Nodes[nodeID]
			if containsSequenceNodeExpressions(node) {
				return true
			}
			for _, childID := range node.GetChildren() {
				if visitNode(childID) {
					return true
				}
			}
			return false
		}
		for _, step := range qry.Steps {
			if visitNode(step) {
				return true
			}
		}
	}

	// Background queries are real executable plans owned by the same statement
	// (for example FK side effects), so include their expression roots without
	// treating their catalog metadata as executable.
	for _, background := range qry.BackgroundQueries {
		if QueryContainsSequenceFunction(background) {
			return true
		}
	}
	return false
}

func anyExecutionExpr(match func(*planpb.Expr) bool, exprs ...*planpb.Expr) bool {
	for _, expr := range exprs {
		if expr != nil && match(expr) {
			return true
		}
	}
	return false
}

func containsSequenceNodeExpressions(node *planpb.Node) bool {
	return nodeHasExecutionExpr(node, ContainsSequenceFunction)
}

// nodeHasExecutionExpr visits expression fields consumed by physical operators.
// Table definitions store schema defaults and generated expressions. A scan
// reads their stored values; writers place the expressions they evaluate in
// the executable fields below.
func nodeHasExecutionExpr(node *planpb.Node, match func(*planpb.Expr) bool) bool {
	if node == nil {
		return false
	}
	for _, list := range [][]*planpb.Expr{
		node.ProjectList,
		node.OnList,
		node.FilterList,
		node.GroupBy,
		node.AggList,
		node.WinSpecList,
		node.TblFuncExprList,
		node.BlockFilterList,
		node.FillVal,
		node.OnUpdateExprs,
		node.TimeWindowPartitionBy,
		node.PhysicalEqualityKeyList,
		node.DedupKeyExprs,
	} {
		if anyExecutionExpr(match, list...) {
			return true
		}
	}
	if anyExecutionExpr(match, node.Limit, node.Offset, node.Interval, node.Sliding,
		node.Timestamp, node.WEnd, node.GapFillStart, node.GapFillEnd) {
		return true
	}
	matchOrderBy := func(specs []*planpb.OrderBySpec) bool {
		for _, spec := range specs {
			if anyExecutionExpr(match, spec.GetExpr()) {
				return true
			}
		}
		return false
	}
	if matchOrderBy(node.OrderBy) {
		return true
	}
	if rowset := node.RowsetData; rowset != nil {
		for _, col := range rowset.Cols {
			for _, cell := range col.GetData() {
				if anyExecutionExpr(match, cell.GetExpr()) {
					return true
				}
			}
		}
	}
	if reader := node.IndexReaderParam; reader != nil {
		if anyExecutionExpr(match, reader.Limit, distRangeLowerBound(reader.DistRange),
			distRangeUpperBound(reader.DistRange)) || matchOrderBy(reader.OrderBy) {
			return true
		}
	}
	for _, target := range node.LockTargets {
		if anyExecutionExpr(match, target.GetLockRows()) {
			return true
		}
	}
	for _, list := range [][]*planpb.RuntimeFilterSpec{node.RuntimeFilterProbeList, node.RuntimeFilterBuildList} {
		for _, spec := range list {
			if anyExecutionExpr(match, spec.GetExpr(), spec.GetBuildExpr()) {
				return true
			}
		}
	}
	if dedup := node.DedupJoinCtx; dedup != nil && anyExecutionExpr(match, dedup.UpdateColExprList...) {
		return true
	}
	if pre := node.PreInsertCtx; pre != nil && anyExecutionExpr(match, pre.CompPkeyExpr, pre.ClusterByExpr) {
		return true
	}
	return anyExecutionExpr(match, IndexSearchScanExprs(node.IndexSearchScan)...)
}

// SequencePublicationPoints finds projections whose effects are visible to
// an enclosing observer. Expressions in the same projection retain their
// existing evaluation order. A shared CTE may have both kinds of readers.
func SequencePublicationPoints(q *planpb.Query) map[int32]bool {
	var points map[int32]bool
	seen := make(map[int32]bool)
	var visit func(int32, bool)
	visit = func(id int32, observed bool) {
		if id < 0 || int(id) >= len(q.Nodes) || q.Nodes[id] == nil {
			return
		}
		if prev, ok := seen[id]; ok && (prev || !observed) {
			return
		}
		seen[id] = observed
		node := q.Nodes[id]
		if observed && node.NodeType == planpb.Node_PROJECT && anyExecutionExpr(func(e *planpb.Expr) bool {
			return sequenceAccess(e, false, true)
		}, node.ProjectList...) {
			if points == nil {
				points = make(map[int32]bool)
			}
			points[id] = true
		}
		observed = observed || nodeHasExecutionExpr(node, func(e *planpb.Expr) bool {
			return sequenceAccess(e, true, false)
		})
		for _, child := range node.Children {
			visit(child, observed)
		}
		if node.NodeType == planpb.Node_SINK_SCAN {
			for _, step := range node.SourceStep {
				if step >= 0 && int(step) < len(q.Steps) {
					visit(q.Steps[step], observed)
				}
			}
		}
	}
	for _, root := range q.Steps {
		visit(root, false)
	}
	return points
}
