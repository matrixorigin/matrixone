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
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// ContainsSequenceFunction reports whether expr contains a bound sequence
// function.  The executable plan has already resolved function overloads, so
// use the function id rather than SQL text: a user-defined name or an
// unresolved/prepared placeholder must not accidentally change placement.
func ContainsSequenceFunction(expr *planpb.Expr) bool {
	return visitSequenceCalls(expr, func(_ int32, _ *planpb.Function) bool { return true })
}

func visitSequenceCalls(expr *planpb.Expr, match func(int32, *planpb.Function) bool) bool {
	found := false
	if expr == nil {
		return false
	}
	_ = planpb.VisitExprTree(expr, func(e *planpb.Expr) error {
		fn := e.GetF()
		if found || fn == nil || fn.Func == nil {
			return nil
		}
		id, _ := function.DecodeOverloadID(fn.Func.Obj & function.DistinctMask)
		switch id {
		case function.NEXTVAL, function.SETVAL, function.CURRVAL, function.LASTVAL:
			found = match(id, fn)
		}
		return nil
	})
	return found
}

func readsSequence(e *planpb.Expr) bool {
	return visitSequenceCalls(e, func(id int32, _ *planpb.Function) bool {
		return id == function.CURRVAL || id == function.LASTVAL
	})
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

// Literal names use the same case policy as the runtime lookup.
type sequenceKey struct {
	database, name string
}

type sequenceNames map[sequenceKey]struct{}

func (names *sequenceNames) add(name sequenceKey) {
	if *names == nil {
		*names = make(sequenceNames)
	}
	(*names)[name] = struct{}{}
}

func (names sequenceNames) observes(writes sequenceNames) bool {
	if len(names) == 0 || len(writes) == 0 {
		return false
	}
	for name := range names {
		if _, ok := writes[name]; ok || name == (sequenceKey{}) {
			return true
		}
	}
	return false
}

// LASTVAL observes even a dynamic writer. CURRVAL requires a proven
// name match: treating a parameter as a wildcard could exhaust an unrelated
// sequence under LIMIT. Never specialize a reusable plan to one binding.
type sequenceAccess struct {
	reads, writes sequenceNames
	sequenceLookup
}

type sequenceLookup struct {
	proc      *process.Process
	database  string
	normalize func(string) string
}

// Inspect constants without modifying a reusable plan or evaluating
// row-dependent arguments. The executing expression owns diagnostics.
func (lookup sequenceLookup) constant(arg *planpb.Expr) *planpb.Literal {
	if lit := arg.GetLit(); lit != nil {
		return lit
	}
	if lookup.proc == nil || !function.IsFoldCandidate(arg, false) {
		return nil
	}
	folded, err := ConstantFold(batch.EmptyForConstFoldBatch, DeepCopyExpr(arg), lookup.proc, false, true)
	if err != nil {
		return nil
	}
	return folded.GetLit()
}

func (lookup sequenceLookup) name(arg *planpb.Expr) string {
	if lit := lookup.constant(arg); lit != nil && lit.Src == nil && lit.GetSval() != "" {
		return lookup.normalize(lit.GetSval())
	}
	return ""
}

// A view carries its defining database as a trailing argument. Unqualified
// calls outside the view resolve in the session database.
func (lookup sequenceLookup) key(fid int32, fn *planpb.Function) sequenceKey {
	if len(fn.Args) == 0 {
		return sequenceKey{}
	}
	name := lookup.name(fn.Args[0])
	if name == "" {
		return sequenceKey{}
	}
	db := lookup.database
	dbArg := 1
	if fid == function.SETVAL {
		dbArg = 3
	}
	if len(fn.Args) > dbArg {
		db = fn.Args[dbArg].GetLit().GetSval()
	}
	return sequenceKey{database: db, name: name}
}

func (a *sequenceAccess) collect(expr *planpb.Expr) bool {
	return visitSequenceCalls(expr, func(fid int32, fn *planpb.Function) bool {
		// SETVAL(..., false) persists a position but publishes neither
		// CURRVAL nor LASTVAL. An unproven flag can still publish.
		if fid == function.SETVAL && len(fn.Args) > 2 {
			if lit := a.constant(fn.Args[2]); lit != nil && lit.Src == nil {
				if flag, ok := lit.Value.(*planpb.Literal_Bval); ok && !flag.Bval {
					return false
				}
			}
		}
		key := a.key(fid, fn)
		if fid == function.NEXTVAL || fid == function.SETVAL {
			a.writes.add(key)
		} else if fid == function.LASTVAL || key.name != "" {
			a.reads.add(key)
		}
		return false
	})
}

func (builder *QueryBuilder) filtersObserveSequence(id int32, filters []*planpb.Expr) bool {
	if !anyExecutionExpr(readsSequence, filters...) {
		return false
	}
	lower := builder.compCtx.GetLowerCaseTableNames()
	normalize := func(name string) string {
		if lower == 1 {
			return tree.NewCStr(name, 1).Compare()
		}
		return name
	}
	lookup := sequenceLookup{database: builder.compCtx.DefaultDatabase(), proc: builder.compCtx.GetProcess(), normalize: normalize}
	access := sequenceAccess{sequenceLookup: lookup}
	for _, expr := range filters {
		access.collect(expr)
	}
	_, inputs := sequenceDependencies(builder.qry, []int32{id}, lookup)
	return access.reads.observes(inputs[id].all)
}

// SequencePublicationPoints marks the input to a reader, after all of that
// input's producers (including UNION branches) have converged. Only writes
// that can still be streaming cross an edge. Reads and writes within one
// operator retain their existing evaluation order.
func SequencePublicationPoints(q *planpb.Query, proc *process.Process) map[int32]bool {
	points, _ := sequenceDependencies(q, q.Steps, sequenceLookup{
		database:  proc.GetSessionInfo().Database,
		proc:      proc,
		normalize: func(name string) string { return function.SequenceRelationName(proc, name) },
	})
	return points
}

// A completed branch may emit its first row while a sibling still writes.
// Remember its writes across local barriers so a fan-in restores the need
// for a single publication point above all branches.
type sequenceWrites struct {
	all, pending sequenceNames
}

func (names *sequenceNames) include(other sequenceNames) {
	for name := range other {
		names.add(name)
	}
}

func sequenceDependencies(q *planpb.Query, roots []int32, lookup sequenceLookup) (map[int32]bool, map[int32]sequenceWrites) {
	seen := make(map[int32]sequenceWrites)
	var points map[int32]bool
	var visit func(int32) sequenceWrites
	visit = func(id int32) sequenceWrites {
		if prev, ok := seen[id]; ok {
			return prev
		}
		if id < 0 || int(id) >= len(q.Nodes) || q.Nodes[id] == nil {
			return sequenceWrites{}
		}
		seen[id] = sequenceWrites{}
		n := q.Nodes[id]
		access := sequenceAccess{sequenceLookup: lookup}
		nodeHasExecutionExpr(n, access.collect)
		var out sequenceWrites
		out.all.include(access.writes)
		out.pending = access.writes
		for _, child := range n.Children {
			input := visit(child)
			out.all.include(input.all)
			if access.reads.observes(input.pending) {
				if points == nil {
					points = make(map[int32]bool)
				}
				points[child] = true
			} else {
				out.pending.include(input.pending)
			}
		}
		if len(n.Children) > 1 {
			out.pending = out.all
		}
		if n.NodeType == planpb.Node_SINK_SCAN {
			for _, step := range n.SourceStep {
				if step >= 0 && int(step) < len(q.Steps) {
					producer := visit(q.Steps[step])
					out.all.include(producer.all)
					out.pending.include(producer.pending)
				}
			}
		}
		seen[id] = out
		return out
	}
	for _, root := range roots {
		visit(root)
	}
	return points, seen
}
