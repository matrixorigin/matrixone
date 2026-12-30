// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package compile

import (
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/lookupjoin"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_scan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// compileRecursiveLookupJoin compiles a join of a recursive CTE's previous
// round, in probe, with a table it can look up: each round reads
// the rows its keys select instead of building a hash table on the whole table.
// It returns false, and leaves probe alone, when the join does not qualify.
func (c *Compile) compileRecursiveLookupJoin(node *plan.Node, nodes []*plan.Node, curNodeIdx int32, probe []*Scope) (bool, error) {
	if !c.scopesRunOnCoordinator(probe) || probe[0].IsEnd || !operatorContains(probe[0].RootOp, vm.MergeRecursive) {
		return false, nil
	}
	lookup, ok := plan2.FindRecursiveLookup(c.proc.Ctx, c.proc.GetService(), nodes, node)
	if !ok || !c.broadcastJoinUsesHash(node) || containsStatementInvariantDiagnosticInList(c.proc, node.OnList) {
		return false, nil
	}
	left, right := nodes[node.Children[0]], nodes[node.Children[1]]
	if c.requiresCoordinator(node) || c.requiresCoordinator(right) {
		return false, nil
	}

	if lookup.NonLeading {
		// Reject remote placement before compiling a scan: materializing
		// remote workers may already collect and sort all tombstones.
		workers := c.scheduledQueryWorkers()
		if probe[0].Magic != Merge || probe[0].LazyPreScopes || len(workers) != 1 || !c.canUseLocalExecutionRoute(workers[0]) {
			return false, nil
		}
	}
	filtered := right
	if name := right.IndexScanInfo.IndexTableName; lookup.NonLeading && name != "" {
		index := &plan.Node{ObjRef: right.ObjRef, TableDef: &plan.TableDef{Name: name}}
		rel, _, ctx, err := c.handleDbRelContext(index, false)
		if err != nil {
			return false, nil
		}
		filtered = lookup.CoveringScan(ctx, right, rel.GetTableDef(ctx))
		if filtered == nil {
			return false, nil
		}
		c.appendMetaTables(right.ObjRef)
	}
	var widths disttae.LookupWidths
	if lookup.NonLeading {
		widths = disttae.LookupWidths{Full: lookupRowWidth(right), Filtered: lookupRowWidth(filtered)}
		// Keep the eager parallel build when even four blocks are unlikely
		// to fit. The storage engine enforces the limit from the snapshot.
		if widths.BlockBudget(uint64(right.Stats.TableCnt)) < 4 {
			return false, nil
		}
	}
	scanScope, scan, err := c.compileLookupScan(filtered, node.Children[1])
	if err != nil || scan == nil {
		return false, err
	}

	var full []*Scope
	if lookup.NonLeading {
		// Retain the ordinary scan placement and fan-in. Remote plans
		// stay on the ordinary path without a deferred local dependency.
		full, err = c.compileTableScan(right)
		if err != nil || len(full) != 1 || !sameExecutionAddr(full[0].NodeInfo.Addr, c.addr) {
			ReleaseScopes(full)
			scanScope.release()
			return false, err
		}
		full = c.compileTableScanFiltersAndProjection(right, full)
		c.setAnalyzeCurrent(full, int(curNodeIdx))
	}
	updateScopesLastFlag([]*Scope{scanScope})
	c.setAnalyzeCurrent(probe, int(curNodeIdx))
	join := constructHashJoin(node, left, projectedTypes(left), projectedTypes(right), c.proc)
	join.SetAnalyzeControl(c.anal.curNodeIdx, c.anal.isFirst)
	build := constructBroadcastHashBuild(join, c.proc, 1)
	build.SetAnalyzeControl(c.anal.curNodeIdx, true)
	op := lookupjoin.New(probe[0].RootOp, join, build, scan)
	op.SetAnalyzeControl(c.anal.curNodeIdx, false)
	op.ProbeKey, op.TableKey = lookup.ProbeKey, lookup.TableKey
	op.PrimaryKey = !lookup.NotOnPk
	op.NonLeading, op.MatchPrefix = lookup.NonLeading, lookup.MatchPrefix
	if lookup.NonLeading {
		if !c.IsSingleScope(full) {
			full = []*Scope{c.newMergeScope(full)}
			mergeSmallInputBatches(full[0])
		}
		ordinary := constructBroadcastHashBuild(join, c.proc, 1)
		ordinary.JoinMapTag = op.FullBuildTag()
		ordinary.SetAnalyzeControl(c.anal.curNodeIdx, true)
		full[0].setRootOperator(ordinary)
		full[0].lookupBuild = op
		probe[0].PreScopes = append(probe[0].PreScopes, full[0])
	}
	op.TableBlocks, op.TableRows = int(right.Stats.BlockNum), int(right.Stats.TableCnt)
	// For a single equality on an unfiltered leading key, estimated
	// join rows per probe reflect the table's average rows per key.
	if lookup.NotOnPk && types.T(lookup.TableKey.Typ.Id).IsInteger() &&
		!right.IndexScanInfo.IsIndexScan && util.GetSortOrderByName(right.TableDef, lookup.TableKey.GetCol().GetName()) == 0 &&
		len(node.OnList) == 1 && len(right.FilterList) == 0 &&
		left.GetStats().GetOutcnt() > 0 && node.GetStats().GetOutcnt() >= left.Stats.Outcnt {
		op.LastRound = lastLookupRound(c.pn.GetQuery(), node)
		op.RowsPerKey = node.Stats.Outcnt / left.Stats.Outcnt
	}
	op.Open = func(proc *process.Process, scan *table_scan.TableScan, key *plan.Expr) (int, error) {
		return scanScope.openLookupScan(c, proc, scan, key, lookup.NotOnPk, op, widths)
	}
	op.ReleaseScan = func() {
		// The operator tree releases the scan itself.
		scanScope.RootOp = nil
		scanScope.release()
	}
	probe[0].RootOp = op
	c.anal.isFirst = false
	return true, nil
}

// compileTableScanDataSource reads every remaining column before projection.
// The planner admits only integers and inline packed keys on this path.
func lookupRowWidth(scan *plan.Node) uint64 {
	var width uint64
	for _, col := range scan.TableDef.Cols {
		width += uint64(types.T(col.Typ.Id).TypeLen())
	}
	return width
}

// lastLookupRound recognizes a single recursive member that increments
// a counter from a constant start while it is below a constant bound.
// This is a cost hint only. The ordinary filter still controls recursion.
func lastLookupRound(q *plan.Query, join *plan.Node) int64 {
	if q == nil || len(join.Children) != 2 || join.NodeId < 0 ||
		int(join.NodeId) >= len(q.Nodes) || q.Nodes[join.NodeId] != join {
		return 0
	}
	filter := q.Nodes[join.Children[0]]
	if filter.NodeType != plan.Node_FILTER || len(filter.FilterList) != 1 || len(filter.Children) != 1 {
		return 0
	}
	scan := q.Nodes[filter.Children[0]]
	if scan.NodeType != plan.Node_RECURSIVE_SCAN || len(scan.SourceStep) != 1 {
		return 0
	}
	cond := filter.FilterList[0].GetF()
	if cond.GetFunc().GetObjName() != "<" || len(cond.Args) != 2 || cond.Args[0].GetCol() == nil {
		return 0
	}
	pos := cond.Args[0].GetCol().ColPos
	step := func(id int32) *plan.Node {
		if id < 0 || int(id) >= len(q.Steps) {
			return nil
		}
		sink := q.Nodes[q.Steps[id]]
		if sink.NodeType != plan.Node_SINK || len(sink.Children) != 1 {
			return nil
		}
		child := q.Nodes[sink.Children[0]]
		if !isIdentityProjectionOfChild(sink.ProjectList, child.ProjectList) {
			return nil
		}
		return child
	}
	cte := step(scan.SourceStep[0])
	if cte.GetNodeType() != plan.Node_RECURSIVE_CTE || len(cte.SourceStep) != 2 || cte.RecursiveUnionDistinct ||
		!isIdentityProjectionOfChild(scan.ProjectList, cte.ProjectList) {
		return 0
	}
	anchor, member := step(cte.SourceStep[0]), step(cte.SourceStep[1])
	if anchor.GetNodeType() != plan.Node_PROJECT || member.GetNodeType() != plan.Node_PROJECT ||
		len(member.Children) != 1 || q.Nodes[member.Children[0]] != join ||
		pos < 0 || int(pos) >= len(member.ProjectList) ||
		!isIdentityProjectionOfChild(cte.ProjectList, anchor.ProjectList) {
		return 0
	}
	start, ok := anchor.ProjectList[pos].GetLit().GetValue().(*plan.Literal_I64Val)
	end := cond.Args[1].GetLit().GetI64Val()
	if !ok || start.I64Val < 0 || end <= start.I64Val {
		return 0
	}
	add := member.ProjectList[pos].GetF()
	if add.GetFunc().GetObjName() != "+" || len(add.Args) != 2 ||
		add.Args[0].GetCol() == nil || add.Args[1].GetLit().GetI64Val() != 1 {
		return 0
	}
	// Follow the counter back through the join and filter projections.
	col := add.Args[0].GetCol()
	for _, n := range []*plan.Node{join, filter} {
		if col == nil || col.RelPos != 0 || col.ColPos < 0 || int(col.ColPos) >= len(n.ProjectList) {
			return 0
		}
		col = n.ProjectList[col.ColPos].GetCol()
	}
	if col == nil || col.RelPos != 0 || col.ColPos != pos {
		return 0
	}
	return end - start.I64Val
}

// compileLookupScan compiles the table scan for one reader on this CN. The
// scope is not part of the scope tree: the lookup join runs its operator, opens
// its reader and releases it. The scan is nil when it needs more than a TableScan.
func (c *Compile) compileLookupScan(node *plan.Node, nodeIdx int32) (*Scope, *table_scan.TableScan, error) {
	c.appendMetaTables(node.ObjRef)
	c.setAnalyzeCurrent(nil, int(nodeIdx))
	s, err := c.compileTableScanWithNode(node, engine.Node{Addr: c.addr, Mcpu: 1, CNCNT: 1}, true)
	if err != nil {
		return nil, nil, err
	}
	ss := c.compileTableScanFiltersAndProjection(node, []*Scope{s})
	if len(ss) == 1 && ss[0] == s {
		if scan, ok := s.RootOp.(*table_scan.TableScan); ok {
			return s, scan, nil
		}
	}
	ReleaseScopes(ss)
	return nil, nil, nil
}

// openLookupScan gives scan a reader of the rows that key selects, or of the
// whole table, and returns the number of blocks it can read. The data source is
// built anew every time: it binds the statement's transaction and parameters,
// and the previous round has added its key to the reader filter.
func (s *Scope) openLookupScan(c *Compile, proc *process.Process, scan *table_scan.TableScan, key *plan.Expr, notOnPk bool, op *lookupjoin.LookupJoin, widths disttae.LookupWidths) (int, error) {
	s.Proc, s.TxnOffset = proc, c.TxnOffset
	if err := c.compileTableScanDataSource(s); err != nil {
		return 0, err
	}
	scan.Attrs, scan.TableID = s.DataSource.Attributes, s.DataSource.TableDef.TblId
	for _, filter := range s.DataSource.FilterList {
		if plan2.IsFalseExpr(filter) {
			scan.Reader = emptyScanReaders(1)[0]
			return 0, nil
		}
	}
	var filters []receivedRuntimeFilter
	if key != nil {
		filters = []receivedRuntimeFilter{{spec: &plan.RuntimeFilterSpec{NotOnPk: notOnPk}, expr: key}}
	}
	blockFilters, err := s.handleRuntimeFilters(c, filters)
	if err != nil {
		return 0, err
	}
	var blocks int
	ctx := proc.Ctx
	if op.NonLeading {
		// A handful of blocks must not trigger whole-object prefetch,
		// even for a covering index or a two-column base table.
		scan.ReadPolicy = scanReadPolicy(s.DataSource.node) | fileservice.ColumnPrefetch | fileservice.SkipFullFilePreloads
		ctx = fileservice.WithFileServicePolicy(ctx, fileservice.GetFileServicePolicy(ctx)|scan.ReadPolicy)
		data, err := disttae.TryLookupRanges(ctx, s.DataSource.Rel, blockFilters, widths, op.ScannedBlocks())
		if err != nil || data == nil {
			return 0, err
		}
		s.NodeInfo.Data = data
		blocks = data.DataCnt() - 1 // the in-memory marker was proved empty
	} else {
		if err = s.getRelData(c, blockFilters); err != nil {
			return 0, err
		}
		blocks = s.NodeInfo.Data.DataCnt()
	}
	readers, err := s.DataSource.Rel.BuildReaders(ctx, c.proc, s.DataSource.FilterExpr, s.NodeInfo.Data, 1,
		s.TxnOffset, false, engine.Policy_CheckAll, engine.FilterHint{})
	s.NodeInfo.Data = nil
	if err != nil {
		return 0, err
	}
	scan.Reader = readers[0]
	return blocks, nil
}

func operatorContains(root vm.Operator, target vm.OpType) bool {
	found := false
	_ = vm.HandleAllOp(root, func(_ vm.Operator, op vm.Operator) error {
		found = found || op.OpType() == target
		return nil
	})
	return found
}

func projectedTypes(node *plan.Node) []types.Type {
	typs := make([]types.Type, len(node.ProjectList))
	for i, expr := range node.ProjectList {
		typs[i] = dupType(&expr.Typ)
	}
	return typs
}
