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
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/lookupjoin"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_scan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// compileRecursiveLookupJoin compiles a join of a recursive CTE's previous
// round, in probe, with a table whose leading key it joins on: each round reads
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

	scanScope, scan, err := c.compileLookupScan(right, node.Children[1])
	if err != nil || scan == nil {
		return false, err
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
	op.TableBlocks, op.TableRows = int(right.Stats.BlockNum), int(right.Stats.TableCnt)
	op.Open = func(proc *process.Process, scan *table_scan.TableScan, key *plan.Expr) (int, error) {
		return scanScope.openLookupScan(c, proc, scan, key, lookup.NotOnPk)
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
func (s *Scope) openLookupScan(c *Compile, proc *process.Process, scan *table_scan.TableScan, key *plan.Expr, notOnPk bool) (int, error) {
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
	if err = s.getRelData(c, blockFilters); err != nil {
		return 0, err
	}
	blocks := s.NodeInfo.Data.DataCnt()
	readers, err := s.DataSource.Rel.BuildReaders(proc.Ctx, c.proc, s.DataSource.FilterExpr, s.NodeInfo.Data, 1,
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
