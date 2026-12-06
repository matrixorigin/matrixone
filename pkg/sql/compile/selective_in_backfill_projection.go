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

package compile

import (
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/indexjoin"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_scan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
)

// The IndexJoin is needed to assemble the IndexBuild, but on the probe it
// only copies left columns. Keep the build scope and runtime filters intact.
func (c *Compile) projectSelectiveInBackfill(node, left, right *plan.Node, scopes []*Scope) {
	if node.JoinType != plan.Node_INDEX || left.NodeType != plan.Node_TABLE_SCAN ||
		right.NodeType != plan.Node_TABLE_SCAN || !right.IndexScanInfo.IsIndexScan ||
		right.ExtraOptions != plan2.SelectiveInBackfillOption || len(scopes) != 1 {
		return
	}
	scope := scopes[0]
	if scope.IsEnd || scope.IsRemote || scope.NodeInfo.CNCNT != 1 || !scope.ipAddrMatch(c.addr) {
		return
	}
	// A Group directly above a TableScan can consume scan-side partial results.
	// Do not expose that shape for a backfill with pushed aggregates.
	if scope.HasPartialResults || len(left.AggList) != 0 {
		return
	}
	join, ok := scope.RootOp.(*indexjoin.IndexJoin)
	if !ok || join.NumChildren() != 1 || len(join.RuntimeFilterSpecs) != 1 ||
		len(join.ResultCols) == 0 || len(join.ResultCols) != len(node.ProjectList) {
		return
	}
	spec := join.RuntimeFilterSpecs[0]
	if spec == nil || spec.MustApply || spec.UseMembershipFilter {
		return
	}
	scan, ok := join.GetChildren(0).(*table_scan.TableScan)
	if !ok || scan.NumChildren() != 0 {
		return
	}
	scanCols := len(scan.Types)
	if len(scan.ProjectList) != 0 {
		scanCols = len(scan.ProjectList)
		// Do not reorder or omit expressions that could raise an error or warning.
		for _, expr := range scan.ProjectList {
			col := expr.GetCol()
			if col == nil || col.RelPos != 0 || col.ColPos < 0 || int(col.ColPos) >= len(scan.Types) {
				return
			}
		}
	}

	scanProject := make([]*plan.Expr, len(join.ResultCols))
	for i, pos := range join.ResultCols {
		expr := node.ProjectList[i]
		col := expr.GetCol()
		if col == nil || col.RelPos != 0 || col.ColPos != pos || pos < 0 || int(pos) >= scanCols {
			return
		}
		if len(scan.ProjectList) == 0 {
			scanProject[i] = plan2.GetColExpr(scan.Types[pos], 0, pos)
		} else {
			scanProject[i] = scan.ProjectList[pos]
		}
	}

	// Keep scan-side filter positions and the scan's analysis index. The final
	// parent negotiates selection directly with the scan, so flat consumers
	// can get compacted rows in the reader without an intermediate gather.
	scan.ProjectList = scanProject
	scope.RootOp = scan
	// With no join-side sort or pagination, the scan emits the final join
	// output. Keep its physical stats on the scan, but expose that logical
	// output boundary to EXPLAIN as well.
	if len(node.OrderBy) == 0 && node.Offset == nil && node.Limit == nil {
		c.anal.fusedBackfillOutputs = append(c.anal.fusedBackfillOutputs, fusedBackfillOutput{join: join.GetIdx(), scan: scan.GetIdx()})
	}
	join.SetChildren(nil)
	join.Release()
}

type fusedBackfillOutput struct{ join, scan int }

func (anal *AnalyzeModule) applyFusedBackfillOutputs(nodes []*plan.Node) {
	for _, f := range anal.fusedBackfillOutputs {
		from := nodes[f.scan].AnalyzeInfo
		if from == nil { // the scan was not observed in a partial execution
			continue
		}
		join := nodes[f.join]
		if join.AnalyzeInfo == nil {
			join.AnalyzeInfo = &plan.AnalyzeInfo{}
		}
		to := join.AnalyzeInfo
		to.OutputRows, to.OutputSize = from.OutputRows, from.OutputSize
		to.OutrowsMin, to.OutrowsMax = from.OutrowsMin, from.OutrowsMax
	}
}
