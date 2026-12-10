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

package compile

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/indexbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_scan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
)

type cachedIndexPrefixReader interface {
	CachedIndexPrefixExceeds(context.Context, *vector.Vector, int) bool
}

// Only the direct local producer can skip its scan without skipping pipeline
// edges or racing another runtime-filter producer. The marked plan keeps the
// original base predicate, so its optional PK filter can safely pass all rows.
func (s *Scope) skipSelectiveInBackfill(c *Compile) bool {
	src := s.DataSource
	if src == nil || src.node.GetExtraOptions() != plan2.SelectiveInBackfillOption ||
		s.IsRemote || !s.ipAddrMatch(c.addr) || s.NodeInfo.CNCNT != 1 ||
		s.NodeInfo.Mcpu != 1 || len(s.PreScopes) != 0 ||
		len(src.RuntimeFilterSpecs) != 0 || len(src.node.GetRuntimeFilterProbeList()) != 0 {
		return false
	}
	build, ok := s.RootOp.(*indexbuild.IndexBuild)
	if !ok || build.NumChildren() != 1 {
		return false
	}
	scan, ok := build.GetChildren(0).(*table_scan.TableScan)
	if !ok || scan.NumChildren() != 0 {
		return false
	}
	spec := build.RuntimeFilterSpec
	if spec == nil || spec.MustApply || spec.UseMembershipFilter || spec.UpperLimit <= 0 {
		return false
	}
	ctx := s.readerContext(c)
	if ctx == nil || context.Cause(ctx) != nil {
		return false
	}
	if c.sessionLimitSkipsSelectiveIn(src.node, spec.UpperLimit) {
		return build.SkipForSessionLimit()
	}
	rel, ok := src.Rel.(cachedIndexPrefixReader)
	if !ok {
		return false
	}
	var prefixes vector.Vector
	if !decodeSelectiveInBackfillPrefixes(src.node, src.FilterList, &prefixes) ||
		!rel.CachedIndexPrefixExceeds(ctx, &prefixes, int(spec.UpperLimit)) {
		return false
	}
	return build.SkipHotPrefix()
}

// The final SELECT limit is installed after costing. Only the optional build
// feeding a streaming result can avoid work because of it. Resolve the value
// for this execution; the same prepared pipeline may be unlimited next time.
func (c *Compile) sessionLimitSkipsSelectiveIn(hidden *plan.Node, filterCap int32) bool {
	q := c.pn.GetQuery()
	if !q.GetApplySqlSelectLimit() || q.StmtType != plan.Query_SELECT || len(q.Steps) != 1 ||
		q.Correlation != nil || hidden == nil || filterCap <= 0 || c.proc == nil ||
		!c.proc.Base.SessionInfo.ApplySQLSelectLimit || statementHasSQLCalcFoundRows(c.stmt) {
		return false
	}
	id := q.Steps[0]
	for range q.Nodes {
		if id < 0 || int(id) >= len(q.Nodes) {
			break
		}
		n := q.Nodes[id]
		if n == nil || n.Limit != nil || n.Offset != nil || len(n.OrderBy) != 0 {
			break
		}
		if n.NodeType == plan.Node_PROJECT && len(n.Children) == 1 {
			id = n.Children[0]
			continue
		}
		if n.NodeType == plan.Node_JOIN && n.JoinType == plan.Node_INDEX && len(n.Children) == 2 &&
			n.Children[1] >= 0 && int(n.Children[1]) < len(q.Nodes) && q.Nodes[n.Children[1]] == hidden {
			if resolve := c.proc.GetResolveVariableFunc(); resolve != nil {
				value, err := resolve(plan2.SQLSelectLimitVariable, true, false)
				limit, ok := value.(uint64)
				// A useful optional filter carries at most filterCap distinct base PKs.
				// A larger cap cannot truncate its output; keep the indexed path.
				return err == nil && ok && limit < uint64(filterCap)
			}
		}
		break
	}
	return false
}

// Read only the execution-owned folded predicate. A FoldVal containing one
// scalar is not a materialized IN list, even if its original RHS was a list.
func decodeSelectiveInBackfillPrefixes(node *plan.Node, filters []*plan.Expr, prefixes *vector.Vector) bool {
	if node.GetNodeType() != plan.Node_TABLE_SCAN || !node.GetIndexScanInfo().IsIndexScan ||
		len(node.GetFilterList()) != 1 || len(filters) != 1 {
		return false
	}
	fn := filters[0].GetF()
	if fn.GetFunc().GetObjName() != "prefix_in" || len(fn.Args) != 2 {
		return false
	}
	col := fn.Args[0].GetCol()
	cols := node.GetTableDef().GetCols()
	if col == nil || col.ColPos < 0 || int(col.ColPos) >= len(cols) ||
		cols[col.ColPos].GetName() != catalog.IndexTableIndexColName {
		return false
	}
	rhs := fn.Args[1]
	data := rhs.GetVec().GetData()
	if folded := rhs.GetFold(); folded != nil && !folded.IsConst {
		data = folded.Data
	}
	// This optional metadata probe is for short prefix lists only.
	return len(data) > 0 && len(data) <= 4<<10 && prefixes.UnmarshalBinary(data) == nil
}
