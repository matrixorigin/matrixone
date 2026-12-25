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
	"math"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/dispatch"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/group"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/shuffle"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
)

// A pure partial Group exposes its complete keys in output positions 0..n-1.
// Keep the fixed-width NDV anchor for admission only. It does not predict
// skew: a hot anchor may still have many distinct complete keys.
func finalDistinctKey(n, child *plan.Node) (int32, float64, float64) {
	if n == nil || child == nil || n.NodeType != plan.Node_AGG || n.Stats == nil ||
		n.Stats.HashmapStats == nil || n.Stats.HashmapStats.Shuffle ||
		len(n.GroupBy) == 0 || len(n.AggList) != 0 || len(n.GroupByHashKey) != 0 ||
		len(n.PhysicalEqualityKeyList) != 0 || n.ExtraOptions != "" || n.RollupFilter ||
		(len(n.GroupingFlag) > 0 && (len(n.GroupingFlag) != len(n.GroupBy) || slices.Contains(n.GroupingFlag, false))) ||
		len(n.FilterList) != 0 || n.FilterIsBarrier || len(n.RuntimeFilterBuildList)+len(n.RuntimeFilterProbeList) != 0 ||
		n.Limit != nil || n.Offset != nil || len(n.OrderBy) != 0 || !isIdentityGroupByProjection(n) {
		return -1, 0, 0
	}
	if _, expands := plan2.DecodeGroupingSetExpandOption(child.ExtraOptions); expands {
		return -1, 0, 0
	}
	best := int32(-1)
	ndv, keyBytes := float64(0), 0
	carriers := make([]plan.Type, 0, len(n.GroupBy))
	for i, key := range n.GroupBy {
		if key == nil || key.GetCol() == nil || key.GetCol().RelPos != 0 ||
			key.GetCol().ColPos < 0 || int(key.GetCol().ColPos) >= len(child.ProjectList) {
			return -1, 0, 0
		}
		in := child.ProjectList[key.GetCol().ColPos]
		if in == nil || key.Typ.PadSpace || in.Typ.PadSpace ||
			key.Typ.Id != in.Typ.Id || key.Typ.Charset != in.Typ.Charset ||
			key.Typ.Width != in.Typ.Width || key.Typ.Scale != in.Typ.Scale {
			return -1, 0, 0
		}
		// typeswitch:partial only DATE and integer routing keys have a proven hash representation here.
		switch types.T(key.Typ.Id) {
		case types.T_int8, types.T_int16, types.T_int32, types.T_int64,
			types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64, types.T_date:
			if key.Ndv > ndv && !math.IsInf(key.Ndv, 0) {
				best, ndv = int32(i), key.Ndv
			}
		case types.T_char, types.T_varchar:
			if key.Typ.Charset != uint32(types.CharsetLegacy) && key.Typ.Charset != uint32(types.CharsetBinary) &&
				key.Typ.Charset != uint32(types.CharsetUTF8) {
				return -1, 0, 0
			}
		default:
			return -1, 0, 0
		}
		keyBytes += types.MustTypeFromPlan(key.Typ).TypeSize()
		carriers = append(carriers, key.Typ)
	}
	width, ok := plan2.MaterializedDeclaredRowSize(carriers)
	// Group retains one output vector slot per key per distinct row. Do not
	// exchange a tiny result, or split a threshold that even these carriers
	// already exceed on the estimate. Exclude both guessed string payload
	// and hash-table overhead (the executable map representation may vary).
	const minOwnerBytes = 128 << 20
	carrierBytes := float64(keyBytes) * n.Stats.Outcnt
	if !ok || best < 0 || n.Stats.Outcnt <= 0 || math.IsNaN(n.Stats.Outcnt) || math.IsInf(n.Stats.Outcnt, 0) ||
		carrierBytes < minOwnerBytes || (n.SpillMem > 0 && carrierBytes > float64(n.SpillMem)) {
		return -1, 0, 0
	}
	return best, ndv, width
}

// A DISTINCT set operation inserts its complete inputs into a membership
// table. Copies left by independent partial groups cannot change the result;
// never elide the global merge through a limit, ALL, or shared input.
func distinctConsumedBySet(q *plan.Query, aggregate *plan.Node) bool {
	for id, node := range q.Nodes {
		if node == nil || (node.NodeType != plan.Node_INTERSECT && node.NodeType != plan.Node_MINUS) || node.Limit != nil || node.Offset != nil || len(node.Children) != 2 {
			continue
		}
		for _, child := range node.Children {
			if child < 0 || int(child) >= len(q.Nodes) || q.Nodes[child] == nil {
				continue
			}
			input := q.Nodes[child]
			if input.NodeType == plan.Node_PROJECT && input.Limit == nil && input.Offset == nil && len(input.FilterList) == 0 && len(input.Children) == 1 && input.Children[0] >= 0 && int(input.Children[0]) < len(q.Nodes) {
				input = q.Nodes[input.Children[0]]
			}
			if input == aggregate && setMembershipBlockingDistinctOutput(q, child, make(map[int32]bool)) && setMembershipInputsAreTotal(q, int32(id)) {
				return true
			}
		}
	}
	return false
}

// localOwnerDop returns how many local owners may split one stage of lanes, or
// 0 to keep one owner. Each owner needs minOwnerSpill of the spill threshold
// (or of the automatic target) plus two batches of width-byte rows, and the
// owners may take at most half of the available query memory. routeNDV below
// the owner count would leave owners idle.
func (c *Compile) localOwnerDop(spillMem int64, lanes int, width, routeNDV float64) int {
	const minOwnerSpill = 128 << 20
	unit := float64(minOwnerSpill) + 2*float64(objectio.BlockMaxRows)*width
	capacity := int(spillMem / minOwnerSpill)
	if spillMem == 0 {
		capacity = int(float64(c.autoLocalSpillTarget()) / unit)
	}
	dop := min(shuffle.MaxOwnedBuckets, c.capFanoutByMaxDop(int(c.effectiveNCPU())), lanes, capacity)
	if dop < 2 || routeNDV < float64(dop) {
		return 0
	}
	budget, err := c.proc.GetExecutionResourceBudget()
	if err != nil {
		return 0
	}
	available, err := budget.AvailableMemory()
	if err != nil {
		return 0
	}
	// A router, two key-vector batches and room for a useful
	// hash owner. Leave half the snapshot for concurrent stages; allocations
	// remain subject to the live query budget.
	for dop > 1 && unit > float64(available)/(2*float64(dop)) {
		dop--
	}
	if dop < 2 {
		return 0
	}
	return dop
}

func (c *Compile) tryPartitionFinalDistinct(n, child *plan.Node, ss []*Scope) *Scope {
	// As for local parallel UNION DISTINCT, never multiply the auto spill
	// minimum or change an explicit small threshold into independent grants.
	const minOwnerSpill = 128 << 20
	if c.IsTpQuery() || c.isPrepare || c.effectiveNCPU() <= 1 || c.addr == "" || len(c.cnList) != 1 ||
		c.cnList[0].Addr != c.addr || (n.SpillMem != 0 && n.SpillMem < 2*minOwnerSpill) {
		return nil
	}
	key, ndv, width := finalDistinctKey(n, child)
	q := c.pn.GetQuery()
	if key < 0 || q == nil || queryMayProduceGroupingSentinels(q) {
		return nil
	}
	lanes := 0
	for _, s := range ss {
		if s == nil || s.Proc == nil || s.HasPartialResults || s.IsEnd || s.IsRemote ||
			s.NodeInfo.Mcpu < 1 || s.NodeInfo.Addr != c.addr || !sameExecutionNode(s.NodeInfo, c.cnList[0]) {
			return nil
		}
		if partial, ok := s.RootOp.(*group.Group); !ok || partial.NeedEval || len(partial.Aggs) != 0 {
			return nil
		}
		lanes += s.NodeInfo.Mcpu
	}
	dop := c.localOwnerDop(n.SpillMem, lanes, width, ndv)
	if dop < 2 {
		return nil
	}

	if distinctConsumedBySet(q, n) {
		return c.newMergeScope(ss)
	}
	owners := c.newScopeListWithNode(dop, 1, c.cnList[0])
	// The gatherer is a single local producer; construct the dispatch before
	// adding connectors to input scopes so fallback never needs to undo them.
	send, err := constructLocalDispatchFromScopes(0, owners, &Scope{NodeInfo: scopeNodeWithMcpu(c.cnList[0], 1)})
	if err != nil {
		ReleaseScopes(owners)
		return nil
	}
	source := c.newMergeScope(ss)
	route := shuffle.NewArgument()
	// Equal groups must share an owner; the converse need not hold. Route
	// plain general_ci text as payload only; the final Group still compares
	// every original key. The fixed-width anchor guarantees a nonempty tuple.
	// A hot routing tuple can limit parallelism even with high estimated NDV.
	route.ShuffleType = int32(plan.ShuffleType_Hash)
	for i, k := range n.GroupBy {
		if (k.Typ.Id == int32(types.T_char) || k.Typ.Id == int32(types.T_varchar)) && k.Typ.Charset == uint32(types.CharsetUTF8) {
			continue
		}
		route.ShuffleKeyColumns = append(route.ShuffleKeyColumns, int32(i))
	}
	route.BucketNum, route.DrainAllBuckets, route.OwnedOutput, route.OwnedColumnCount = int32(dop), true, true, len(n.GroupBy)
	route.SetAnalyzeControl(c.anal.curNodeIdx, false)
	source.setRootOperator(route)
	send.FuncId, send.ShuffleType = dispatch.ShuffleToAllFunc, plan2.ShuffleToRegIndex
	send.SetAnalyzeControl(c.anal.curNodeIdx, false)
	source.setRootOperator(send)
	source.IsEnd = true
	owners[0].PreScopes = append(owners[0].PreScopes, source)
	for _, owner := range owners {
		g := group.NewArgument()
		g.NeedEval, g.SpillMem = true, n.SpillMem/int64(dop)
		g.GroupBy = make([]*plan.Expr, len(n.GroupBy))
		for i, k := range n.GroupBy {
			g.GroupBy[i] = plan2.GetColExpr(k.Typ, 0, int32(i))
		}
		g.SetAnalyzeControl(c.anal.curNodeIdx, false)
		owner.setRootOperator(g)
	}
	// No distribution claim escapes this stage.
	return c.newMergeScope(owners)
}
