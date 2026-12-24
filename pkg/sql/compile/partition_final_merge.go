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
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/dispatch"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/group"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/shuffle"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
)

// finalMergeRouteKeys returns the partial key columns that route a partial
// group to its final owner. Equal groups must reach the same owner; the
// converse need not hold, because every owner still compares all keys. A key
// routes only when the complete-key shuffle hash (keycodec.ComputeXXHash) and
// the owner's hash table agree on its equality: integers and DATE by value,
// CHAR without trailing spaces and VARCHAR/TEXT byte by byte. That covers the
// bytewise collations, utf8mb4_general_ci included (see RuneStorageType); UCA
// and PAD SPACE keys travel as payload. No routing key means no split.
func finalMergeRouteKeys(n *plan.Node) []int32 {
	var keys []int32
	for i, key := range n.GroupBy {
		if key == nil {
			return nil
		}
		// typeswitch:partial only keys whose routing hash matches group equality.
		switch types.T(key.Typ.Id) {
		case types.T_int8, types.T_int16, types.T_int32, types.T_int64,
			types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64, types.T_date:
			keys = append(keys, int32(i))
		case types.T_char, types.T_varchar, types.T_text:
			if !key.Typ.PadSpace && !types.IsUnicodeCollation(uint8(key.Typ.Charset)) {
				keys = append(keys, int32(i))
			}
		}
	}
	return keys
}

// finalMergeSplitMinRows is the least number of partial rows, bounded from
// statistics, for which several final owners pay off. One goroutine merges
// about 40 ns per partial row (Q16 on an M5: 0.50M rows in 19 ms), while the
// owners' pipelines cost about 1-2 ms on a small aggregate. The bound can
// overstate the groups by far, so start well above that break-even.
const finalMergeSplitMinRows = 1 << 20

// finalMergeGroupBound bounds the number of groups by the product of the keys'
// column NDVs from table statistics. Unlike the node's row estimate it does not
// depend on join or filter selectivity. Zero means unknown.
func finalMergeGroupBound(n *plan.Node) float64 {
	bound := 1.0
	for _, key := range n.GroupBy {
		if key == nil || !(key.Ndv >= 1) || math.IsInf(key.Ndv, 0) {
			return 0
		}
		bound *= key.Ndv
	}
	return bound
}

// tryPartitionFinalMerge replaces the single final MergeGroup of a local
// multi-lane aggregate by several owners. The lanes' partial groups go to
// routers that send each group by a hash of its complete key to one owner, so
// every owner merges a disjoint set of groups and the owners run in parallel.
// Without it one goroutine merges lanes x groups partial rows after all lanes
// have finished (TPC-H Q16 at 32 lanes: 0.89M partial rows, ~70 ms on one
// core). Each router buffers through its own statement-accounted shuffle, and
// owners are admitted like the final DISTINCT split: each takes at least
// 128 MiB of the automatic spill target and room in the query memory budget.
func (c *Compile) tryPartitionFinalMerge(
	n, child *plan.Node,
	ss []*Scope,
	aggs []aggexec.AggFuncExecExpression,
	groupingAware bool,
	hashMode int32,
	keyNullable bool,
) *Scope {
	// Only the automatic spill mode splits. An explicit threshold would have to
	// be divided among the owners, and a hot routing value can leave one owner
	// with nearly every group and a fraction of the threshold.
	if c.IsTpQuery() || c.isPrepare || c.effectiveNCPU() <= 1 || c.addr == "" || len(c.cnList) != 1 ||
		c.cnList[0].Addr != c.addr || groupingAware || len(n.GroupBy) == 0 ||
		(len(n.GroupingFlag) != 0 && (len(n.GroupingFlag) != len(n.GroupBy) || slices.Contains(n.GroupingFlag, false))) ||
		len(n.GroupByHashKey) != 0 || n.SpillMem != 0 {
		return nil
	}
	if _, expands := plan2.DecodeGroupingSetExpandOption(child.ExtraOptions); expands {
		return nil
	}
	q := c.pn.GetQuery()
	if q == nil || queryMayProduceGroupingSentinels(q) {
		return nil
	}
	keys := finalMergeRouteKeys(n)
	if len(keys) == 0 {
		return nil
	}
	lanes := 0
	for _, s := range ss {
		if s == nil || s.Proc == nil || s.HasPartialResults || s.IsEnd || s.IsRemote ||
			s.NodeInfo.Mcpu < 1 || s.NodeInfo.Addr != c.addr || !sameExecutionNode(s.NodeInfo, c.cnList[0]) {
			return nil
		}
		if _, ok := s.RootOp.(*group.Group); !ok {
			return nil
		}
		lanes += s.NodeInfo.Mcpu
	}
	if float64(lanes)*finalMergeGroupBound(n) < finalMergeSplitMinRows {
		return nil
	}
	// An owned shuffle checks the partial schema: keys, then state columns.
	// Routers buffer up to a block of rows per owner before they hand it over,
	// where the single merge consumed each partial batch at once. Admit only
	// fixed-width states, so that the buffers are bounded by the declared
	// width: an encoded sketch or saved-argument state can take kilobytes per
	// group (approx_count_distinct, median).
	states, ok, err := group.PartialStateTypes(c.proc.Mp(), aggs)
	if err != nil || !ok {
		return nil
	}
	stateWidth := 0
	for _, typ := range states {
		if typ.IsVarlen() {
			return nil
		}
		stateWidth += typ.TypeSize()
	}
	carriers := make([]plan.Type, len(n.GroupBy))
	routeNDV := 1.0
	for i, key := range n.GroupBy {
		carriers[i] = key.Typ
	}
	for _, i := range keys {
		routeNDV *= n.GroupBy[i].Ndv
	}
	width, ok := plan2.MaterializedDeclaredRowSize(carriers)
	if !ok {
		return nil
	}
	dop := c.localOwnerDop(n.SpillMem, lanes, width+float64(stateWidth), routeNDV)
	if dop < 2 {
		return nil
	}

	// Construct every dispatch before changing an input scope, so that a
	// refusal leaves the plain merge to the caller.
	routers := c.newScopeListWithNode(dop, len(ss), c.cnList[0])
	owners := c.newScopeListWithNode(dop, dop, c.cnList[0])
	feeds := make([]*dispatch.Dispatch, 0, len(ss))
	sends := make([]*dispatch.Dispatch, 0, dop)
	release := func() {
		for _, d := range append(feeds, sends...) {
			d.Release()
		}
		ReleaseScopes(routers)
		ReleaseScopes(owners)
	}
	for i, s := range ss {
		feed, err := constructLocalDispatchFromScopes(i, routers, s)
		if err != nil {
			release()
			return nil
		}
		feeds = append(feeds, feed)
	}
	for j, router := range routers {
		send, err := constructLocalDispatchFromScopes(j, owners, router)
		if err != nil {
			release()
			return nil
		}
		sends = append(sends, send)
	}

	// Lanes hand whole partial batches to any router; a router owns its
	// shuffle pool alone, within the owned pool's holder limit.
	for i, s := range ss {
		feeds[i].FuncId = dispatch.SendToAnyLocalFunc
		feeds[i].SetAnalyzeControl(c.anal.curNodeIdx, false)
		s.setRootOperator(feeds[i])
		s.IsEnd = true
	}
	routers[0].PreScopes = append(routers[0].PreScopes, ss...)
	for j, router := range routers {
		route := shuffle.NewArgument()
		route.ShuffleType = int32(plan.ShuffleType_Hash)
		route.ShuffleKeyColumns = append([]int32(nil), keys...)
		route.BucketNum, route.DrainAllBuckets = int32(dop), true
		route.OwnedOutput, route.OwnedColumnCount = true, len(n.GroupBy)+len(states)
		route.SetAnalyzeControl(c.anal.curNodeIdx, false)
		router.setRootOperator(route)
		sends[j].FuncId, sends[j].ShuffleType = dispatch.ShuffleToAllFunc, plan2.ShuffleToRegIndex
		sends[j].SetAnalyzeControl(c.anal.curNodeIdx, false)
		router.setRootOperator(sends[j])
		router.IsEnd = true
	}
	owners[0].PreScopes = append(owners[0].PreScopes, routers...)

	currentFirstFlag := c.anal.isFirst
	for _, owner := range owners {
		arg := constructMergeGroup(n, child, aggs, false)
		arg.PartialHashMode, arg.PartialKeyNullable = hashMode, keyNullable
		arg.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
		owner.setRootOperator(arg)
	}
	c.anal.isFirst = false
	// One consumer, as before: a k-way merge of sorted owner outputs costs more
	// than sorting the merged groups once (Q16: 22 ms vs 10 ms).
	return c.newMergeScope(owners)
}
