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
// multi-lane aggregate by several owners. Each lane's partial Group routes its
// groups by a hash of the complete key to one owner, so every owner merges a
// disjoint set of groups and the owners run in parallel. Without it one
// goroutine merges lanes x groups partial rows after all lanes have finished
// (TPC-H Q16 at 32 lanes: 0.89M partial rows, ~70 ms on one core).
func (c *Compile) tryPartitionFinalMerge(
	n, child *plan.Node,
	ss []*Scope,
	aggs []aggexec.AggFuncExecExpression,
	groupingAware bool,
	hashMode int32,
	keyNullable bool,
) *Scope {
	if c.IsTpQuery() || c.isPrepare || c.ncpu <= 1 || c.addr == "" || len(c.cnList) != 1 ||
		c.cnList[0].Addr != c.addr || groupingAware || len(n.GroupBy) == 0 ||
		(len(n.GroupingFlag) != 0 && (len(n.GroupingFlag) != len(n.GroupBy) || slices.Contains(n.GroupingFlag, false))) ||
		len(n.GroupByHashKey) != 0 {
		return nil
	}
	if _, expands := plan2.DecodeGroupingSetExpandOption(child.ExtraOptions); expands {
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
	dop := min(lanes, c.capFanoutByMaxDop(c.ncpu))
	if dop < 2 {
		return nil
	}

	owners := c.newScopeListWithNode(dop, len(ss), c.cnList[0])
	sends := make([]*dispatch.Dispatch, len(ss))
	for i, s := range ss {
		send, err := constructLocalDispatchFromScopes(i, owners, s)
		if err != nil {
			for _, built := range sends[:i] {
				built.Release()
			}
			ReleaseScopes(owners)
			return nil
		}
		sends[i] = send
	}
	for i, s := range ss {
		route := shuffle.NewArgument()
		route.ShuffleType = int32(plan.ShuffleType_Hash)
		route.ShuffleKeyColumns = append([]int32(nil), keys...)
		route.BucketNum, route.DrainAllBuckets = int32(dop), true
		route.SetAnalyzeControl(c.anal.curNodeIdx, false)
		s.setRootOperator(route)
		send := sends[i]
		send.FuncId, send.ShuffleType = dispatch.ShuffleToAllFunc, plan2.ShuffleToRegIndex
		send.SetAnalyzeControl(c.anal.curNodeIdx, false)
		s.setRootOperator(send)
		s.IsEnd = true
	}
	owners[0].PreScopes = append(owners[0].PreScopes, ss...)

	currentFirstFlag := c.anal.isFirst
	for _, owner := range owners {
		arg := constructMergeGroup(n, child, aggs, false)
		arg.PartialHashMode, arg.PartialKeyNullable = hashMode, keyNullable
		arg.SpillMem = n.SpillMem / int64(dop)
		arg.SetAnalyzeControl(c.anal.curNodeIdx, currentFirstFlag)
		owner.setRootOperator(arg)
	}
	c.anal.isFirst = false
	// One consumer, as before: a k-way merge of sorted owner outputs costs more
	// than sorting the merged groups once (Q16: 22 ms vs 10 ms).
	return c.newMergeScope(owners)
}
