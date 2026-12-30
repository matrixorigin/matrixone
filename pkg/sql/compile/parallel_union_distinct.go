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

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/dispatch"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/shuffle"
	"github.com/matrixorigin/matrixone/pkg/sql/physical"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

// autoLocalSpillTarget applies the ordinary automatic spill policy once to
// the local stage. This snapshot is a sizing hint, not a grant. Never round
// insufficient headroom up to the per-worker floor to admit more workers.
func (c *Compile) autoLocalSpillTarget() int64 {
	q := c.pn.GetQuery()
	if q == nil || q.StmtType != plan.Query_SELECT || queryMayProduceGroupingSentinels(q) {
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
	target := colexec.AutoSpillTarget(available)
	if target < 2*colexec.AutoSpillTarget(0) {
		return 0
	}
	return target
}

type distinctPlacement struct {
	worker engine.Node
	keys   []int32
	owners int
}

// Keep the input gathers intact. A complete tuple is routed to one local
// owner only after the input streams reach the coordinator.
func (c *Compile) parallelUnionDistinct(node *plan.Node, preserveOwners bool, inputs ...[]*Scope) distinctPlacement {
	if node == nil || node.NodeType != plan.Node_UNION || node.Stats == nil ||
		c.IsTpQuery() || c.isPrepare || c.effectiveNCPU() <= 1 || len(node.ProjectList) == 0 {
		return distinctPlacement{}
	}
	worker, ok := c.coordinatorQueryWorker()
	if !ok {
		return distinctPlacement{}
	}
	dop := min(c.capFanoutByMaxDop(int(c.effectiveNCPU())), int(node.Stats.Dop))
	if dop <= 1 {
		return distinctPlacement{}
	}
	local := len(c.cnList) == 1
	for _, scopes := range inputs {
		if len(scopes) == 0 {
			return distinctPlacement{}
		}
		for _, s := range scopes {
			if s == nil || s.Proc == nil || (local && !sameExecutionNode(s.NodeInfo, worker)) {
				return distinctPlacement{}
			}
		}
	}
	keys := completeUnionKeys(node)
	if len(keys) == 0 {
		return distinctPlacement{}
	}
	floor := colexec.AutoSpillTarget(0)
	switch {
	case !local:
		if node.SpillMem != 0 || !preserveOwners || c.execType != plan2.ExecTypeAP_MULTICN {
			return distinctPlacement{}
		}
		dop = c.distributedDistinctOwners(node, worker, dop, inputs)
	case worker.Addr != c.addr:
		return distinctPlacement{}
	case node.SpillMem != 0:
		dop = min(dop, int(node.SpillMem/floor))
	default:
		// Repartition only when even the estimated fixed-width payload
		// warrants another hash owner. Each of the two feeders also needs
		// a routing batch and a handoff batch per destination.
		var width int64
		for _, col := range node.ProjectList {
			width += int64(types.MustTypeFromPlan(col.Typ).TypeSize())
		}
		payload := node.Stats.Outcnt * float64(width)
		if payload < float64(floor) || math.IsNaN(payload) || math.IsInf(payload, 0) {
			return distinctPlacement{}
		}
		unit := floor + 4*objectio.BlockMaxRows*width
		dop = min(dop, int(c.autoLocalSpillTarget()/unit))
	}
	if dop <= 1 {
		return distinctPlacement{}
	}
	return distinctPlacement{worker: worker, keys: keys, owners: dop}
}

func (c *Compile) distributedDistinctOwners(node *plan.Node, worker engine.Node, dop int, inputs [][]*Scope) int {
	q := c.pn.GetQuery()
	if q == nil || q.StmtType != plan.Query_SELECT || queryMayProduceGroupingSentinels(q) ||
		worker.Id == "" || c.proc == nil {
		return 1
	}
	remote := false
	for _, scopes := range inputs {
		owners, ok := stageOwners(scopes, c.cnList)
		if !ok {
			return 1
		}
		remote = remote || len(owners) > 1 || !owners[worker.Id]
	}
	if !remote {
		return 1
	}
	limit := c.localQueryRemaining()
	input := projectInput(node)
	payload := input.payload().Dense
	batch := input.batchBytes()
	return physical.DistinctOwners(min(dop, worker.Mcpu, shuffle.MaxOwnedBuckets), payload, batch,
		uint64(colexec.ResolveSpillThreshold(0)), uint64(colexec.AutoSpillTarget(0)), limit)
}

func completeUnionKeys(node *plan.Node) []int32 {
	if len(node.PhysicalEqualityKeyList) > 0 && len(node.PhysicalEqualityKeyList) != len(node.ProjectList) {
		return nil
	}
	keys := make([]int32, len(node.ProjectList))
	for i, expr := range node.ProjectList {
		if expr == nil || expr.GetCol() == nil || expr.GetCol().RelPos != 0 || expr.GetCol().ColPos != int32(i) {
			return nil
		}
		// typeswitch:partial Use one owner for decimal256 and year until their shuffle hashes are verified against DISTINCT equality.
		switch types.T(expr.Typ.Id) {
		case types.T_bool, types.T_int8, types.T_int16, types.T_int32, types.T_int64,
			types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
			types.T_decimal64, types.T_decimal128, types.T_date, types.T_datetime,
			types.T_timestamp, types.T_time:
		default:
			return nil
		}
		if len(node.PhysicalEqualityKeyList) > 0 {
			physical := node.PhysicalEqualityKeyList[i]
			if physical == nil || physical.GetCol() == nil ||
				physical.GetCol().RelPos != 0 || physical.GetCol().ColPos != int32(i) {
				return nil
			}
			visibleType, physicalType := expr.Typ, physical.Typ
			visibleType.NotNullable, physicalType.NotNullable = false, false
			if !proto.Equal(&visibleType, &physicalType) {
				return nil
			}
		}
		keys[i] = int32(i)
	}
	return keys
}

// Only a mergeable aggregate may consume the disjoint complete owners without
// gathering first. Each owner still deduplicates full UNION tuples, and the
// aggregate's ordinary MergeGroup completes keys shared by different owners.
func canPreserveParallelUnionDistinctOwners(aggregate, union *plan.Node) bool {
	return aggregate != nil && aggregate.NodeType == plan.Node_AGG && len(aggregate.GroupBy) > 0 &&
		union != nil && union.NodeType == plan.Node_UNION &&
		len(union.Children) == 2 && union.Limit == nil && union.Offset == nil &&
		len(union.OrderBy) == 0 && len(union.FilterList) == 0 && !union.FilterIsBarrier &&
		aggregate.ExtraOptions == "" && !slices.Contains(aggregate.GroupingFlag, false) &&
		!nodeHasUserLevelLockFunction(union) && !nodeHasUserLevelLockFunction(aggregate)
}

func (c *Compile) compileParallelUnionDistinctOwners(node *plan.Node, left, right []*Scope, p distinctPlacement) []*Scope {
	keys, dop := p.keys, p.owners
	distributedAuto := node.SpillMem == 0 && len(c.cnList) > 1
	inputs := [][]*Scope{left, right}
	// Every extra independent source carries both a routing and a handoff
	// batch per destination. Accept a fanout only inside the stage budget.
	n := len(left) + len(right)
	if node.SpillMem == 0 && n > len(inputs) && n <= dop && c.workersAreOnlyCoordinator() {
		var width int64
		for _, e := range node.ProjectList {
			width += int64(types.MustTypeFromPlan(e.Typ).TypeSize())
		}
		unit := colexec.AutoSpillTarget(0) + 2*int64(n)*objectio.BlockMaxRows*width
		if bound := int(c.autoLocalSpillTarget() / unit); bound >= n {
			dop = min(dop, bound)
			inputs = make([][]*Scope, 0, n)
			for _, side := range [][]*Scope{left, right} {
				for i := range side {
					inputs = append(inputs, side[i:i+1:i+1])
				}
			}
		}
	}
	owners := c.newScopeListWithNode(dop, len(inputs), p.worker)
	feeders := make([]*Scope, len(inputs))
	for i, ss := range inputs {
		feeders[i] = c.newMergeScope(ss)
	}
	for i, source := range feeders {
		router := shuffle.NewArgument()
		router.ShuffleType = int32(plan.ShuffleType_Hash)
		router.ShuffleKeyColumns = append([]int32(nil), keys...)
		router.BucketNum = int32(dop)
		router.DrainAllBuckets = true
		if distributedAuto {
			// The distributed placement caps its owners to the local exchange
			// limit. Account the two routers' output with the query as well.
			router.OwnedOutput = true
			router.OwnedColumnCount = len(node.ProjectList)
		}
		router.SetAnalyzeControl(c.anal.curNodeIdx, false)
		source.setRootOperator(router)
		send, err := constructLocalDispatchFromScopes(i, owners, source)
		if err != nil {
			panic(err) // placement and receiver shape were established above
		}
		send.FuncId = dispatch.ShuffleToAllFunc
		send.ShuffleType = plan2.ShuffleToRegIndex
		send.SetAnalyzeControl(c.anal.curNodeIdx, false)
		source.setRootOperator(send)
		source.IsEnd = true
	}
	owners[0].PreScopes = append(owners[0].PreScopes, feeders...)
	for _, owner := range owners {
		op := c.constructDistinctSetGroup(node)
		if distributedAuto {
			op.LocalAutoSpillShares = dop
		} else {
			op.SpillMem = node.SpillMem / int64(dop)
		}
		op.SetAnalyzeControl(c.anal.curNodeIdx, c.anal.isFirst)
		owner.setRootOperator(op)
	}
	c.anal.isFirst = false
	return owners
}
