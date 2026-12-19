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
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/group"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashjoin"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm"
)

// windowGroupPartition proves ownership, not cardinality: a partition containing
// the Group's shuffle key cannot span different aggregate buckets. Keep casts,
// custom equality keys, partial groups and multi-CN placement on the old path.
func (c *Compile) windowGroupPartition(node *plan.Node, nodes []*plan.Node) *plan.Node {
	if c.isPrepare || c.IsTpQuery() || len(c.cnList) != 1 || len(node.Children) != 1 ||
		len(node.WinSpecList) == 0 || node.SpillMem < 0 || !simplePartitionWindow(node) {
		return nil
	}
	partition := nodes[node.Children[0]]
	if partition.NodeType != plan.Node_PARTITION || len(partition.Children) != 1 ||
		partition.Limit != nil || partition.Offset != nil || partition.PartitionByCount != 0 ||
		partition.PartitionAlgorithm != plan.Node_PARTITION_ALGORITHM_SORT || len(partition.FilterList) != 0 {
		return nil
	}
	group := nodes[partition.Children[0]]
	for _, n := range []*plan.Node{partition, node} {
		if c.requiresCoordinator(n) {
			return nil
		}
	}
	if group.NodeType == plan.Node_PROJECT && len(group.Children) == 1 {
		join := nodes[group.Children[0]]
		if fullJoinOwnsWindowKey(group, join, partition) {
			return partition
		}
		return nil
	}
	if group.NodeType != plan.Node_AGG || group.Stats == nil || group.Stats.Dop <= 1 ||
		group.Limit != nil || group.Offset != nil || len(group.OrderBy) != 0 ||
		len(group.GroupByHashKey) != 0 || group.ExtraOptions != "" ||
		!c.canCompileShuffleGroup(group) || group.Stats.HashmapStats.ShuffleMethod != plan.ShuffleMethod_Normal {
		return nil
	}
	for _, present := range group.GroupingFlag {
		if !present {
			return nil
		}
	}
	shuffleKey := group.Stats.HashmapStats.ShuffleColIdx
	for _, key := range partition.OrderBy {
		col := key.Expr.GetCol()
		if col == nil || col.RelPos != 0 || col.ColPos < 0 || int(col.ColPos) >= len(group.ProjectList) ||
			!types.T(key.Expr.Typ.Id).IsInteger() {
			continue
		}
		producer := group.ProjectList[col.ColPos].GetCol()
		if producer != nil && producer.RelPos == -1 && producer.ColPos == shuffleKey {
			return partition
		}
	}
	return nil
}

func simplePartitionWindow(node *plan.Node) bool {
	for _, expr := range node.WinSpecList {
		w := expr.GetW()
		if w == nil || len(w.PartitionBy) == 0 || w.WindowFunc.GetF() == nil {
			return false
		}
		for _, key := range w.PartitionBy {
			if key.GetCol() == nil {
				return false
			}
		}
		for _, order := range w.OrderBy {
			if order == nil || order.Expr.GetCol() == nil {
				return false
			}
		}
		for _, arg := range w.WindowFunc.GetF().Args {
			if arg.GetCol() == nil && arg.GetLit() == nil {
				return false
			}
		}
		if w.Frame != nil {
			for _, bound := range []*plan.FrameBound{w.Frame.Start, w.Frame.End} {
				if bound != nil && bound.Val != nil && bound.Val.GetLit() == nil {
					return false
				}
			}
		}
	}
	return len(node.WinSpecList) > 0
}

// A lone left (or right) key is not enough: rows present only on the other
// side would all acquire a NULL window key in different shuffle buckets.
func fullJoinOwnsWindowKey(project, join, part *plan.Node) bool {
	if join.NodeType != plan.Node_JOIN || join.JoinType != plan.Node_OUTER || join.Stats == nil ||
		join.Stats.Dop <= 1 || project.Limit != nil || project.Offset != nil || len(project.OrderBy) != 0 {
		return false
	}
	h := join.Stats.HashmapStats
	if h == nil || !h.Shuffle || h.ShuffleType != plan.ShuffleType_Hash || h.ShuffleMethod != plan.ShuffleMethod_Normal ||
		h.ShuffleTypeForMultiCN != plan.ShuffleTypeForMultiCN_Simple || h.ShuffleColIdx < 0 || int(h.ShuffleColIdx) >= len(join.OnList) {
		return false
	}
	eq := windowBuiltinArgs(join.OnList[h.ShuffleColIdx], function.EQUAL, 2)
	if eq == nil || eq[0].GetCol() == nil || eq[1].GetCol() == nil || eq[0].GetCol().RelPos != 0 ||
		eq[1].GetCol().RelPos != 1 || eq[0].Typ.Id != eq[1].Typ.Id || !types.T(eq[0].Typ.Id).IsInteger() {
		return false
	}
	for _, by := range part.OrderBy {
		key := windowInputSlot(by.GetExpr(), project.ProjectList)
		if key == nil || key.Typ.Id != eq[0].Typ.Id {
			continue
		}
		pair := windowBuiltinArgs(key, function.COALESCE, 2)
		if pair == nil {
			cs := windowBuiltinArgs(key, function.CASE, 3)
			if cs == nil {
				continue
			}
			test := windowBuiltinArgs(cs[0], function.ISNOTNULL, 1)
			if test == nil || !sameWindowColumn(test[0], cs[1]) {
				continue
			}
			pair = cs[1:]
		}
		a, b := windowInputSlot(pair[0], join.ProjectList), windowInputSlot(pair[1], join.ProjectList)
		if (sameWindowColumn(a, eq[0]) && sameWindowColumn(b, eq[1])) ||
			(sameWindowColumn(b, eq[0]) && sameWindowColumn(a, eq[1])) {
			return true
		}
	}
	return false
}

func windowBuiltinArgs(e *plan.Expr, id int32, arity int) []*plan.Expr {
	f := e.GetF()
	if f == nil || f.Func == nil || len(f.Args) != arity {
		return nil
	}
	fid, _ := function.DecodeOverloadID(f.Func.Obj)
	if fid != id {
		return nil
	}
	return f.Args
}

func windowInputSlot(e *plan.Expr, list []*plan.Expr) *plan.Expr {
	col := e.GetCol()
	if col == nil || col.RelPos != 0 || col.ColPos < 0 || int(col.ColPos) >= len(list) {
		return nil
	}
	return list[col.ColPos]
}

func sameWindowColumn(a, b *plan.Expr) bool {
	x, y := a.GetCol(), b.GetCol()
	return x != nil && y != nil && x.RelPos == y.RelPos && x.ColPos == y.ColPos && a.Typ.Id == b.Typ.Id
}

func isWindowJoinOwner(s *Scope, index, count, dop int) bool {
	op := s.RootOp
	if op == nil || op.OpType() != vm.Projection || op.GetOperatorBase().NumChildren() != 1 {
		return false
	}
	j, ok := op.GetOperatorBase().GetChildren(0).(*hashjoin.HashJoin)
	if !ok || !j.IsShuffle || !j.IsFullOuter() || j.NumCPU > 1 {
		return false
	}
	return (count == 1 && j.ShuffleIdx == -1 && s.NodeInfo.Mcpu == dop) ||
		(count == dop && s.NodeInfo.Mcpu == 1 && j.ShuffleIdx == int32(index))
}

func (c *Compile) compileGroupPartitionWindow(node, partition *plan.Node, ss []*Scope, joinDop int) []*Scope {
	owners := 0
	for i, scope := range ss {
		// The direct shuffled AGG must still be the physical producer:
		// reject collects, dispatches, partial aggregates or a replaced root.
		g, ok := scope.RootOp.(*group.Group)
		owned := ok && g.NeedEval && !g.DynamicGrouping
		if joinDop > 0 {
			owned = isWindowJoinOwner(scope, i, len(ss), joinDop)
		}
		if !owned || scope.HasPartialResults || scope.NodeInfo.Addr != c.addr {
			owners = 0
			break
		}
		owners += max(scope.NodeInfo.Mcpu, 1)
	}
	// Reuse is all-or-nothing: dropping a producer would lose partitions.
	// Unlike a new fanout, these lanes already sort their input. Split
	// the automatic target across the actual lanes, never per Scope.
	var threshold int64
	if owners > 1 {
		threshold = node.SpillMem / int64(owners)
		if node.SpillMem == 0 {
			threshold = min(colexec.ResolveSpillThreshold(0), c.autoLocalSpillTarget()/int64(owners))
		}
	}
	reuse := threshold > 0
	c.setAnalyzeCurrent(ss, int(partition.NodeId))
	if reuse {
		first := c.anal.isFirst
		for _, scope := range ss {
			order := constructOrder(partition)
			order.SetAnalyzeControl(c.anal.curNodeIdx, first)
			scope.setRootOperator(order)
			part := constructPartition(partition)
			part.SetAnalyzeControl(c.anal.curNodeIdx, false)
			scope.setRootOperator(part)
		}
		c.anal.isFirst = false
	} else {
		ss = c.compilePartition(partition, ss)
	}
	ss = c.compileProjection(partition, c.compileRestrict(partition, ss))
	c.setAnalyzeCurrent(ss, int(node.NodeId))
	if reuse {
		first := c.anal.isFirst
		for _, scope := range ss {
			window := constructWindow(c.proc.Ctx, node, c.proc)
			window.SpillThreshold = threshold
			window.SetAnalyzeControl(c.anal.curNodeIdx, first)
			scope.setRootOperator(window)
		}
		c.anal.isFirst = false
	} else {
		ss = c.compileWin(node, ss)
	}
	return c.compileSort(node, c.compileProjection(node, c.compileRestrict(node, ss)))
}
