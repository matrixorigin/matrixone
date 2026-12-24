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
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
)

// clearNullAwareWithoutFullConsumer gives main's plain join to every
// null-aware NOT IN join (an equality ANTI join that streams its outer side)
// whose output is not read completely: the plain join stops when its reader
// stops, the null-aware one may have to read its whole outer side first. It
// runs once every Limit of this execution is in the plan, and changes the
// plan only for this compile: the returned function restores it.
//
// An output is read completely when it reaches, through PROJECT and FILTER
// nodes and the probe side of joins that never stop their probe, a consumer
// that reads everything: an aggregate or sort, the build side of a join, a
// write, or the client without a Limit. Anything else counts as a reader
// that can stop.
func (c *Compile) clearNullAwareWithoutFullConsumer(qry *plan.Query) func() {
	if qry == nil || len(qry.Steps) == 0 {
		return nil
	}
	// A cached prepared compile adds the session's sql_select_limit at run time.
	dynamicLimit := c.isPrepare && qry.ApplySqlSelectLimit && c.proc != nil &&
		c.proc.Base.SessionInfo.ApplySQLSelectLimit && c.proc.GetResolveVariableFunc() != nil
	type facts struct {
		node        *plan.Node
		outer, list bool
	}
	var cleared []facts
	var walk func(id int32, full bool)
	walk = func(id int32, full bool) {
		node := qry.Nodes[id]
		full = full && node.Limit == nil
		if !full && node.NodeType == plan.Node_JOIN && node.JoinType == plan.Node_ANTI && !node.IsRightJoin &&
			(node.NullAwareOuter || node.NullAwareList) && isEqualityAnti(node) {
			cleared = append(cleared, facts{node, node.NullAwareOuter, node.NullAwareList})
		}
		for i, child := range node.Children {
			childFull := false
			switch node.NodeType {
			case plan.Node_SORT, plan.Node_MULTI_UPDATE:
				childFull = true
			case plan.Node_AGG:
				childFull = node.Limit == nil
			case plan.Node_PROJECT, plan.Node_FILTER, plan.Node_PRE_INSERT:
				childFull = full
			case plan.Node_JOIN:
				childFull = i == 1 || full && probeNeverStops(node)
			}
			walk(child, childFull)
		}
	}
	main := int(qry.MainOutputStep())
	for i, step := range qry.Steps {
		walk(step, i == main && !dynamicLimit)
	}
	for _, f := range cleared {
		f.node.NullAwareOuter, f.node.NullAwareList = false, false
	}
	return func() {
		for _, f := range cleared {
			f.node.NullAwareOuter, f.node.NullAwareList = f.outer, f.list
		}
	}
}

// isEqualityAnti tells the hash NOT IN join from the loop join of
// <op> ALL, whose facts (#35958) stay as they are.
func isEqualityAnti(node *plan.Node) bool {
	if len(node.OnList) != 1 {
		return false
	}
	fn := node.OnList[0].GetF()
	return fn != nil && plan2.IsEqualFunc(fn.Func.GetObj())
}

// probeNeverStops: the join reads its probe side to the end (a RIGHT SEMI
// join stops once every build row matched).
func probeNeverStops(node *plan.Node) bool {
	switch node.JoinType {
	case plan.Node_INNER, plan.Node_LEFT, plan.Node_MARK, plan.Node_SINGLE:
		return true
	case plan.Node_SEMI, plan.Node_ANTI:
		return !node.IsRightJoin
	}
	return false
}
