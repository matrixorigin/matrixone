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
	// A cached prepared compile adds the session's sql_select_limit at run
	// time. It is built for the setting the session has now and records it
	// when the setting decides a join, so that an execution under the other
	// setting takes a compile of its own (frontend preparedCompiles).
	dynamicLimit := c.isPrepare && qry.ApplySqlSelectLimit && c.proc != nil &&
		c.proc.Base.SessionInfo.ApplySQLSelectLimit && c.proc.GetResolveVariableFunc() != nil
	type facts struct {
		node        *plan.Node
		outer, list bool
	}
	var cleared []facts
	var walk func(id int32, full bool)
	run := func(rootFull bool) []facts {
		cleared = cleared[:0:0]
		main := int(qry.MainOutputStep())
		for i, step := range qry.Steps {
			walk(step, i == main && rootFull)
		}
		return cleared
	}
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
			case plan.Node_LOCK_OP:
				// LOCK_OP passes its input through. In write plans it sits
				// between MULTI_UPDATE and the predicate, so losing the
				// consumer state here lets a NOT IN predicate emit rows even
				// though the write consumes its complete input.
				childFull = full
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
	c.nullAwareLimit = nullAwareLimitIgnored
	if dynamicLimit {
		// The session's setting is read only when it decides a join.
		unlimitedCleared := run(true)
		if len(run(false)) != len(unlimitedCleared) {
			c.nullAwareLimit = nullAwareLimitUnlimited
			if c.sessionLimitFinite() {
				c.nullAwareLimit = nullAwareLimitFinite
			} else {
				cleared = unlimitedCleared
			}
		}
	} else {
		run(true)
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

// nullAwareLimit is what a cached prepared compile assumed about the
// session's sql_select_limit, when that decided whether a NOT IN join keeps
// its null-aware handling.
type nullAwareLimit int8

const (
	nullAwareLimitIgnored   nullAwareLimit = iota // no join depends on it
	nullAwareLimitUnlimited                       // built for an unlimited session
	nullAwareLimitFinite                          // built for a finite limit
)

// sessionLimitFinite reports whether the session's sql_select_limit is
// finite now; an unknown value counts as finite (main's join).
func (c *Compile) sessionLimitFinite() bool {
	value, err := c.proc.GetResolveVariableFunc()(plan2.SQLSelectLimitVariable, true, false)
	limit, ok := value.(uint64)
	return err != nil || !ok || limit != ^uint64(0)
}

// NullAwareSessionLimit reports whether this compile depends on the session's
// sql_select_limit being finite (sensitive), and which setting it was built
// for. A caller reusing the compile under the other setting must not.
func (c *Compile) NullAwareSessionLimit() (sensitive, limited bool) {
	return c.nullAwareLimit != nullAwareLimitIgnored, c.nullAwareLimit == nullAwareLimitFinite
}

// SetNullAwareSessionLimitForTest marks c as built for an unlimited or a
// finite sql_select_limit, as clearNullAwareWithoutFullConsumer records it.
func (c *Compile) SetNullAwareSessionLimitForTest(limited bool) {
	c.nullAwareLimit = nullAwareLimitUnlimited
	if limited {
		c.nullAwareLimit = nullAwareLimitFinite
	}
}
