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

// A consumer can drain its input, stop early, or do either according to
// sql_select_limit. The last case only occurs in cached prepared compiles.
type antiDemand uint8

const (
	antiPrefix antiDemand = iota
	antiFull
	antiSession
)

// planNullAwareConsumers runs after limit materialization. Suppressing an
// UNKNOWN row can make a streaming NOT IN read beyond the old first match.
// For an ordinary limited SELECT this is required, but for recursive or
// fallible input it could run forever or raise a previously unobserved error.
// Only extend the full-consumer rule to a direct, proven finite scan.
func (c *Compile) planNullAwareConsumers(q *plan.Query) {
	c.nullAwareLimit = nullAwareLimitIgnored
	c.nullAwarePlain = nil
	if q == nil || len(q.Steps) == 0 {
		return
	}

	root := antiFull
	if c.isPrepare && q.ApplySqlSelectLimit && c.proc != nil &&
		c.proc.Base.SessionInfo.ApplySQLSelectLimit && c.proc.GetResolveVariableFunc() != nil {
		root = antiSession
	}
	var walk func(int32, antiDemand, bool)
	walk = func(id int32, demand antiDemand, direct bool) {
		n := q.Nodes[id]
		if n.Limit != nil {
			demand = antiPrefix
		}
		if n.NodeType == plan.Node_JOIN && c.needsPlainAntiJoin(q, n, demand, direct) {
			if c.nullAwarePlain == nil {
				c.nullAwarePlain = make(map[*plan.Node]struct{})
			}
			c.nullAwarePlain[n] = struct{}{}
		}
		for i, child := range n.Children {
			next := antiPrefix
			switch n.NodeType {
			case plan.Node_PROJECT, plan.Node_FILTER:
				walk(child, demand, direct)
				continue
			case plan.Node_SORT, plan.Node_MULTI_UPDATE:
				next = antiFull
			case plan.Node_LOCK_OP, plan.Node_PRE_INSERT:
				// In a write, the lock passes the demand of MULTI_UPDATE
				// through to the predicate. Never extend a limited lock.
				next = demand
			case plan.Node_AGG:
				if n.Limit == nil {
					next = antiFull
				}
			case plan.Node_JOIN:
				if i == 1 {
					next = antiFull
				} else if probeNeverStops(n) {
					next = demand
				}
			}
			walk(child, next, false)
		}
	}
	main := int(q.MainOutputStep())
	for i, step := range q.Steps {
		if i == main {
			walk(step, root, q.StmtType == plan.Query_SELECT && len(q.Steps) == 1 && q.Correlation == nil)
		} else {
			walk(step, antiPrefix, false)
		}
	}
}

// Only resolve the setting when it actually changes an operator. A safe
// probe uses the same prepared topology for finite and unlimited sessions.
func (c *Compile) needsPlainAntiJoin(q *plan.Query, n *plan.Node, demand antiDemand, direct bool) bool {
	if demand == antiFull || n.IsRightJoin || !isNullAwareAnti(n) || !isEqualityAnti(n) {
		return false
	}
	if direct && limitedAntiProbeIsSafe(q, n) {
		return false
	}
	if demand == antiPrefix {
		return true
	}
	if c.nullAwareLimit == nullAwareLimitIgnored {
		c.nullAwareLimit = nullAwareLimitUnlimited
		if c.sessionLimitFinite() {
			c.nullAwareLimit = nullAwareLimitFinite
		}
	}
	return c.nullAwareLimit == nullAwareLimitFinite
}

// The hash build already reads its list. Only the probe can read extra
// rows. Require plain column keys and prove every operator between the
// probe and storage, including pushed-down filters and projections.
func limitedAntiProbeIsSafe(q *plan.Query, join *plan.Node) bool {
	args := join.OnList[0].GetF().Args
	if len(join.Children) != 2 || len(args) != 2 {
		return false
	}
	a, b := args[0].GetCol(), args[1].GetCol()
	if a == nil || b == nil || !((a.RelPos == 0 && b.RelPos == 1) || (a.RelPos == 1 && b.RelPos == 0)) {
		return false
	}
	if !setMembershipExpressionsMatchInputs(args, [][]*plan.Expr{
		q.Nodes[join.Children[0]].ProjectList, q.Nodes[join.Children[1]].ProjectList,
	}) {
		return false
	}
	id := join.Children[0]
	for depth := 0; depth < len(q.Nodes); depth++ {
		n := q.Nodes[id]
		if len(n.OrderBy) != 0 || n.RankOption != nil || !plan2.SetMembershipNodeEvaluationIsTotal(n) {
			return false
		}
		switch n.NodeType {
		case plan.Node_TABLE_SCAN:
			return n.TableDef != nil && len(n.Children) == 0
		case plan.Node_PROJECT, plan.Node_FILTER:
			if len(n.Children) != 1 {
				return false
			}
			id = n.Children[0]
		default:
			return false
		}
	}
	return false
}

func (c *Compile) physicalAntiJoin(n *plan.Node) *plan.Node {
	if _, plain := c.nullAwarePlain[n]; plain {
		plain := *n
		plain.NullAwareOuter, plain.NullAwareList = false, false
		return &plain
	}
	return n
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
// finite sql_select_limit, as planNullAwareConsumers records it.
func (c *Compile) SetNullAwareSessionLimitForTest(limited bool) {
	c.nullAwareLimit = nullAwareLimitUnlimited
	if limited {
		c.nullAwareLimit = nullAwareLimitFinite
	}
}
