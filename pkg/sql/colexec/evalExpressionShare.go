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

package colexec

import (
	"slices"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/refs"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

const (
	// shareMaxNodes bounds the expression nodes one call inspects.
	shareMaxNodes = 1024
	// shareMaxIdentityBytes bounds a subexpression compared for identity.
	shareMaxIdentityBytes = 16 << 10
)

// SharedSubexpressions holds the subexpressions ShareCommonSubexpressions
// made one owner's expressions share, each evaluated once per batch. A nil
// value shares nothing; its methods do nothing.
type SharedSubexpressions struct {
	states []*memoExpressionState
	exprs  []*plan.Expr
	// picks are the roots' value picks (WithValuePicks).
	picks *ValuePicks
}

// ShareCommonSubexpressions makes every structurally identical subexpression
// that occurs more than once in roots evaluate once per batch. roots[i] is the
// plan of *executors[i], a fresh executor built from it. Each set of identical
// occurrences is replaced by references to the first one's executor; the
// others are freed. Larger subexpressions are shared first, and a shared one's
// own subexpressions can then be shared with occurrences elsewhere.
//
// The owner must evaluate every root on the same batches with the same
// selection, call NewBatch before evaluating them on the next batch, and call
// ResetForNextQuery when it resets them. Freeing the roots frees the shared
// executors with the last reference.
//
// A subexpression is shared only where evaluating it once cannot be told
// apart from evaluating it at each occurrence: it reads a column, its
// functions are deterministic and evaluated per row without row-scoped
// diagnostics (plainExpressionFunction), and every occurrence is evaluated on
// all rows of its root: none is below an argument a conditional function
// evaluates on a subset of rows.
func ShareCommonSubexpressions(roots []*plan.Expr, executors []*ExpressionExecutor) *SharedSubexpressions {
	d := shareDiscovery{remaining: shareMaxNodes}
	for i, root := range roots {
		d.visit(root, executors[i], -1, true, false)
		if d.exhausted {
			return nil
		}
	}
	groups := d.identicalGroups()
	// Larger first: a subexpression's descendants are strictly smaller.
	slices.SortStableFunc(groups, func(a, b []int) int { return d.nodes[b[0]].size - d.nodes[a[0]].size })
	var shared *SharedSubexpressions
	for _, group := range groups {
		live := group[:0:0]
		for _, i := range group {
			if !d.removed(i) {
				live = append(live, i)
			}
		}
		if len(live) < 2 {
			continue
		}
		first := &d.nodes[live[0]]
		state := &memoExpressionState{executor: *first.slot, refs: refs.LockedCount(len(live))}
		for j, i := range live {
			node := &d.nodes[i]
			original := *node.slot
			*node.slot = &memoExpressionExecutor{state: state}
			if j > 0 {
				original.Free()
				node.dead = true
			}
		}
		if shared == nil {
			shared = &SharedSubexpressions{}
		}
		shared.states = append(shared.states, state)
		shared.exprs = append(shared.exprs, first.expr)
	}
	return shared
}

// Specialize replaces each shared executor by specialize's result for it, as
// an owner may do for its roots.
func (s *SharedSubexpressions) Specialize(specialize func(*plan.Expr, ExpressionExecutor) ExpressionExecutor) {
	if s == nil {
		return
	}
	for i, state := range s.states {
		state.executor = specialize(s.exprs[i], state.executor)
	}
}

// WithValuePicks makes NewBatch start picks too, the value picks the roots
// were built with (BindValuePicks).
func (s *SharedSubexpressions) WithValuePicks(picks *ValuePicks) *SharedSubexpressions {
	if picks == nil {
		return s
	}
	if s == nil {
		s = &SharedSubexpressions{}
	}
	s.picks = picks
	return s
}

// NewBatch forgets the shared results of the previous batch.
func (s *SharedSubexpressions) NewBatch() {
	if s == nil {
		return
	}
	for _, state := range s.states {
		state.clear()
	}
	s.picks.NewBatch()
}

// Compact is NewBatch for an owner that compacts the batch it evaluates to
// the rows rows selects, renumbered in order: the value picks keep the
// results of those rows, so the call is not evaluated again, and the shared
// subexpressions are evaluated again on the compacted batch.
func (s *SharedSubexpressions) Compact(rows *bitmap.Bitmap) error {
	if s == nil {
		return nil
	}
	for _, state := range s.states {
		state.clear()
	}
	return s.picks.Compact(rows)
}

// ResetForNextQuery resets the shared executors, which the references in the
// roots leave to their owner.
func (s *SharedSubexpressions) ResetForNextQuery() {
	if s == nil {
		return
	}
	for _, state := range s.states {
		state.clear()
		state.executor.ResetForNextQuery()
	}
}

type shareNode struct {
	expr *plan.Expr
	slot *ExpressionExecutor
	// parent is the nearest enclosing node, or -1.
	parent int
	size   int
	// eligible: the subexpression may be shared.
	eligible bool
	// dead: the node's executor was freed, its slot now references another.
	dead bool
}

type shareDiscovery struct {
	nodes     []shareNode
	remaining int
	exhausted bool
}

// visit records function nodes whose results are evaluated on all root rows
// (eager). proofEager means an absorbing parent evaluates this node's arguments
// unconditionally even when this node's own payload is optional. It returns the
// subtree's node count, whether it reads a column, and whether it may be shared.
func (d *shareDiscovery) visit(expr *plan.Expr, slot *ExpressionExecutor, parent int, eager, proofEager bool) (int, bool, bool) {
	if d.remaining == 0 {
		d.exhausted = true
		return 0, false, false
	}
	d.remaining--
	if expr == nil || expr.AuxId != 0 || expr.PreparedNumeric != nil {
		return 0, false, false
	}
	switch expr.Expr.(type) {
	case *plan.Expr_Col:
		_, ok := (*slot).(*ColumnExpressionExecutor)
		return 1, true, ok
	case *plan.Expr_Lit, *plan.Expr_T:
		// A literal, or a CAST's target type.
		_, ok := (*slot).(*FixedVectorExpressionExecutor)
		return 1, false, ok
	case *plan.Expr_F:
	default:
		return 0, false, false
	}
	fn, ok := pairedExpressionFunction(expr, *slot)
	if !ok {
		return 0, false, false
	}
	index := -1
	if eager {
		d.nodes = append(d.nodes, shareNode{expr: expr, slot: slot, parent: parent})
		index = len(d.nodes) - 1
		parent = index
	}
	// A conditional function's arguments decide whether it may be shared,
	// but are not normally shared themselves. Absorbing AND's LHS and nested
	// REPEAT's outer count are evaluated unconditionally relative to an eager parent.
	argumentsEager := eager && !fn.evaluatesArgumentsOnSubsets()
	size, rows, shareable := 1, false, plainExpressionFunction(fn) && fn.jsonProjection == nil
	for i, arg := range expr.GetF().Args {
		argumentEager := argumentsEager || proofEager ||
			(eager && ((i == 0 && fn.canSkipAndRHS()) || (i == 1 && fn.canSkipRepeatSource())))
		// A proof-only parent evaluates its direct children normally. Only a
		// normally evaluated absorbing parent has an optional source whose proof
		// inputs need a separate eagerness transition.
		argumentProofEager := eager && i == 0 && fn.canSkipRepeatSource()
		n, r, s := d.visit(arg, &fn.parameterExecutor[i], parent, argumentEager, argumentProofEager)
		if d.exhausted {
			return 0, false, false
		}
		size += n
		rows = rows || r
		shareable = shareable && s
	}
	if index >= 0 {
		d.nodes[index].size = size
		d.nodes[index].eligible = shareable && rows && expr.ProtoSize() <= shareMaxIdentityBytes
	}
	return size, rows, shareable
}

// identicalGroups returns the eligible nodes partitioned by identity, each
// group in discovery order.
func (d *shareDiscovery) identicalGroups() [][]int {
	type bucketKey struct {
		fn   int64
		size int
		typ  int32
	}
	buckets := make(map[bucketKey][]int)
	var groups [][]int
	for i := range d.nodes {
		node := &d.nodes[i]
		if !node.eligible {
			continue
		}
		key := bucketKey{fn: node.expr.GetF().Func.Obj, size: node.size, typ: node.expr.Typ.Id}
		found := false
		for _, g := range buckets[key] {
			if proto.Equal(d.nodes[groups[g][0]].expr, node.expr) {
				groups[g] = append(groups[g], i)
				found = true
				break
			}
		}
		if !found {
			buckets[key] = append(buckets[key], len(groups))
			groups = append(groups, []int{i})
		}
	}
	return groups
}

// removed reports whether node i, or a node enclosing it, was freed.
func (d *shareDiscovery) removed(i int) bool {
	for ; i >= 0; i = d.nodes[i].parent {
		if d.nodes[i].dead {
			return true
		}
	}
	return false
}
