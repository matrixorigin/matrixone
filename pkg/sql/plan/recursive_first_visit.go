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

package plan

import (
	"github.com/matrixorigin/matrixone/pkg/container/hashtable"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// FindRecursiveFirstVisit recognizes a bounded UNION DISTINCT after column
// remapping. All anchors start at zero. Each round joins on a key, copies
// integer columns and adds one to depth. A later arrival at the same key
// has less depth left and can only repeat continuations available earlier.
// MergeCTE completes each round before the next, so the first row preserves
// MIN(depth), including zero, for any group or target chosen by key.
//
// Keep every other column (including the source) in the key. The caller
// must use whole rows when the session recursion limit can fire. Even a
// self-loop can exceed that limit in the original query.
func FindRecursiveFirstVisit(q *plan.Query, cte *plan.Node) ([]int32, int64) {
	return findRecursiveFirstVisit(q, cte, hashtable.Int64BatchHashExact)
}

func findRecursiveFirstVisit(q *plan.Query, cte *plan.Node, exactIntHash bool) ([]int32, int64) {
	// Match the entire step graph produced by bindRecursiveCte and
	// publishBoundCTE. With one member and a unary final query, no other
	// reader can observe the discarded rows.
	const (
		seed = iota
		step
		feedback
		publication
		result
	)
	if !cte.RecursiveUnionDistinct || len(cte.RecursiveDedupKey) != 0 || len(cte.SourceStep) != 2 ||
		q == nil || q.StmtType != plan.Query_SELECT || q.Correlation != nil || len(q.Steps) != result+1 ||
		cte.SourceStep[0] != seed || cte.SourceStep[1] != step || !firstVisitPlain(cte) {
		return nil, 0
	}
	width := len(cte.ProjectList)
	sinkInput := func(i int) *plan.Node {
		sink := q.Nodes[q.Steps[i]]
		if sink.NodeType != plan.Node_SINK || len(sink.Children) != 1 || !firstVisitPlain(sink) || !firstVisitIdentity(sink, width) {
			return nil
		}
		return q.Nodes[sink.Children[0]]
	}
	// Removing depth from a pair selects MergeCTE's single-integer set,
	// which stores only the hash. Keep the full pair unless that hash is
	// one-to-one. The set for two integers already checks this itself.
	if width < 2 || (width == 2 && !exactIntHash) || sinkInput(feedback) != cte {
		return nil, 0
	}
	publish := sinkInput(publication)
	if !firstVisitReader(publish, plan.Node_SINK_SCAN, feedback) || !firstVisitIdentity(publish, width) {
		return nil, 0
	}
	anchor, member := sinkInput(seed), sinkInput(step)
	if anchor == nil || member == nil || len(anchor.ProjectList) != width || len(member.ProjectList) != width ||
		member.NodeType != plan.Node_PROJECT || !firstVisitPlain(member) || len(member.Children) != 1 {
		return nil, 0
	}
	join := q.Nodes[member.Children[0]]
	depth, bound := firstVisitJoin(q, join, width, feedback)
	if bound == 0 || !firstVisitMinimum(q, q.Nodes[q.Steps[result]], publication, depth) {
		return nil, 0
	}

	start, ok := groupedCountInteger(anchor.ProjectList[depth])
	if !ok || start != 0 || anchor.ProjectList[depth].Typ.Id != int32(types.T_int64) {
		return nil, 0
	}
	keys := make([]int32, 0, width-1)
	for i, expr := range member.ProjectList {
		if !types.T(expr.Typ.Id).IsInteger() || anchor.ProjectList[i].Typ.Id != expr.Typ.Id {
			return nil, 0
		}
		if int32(i) == depth {
			// The input is strictly below a signed literal, so +1 fits BIGINT.
			fn := expr.GetF()
			if !IsBuiltinFunction(fn, function.PLUS) || len(fn.Args) != 2 {
				return nil, 0
			}
			inc, ok := groupedCountInteger(fn.Args[1])
			col := firstVisitInput(join, fn.Args[0]).GetCol()
			if !ok || inc != 1 || col == nil || col.RelPos != 0 || col.ColPos != depth {
				return nil, 0
			}
			continue
		}
		// Coercing a table column to the anchor can insert an identity cast.
		if cast := expr.GetF(); IsBuiltinFunction(cast, function.CAST) && len(cast.Args) == 2 && cast.Args[0].Typ.Id == expr.Typ.Id {
			expr = cast.Args[0]
		}
		col := firstVisitInput(join, expr).GetCol()
		if col == nil || col.RelPos == 0 && col.ColPos == depth {
			return nil, 0
		}
		keys = append(keys, int32(i))
	}
	return keys, bound
}

func firstVisitPlain(n *plan.Node) bool {
	return n.Limit == nil && n.Offset == nil && len(n.OrderBy) == 0 && len(n.FilterList) == 0 && n.SampleFunc == nil && n.RankOption == nil
}

func firstVisitIdentity(n *plan.Node, width int) bool {
	if len(n.ProjectList) != width {
		return false
	}
	for i, e := range n.ProjectList {
		col := e.GetCol()
		if col == nil || col.RelPos != 0 || col.ColPos != int32(i) {
			return false
		}
	}
	return true
}

func firstVisitReader(n *plan.Node, typ plan.Node_NodeType, step int32) bool {
	return n != nil && n.NodeType == typ && len(n.SourceStep) == 1 && n.SourceStep[0] == step && firstVisitPlain(n)
}

// firstVisitInput resolves one direct reference through a final projection.
// Filters can prune the key used to select a target before MIN reads depth.
func firstVisitInput(n *plan.Node, expr *plan.Expr) *plan.Expr {
	c := expr.GetCol()
	if c == nil || c.RelPos != 0 || c.ColPos < 0 || int(c.ColPos) >= len(n.ProjectList) {
		return nil
	}
	return n.ProjectList[c.ColPos]
}

// The only use of depth below the member's projection must be the strict
// upper bound on the recursive input. Admit no computed edge expressions.
func firstVisitJoin(q *plan.Query, join *plan.Node, width int, feedback int32) (int32, int64) {
	if join.NodeType != plan.Node_JOIN || join.JoinType != plan.Node_INNER || len(join.Children) != 2 ||
		len(join.OnList) != 1 || !firstVisitPlain(join) {
		return 0, 0
	}
	filter, table := q.Nodes[join.Children[0]], q.Nodes[join.Children[1]]
	if filter.NodeType != plan.Node_FILTER || len(filter.Children) != 1 || len(filter.FilterList) != 1 ||
		filter.Limit != nil || filter.Offset != nil || !firstVisitIdentity(filter, width) ||
		table.NodeType != plan.Node_TABLE_SCAN || !firstVisitPlain(table) {
		return 0, 0
	}
	scan := q.Nodes[filter.Children[0]]
	if !firstVisitReader(scan, plan.Node_RECURSIVE_SCAN, feedback) || !firstVisitIdentity(scan, width) {
		return 0, 0
	}
	for _, n := range []*plan.Node{join, table} {
		for _, e := range n.ProjectList {
			if e.GetCol() == nil {
				return 0, 0
			}
		}
	}
	lt := filter.FilterList[0].GetF()
	if !IsBuiltinFunction(lt, function.LESS_THAN) || len(lt.Args) != 2 {
		return 0, 0
	}
	d := lt.Args[0].GetCol()
	bound, ok := groupedCountInteger(lt.Args[1])
	if !ok || bound <= 0 || d == nil || d.RelPos != 0 || d.ColPos < 0 || int(d.ColPos) >= width {
		return 0, 0
	}
	eq := join.OnList[0].GetF()
	if !IsBuiltinFunction(eq, function.EQUAL) || len(eq.Args) != 2 {
		return 0, 0
	}
	left, right := eq.Args[0].GetCol(), eq.Args[1].GetCol()
	if left == nil || right == nil || !types.T(eq.Args[0].Typ.Id).IsInteger() || eq.Args[0].Typ.Id != eq.Args[1].Typ.Id {
		return 0, 0
	}
	if left.RelPos == 1 {
		left, right = right, left
	}
	if left.RelPos != 0 || right.RelPos != 1 || left.ColPos == d.ColPos {
		return 0, 0
	}
	return d.ColPos, bound
}

// Only the aggregate closest to the CTE can see individual visits. Outer
// operations, e.g. a histogram of the minima, see the same aggregate rows.
func firstVisitMinimum(q *plan.Query, n *plan.Node, publication, depth int32) bool {
	var parent, grandparent *plan.Node
	for len(n.Children) == 1 {
		grandparent, parent = parent, n
		n = q.Nodes[n.Children[0]]
	}
	if !firstVisitReader(n, plan.Node_SINK_SCAN, publication) || parent == nil {
		return false
	}
	agg := parent
	if parent.NodeType == plan.Node_FILTER {
		if parent.Limit != nil || parent.Offset != nil {
			return false
		}
		for _, pred := range parent.FilterList {
			eq := pred.GetF()
			if !IsBuiltinFunction(eq, function.EQUAL) || len(eq.Args) != 2 || !isTruncationSafePredicateExpr(pred) {
				return false
			}
			for _, e := range eq.Args {
				if e.GetLit() != nil {
					continue
				}
				col := firstVisitInput(n, e).GetCol()
				if col == nil || col.ColPos == depth {
					return false
				}
			}
		}
		agg = grandparent
	}
	if agg == nil || agg.NodeType != plan.Node_AGG || len(agg.AggList) != 1 {
		return false
	}
	fn := agg.AggList[0].GetF()
	if !IsBuiltinFunction(fn, function.MIN) || len(fn.Args) != 1 || fn.AggConfig != nil {
		return false
	}
	input := func(e *plan.Expr) *plan.ColRef {
		if parent != agg {
			e = firstVisitInput(parent, e)
		}
		return firstVisitInput(n, e).GetCol()
	}
	for _, group := range agg.GroupBy {
		if col := input(group); col == nil || col.ColPos == depth {
			return false
		}
	}
	col := input(fn.Args[0])
	return col != nil && col.ColPos == depth
}

// RecursiveMinimumBound returns the required recursion limit for replacing
// a grouped MIN with its projection. FindRecursiveFirstVisit proves that the
// only reader sees each key once, including keys with NULL components. In
// [key..., depth] order the reader then has exactly the layout of the group
// result. Keep the outer count as a blocking consumer of the entire stream.
func RecursiveMinimumBound(q *plan.Query, agg *plan.Node) int64 {
	const (
		feedbackStep    = 2
		publicationStep = 3
		resultStep      = 4
	)
	if len(q.GetSteps()) != resultStep+1 || agg.GetNodeType() != plan.Node_AGG ||
		len(agg.Children) != 1 || len(agg.GroupBy) == 0 || len(agg.AggList) != 1 ||
		!IsBuiltinFunction(agg.AggList[0].GetF(), function.MIN) ||
		!firstVisitPlain(agg) || len(agg.GroupByHashKey) != 0 || len(agg.ExtraOptions) != 0 ||
		agg.GetStats().GetHashmapStats().GetShuffle() || len(agg.ProjectList) != 1 {
		return 0
	}
	for _, active := range agg.GroupingFlag {
		if !active {
			return 0
		}
	}
	scan := q.Nodes[agg.Children[0]]
	depth := int32(len(agg.GroupBy))
	out := agg.ProjectList[0].GetCol()
	if !firstVisitReader(scan, plan.Node_SINK_SCAN, publicationStep) || len(scan.ExtraOptions) != 0 ||
		!firstVisitIdentity(scan, int(depth)+1) ||
		out == nil || out.RelPos != -2 || out.ColPos != depth {
		return 0
	}
	feedback := q.Nodes[q.Steps[feedbackStep]]
	if len(feedback.Children) != 1 {
		return 0
	}
	cte := q.Nodes[feedback.Children[0]]
	if cte.NodeType != plan.Node_RECURSIVE_CTE {
		return 0
	}
	keys, bound := FindRecursiveFirstVisit(q, cte)
	if bound == 0 || len(keys) != len(agg.GroupBy) {
		return 0
	}
	for i, key := range keys {
		c := agg.GroupBy[i].GetCol()
		if key != int32(i) || c == nil || c.RelPos != 0 || c.ColPos != key {
			return 0
		}
	}

	parent := q.Nodes[q.Steps[resultStep]]
	for len(parent.Children) == 1 && q.Nodes[parent.Children[0]] != agg {
		parent = q.Nodes[parent.Children[0]]
	}
	if len(parent.Children) != 1 || parent.NodeType != plan.Node_AGG || len(parent.AggList) != 1 ||
		!IsBuiltinFunction(parent.AggList[0].GetF(), function.STARCOUNT) || len(parent.GroupBy) != 1 {
		return 0
	}
	// STARCOUNT can also take an arbitrary expression. Streaming changes
	// input batch boundaries, which can change the effects of evaluating
	// such an argument before an error in another row.
	if _, ok := countOfLiteralOne(parent.AggList[0]); !ok {
		return 0
	}
	group := parent.GroupBy[0].GetCol()
	if group == nil || group.RelPos != 0 || group.ColPos != 0 {
		return 0
	}
	return bound
}
