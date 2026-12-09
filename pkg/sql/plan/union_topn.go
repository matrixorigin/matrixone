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
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// pushdownTopThroughUnionAll bounds the candidates of every UNION ALL branch
// below an ordered global TopN. The global LIMIT/OFFSET and output stay intact.
func (builder *QueryBuilder) pushdownTopThroughUnionAll(rootID int32, step int) bool {
	if builder.sqlCalcFoundRows || (builder.optimizerHints != nil && builder.optimizerHints.pushDownLimitToScan != 0) || builder.isForUpdate {
		return false
	}
	useCounts := builder.unionTopNUseCounts(rootID, step)
	visited := make(map[int32]bool)
	changed := false
	var visit func(int32)
	visit = func(nodeID int32) {
		if nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) || visited[nodeID] {
			return
		}
		visited[nodeID] = true
		node := builder.qry.Nodes[nodeID]
		if builder.pushdownTopToUnionAllBranches(node, useCounts) {
			changed = true
		}
		for _, childID := range node.Children {
			visit(childID)
		}
	}
	visit(rootID)
	return changed
}

// pushdownTopToUnionAllBranches inserts passthrough branch SORTs only after all
// branches pass the mapping and volatility checks. useCounts includes every live
// Step so one consumer cannot restrict another consumer of a shared UNION.
func (builder *QueryBuilder) pushdownTopToUnionAllBranches(node *planpb.Node, useCounts map[int32]int) bool {
	if node.NodeType != planpb.Node_SORT || node.Limit == nil || len(node.Children) != 1 ||
		len(node.OrderBy) == 0 || node.RankOption != nil || len(node.FilterList) != 0 {
		return false
	}
	// Each branch evaluates its own LIMIT. Keep dynamic expressions on the
	// global TopN so parameter conversion diagnostics cannot be duplicated.
	if limit, ok := getLiteralUint64(node.Limit); !ok || limit == 0 {
		return false
	}
	candidateLimit, ok := buildCandidateLimit(node.Limit, node.Offset)
	if !ok {
		return false
	}
	union := builder.qry.Nodes[node.Children[0]]
	if union.NodeType != planpb.Node_UNION_ALL || len(union.Children) < 2 ||
		len(union.BindingTags) != 1 || len(union.ProjectList) == 0 || useCounts[union.NodeId] != 1 {
		return false
	}
	unionTag := union.BindingTags[0]
	branchOrders := make([][]*planpb.OrderBySpec, len(union.Children))
	for i, childID := range union.Children {
		if builder.unionTopNBranchHasBound(childID) {
			return false
		}
		input := builder.setOperationInput(childID)
		if len(input.BindingTags) != 1 || len(input.ProjectList) != len(union.ProjectList) {
			return false
		}
		inputTag := input.BindingTags[0]
		orders := make([]*planpb.OrderBySpec, len(node.OrderBy))
		for j, order := range node.OrderBy {
			if !unionTopNOrderMappable(order.Expr, unionTag, len(input.ProjectList)) ||
				!unionTopNOrderDiagnosticsSafe(order.Expr) {
				return false
			}
			mapped := remapUnionTopNOrderExpr(DeepCopyExpr(order.Expr), unionTag, inputTag, input.ProjectList)
			orders[j] = &planpb.OrderBySpec{Expr: mapped, Collation: order.Collation, Flag: order.Flag}
		}
		branchOrders[i] = orders
	}
	for i, childID := range union.Children {
		branchTop := builder.appendNode(&planpb.Node{
			NodeType: planpb.Node_SORT,
			Children: []int32{childID},
			OrderBy:  branchOrders[i],
			Limit:    DeepCopyExpr(candidateLimit),
		}, nil)
		union.Children[i] = branchTop
	}
	return true
}

// unionTopNBranchHasBound reports whether a branch already has a pagination
// boundary. Declining the whole rewrite avoids redundant TopNs and is idempotent.
func (builder *QueryBuilder) unionTopNBranchHasBound(nodeID int32) bool {
	for range builder.qry.Nodes {
		if nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) {
			return true
		}
		node := builder.qry.Nodes[nodeID]
		if node == nil || node.Limit != nil || node.Offset != nil {
			return true
		}
		if len(node.Children) != 1 {
			return false
		}
		switch node.NodeType {
		case planpb.Node_PROJECT, planpb.Node_SORT, planpb.Node_FILTER, planpb.Node_ASSERT, planpb.Node_PARTITION:
			nodeID = node.Children[0]
		default:
			return false
		}
	}
	return true
}

// unionTopNOrderDiagnosticsSafe permits only expressions whose repeated
// evaluation cannot add statement warnings. Other functions stay in the global
// TopN alone. Integer addition is the useful computed-key case for this rewrite.
func unionTopNOrderDiagnosticsSafe(expr *planpb.Expr) bool {
	if expr == nil {
		return false
	}
	switch e := expr.Expr.(type) {
	case *planpb.Expr_Col, *planpb.Expr_Lit:
		return true
	case *planpb.Expr_F:
		if e.F == nil || e.F.Func == nil || e.F.Func.GetObjName() != "+" || !types.T(expr.Typ.Id).IsInteger() {
			return false
		}
		for _, arg := range e.F.Args {
			if !unionTopNOrderDiagnosticsSafe(arg) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

// remapUnionTopNOrderExpr maps UNION outputs to the corresponding branch output
// columns. It never inlines the branch's own ProjectList expressions, so coercion
// stays at the set boundary and volatile branch expressions are not reevaluated.
func remapUnionTopNOrderExpr(expr *planpb.Expr, unionTag, inputTag int32, inputProjects []*planpb.Expr) *planpb.Expr {
	switch e := expr.Expr.(type) {
	case *planpb.Expr_F:
		for i, arg := range e.F.Args {
			e.F.Args[i] = remapUnionTopNOrderExpr(arg, unionTag, inputTag, inputProjects)
		}
	case *planpb.Expr_Col:
		if e.Col.RelPos == unionTag {
			pos := e.Col.ColPos
			expr = GetColExpr(inputProjects[pos].Typ, inputTag, pos)
		}
	}
	return expr
}

// unionTopNOrderMappable accepts only scalar expressions whose column references
// are UNION outputs. This excludes correlated, window, dependent and raw shapes
// that replaceColRefsForSet does not rewrite.
func unionTopNOrderMappable(expr *planpb.Expr, unionTag int32, width int) bool {
	if expr == nil {
		return false
	}
	switch e := expr.Expr.(type) {
	case *planpb.Expr_Col:
		return e.Col != nil && e.Col.RelPos == unionTag && e.Col.ColPos >= 0 && int(e.Col.ColPos) < width
	case *planpb.Expr_Lit, *planpb.Expr_P, *planpb.Expr_V, *planpb.Expr_T:
		return true
	case *planpb.Expr_F:
		if e.F == nil || e.F.Func == nil {
			return false
		}
		for _, arg := range e.F.Args {
			if !unionTopNOrderMappable(arg, unionTag, width) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

// unionTopNUseCounts counts direct consumers across all live Steps. Substitute
// the current root for its Step: earlier rewrites may not have published it yet.
func (builder *QueryBuilder) unionTopNUseCounts(rootID int32, step int) map[int32]int {
	counts := make(map[int32]int)
	for i, stepRoot := range builder.qry.Steps {
		if i == step {
			stepRoot = rootID
		}
		if stepRoot < 0 || int(stepRoot) >= len(builder.qry.Nodes) {
			continue
		}
		counts[stepRoot]++
		stack := []int32{stepRoot}
		seen := make(map[int32]bool)
		for len(stack) > 0 {
			nodeID := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			if seen[nodeID] || nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) {
				continue
			}
			seen[nodeID] = true
			for _, childID := range builder.qry.Nodes[nodeID].Children {
				counts[childID]++
				stack = append(stack, childID)
			}
		}
	}
	return counts
}
