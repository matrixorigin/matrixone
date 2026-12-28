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

package plan

import (
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// rewriteLeftJoinColumnCount converts an ungrouped COUNT of a source-NOT-NULL
// right column over a pure LEFT equijoin into COUNT(*) over the corresponding
// INNER join. Null-extended rows contribute zero to the original COUNT, while
// every matched row contributes one, so both forms have identical multiplicity.
// The two mutations are published together only after the complete shape, the
// canonical starcount overload, and single ownership have been validated. The
// ownership walk runs after every shape check, so statements outside the narrow
// COUNT shape never pay for the graph walk or its map allocation.
func (builder *QueryBuilder) rewriteLeftJoinColumnCount(rootID int32) bool {
	if builder.qry.StmtType != plan.Query_SELECT || builder.isForUpdate || builder.qry.Correlation != nil ||
		(builder.optimizerHints != nil && builder.optimizerHints.aggPushDown != 0) ||
		rootID < 0 || int(rootID) >= len(builder.qry.Nodes) {
		return false
	}
	nodeAt := func(id int32) *plan.Node {
		if id < 0 || int(id) >= len(builder.qry.Nodes) {
			return nil
		}
		return builder.qry.Nodes[id]
	}
	root := nodeAt(rootID)
	if root == nil {
		return false
	}
	agg := root
	if root.NodeType == plan.Node_PROJECT {
		agg = nodeAt(root.Children[0])
		if agg == nil || agg.NodeType != plan.Node_AGG {
			return false
		}
		if !leftJoinCountPlainProject(root) {
			return false
		}
	}
	if agg == nil || agg.NodeType != plan.Node_AGG || len(agg.Children) != 1 ||
		len(agg.BindingTags) != 2 || len(agg.GroupBy) != 0 || len(agg.GroupingFlag) != 0 ||
		len(agg.GroupByHashKey) != 0 || len(agg.AggList) != 1 || len(agg.FilterList) != 0 ||
		len(agg.BlockFilterList) != 0 || len(agg.PhysicalEqualityKeyList) != 0 ||
		!scalarAggPlainNode(agg) || len(builder.scalarReaggAliases[agg.NodeId]) != 0 {
		return false
	}
	aggProof := *agg
	aggProof.AggList = nil
	if !SetMembershipNodeEvaluationIsTotal(&aggProof) {
		return false
	}
	if root.NodeType == plan.Node_PROJECT {
		ref := root.ProjectList[0].GetCol()
		if ref == nil || ref.RelPos != agg.BindingTags[1] || ref.ColPos != 0 ||
			!isSameColumnType(root.ProjectList[0].Typ, agg.AggList[0].Typ) {
			return false
		}
	} else if root != agg {
		return false
	}

	join := nodeAt(agg.Children[0])
	if join == nil || join.NodeType != plan.Node_JOIN || join.JoinType != plan.Node_LEFT ||
		join.IsRightJoin || len(join.Children) != 2 || len(join.BindingTags) != 0 ||
		joinNodeHasLocalSemantics(join) || join.FilterIsBarrier || len(join.BlockFilterList) != 0 ||
		!scalarAggPlainNode(join) || !SetMembershipNodeEvaluationIsTotal(join) ||
		builder.joinOwnsConstantDiagnostic(join) {
		return false
	}
	left, right := nodeAt(join.Children[0]), nodeAt(join.Children[1])
	if left == nil || right == nil || !outerCountPlainScan(left) || !outerCountPlainScan(right) {
		return false
	}

	conditions := splitPlanConjunctions(join.OnList)
	if len(conditions) == 0 {
		return false
	}
	for _, condition := range conditions {
		l, r := getJoinCondCol(condition, left.BindingTags[0], right.BindingTags[0])
		if l == nil || r == nil || !isTruncationSafePredicateExpr(condition) {
			return false
		}
	}

	countExpr := agg.AggList[0]
	fn := countExpr.GetF()
	if fn == nil || fn.Func == nil || len(fn.Args) != 1 ||
		uint64(fn.Func.Obj)&function.Distinct != 0 || fn.AggConfig != nil ||
		!canonicalBoundFunction(builder.GetContext(), countExpr, "count") {
		return false
	}
	countID, _ := function.DecodeOverloadID(fn.Func.Obj)
	arg := fn.Args[0].GetCol()
	if countID != function.COUNT || arg == nil || arg.RelPos != right.BindingTags[0] ||
		arg.ColPos < 0 || int(arg.ColPos) >= len(right.TableDef.Cols) ||
		right.TableDef.Cols[arg.ColPos] == nil || !right.TableDef.Cols[arg.ColPos].Typ.NotNullable ||
		types.T(countExpr.Typ.Id) != types.T_int64 || !countExpr.Typ.NotNullable {
		return false
	}

	// Single ownership is the last shape-independent proof. The walk and its
	// map are paid only by statements that already matched the narrow COUNT
	// shape above; every unrelated SELECT exits before this point.
	owners := make(map[int32]int)
	var countOwners func(int32) bool
	countOwners = func(id int32) bool {
		if id < 0 || int(id) >= len(builder.qry.Nodes) || builder.qry.Nodes[id] == nil {
			return false
		}
		owners[id]++
		if owners[id] == 1 {
			for _, child := range builder.qry.Nodes[id].Children {
				if !countOwners(child) {
					return false
				}
			}
		}
		return true
	}
	if !countOwners(rootID) {
		return false
	}
	skipped := false
	for _, step := range builder.qry.Steps {
		if step == rootID && !skipped {
			skipped = true
			continue
		}
		if !countOwners(step) {
			return false
		}
	}
	for _, node := range []*plan.Node{root, agg, join, left, right} {
		if node == nil || owners[node.NodeId] != 1 {
			return false
		}
	}

	rewritten := builder.bindJoinStarcount(countExpr.Typ)
	if rewritten == nil {
		return false
	}

	join.JoinType = plan.Node_INNER
	agg.AggList[0] = rewritten
	return true
}

func (builder *QueryBuilder) bindJoinStarcount(resultType plan.Type) *plan.Expr {
	star, err := BindFuncExprImplByPlanExpr(
		builder.GetContext(), "starcount", []*plan.Expr{makePlan2Int64ConstExprWithType(1)})
	if err != nil || !leftJoinCountCanonicalStarcount(star, resultType) {
		return nil
	}
	return star
}

func leftJoinCountPlainProject(node *plan.Node) bool {
	if node == nil || node.NodeType != plan.Node_PROJECT || len(node.Children) != 1 ||
		len(node.BindingTags) != 1 || len(node.ProjectList) != 1 ||
		len(node.FilterList) != 0 || len(node.BlockFilterList) != 0 {
		return false
	}
	proof := *node
	proof.ProjectList = nil
	return !joinNodeHasLocalSemantics(&proof) && scalarAggPlainNode(&proof) &&
		SetMembershipNodeEvaluationIsTotal(&proof)
}

func leftJoinCountCanonicalStarcount(expr *plan.Expr, resultType plan.Type) bool {
	fn := expr.GetF()
	if !IsBuiltinFunction(fn, function.STARCOUNT) || len(fn.Args) != 1 ||
		uint64(fn.Func.Obj)&function.Distinct != 0 || fn.AggConfig != nil ||
		!isSameColumnType(expr.Typ, resultType) || expr.Typ.NotNullable != resultType.NotNullable {
		return false
	}
	id, _ := function.DecodeOverloadID(fn.Func.Obj)
	lit := fn.Args[0].GetLit()
	value, ok := lit.GetValue().(*plan.Literal_I64Val)
	return id == function.STARCOUNT && lit != nil && !lit.Isnull && lit.Src == nil && ok && value.I64Val == 1 &&
		types.T(fn.Args[0].Typ.Id) == types.T_int64 && fn.Args[0].Typ.NotNullable
}
