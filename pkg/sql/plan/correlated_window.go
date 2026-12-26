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
	"slices"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// A simple equality fixes the inner key for all rows visible to one outer
// tuple. Use the same equality domains as correlated ROW_NUMBER pagination.
func correlatedWindowKeys(preds []*Expr) ([]*Expr, bool) {
	keys, ok := correlatedPaginationPartitionKeys(preds)
	if !ok {
		return nil, false
	}
	for _, key := range keys {
		typ := types.T(key.Typ.Id)
		if !correlatedPaginationPartitionTypeSupported(typ) && !correlatedPaginationByteKeySupported(typ) {
			return nil, false
		}
	}
	for _, pred := range preds {
		if unsafeCorrelatedSetEquality(pred) || !correlatedSetExpressionSafe(pred) {
			return nil, false
		}
	}
	return keys, true
}

// The equality shortcut also evaluates keys absent from the outer input.
// A fallible function such as SUM must only see actual parameter matches.
func windowInputSafety(node *plan.Node) (repeatable, total bool) {
	if len(node.WinSpecList) != 1 || len(node.Children) != 1 {
		return false, false
	}
	w := node.WinSpecList[0].GetW()
	if w == nil || paginationHasCorrCol(node.WinSpecList[0]) {
		return false, false
	}
	for _, key := range w.PartitionBy {
		if !correlatedSetExpressionSafe(key) {
			return false, false
		}
	}
	for _, order := range w.OrderBy {
		if !correlatedSetExpressionSafe(order.Expr) {
			return false, false
		}
	}
	for _, arg := range w.WindowFunc.GetF().GetArgs() {
		if !correlatedSetExpressionSafe(arg) {
			return false, false
		}
	}
	switch w.Name {
	case "row_number", "rank", "dense_rank":
		return true, true
	default:
		return true, aggregateHasSafeInputs(w.WindowFunc, correlatedSetExpressionSafe)
	}
}

// appendWindowNode emits one window per specification, optionally preceded
// by a physical PARTITION. Keep the sort keys and the logical spec in sync.
func (builder *QueryBuilder) addWindowPartitionKeys(node *plan.Node, keys []*Expr, ctx *BindContext) {
	spec := node.WinSpecList[0].GetW()
	original := len(spec.PartitionBy)
	for _, key := range keys {
		if slices.ContainsFunc(spec.PartitionBy, func(existing *Expr) bool {
			col := existing.GetCol()
			return col != nil && col.RelPos == key.GetCol().RelPos && col.ColPos == key.GetCol().ColPos
		}) {
			continue
		}
		spec.PartitionBy = append(spec.PartitionBy, DeepCopyExpr(key))
	}
	if len(spec.PartitionBy) == original {
		return
	}
	part := builder.qry.Nodes[node.Children[0]]
	if part.NodeType != plan.Node_PARTITION {
		part = &plan.Node{NodeType: plan.Node_PARTITION, Children: []int32{node.Children[0]}}
		node.Children[0] = builder.appendNode(part, ctx)
		// The window already owns its tag in tag2NodeID.
		part.BindingTags = node.BindingTags
	}
	// Rebuild from the bound spec. A new partition has no keys yet and
	// a copied partition can still point at the pre-rewrite expressions.
	part.OrderBy = make([]*plan.OrderBySpec, len(spec.PartitionBy))
	for i, key := range spec.PartitionBy {
		part.OrderBy[i] = &plan.OrderBySpec{Expr: key, Flag: plan.OrderBySpec_INTERNAL}
	}
}
