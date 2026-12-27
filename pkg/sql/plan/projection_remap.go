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
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// A projection has two sets of positions. The original output ordinal belongs
// to the binding tag and stays stable through child pruning. Its position in
// localToGlobal is the compact slot the parent will read. Record that final
// mapping once, before descending, and retain the inputs of just those outputs.
func (info *RemapInfo) retainProjection(keepAll bool) {
	node := info.node
	tag := node.BindingTags[0]
	if keepAll {
		info.remapping.localToGlobal = make([][2]int32, 0, len(node.ProjectList))
	}
	for pos, expr := range node.ProjectList {
		ref := [2]int32{tag, int32(pos)}
		if !keepAll && info.colRefCnt[ref] == 0 {
			continue
		}
		info.remapping.localToGlobal = append(info.remapping.localToGlobal, ref)
		increaseRefCnt(expr, 1, info.colRefCnt)
	}
}

// Ordinary projects carry at least one column even if the parent only needs
// the row count. Grouping-set expansion and UPDATE use fixed row layouts.
// Ordered conflict arbitration handles its extra input columns around the
// same retain/remap pair and has no implicit row-carrier output.
func (builder *QueryBuilder) remapProjectInputs(info *RemapInfo) error {
	node := info.node
	var groupingSets int
	var expand bool
	if node.NodeType == plan.Node_PRE_INSERT {
		// ColOffset and the three target selectors address the full output.
		// Child pruning can move inputs, but never changes these output slots.
		ctx := node.PreInsertCtx
		if ctx.HasTargetSelector {
			for _, pos := range [...]int32{ctx.TargetRowNumberCol, ctx.TargetActiveCol, ctx.TargetRowIdCol} {
				if pos < 0 || int(pos) >= len(node.ProjectList) {
					return moerr.NewInternalError(builder.GetContext(), "invalid PRE_INSERT target selector")
				}
			}
		}
		info.tip = "PreInsertUpdateProjection"
		info.retainProjection(true)
	} else {
		groupingSets, expand = DecodeGroupingSetExpandOption(node.ExtraOptions)
		info.tip = "neededProj"
		// The synthetic empty-input marker and set ID are read by position.
		info.retainProjection(expand)
		if len(info.remapping.localToGlobal) == 0 {
			if len(node.ProjectList) == 0 {
				return moerr.NewInternalError(builder.GetContext(), "missing row carrier in projection")
			}
			info.remapping.localToGlobal = append(info.remapping.localToGlobal, [2]int32{node.BindingTags[0], 0})
			increaseRefCnt(node.ProjectList[0], 1, info.colRefCnt)
		}
	}

	child, err := builder.remapAllColRefs(node.Children[0], info.step, info.colRefCnt, info.colRefBool, info.sinkColRef)
	if err != nil {
		return err
	}
	if err = builder.remapRetainedProjection(info, child); err != nil {
		return err
	}
	if expand {
		for pos, expr := range node.ProjectList {
			expr.Typ = groupingSetExpandOutputType(expr.Typ, node.GroupingFlag, groupingSets, int32(pos))
		}
	}
	return nil
}

func (builder *QueryBuilder) remapRetainedProjection(info *RemapInfo, child *ColRefRemapping) error {
	node := info.node
	inputs := builder.qry.Nodes[node.Children[0]].ProjectList
	outputs := info.remapping.localToGlobal
	// Publish a distinct slice even for an identity projection. Planners may
	// share the original list, and a compact result must release its tail.
	projected := make([]*plan.Expr, len(outputs))
	for slot, ref := range outputs {
		expr := node.ProjectList[ref[1]]
		// Release the original coordinates before the expression is rewritten.
		increaseRefCnt(expr, -1, info.colRefCnt)
		info.srcExprIdx = int(ref[1])
		if err := builder.remapColRefForExpr(expr, child.globalToLocal, info); err != nil {
			return err
		}
		refreshExprNullabilityFromInputs(expr, inputs)
		// Build the inverse on the way back up. A deep projection chain
		// need not hold every parent's lookup table during child pruning.
		info.remapping.globalToLocal[ref] = [2]int32{0, int32(slot)}
		projected[slot] = expr
	}
	node.ProjectList = projected
	return nil
}
