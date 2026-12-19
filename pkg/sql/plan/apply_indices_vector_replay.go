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
	"fmt"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// indexSearchAlias returns prefix_N for the smallest N not bound in ctx: one context can
// bind several index searches (the two scans of a PRE plan, several vector sorts).
func indexSearchAlias(ctx *BindContext, prefix string) string {
	for n := 0; ; n++ {
		alias := fmt.Sprintf("%s_%d", prefix, n)
		if _, ok := ctx.bindingByTable[alias]; !ok {
			return alias
		}
	}
}

// vectorReplaySafe reports whether the plan under root has no sequence and no volatile
// expression, so it can run more than once (the two scans of a PRE plan) with the same rows.
func (builder *QueryBuilder) vectorReplaySafe(root int32) bool {
	visited := make(map[int32]struct{})
	var safe func(int32) bool
	safe = func(id int32) bool {
		if id < 0 || int(id) >= len(builder.qry.Nodes) {
			return false
		}
		if _, ok := visited[id]; ok {
			return true
		}
		visited[id] = struct{}{}
		node := builder.qry.Nodes[id]
		if containsSequenceNodeExpressions(node) {
			return false
		}
		exprLists := [][]*plan.Expr{
			node.ProjectList, node.OnList, node.FilterList, node.GroupBy,
			node.AggList, node.WinSpecList, node.TblFuncExprList,
			node.BlockFilterList, node.FillVal, node.OnUpdateExprs,
		}
		for _, exprs := range exprLists {
			for _, expr := range exprs {
				if ContainsVolatileFunction(expr) {
					return false
				}
			}
		}
		for _, spec := range node.OrderBy {
			if spec != nil && ContainsVolatileFunction(spec.Expr) {
				return false
			}
		}
		for _, child := range node.Children {
			if !safe(child) {
				return false
			}
		}
		return true
	}
	return safe(root)
}
