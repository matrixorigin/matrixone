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
	"github.com/matrixorigin/matrixone/pkg/sql/util"
)

// For a <= b, an upper bound on b also bounds a, and a lower bound on a
// also bounds b. Keep the original endpoint even for strict column edges.
// Add only block filters, after costing, so the implications neither add
// row comparisons nor contribute a second selectivity estimate.
func (builder *QueryBuilder) addImpliedDateBlockFilters(scan *plan.Node) {
	if scan.NodeType != plan.Node_TABLE_SCAN || len(scan.BindingTags) != 1 ||
		len(scan.FilterList) < 2 || len(scan.BlockFilterList) == 0 {
		return
	}
	tag := scan.BindingTags[0]
	type direction struct {
		col   int32
		upper bool
	}
	// Only top-level comparisons of bare DATE values establish an order.
	// In particular, never descend into OR or through a cast.
	comparison := func(expr *plan.Expr) (*plan.Function, bool) {
		fn := expr.GetF()
		if expr.GetCandidateFilter() || !hasNonNilFunctionArgs(fn, 2) ||
			fn.Args[0].Typ.Id != int32(types.T_date) || fn.Args[1].Typ.Id != int32(types.T_date) ||
			fn.Args[0].GetCol() == nil || fn.Args[0].GetCol().RelPos != tag {
			return nil, false
		}
		switch fn.Func.ObjName {
		case "<", "<=":
			return fn, true
		case ">", ">=":
			return fn, false
		}
		return nil, false
	}
	var edges map[direction][]*plan.Expr
	for _, filter := range scan.FilterList {
		fn, less := comparison(filter)
		if fn == nil || fn.Args[1].GetCol() == nil || fn.Args[1].GetCol().RelPos != tag {
			continue
		}
		if edges == nil {
			edges = make(map[direction][]*plan.Expr)
		}
		a, b := fn.Args[0], fn.Args[1]
		if !less {
			a, b = b, a
		}
		up, down := direction{b.GetCol().ColPos, true}, direction{a.GetCol().ColPos, false}
		edges[up] = append(edges[up], a)
		edges[down] = append(edges[down], b)
	}
	if len(edges) == 0 {
		return
	}

	// Start with admitted literals. Visit each column at most once per
	// direction, even with cycles or several paths to the same column.
	ctx := builder.GetContext()
	bounds := make(map[direction]*plan.Function)
	var queue []direction
	for _, filter := range scan.BlockFilterList {
		fn, upper := comparison(filter)
		if fn == nil || fn.Args[1].GetLit() == nil || fn.Args[1].GetLit().Isnull {
			continue
		}
		key := direction{fn.Args[0].GetCol().ColPos, upper}
		if bounds[key] == nil {
			bounds[key] = fn
			queue = append(queue, key)
		}
	}
	// An implied condition costs another zone map check on every remaining
	// block. Prefer a leading sort column unless the user forces block filters.
	force := builder.optimizerHints != nil && builder.optimizerHints.blockFilter == 1
	def := scan.TableDef
	for i := 0; i < len(queue); i++ {
		src := queue[i]
		fn := bounds[src]
		for _, target := range edges[src] {
			key := direction{target.GetCol().ColPos, src.upper}
			if bounds[key] != nil {
				continue
			}
			// An unordered intermediate can still imply a bound on a sorted column.
			bounds[key] = fn
			queue = append(queue, key)
			if !force && (def == nil || def.ClusterBy == nil && def.Pkey == nil ||
				key.col < 0 || int(key.col) >= len(def.Cols) || def.Cols[key.col] == nil ||
				util.GetSortOrder(def, key.col) != 0) {
				continue
			}
			bound, err := BindFuncExprImplByPlanExpr(ctx, fn.Func.ObjName, []*plan.Expr{DeepCopyExpr(target), DeepCopyExpr(fn.Args[1])})
			if err != nil || !ExprIsZonemappable(ctx, bound) {
				continue
			}
			scan.BlockFilterList = append(scan.BlockFilterList, bound)
		}
	}
}
