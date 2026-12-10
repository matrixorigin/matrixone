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
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	indexplugin "github.com/matrixorigin/matrixone/pkg/indexplugin"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
)

// vectorNotNullFilters returns `c IS NOT NULL` for each column c of ctx that is an
// argument of the distance function ordering a query by its first key, when the
// query is ranked, or is limited, ascending and c has a vector index serving the
// function. It returns nil otherwise.
func (builder *QueryBuilder) vectorNotNullFilters(ctx *BindContext, orderBys []*plan.OrderBySpec, ranked, limited bool) ([]*plan.Expr, error) {
	if len(orderBys) == 0 || (!ranked && !limited) {
		return nil, nil
	}
	key := orderBys[0].Expr
	if col := key.GetCol(); col != nil && col.RelPos == ctx.projectTag && int(col.ColPos) < len(ctx.projects) {
		key = ctx.projects[col.ColPos]
	}
	fn := key.GetF()
	if fn == nil || fn.Func == nil {
		return nil, nil
	}
	if _, ok := metric.DistFuncOpTypes[fn.Func.ObjName]; !ok {
		return nil, nil
	}
	if !ranked && orderBys[0].Flag&plan.OrderBySpec_DESC != 0 {
		return nil, nil
	}
	var filters []*plan.Expr
	seen := make(map[[2]int32]bool)
	for _, arg := range fn.Args {
		arg = unwrapVectorCast(arg)
		if col := arg.GetCol(); col != nil && col.RelPos == ctx.groupTag && len(ctx.groups) > 0 && int(col.ColPos) < len(ctx.groups) {
			arg = unwrapVectorCast(ctx.groups[col.ColPos])
		}
		col := arg.GetCol()
		if col == nil || col.RelPos == ctx.projectTag || col.RelPos == ctx.groupTag || col.RelPos == ctx.aggregateTag ||
			col.RelPos == ctx.windowTag || !types.T(arg.Typ.Id).IsArrayRelate() {
			continue
		}
		if seen[[2]int32{col.RelPos, col.ColPos}] {
			continue
		}
		if !ranked {
			binding := ctx.bindingByTag[col.RelPos]
			if binding == nil || !builder.bindingColumnHasVectorIndex(binding, col.ColPos, fn.Func.ObjName) {
				continue
			}
		}
		seen[[2]int32{col.RelPos, col.ColPos}] = true
		filter, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "isnotnull", []*plan.Expr{DeepCopyExpr(arg)})
		if err != nil {
			return nil, err
		}
		filters = append(filters, filter)
	}
	return filters, nil
}

func unwrapVectorCast(expr *plan.Expr) *plan.Expr {
	for expr.GetF() != nil && expr.GetF().Func.GetObjName() == "cast" && len(expr.GetF().Args) > 0 {
		expr = expr.GetF().Args[0]
	}
	return expr
}

// bindingColumnHasVectorIndex reports whether binding is a table scan whose column
// pos has a vector index serving the distance function fnName.
func (builder *QueryBuilder) bindingColumnHasVectorIndex(binding *Binding, pos int32, fnName string) bool {
	if binding.nodeId < 0 || int(binding.nodeId) >= len(builder.qry.Nodes) {
		return false
	}
	scan := builder.qry.Nodes[binding.nodeId]
	if scan.NodeType != plan.Node_TABLE_SCAN || scan.TableDef == nil || pos < 0 || int(pos) >= len(scan.TableDef.Cols) {
		return false
	}
	name := scan.TableDef.Cols[pos].Name
	for _, def := range scan.TableDef.Indexes {
		if def == nil || !indexplugin.IsVectorIndexAlgo(def.IndexAlgo) || len(def.Parts) == 0 ||
			!strings.EqualFold(catalog.ResolveAlias(def.Parts[0]), name) {
			continue
		}
		if indexDefServes(def, fnName) {
			return true
		}
	}
	return false
}

func indexDefServes(def *plan.IndexDef, fnName string) bool {
	if def.IndexAlgoParams == "" {
		return false
	}
	params, err := decodeVectorIndexAlgoParams(def.IndexAlgoParams)
	if err != nil {
		return false
	}
	opType, ok := vectorIndexStringParam(params, catalog.IndexAlgoParamOpType)
	return ok && metric.OpTypeServesDistFunc(opType, fnName)
}

// vectorSortColumnPos returns the position of the scan column that is the one
// vector argument of the region's distance function, or -1.
func vectorSortColumnPos(vecCtx *vectorSortContext) int32 {
	scan := vecCtx.scanNode
	if vecCtx.distFnExpr == nil || scan == nil || scan.TableDef == nil || len(scan.BindingTags) == 0 {
		return -1
	}
	if _, ok := metric.DistFuncOpTypes[vecCtx.distFnExpr.Func.ObjName]; !ok {
		return -1
	}
	pos := int32(-1)
	for _, arg := range vecCtx.distFnExpr.Args {
		col := arg.GetCol()
		if col == nil || col.RelPos != scan.BindingTags[0] || !types.T(arg.Typ.Id).IsArrayRelate() {
			continue
		}
		if pos >= 0 || col.ColPos < 0 || int(col.ColPos) >= len(scan.TableDef.Cols) {
			return -1
		}
		pos = col.ColPos
	}
	return pos
}

func isNotNullOnColumn(expr *plan.Expr, tag, pos int32) bool {
	fn := expr.GetF()
	return fn != nil && fn.Func != nil && len(fn.Args) == 1 &&
		(fn.Func.ObjName == "isnotnull" || fn.Func.ObjName == "is_not_null") &&
		exprIsCol(fn.Args[0], tag, pos)
}

// rejectNullVectorsForIndexes adds `v IS NOT NULL` to the region's scan when one of
// indexes serves the region's ascending, limited distance sort on its vector column v.
func (builder *QueryBuilder) rejectNullVectorsForIndexes(vecCtx *vectorSortContext, indexes map[string]*MultiTableIndex, colRefCnt map[[2]int32]int) error {
	pos := vectorSortColumnPos(vecCtx)
	if pos < 0 || !hasCompleteVectorPagination(vecCtx) {
		return nil
	}
	if ok, err := builder.validateVectorIndexSortRewrite(vecCtx); err != nil || !ok {
		return err
	}
	scan := vecCtx.scanNode
	for _, index := range indexes {
		if !indexplugin.IsVectorIndexAlgo(index.IndexAlgo) || !vectorIndexServes(scan, index, pos, vecCtx.distFnExpr.Func.ObjName) {
			continue
		}
		col := scan.TableDef.Cols[pos]
		if col.Typ.NotNullable {
			return nil
		}
		for _, filter := range scan.FilterList {
			if isNotNullOnColumn(filter, scan.BindingTags[0], pos) {
				return nil
			}
		}
		predicate, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "isnotnull",
			[]*plan.Expr{GetColExpr(col.Typ, scan.BindingTags[0], pos)})
		if err != nil {
			return err
		}
		scan.FilterList = append(scan.FilterList, predicate)
		if colRefCnt != nil {
			colRefCnt[[2]int32{scan.BindingTags[0], pos}]++
		}
		return nil
	}
	return nil
}

// vectorIndexServes reports whether index is keyed on scan column pos and its
// op_type serves the distance function fnName.
func vectorIndexServes(scan *plan.Node, index *MultiTableIndex, pos int32, fnName string) bool {
	keyed, served := false, false
	for _, def := range index.IndexDefs {
		if def == nil {
			continue
		}
		if len(def.Parts) > 0 {
			keyPos, ok := scan.TableDef.Name2ColIndex[def.Parts[0]]
			if !ok || keyPos != pos {
				return false
			}
			keyed = true
		}
		if indexDefServes(def, fnName) {
			served = true
		}
	}
	return keyed && served
}

// splitVectorNotNull splits filters into the rest and each direct `v IS NOT NULL` on
// the vector column pos of the scan bound to scanTag. No index candidate has a NULL
// vector, so an index search implies the latter; more complex expressions stay in rest.
func splitVectorNotNull(filters []*plan.Expr, scanTag, pos int32) (rest, notNull []*plan.Expr) {
	rest = make([]*plan.Expr, 0, len(filters))
	for _, filter := range filters {
		if isNotNullOnColumn(filter, scanTag, pos) {
			notNull = append(notNull, filter)
			continue
		}
		rest = append(rest, filter)
	}
	return rest, notNull
}

// hasFilterBesidesNotNull reports whether scan has a filter other than
// `v IS NOT NULL` on column pos.
func hasFilterBesidesNotNull(scan *plan.Node, pos int32) bool {
	rest, _ := splitVectorNotNull(scan.FilterList, scan.BindingTags[0], pos)
	return len(rest) > 0
}
