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
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
)

// rankedVectorNotNullWhere returns where AND `c IS NOT NULL` for each column c read
// by the distance function that orders a BY RANK query: its first ORDER BY key, or
// the select-list expression that key names. It returns where unchanged otherwise.
func rankedVectorNotNullWhere(clause *tree.SelectClause, orderBy tree.OrderBy, rank *tree.RankOption) *tree.Where {
	where := clause.Where
	if rank == nil || len(orderBy) == 0 {
		return where
	}
	fn := vectorDistanceFuncExpr(clause, orderBy[0].Expr)
	if fn == nil {
		return where
	}
	var cond tree.Expr
	if where != nil {
		cond = where.Expr
	}
	added := false
	for _, arg := range fn.Exprs {
		name, ok := arg.(*tree.UnresolvedName)
		if !ok || name.Star {
			continue
		}
		notNull := tree.NewIsNotNullExpr(name)
		if cond == nil {
			cond = notNull
		} else {
			cond = tree.NewAndExpr(cond, notNull)
		}
		added = true
	}
	if !added {
		return where
	}
	if where == nil {
		return tree.NewWhere(cond)
	}
	return &tree.Where{Type: where.Type, Expr: cond}
}

// vectorDistanceFuncExpr returns expr, or the select-list expression an unqualified
// name in expr refers to, when it is a call of a vector distance function.
func vectorDistanceFuncExpr(clause *tree.SelectClause, expr tree.Expr) *tree.FuncExpr {
	if paren, ok := expr.(*tree.ParenExpr); ok {
		expr = paren.Expr
	}
	if name, ok := expr.(*tree.UnresolvedName); ok && name.NumParts == 1 && !name.Star {
		for _, sel := range clause.Exprs {
			if sel.As != nil && !sel.As.Empty() && strings.EqualFold(sel.As.Origin(), name.ColNameOrigin()) {
				expr = sel.Expr
				break
			}
		}
	}
	fn, ok := expr.(*tree.FuncExpr)
	if !ok {
		return nil
	}
	ref, ok := fn.Func.FunctionReference.(*tree.UnresolvedName)
	if !ok {
		return nil
	}
	if _, ok := metric.DistFuncOpTypes[strings.ToLower(ref.ColName())]; !ok {
		return nil
	}
	return fn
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
		if def.IndexAlgoParams == "" {
			continue
		}
		params, err := decodeVectorIndexAlgoParams(def.IndexAlgoParams)
		if err != nil {
			continue
		}
		if opType, ok := vectorIndexStringParam(params, catalog.IndexAlgoParamOpType); ok && metric.OpTypeServesDistFunc(opType, fnName) {
			served = true
		}
	}
	return keyed && served
}

// hasFilterBesidesNotNull reports whether scan has a filter other than
// `v IS NOT NULL` on column pos.
func hasFilterBesidesNotNull(scan *plan.Node, pos int32) bool {
	for _, filter := range scan.FilterList {
		if !isNotNullOnColumn(filter, scan.BindingTags[0], pos) {
			return true
		}
	}
	return false
}
