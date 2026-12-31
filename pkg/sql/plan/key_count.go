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

// When a group already identifies its dimension row, the PK lookup can follow
// the *complete* fact count. Keep the join: an unmatched fact group must vanish.
// The caller proved a plain INNER equality to the complete SQL-compatible PK
// and total evaluation of both children. No referential integrity is assumed.
func (builder *QueryBuilder) pushKeyedLookupAfterCount(
	agg, join, fact, dim *plan.Node, side int, fk *plan.Expr, pk int32,
	factTags map[int32]bool, privateFact bool, outputs map[[2]int32]*plan.Expr,
) (int32, bool) {
	sameKey := builder.keyAggregateLookup(agg, join, fact, dim, fk, pk, factTags)
	m := agg.AggList[0]
	if !sameKey {
		if len(agg.AggList) != 1 || (len(agg.GroupingFlag) != 0 && len(agg.GroupingFlag) != len(agg.GroupBy)) ||
			len(agg.GroupByHashKey) != 0 || len(agg.GroupBy) <= 1 ||
			join.Stats == nil || agg.Stats == nil || dim.TableDef == nil || len(dim.FilterList) != 0 ||
			len(dim.BlockFilterList) != 0 || !types.T(fk.Typ.Id).IsInteger() {
			return 0, false
		}

		fn := m.GetF()
		if fn == nil || fn.Func == nil ||
			uint64(fn.Func.Obj)&function.Distinct != 0 || len(fn.Args) != 1 || fn.Args[0].GetLit() == nil ||
			fn.Args[0].GetLit().Src != nil || fn.AggConfig != nil {
			return 0, false
		}
		if id, overload := function.DecodeOverloadID(fn.Func.Obj); id != function.STARCOUNT || overload != 0 {
			return 0, false
		}
		for _, f := range agg.FilterList {
			p := f.GetF()
			if !isTruncationSafePredicateExpr(f) || p == nil || len(p.Args) != 2 {
				return 0, false
			}
			c := p.Args[0].GetCol()
			if c == nil || c.RelPos != agg.BindingTags[1] || c.ColPos != 0 ||
				p.Args[1].GetLit() == nil || p.Args[1].GetLit().Src != nil {
				return 0, false
			}
		}
	}
	dimTag := dim.BindingTags[0]
	fc := fk.GetCol()
	keys := []*plan.Expr{DeepCopyExpr(fk)}
	positions := map[[2]int32]int32{{fc.RelPos, fc.ColPos}: 0}
	var containsPK, payload bool
	var wideTypes []plan.Type
	for _, g := range agg.GroupBy {
		wideTypes = append(wideTypes, g.Typ)
		c := g.GetCol()
		if c == nil {
			if !groupExpressionSubstring(g) || g.GetF().Args[0].GetCol().RelPos != dimTag {
				return 0, false
			}
			payload = true
			continue
		}
		if g.PreparedNumeric != nil || g.AuxId < 0 {
			return 0, false
		}
		if c.RelPos == dimTag {
			containsPK = containsPK || c.ColPos == pk
			payload = payload || c.ColPos != pk
			continue
		}
		ref := [2]int32{c.RelPos, c.ColPos}
		if !factTags[c.RelPos] || !(types.T(g.Typ.Id).IsInteger() || types.T(g.Typ.Id) == types.T_date) {
			return 0, false
		}
		containsPK = containsPK || (c.RelPos == fc.RelPos && c.ColPos == fc.ColPos)
		if _, ok := positions[ref]; !ok {
			positions[ref] = int32(len(keys))
			keys = append(keys, DeepCopyExpr(g))
		}
	}
	if !containsPK || (!payload && !sameKey) {
		return 0, false
	}
	var keyTypes []plan.Type
	for _, k := range keys {
		keyTypes = append(keyTypes, k.Typ)
	}
	wide, wok := MaterializedDeclaredRowSize(wideTypes)
	narrow, nok := MaterializedDeclaredRowSize(keyTypes)
	// Price the original group before HAVING. Its published row count already
	// applies predicate selectivity, even for COUNT(*) > 0. Charge the new
	// hash keys for the worst case: every fact row, including orphans, is distinct.
	oldGroups := agg.Stats.GetHashmapStats().GetHashmapSize()
	if !sameKey && (!wok || !nok || !finitePositive(fact.Stats.Outcnt) || !finitePositive(join.Stats.Outcnt) ||
		!finitePositive(oldGroups) || fact.Stats.Outcnt*narrow >= min(oldGroups, join.Stats.Outcnt)*wide) {
		return 0, false
	}
	// A NULL fact key cannot match the inner equality. On a private
	// scan, eliminate it before the group to retain compact integer keys.
	if privateFact && !fk.Typ.NotNullable && scalarAggBaseScan(fact) && !fact.FilterIsBarrier &&
		!scanRejectsNullKey(fact, fc) {
		rejectNull, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "isnotnull", []*plan.Expr{fk})
		if err != nil {
			return 0, false
		}
		fact.FilterList = append(fact.FilterList, rejectNull)
	}
	tags := []int32{builder.genNewBindTag(), builder.genNewBindTag()}
	projTag := builder.genNewBindTag()
	project := make([]*plan.Expr, 0, len(agg.GroupBy)+1)
	refs := make(map[[2]int32]*plan.Expr, len(keys))
	for key, pos := range positions {
		refs[key] = GetColExpr(keys[pos].Typ, tags[0], pos)
	}
	for _, g := range agg.GroupBy {
		project = append(project, replaceColumnsForExpr(DeepCopyExpr(g), refs))
	}
	count := GetColExpr(m.Typ, tags[1], 0)
	project = append(project, count)
	countRemap := map[[2]int32]*plan.Expr{{agg.BindingTags[1], 0}: count}
	filters := DeepCopyExprList(agg.FilterList)
	replaceColumnsForExprList(filters, countRemap)
	ctx := builder.ctxByNode[agg.NodeId]
	group := builder.appendNode(&plan.Node{NodeType: plan.Node_AGG, Children: []int32{fact.NodeId},
		BindingTags: tags, GroupBy: keys, AggList: DeepCopyExprList(agg.AggList), FilterList: filters,
		SpillMem: agg.SpillMem}, ctx)
	join.Children[side] = group
	replaceColumnsForExprList(join.OnList, refs)
	for i, expr := range project {
		old := [2]int32{agg.BindingTags[0], int32(i)}
		if i == len(agg.GroupBy) {
			old = [2]int32{agg.BindingTags[1], 0}
		}
		outputs[old] = GetColExpr(expr.Typ, projTag, int32(i))
		builder.nameByColRef[[2]int32{projTag, int32(i)}] = builder.nameByColRef[old]
	}
	return builder.appendNode(&plan.Node{NodeType: plan.Node_PROJECT, Children: []int32{join.NodeId},
		ProjectList: project, BindingTags: []int32{projTag}}, ctx), true
}

// For a group equal to the unique lookup key, no final merge is needed.
// The join is *not* eliminated: it still discards orphans and NULL keys.
func (builder *QueryBuilder) keyAggregateLookup(agg, join, fact, dim *plan.Node, fk *plan.Expr, pk int32, tags map[int32]bool) bool {
	if len(agg.GroupBy) != 1 || len(agg.GroupByHashKey) != 0 || len(agg.GroupingFlag) > 1 || len(agg.FilterList) != 0 ||
		len(agg.AggList) != 1 || join.Stats == nil || agg.Stats == nil || dim.TableDef == nil || len(dim.FilterList) != 0 || len(dim.BlockFilterList) != 0 ||
		!types.T(fk.Typ.Id).IsInteger() || fk.PreparedNumeric != nil || fk.AuxId < 0 {
		return false
	}
	k := agg.GroupBy[0]
	c := k.GetCol()
	fc := fk.GetCol()
	if c == nil || fc == nil || k.Typ.Id != fk.Typ.Id || k.PreparedNumeric != nil || k.AuxId < 0 ||
		!((c.RelPos == dim.BindingTags[0] && c.ColPos == pk) || (c.RelPos == fc.RelPos && c.ColPos == fc.ColPos)) {
		return false
	}
	m := agg.AggList[0]
	if !builder.canPreaggregateMeasure(m, tags) && !builder.exactProductAggregate(m, tags) {
		return false
	}
	groups := getExprNdv(fk, builder)
	if !finitePositive(groups) || !finitePositive(fact.Stats.Outcnt) || !finitePositive(join.Stats.Outcnt) {
		return false
	}
	w1, yes1 := MaterializedDeclaredRowSize([]plan.Type{fk.Typ, m.GetF().Args[0].Typ})
	w2, yes2 := MaterializedDeclaredRowSize([]plan.Type{fk.Typ, m.Typ})
	return yes1 && yes2 && (groups+1)*w2 < min(join.Stats.Outcnt, fact.Stats.Outcnt)*w1
}

// A complete aggregate below a filter also sees orphans. Check *declared*
// domains of both operands. Decimal multiplication must neither round nor
// overflow, including during the implicit conversion of an integer input.
func (builder *QueryBuilder) exactProductAggregate(m *plan.Expr, tags map[int32]bool) bool {
	f := m.GetF()
	if f == nil || f.Func == nil || len(f.Args) != 1 || f.AggConfig != nil || uint64(f.Func.Obj)&function.Distinct != 0 ||
		!validDecimalPlanType(m.Typ) || !canonicalBoundFunction(builder.GetContext(), m, "sum") {
		return false
	}
	id, _ := BuiltinFunctionID(f)
	product := f.Args[0]
	op := product.GetF()
	if id != function.SUM || op == nil || op.Func == nil || op.Func.ObjName != "*" || len(op.Args) != 2 ||
		!validDecimalPlanType(product.Typ) || m.Typ.Width < product.Typ.Width+20 || m.Typ.Scale != product.Typ.Scale ||
		product.AuxId < 0 || product.PreparedNumeric != nil || !canonicalBoundFunction(builder.GetContext(), product, "*") {
		return false
	}
	var width, scale int32
	for _, a := range op.Args {
		if a == nil || a.AuxId < 0 || a.PreparedNumeric != nil || !validDecimalPlanType(a.Typ) {
			return false
		}
		col := a.GetCol()
		if col == nil {
			x := a.GetF()
			if x == nil || len(x.Args) != 2 || x.Args[1].GetT() == nil || a.Typ.Scale != 0 || !canonicalExactAffineIntegerCast(builder.GetContext(), a) {
				return false
			}
			src := x.Args[0]
			if src == nil || src.PreparedNumeric != nil || src.AuxId < 0 {
				return false
			}
			col = src.GetCol()
			domain, ok := affineIntegerTypeRange(types.T(src.Typ.Id))
			if !ok || int(a.Typ.Width) < max(signedIntegerLiteralDigits(domain.min), signedIntegerLiteralDigits(domain.max)) {
				return false
			}
		}
		if col == nil || !tags[col.RelPos] {
			return false
		}
		width += a.Typ.Width
		scale += a.Typ.Scale
	}
	return width <= product.Typ.Width && scale == product.Typ.Scale
}
