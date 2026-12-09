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
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

type dimSumGuard struct {
	predicate, column *plan.Expr
	partial           int
}

// The conditional is a nullable expression even when its input column is not.
// Originating table IDs are not part of an exact decimal's coefficient domain.
func sameGuardedDecimalDomain(left, right plan.Type) bool {
	return validDecimalPlanType(left) && left.Id == right.Id && left.Width == right.Width && left.Scale == right.Scale
}

// A dimension-only guard is constant within a fact FK group. Accumulate a
// total measure once, and apply each original guard to the subtotal after the
// unique lookup. SQL NULL, not zero, is the neutral unselected branch.
func (builder *QueryBuilder) factorDimGuardedSums(agg, dim, fact *plan.Node, factTags map[int32]bool) ([]*plan.Expr, []dimSumGuard) {
	if len(agg.AggList) < 2 || len(dim.FilterList) != 0 || len(dim.BlockFilterList) != 0 || !boundedGuardedSumInput(fact) {
		return nil, nil
	}
	var partials []*plan.Expr
	var guards []dimSumGuard
	positions := make(map[[2]int32]int)
	for _, m := range agg.AggList {
		f := m.GetF()
		if m == nil || m.PreparedNumeric != nil || m.AuxId < 0 || f == nil || f.GetFunc().GetObjName() != "sum" ||
			len(f.AggConfig) != 0 || f.AggConfigType != plan.AggregateConfigType_AGG_CONFIG_NONE ||
			!hasNonNilFunctionArgs(f, 1) || !canonicalBoundFunction(builder.GetContext(), m, "sum") {
			return nil, nil
		}
		operand := f.Args[0]
		cf := operand.GetF()
		if cf == nil || cf.GetFunc().GetObjName() != "case" || !hasNonNilFunctionArgs(cf, 3) || !canonicalBoundFunction(builder.GetContext(), operand, "case") {
			return nil, nil
		}
		pred, amount, other := cf.Args[0], cf.Args[1], cf.Args[2]
		c := amount.GetCol()
		if c == nil || !factTags[c.RelPos] || amount.PreparedNumeric != nil || amount.AuxId < 0 || operand.PreparedNumeric != nil ||
			operand.AuxId < 0 || other.PreparedNumeric != nil || other.AuxId < 0 || !sameGuardedDecimalDomain(operand.Typ, amount.Typ) {
			return nil, nil
		}
		if cast := other.GetF(); cast != nil {
			if cast.GetFunc().GetObjName() != "cast" || !hasNonNilFunctionArgs(cast, 2) || cast.Args[1].GetT() == nil ||
				!sameGuardedDecimalDomain(other.Typ, amount.Typ) || !builder.cteExprIsTotal(dim.NodeId, other, builder.ctxByNode[dim.NodeId], map[[2]int32]bool{}) {
				return nil, nil
			}
			other = cast.Args[0]
		}
		null := other.GetLit()
		if null == nil || !null.Isnull || null.Src != nil || other.PreparedNumeric != nil {
			return nil, nil
		}
		pf := pred.GetF()
		if pf == nil || pf.GetFunc().GetObjName() != "=" || !hasNonNilFunctionArgs(pf, 2) || !canonicalBoundFunction(builder.GetContext(), pred, "=") ||
			!builder.cteExprIsTotal(dim.NodeId, pred, builder.ctxByNode[dim.NodeId], map[[2]int32]bool{}) {
			return nil, nil
		}
		column, literal := pf.Args[0], pf.Args[1]
		if column.GetCol() == nil {
			column, literal = literal, column
		}
		d := column.GetCol()
		if pred.PreparedNumeric != nil || pred.AuxId < 0 || column.PreparedNumeric != nil || column.AuxId < 0 || literal.PreparedNumeric != nil || literal.AuxId < 0 {
			return nil, nil
		}
		if cast := literal.GetF(); cast != nil && cast.GetFunc().GetObjName() == "cast" && hasNonNilFunctionArgs(cast, 2) {
			literal = cast.Args[0]
		}
		lit := literal.GetLit()
		if d == nil || d.RelPos != dim.BindingTags[0] || lit == nil || lit.Src != nil || lit.Isnull || literal.PreparedNumeric != nil {
			return nil, nil
		}
		key := [2]int32{c.RelPos, c.ColPos}
		pos, found := positions[key]
		if found {
			if !exprStructuralEqual(amount, partials[pos].GetF().Args[0]) || !samePlanType(partials[pos].Typ, m.Typ) {
				return nil, nil
			}
		} else {
			sum, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "sum", []*plan.Expr{DeepCopyExpr(amount)})
			if err != nil || !samePlanType(sum.Typ, m.Typ) || !builder.canPreaggregateMeasure(sum, factTags) {
				return nil, nil
			}
			pos = len(partials)
			partials = append(partials, sum)
			positions[key] = pos
		}
		guards = append(guards, dimSumGuard{predicate: pred, column: column, partial: pos})
	}
	if len(partials) == len(guards) {
		return nil, nil
	}
	return partials, guards
}

// A subtotal also sees rows the original guards may never select. A base
// relation with at most 64 bits of non-null integer PK has at most 2^64
// rows. The additional 20 coefficient digits required by canPreaggregateMeasure
// therefore suffice even if every row goes into one group, with the same sign.
// NDV or a small estimated join output cannot prove that.
func boundedGuardedSumInput(fact *plan.Node) bool {
	if fact == nil || fact.NodeType != plan.Node_TABLE_SCAN || fact.TableDef == nil ||
		(fact.TableDef.TableType != "" && fact.TableDef.TableType != catalog.SystemOrdinaryRel) ||
		fact.IndexScanInfo.IsIndexScan || fact.IndexSearchScan != nil || fact.ExternScan != nil {
		return false
	}
	key, ok := sqlEqualityCompatiblePrimaryKeyColumnPositions(fact.TableDef)
	if !ok || len(key) == 0 {
		return false
	}
	bytes := 0
	for _, pos := range key {
		col := fact.TableDef.Cols[pos]
		t := types.T(col.Typ.Id)
		if !col.Typ.NotNullable || !t.IsInteger() {
			return false
		}
		bytes += t.TypeLen()
		if bytes > 8 {
			return false
		}
	}
	return true
}
