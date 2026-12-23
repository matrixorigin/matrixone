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
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// columnOrder is a comparison of two columns, written lower op higher.
type columnOrder struct {
	lower, higher *plan.Expr
	strict        bool
	template      *plan.Expr
}

// maxDeducedInequalities bounds the comparisons one join graph may gain.
const maxDeducedInequalities = 64

// deduceInequalityTransitivity returns the comparisons that a chain of
// column comparisons implies and that are not already among conds: a < b and
// b <= c give a < c. Join ordering places each condition on the lowest join
// that has its columns. An implied comparison can sit below every condition it
// follows from: LDBC BI 11 counts triangles p1 < p2 < p3 and joins p1 with p3
// first, so p1 < p3 halves that join, where p1 < p2 and p2 < p3 wait for p2.
//
// A row where a comparison holds has no NULL in it, so the implied one holds
// on every row that the conditions keep. Only columns of one ordered,
// non-string type are chained: one comparison function orders them all.
func deduceInequalityTransitivity(conds []*plan.Expr) []*plan.Expr {
	var orders []columnOrder
	known := make(map[[2]string]bool)
	for _, cond := range conds {
		if o, ok := asColumnOrder(cond); ok {
			orders = append(orders, o)
			known[orderKey(o)] = true
		}
	}
	var deduced []*plan.Expr
	for changed := true; changed && len(deduced) < maxDeducedInequalities; {
		changed = false
		for i := 0; i < len(orders) && len(deduced) < maxDeducedInequalities; i++ {
			for j := 0; j < len(orders) && len(deduced) < maxDeducedInequalities; j++ {
				a, b := orders[i], orders[j]
				if i == j || colKey(a.higher) != colKey(b.lower) || colKey(a.lower) == colKey(b.higher) ||
					!sameOrderType(a.higher.Typ, b.lower.Typ) {
					continue
				}
				o := columnOrder{lower: a.lower, higher: b.higher, strict: a.strict || b.strict, template: a.template}
				if o.strict != a.strict {
					o.template = b.template
				}
				if known[orderKey(o)] {
					continue
				}
				expr, ok := o.expr()
				if !ok {
					continue
				}
				known[orderKey(o)] = true
				orders = append(orders, o)
				deduced = append(deduced, expr)
				changed = true
			}
		}
	}
	return deduced
}

func asColumnOrder(cond *plan.Expr) (columnOrder, bool) {
	fn := cond.GetF()
	if fn == nil || len(fn.Args) != 2 || fn.Args[0].GetCol() == nil || fn.Args[1].GetCol() == nil {
		return columnOrder{}, false
	}
	left, right := fn.Args[0], fn.Args[1]
	if !chainableOrderType(left.Typ) || !sameOrderType(left.Typ, right.Typ) {
		return columnOrder{}, false
	}
	switch fn.Func.ObjName {
	case "<":
		return columnOrder{lower: left, higher: right, strict: true, template: cond}, true
	case "<=":
		return columnOrder{lower: left, higher: right, template: cond}, true
	case ">":
		return columnOrder{lower: right, higher: left, strict: true, template: cond}, true
	case ">=":
		return columnOrder{lower: right, higher: left, template: cond}, true
	}
	return columnOrder{}, false
}

func sameOrderType(a, b plan.Type) bool {
	return a.Id == b.Id && a.Width == b.Width && a.Scale == b.Scale
}

func chainableOrderType(typ plan.Type) bool {
	t := types.T(typ.Id)
	return t.IsInteger() || t.IsFloat() || t.IsDecimal() || t.IsDateRelate()
}

// expr writes the comparison in the form of its template, which has the same
// strictness and, by asColumnOrder, the same argument type.
func (o columnOrder) expr() (*plan.Expr, bool) {
	expr := DeepCopyExpr(o.template)
	args := expr.GetF().Args
	switch expr.GetF().Func.ObjName {
	case "<", "<=":
		args[0], args[1] = DeepCopyExpr(o.lower), DeepCopyExpr(o.higher)
	case ">", ">=":
		args[0], args[1] = DeepCopyExpr(o.higher), DeepCopyExpr(o.lower)
	default:
		return nil, false
	}
	return expr, true
}

func colKey(e *plan.Expr) string {
	return e.GetCol().ColRefString()
}

// orderKey identifies a comparison by its columns: a weaker comparison of the
// same two columns adds nothing that join ordering can use.
func orderKey(o columnOrder) [2]string {
	return [2]string{colKey(o.lower), colKey(o.higher)}
}
