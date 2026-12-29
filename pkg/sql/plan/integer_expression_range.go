// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"math/big"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

type integerExpressionRange struct {
	min, max *big.Int
}

type integerColumnRanges map[[2]int32]integerExpressionRange

func integerTypeRange(typ types.T) (integerExpressionRange, bool) {
	bits, signed, ok := integerTypeWidth(typ)
	if !ok {
		return integerExpressionRange{}, false
	}
	if signed {
		max := new(big.Int).Lsh(big.NewInt(1), uint(bits-1))
		return integerExpressionRange{new(big.Int).Neg(max), new(big.Int).Sub(max, big.NewInt(1))}, true
	}
	max := new(big.Int).Lsh(big.NewInt(1), uint(bits))
	return integerExpressionRange{big.NewInt(0), new(big.Int).Sub(max, big.NewInt(1))}, true
}

func (r integerExpressionRange) within(domain integerExpressionRange) bool {
	return r.min.Cmp(domain.min) >= 0 && r.max.Cmp(domain.max) <= 0
}

// integerExpressionBounds proves every intermediate arithmetic result fits
// its bound execution type, so moving it across a relational boundary cannot
// introduce an overflow error.
func integerExpressionBounds(expr *plan.Expr) (integerExpressionRange, bool) {
	return integerExpressionBoundsWithColumns(expr, nil, false)
}

func integerExpressionBoundsWithColumns(expr *plan.Expr, columns integerColumnRanges, allowEnumOrdinal bool) (integerExpressionRange, bool) {
	if expr == nil {
		return integerExpressionRange{}, false
	}
	domain, ok := integerTypeRange(types.T(expr.Typ.Id))
	if !ok {
		return integerExpressionRange{}, false
	}
	switch item := expr.Expr.(type) {
	case *plan.Expr_Col:
		if item.Col != nil {
			if bound, ok := columns[[2]int32{item.Col.RelPos, item.Col.ColPos}]; ok && bound.within(domain) {
				return bound, true
			}
		}
		return domain, true
	case *plan.Expr_Corr:
		if item.Corr != nil && item.Corr.Depth == 1 {
			if bound, ok := columns[[2]int32{item.Corr.RelPos, item.Corr.ColPos}]; ok && bound.within(domain) {
				return bound, true
			}
		}
		return domain, true
	case *plan.Expr_P:
		return domain, true
	case *plan.Expr_Lit:
		if item.Lit == nil || item.Lit.Isnull || item.Lit.Src != nil {
			return integerExpressionRange{}, false
		}
		var value *big.Int
		if n, found := literalSignedValue(item.Lit); found {
			value = big.NewInt(n)
		} else if n, found := literalUnsignedValue(item.Lit); found {
			value = new(big.Int).SetUint64(n)
		} else {
			return integerExpressionRange{}, false
		}
		rangeValue := integerExpressionRange{value, value}
		return rangeValue, rangeValue.within(domain)
	case *plan.Expr_F:
		if item.F == nil || item.F.Func == nil {
			return integerExpressionRange{}, false
		}
		fid, _ := function.DecodeOverloadID(item.F.Func.Obj)
		args := item.F.Args
		if fid == function.CAST {
			if item.F.Func.ObjName != "cast" || len(args) != 2 || args[1] == nil || args[1].GetT() == nil || args[1].Typ.Id != expr.Typ.Id {
				return integerExpressionRange{}, false
			}
			// A direct ENUM column stores a uint16 ordinal, including zero.
			// This proof does not extend to conversions of display labels.
			if allowEnumOrdinal && args[0].GetCol() != nil && types.T(args[0].Typ.Id) == types.T_enum {
				ordinal, _ := integerTypeRange(types.T_uint16)
				return ordinal, ordinal.within(domain)
			}
			rangeValue, ok := integerExpressionBoundsWithColumns(args[0], columns, allowEnumOrdinal)
			return rangeValue, ok && rangeValue.within(domain)
		}
		if len(args) != 2 {
			return integerExpressionRange{}, false
		}
		left, leftOK := integerExpressionBoundsWithColumns(args[0], columns, allowEnumOrdinal)
		right, rightOK := integerExpressionBoundsWithColumns(args[1], columns, allowEnumOrdinal)
		if !leftOK || !rightOK {
			return integerExpressionRange{}, false
		}
		return integerAddSubBounds(fid, item.F.Func.ObjName, left, right, domain)
	}
	return integerExpressionRange{}, false
}

func integerAddSubBounds(fid int32, name string, left, right, domain integerExpressionRange) (integerExpressionRange, bool) {
	var result integerExpressionRange
	switch {
	case fid == function.PLUS && name == "+":
		result = integerExpressionRange{new(big.Int).Add(left.min, right.min), new(big.Int).Add(left.max, right.max)}
	case fid == function.MINUS && name == "-":
		result = integerExpressionRange{new(big.Int).Sub(left.min, right.max), new(big.Int).Sub(left.max, right.min)}
	default:
		return integerExpressionRange{}, false
	}
	return result, result.within(domain)
}

// Never mutate endpoints shared by different projection references.
func (r integerExpressionRange) union(other integerExpressionRange) integerExpressionRange {
	if r.min == nil {
		return other
	}
	if other.min == nil {
		return r
	}
	if other.min.Cmp(r.min) < 0 {
		r.min = other.min
	}
	if other.max.Cmp(r.max) > 0 {
		r.max = other.max
	}
	return r
}

// The operands have already been proved safe. Check the current operation
// against its bound execution type without descending into them again.
func groupingIntegerBounds(key *plan.Expr, left, right integerExpressionRange) (integerExpressionRange, bool) {
	domain, ok := integerTypeRange(types.T(key.Typ.Id))
	if !ok || left.min == nil {
		return integerExpressionRange{}, false
	}
	fn := key.GetF()
	id, _ := function.DecodeOverloadID(fn.Func.Obj)
	switch {
	case id == function.CAST && fn.Func.ObjName == "cast":
		return left, len(fn.Args) == 2 && fn.Args[1].GetT() != nil && fn.Args[1].Typ.Id == key.Typ.Id && left.within(domain)
	case id == function.ABS && fn.Func.ObjName == "abs" && len(fn.Args) == 1:
		// The absolute value of the most negative signed integer may overflow.
		lo, hi := new(big.Int).Abs(left.min), new(big.Int).Abs(left.max)
		if lo.Cmp(hi) > 0 {
			lo, hi = hi, lo
		}
		if left.min.Sign() <= 0 && left.max.Sign() >= 0 {
			lo.SetInt64(0)
		}
		return integerExpressionRange{lo, hi}, hi.Cmp(domain.max) <= 0
	case len(fn.Args) != 2 || right.min == nil:
		return integerExpressionRange{}, false
	case id == function.MULTI && fn.Func.ObjName == "*":
		// The extrema of a product over two intervals occur at the corners.
		v := new(big.Int).Mul(left.min, right.min)
		product := integerExpressionRange{v, v}
		for _, pair := range [][2]*big.Int{{left.min, right.max}, {left.max, right.min}, {left.max, right.max}} {
			v = new(big.Int).Mul(pair[0], pair[1])
			product = product.union(integerExpressionRange{v, v})
		}
		return product, product.within(domain)
	default:
		return integerAddSubBounds(id, fn.Func.ObjName, left, right, domain)
	}
}

func correlatedSetExpressionSafe(expr *plan.Expr) bool {
	return correlatedSetExpressionSafeWithColumns(expr, nil)
}

func correlatedSetExpressionSafeWithColumns(expr *plan.Expr, columns integerColumnRanges) bool {
	if paginationExpressionSafeWithLiteralCasts(expr, true) {
		return true
	}
	if expr == nil || expr.GetF() == nil || expr.GetF().Func == nil {
		return false
	}
	// Group keys and their matching predicates use the same deterministic
	// collation conversion. Prove the operand, including its display wrapper.
	f := expr.GetF()
	if len(f.Args) == 1 && (f.Func.ObjName == "_collation_utf8_bin_key" || f.Func.ObjName == "_enum_general_ci_key") {
		return correlatedSetExpressionSafeWithColumns(f.Args[0], columns)
	}
	// Binary PAD SPACE ordering binds as compare(a,b) < 0.
	if len(f.Args) == 2 && f.Func.ObjName == "_collation_utf8_bin_compare" {
		return correlatedSetExpressionSafeWithColumns(f.Args[0], columns) &&
			correlatedSetExpressionSafeWithColumns(f.Args[1], columns)
	}
	if mysqlSpecialDisplayColumn(expr) != nil {
		return true
	}
	if _, ok := integerExpressionBoundsWithColumns(expr, columns, false); ok {
		return true
	}
	if !paginationBooleanOperator(expr.GetF().Func.ObjName) {
		return false
	}
	for _, arg := range expr.GetF().Args {
		if !correlatedSetExpressionSafeWithColumns(arg, columns) {
			return false
		}
	}
	return true
}

// integerRangesFromFilters derives only bounds guaranteed by conjunctive,
// already-admitted filters. Unknown or contradictory bounds stay conservative.
func integerRangesFromFilters(filters []*plan.Expr) integerColumnRanges {
	var ranges integerColumnRanges
	for _, filter := range filters {
		if filter == nil || filter.GetF() == nil || filter.GetF().Func == nil || len(filter.GetF().Args) != 2 {
			continue
		}
		fn := filter.GetF()
		op := fn.Func.ObjName
		right := fn.Args[1]
		column := integerSourceColumn(fn.Args[0], false)
		if column == nil {
			column = integerSourceColumn(right, false)
			right = fn.Args[0]
			switch op {
			case "<":
				op = ">"
			case "<=":
				op = ">="
			case ">":
				op = "<"
			case ">=":
				op = "<="
			}
		}
		if column == nil {
			continue
		}
		constant, ok := integerExpressionBounds(right)
		if !ok || constant.min.Cmp(constant.max) != 0 {
			continue
		}
		domain, ok := integerTypeRange(types.T(column.Typ.Id))
		if !ok {
			continue
		}
		ref := column.GetCol()
		key := [2]int32{ref.RelPos, ref.ColPos}
		if previous, exists := ranges[key]; exists {
			domain = previous
		}
		value := constant.min
		switch op {
		case "=", "<=>":
			if value.Cmp(domain.min) < 0 || value.Cmp(domain.max) > 0 {
				continue
			}
			domain = integerExpressionRange{value, value}
		case "<", "<=":
			if op == "<" {
				value = new(big.Int).Sub(value, big.NewInt(1))
			}
			if value.Cmp(domain.max) < 0 {
				domain.max = value
			}
		case ">", ">=":
			if op == ">" {
				value = new(big.Int).Add(value, big.NewInt(1))
			}
			if value.Cmp(domain.min) > 0 {
				domain.min = value
			}
		default:
			continue
		}
		if domain.min.Cmp(domain.max) > 0 {
			continue
		}
		if ranges == nil {
			ranges = make(integerColumnRanges)
		}
		ranges[key] = domain
	}
	return ranges
}

// Lossless casts preserve both value and order. A constant shift preserves
// order only, so it cannot supply the column for a filter bound. Prove that
// every intermediate result fits before looking through either operation.
func integerSourceColumn(expr *plan.Expr, orderOnly bool) *plan.Expr {
	if _, ok := integerExpressionBounds(expr); !ok {
		return nil
	}
	for expr.GetCol() == nil {
		fn := expr.GetF()
		if fn == nil || len(fn.Args) != 2 {
			return nil
		}
		name := fn.Func.ObjName
		switch {
		case name == "cast":
			expr = fn.Args[0]
		case orderOnly && (name == "+" || name == "-") && stripConstLiteralCasts(fn.Args[1]).GetLit() != nil:
			expr = fn.Args[0]
		case orderOnly && name == "+" && stripConstLiteralCasts(fn.Args[0]).GetLit() != nil:
			expr = fn.Args[1]
		default:
			return nil
		}
	}
	return expr
}
