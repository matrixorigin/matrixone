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

package colexec

import (
	"math/big"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

const (
	// maxRegroupRowBytes bounds a full batch of regrouped rows to 16 MiB.
	maxRegroupRowBytes = 2048
	// maxRegroupCalls bounds the calls in a list of expressions. A result has at most
	// 16 bytes for a row, so those for a full batch need at most 8 MiB.
	maxRegroupCalls = 64
	// maxDecimal128Digits is the number of digits that every DECIMAL128 can hold.
	maxDecimal128Digits = 38
	// maxExactProductScale is the largest scale of a product that is not rounded.
	maxExactProductScale = 12
)

// CanRegroupRows reports whether the expressions are on a closed list of those that
//   - compute each row from the values of this row alone, so other batches give the
//     same values. Many functions do not: prefix_eq takes the prefix from the first
//     row of the batch;
//   - cannot fail, so it does not matter which rows are evaluated together or first;
//   - need little memory: at most 16 bytes for a row and call.
//
// The list has what is proven, and nothing else is allowed:
//   - columns and literals;
//   - AND and OR of the next three;
//   - =, IN of a CHAR or VARCHAR column without a Unicode collation and literals;
//   - >=, <= of a DECIMAL64 column and a literal of the same scale;
//   - BETWEEN of an INT column and literals;
//   - -, * of DECIMAL64 columns widened to DECIMAL128 and literals, if the types show
//     that no result can overflow or is rounded.
func CanRegroupRows(exprs []*plan.Expr) bool {
	calls := 0
	for _, expr := range exprs {
		if expr.GetCol() == nil && expr.GetLit() == nil && !rowPredicate(expr, &calls) {
			if _, _, ok := rowDecimal(expr, &calls); !ok {
				return false
			}
		}
	}
	return calls <= maxRegroupCalls
}

// PlainColumns reports whether the expressions only pick columns.
func PlainColumns(exprs []*plan.Expr) bool {
	return !slices.ContainsFunc(exprs, func(expr *plan.Expr) bool { return expr.GetCol() == nil })
}

// rowCall returns the function and the arguments of a call of a listed overload.
func rowCall(expr *plan.Expr, calls *int) (fid, overload int32, args []*plan.Expr) {
	f := expr.GetF()
	if f == nil || f.Func == nil || expr.AuxId != 0 || f.SyntaxExplicitCast {
		return -1, -1, nil
	}
	*calls++
	fid, overload = function.DecodeOverloadID(f.Func.Obj)
	return fid, overload, f.Args
}

// rowPredicate reports whether expr is a listed condition.
func rowPredicate(expr *plan.Expr, calls *int) bool {
	fid, overload, args := rowCall(expr, calls)
	if len(args) < 2 {
		return false
	}
	if fid == function.AND || fid == function.OR {
		// AND may skip its right side for a whole batch, but the result is the same.
		for _, arg := range args {
			if !rowPredicate(arg, calls) {
				return false
			}
		}
		return overload == 0
	}
	if args[0].GetCol() == nil {
		return false
	}
	column := args[0].Typ
	oid := types.T(column.Id)
	literal := func(i int) bool {
		lit, typ := args[i].GetLit(), args[i].Typ
		return lit != nil && !lit.Isnull && typ.Id == column.Id && typ.Scale == column.Scale && !unicodeCollation(typ)
	}
	text := (oid == types.T_char || oid == types.T_varchar) && !unicodeCollation(column)
	switch fid {
	case function.EQUAL:
		return overload == 0 && len(args) == 2 && text && literal(1)
	case function.IN:
		// The overload tells the type of the values in the list.
		return len(args) == 2 && text && args[1].GetVec() != nil &&
			(oid == types.T_varchar && overload == inVarcharOverload || oid == types.T_char && overload == inCharOverload)
	case function.GREAT_EQUAL, function.LESS_EQUAL:
		return overload == 0 && len(args) == 2 && oid == types.T_decimal64 && literal(1)
	case function.BETWEEN:
		return overload == 0 && len(args) == 3 && oid == types.T_int32 && literal(1) && literal(2)
	}
	return false
}

func unicodeCollation(typ plan.Type) bool { return types.IsUnicodeCollation(uint8(typ.Charset)) }

// The positions of these overloads of IN in the function's list.
const (
	inVarcharOverload = 13
	inCharOverload    = 14
)

// rowDecimal reports whether expr is listed decimal arithmetic. No value of it has
// more than the returned number of digits, of which scale are behind the point.
func rowDecimal(expr *plan.Expr, calls *int) (digits, scale int32, ok bool) {
	if types.T(expr.Typ.Id) != types.T_decimal128 {
		return 0, 0, false
	}
	if decimalLiteral(expr) {
		return literalDigits(expr)
	}
	fid, overload, args := rowCall(expr, calls)
	if overload != 0 || len(args) != 2 {
		return 0, 0, false
	}
	if fid == function.CAST {
		from := args[0].Typ
		if args[0].GetCol() == nil || types.T(from.Id) != types.T_decimal64 || from.Width <= 0 || from.Width > 18 ||
			from.Scale < 0 || from.Scale > from.Width || from.Scale != expr.Typ.Scale || from.Width > expr.Typ.Width {
			return 0, 0, false
		}
		return from.Width, from.Scale, true
	}
	left, leftScale, ok := rowDecimal(args[0], calls)
	if !ok {
		return 0, 0, false
	}
	right, rightScale, ok := rowDecimal(args[1], calls)
	if !ok {
		return 0, 0, false
	}
	switch fid {
	case function.MINUS:
		scale = max(leftScale, rightScale)
		digits = max(left-leftScale, right-rightScale) + scale + 1
	case function.MULTI:
		scale = leftScale + rightScale
		digits = left + right
		if scale > maxExactProductScale {
			return 0, 0, false
		}
	default:
		return 0, 0, false
	}
	return digits, scale, digits <= maxDecimal128Digits && scale == expr.Typ.Scale
}

// literalDigits is rowDecimal for a literal that decimalLiteral accepts.
func literalDigits(expr *plan.Expr) (digits, scale int32, ok bool) {
	literal := expr
	if f := expr.GetF(); f != nil {
		literal = f.Args[0]
	}
	var value string
	switch v := literal.GetLit().GetValue().(type) {
	case *plan.Literal_I64Val:
		value = big.NewInt(v.I64Val).String()
	case *plan.Literal_Decimal64Val:
		value = types.Decimal64(v.Decimal64Val.A).Format(0)
	case *plan.Literal_Decimal128Val:
		value = types.Decimal128{B0_63: uint64(v.Decimal128Val.A), B64_127: uint64(v.Decimal128Val.B)}.Format(0)
	default:
		return 0, 0, false
	}
	from := literal.Typ.Scale
	if types.T(literal.Typ.Id).IsInteger() {
		from = 0
	}
	scale = expr.Typ.Scale
	if from < 0 || scale < from {
		return 0, 0, false
	}
	// A minus sign counts as a digit; that is on the safe side.
	digits = max(int32(len(value))-from, 1) + scale
	return digits, scale, digits <= maxDecimal128Digits
}

// NarrowRows reports whether rows of these types are so small by their declared
// width that a full batch of them needs little memory. TEXT and the like have no
// such width.
func NarrowRows(typs []types.Type) bool {
	size := 0
	for _, typ := range typs {
		size += typ.TypeSize()
		switch {
		case !typ.IsVarlen():
		case typ.Oid == types.T_char || typ.Oid == types.T_varchar:
			if typ.Width <= 0 || typ.Width > maxRegroupRowBytes {
				return false
			}
			size += 4 * int(typ.Width) // bytes of a character
		default:
			return false
		}
	}
	return size <= maxRegroupRowBytes
}
