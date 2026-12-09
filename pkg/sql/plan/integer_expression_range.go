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
	if expr == nil {
		return integerExpressionRange{}, false
	}
	domain, ok := integerTypeRange(types.T(expr.Typ.Id))
	if !ok {
		return integerExpressionRange{}, false
	}
	switch item := expr.Expr.(type) {
	case *plan.Expr_Col, *plan.Expr_Corr, *plan.Expr_P:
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
			rangeValue, ok := integerExpressionBounds(args[0])
			return rangeValue, ok && rangeValue.within(domain)
		}
		if len(args) != 2 {
			return integerExpressionRange{}, false
		}
		left, leftOK := integerExpressionBounds(args[0])
		right, rightOK := integerExpressionBounds(args[1])
		if !leftOK || !rightOK {
			return integerExpressionRange{}, false
		}
		var result integerExpressionRange
		switch {
		case fid == function.PLUS && item.F.Func.ObjName == "+":
			result = integerExpressionRange{new(big.Int).Add(left.min, right.min), new(big.Int).Add(left.max, right.max)}
		case fid == function.MINUS && item.F.Func.ObjName == "-":
			result = integerExpressionRange{new(big.Int).Sub(left.min, right.max), new(big.Int).Sub(left.max, right.min)}
		default:
			return integerExpressionRange{}, false
		}
		return result, result.within(domain)
	}
	return integerExpressionRange{}, false
}

func correlatedSetExpressionSafe(expr *plan.Expr) bool {
	if paginationExpressionSafeWithLiteralCasts(expr, true) {
		return true
	}
	if expr == nil || expr.GetF() == nil || expr.GetF().Func == nil {
		return false
	}
	if _, ok := integerExpressionBounds(expr); ok {
		return true
	}
	if !paginationBooleanOperator(expr.GetF().Func.ObjName) {
		return false
	}
	for _, arg := range expr.GetF().Args {
		if !correlatedSetExpressionSafe(arg) {
			return false
		}
	}
	return true
}
