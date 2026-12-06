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

package function

import (
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// runeComparisonTypes is comparisonTypeCastRule when an operand is a RuneX
// (docs/design/20261204-rune-types.md, D6):
//   - two RuneX of one kind compare natively, the narrower cast to the
//     wider type (lossless: its slots, then RuneFill);
//   - otherwise a RuneX compares as the CHAR(N) / VARCHAR(N) it stands for.
func runeComparisonTypes(left, right types.Type) (hasCast bool, castLeft, castRight types.Type) {
	if left.Oid.IsRune() && right.Oid.IsRune() && left.IsRuneVarchar() == right.IsRuneVarchar() {
		target := left
		if right.Oid > left.Oid || (right.Oid == left.Oid && right.Width > left.Width) {
			target = right
		}
		return !left.Eq(target) || !right.Eq(target), target, target
	}
	if left.Oid.IsRune() {
		left = left.RuneStringType()
	}
	if right.Oid.IsRune() {
		right = right.RuneStringType()
	}
	_, castLeft, castRight = comparisonTypeCastRule(left, right)
	return true, castLeft, castRight
}

// runeCompareOp is a comparison operator on RuneX values.
type runeCompareOp uint8

const (
	runeEq runeCompareOp = iota
	runeNe
	runeLt
	runeLe
	runeGt
	runeGe
)

// runeCompare evaluates op on two operands of one RuneX type; done is false
// when they are not RuneX. nullSafe makes NULL <=> NULL true.
func runeCompare(parameters []*vector.Vector, rs *vector.FunctionResult[bool], proc *process.Process, length int, nullSafe bool, op runeCompareOp) (done bool, err error) {
	oid := parameters[0].GetType().Oid
	if !oid.IsRune() || parameters[1].GetType().Oid != oid {
		return false, nil
	}
	switch oid {
	case types.T_rune1:
		return true, runeCompareOf[types.Rune1](parameters, rs, proc, length, nullSafe, op)
	case types.T_rune2:
		return true, runeCompareOf[types.Rune2](parameters, rs, proc, length, nullSafe, op)
	case types.T_rune3:
		return true, runeCompareOf[types.Rune3](parameters, rs, proc, length, nullSafe, op)
	case types.T_rune4:
		return true, runeCompareOf[types.Rune4](parameters, rs, proc, length, nullSafe, op)
	}
	return true, moerr.NewInternalErrorNoCtxf("runeCompare: unexpected type %s", oid)
}

func runeCompareOf[R types.RuneT](parameters []*vector.Vector, rs *vector.FunctionResult[bool], proc *process.Process, length int, nullSafe bool, op runeCompareOp) error {
	// a RuneX value has one encoding, so equality is equality of the slots
	var f func(a, b R) bool
	switch op {
	case runeEq:
		f = func(a, b R) bool { return a == b }
	case runeNe:
		f = func(a, b R) bool { return a != b }
	case runeLt:
		f = func(a, b R) bool { return types.RuneCompare(a, b) < 0 }
	case runeLe:
		f = func(a, b R) bool { return types.RuneCompare(a, b) <= 0 }
	case runeGt:
		f = func(a, b R) bool { return types.RuneCompare(a, b) > 0 }
	case runeGe:
		f = func(a, b R) bool { return types.RuneCompare(a, b) >= 0 }
	default:
		return moerr.NewInternalErrorNoCtxf("runeCompare: unexpected operator %d", op)
	}
	if nullSafe {
		return opBinaryFixedFixedToFixedNullSafe[R](parameters, rs, proc, length, f)
	}
	return opBinaryFixedFixedToFixed[R, R, bool](parameters, rs, proc, length, f)
}

// runeBetween is BETWEEN on three operands of one RuneX type.
func runeBetween(parameters []*vector.Vector, rs *vector.FunctionResult[bool], proc *process.Process, length int) error {
	switch oid := parameters[0].GetType().Oid; oid {
	case types.T_rune1:
		return opBetweenFixedWithFn(parameters, rs, proc, length, types.RuneCompare[types.Rune1])
	case types.T_rune2:
		return opBetweenFixedWithFn(parameters, rs, proc, length, types.RuneCompare[types.Rune2])
	case types.T_rune3:
		return opBetweenFixedWithFn(parameters, rs, proc, length, types.RuneCompare[types.Rune3])
	case types.T_rune4:
		return opBetweenFixedWithFn(parameters, rs, proc, length, types.RuneCompare[types.Rune4])
	default:
		return moerr.NewInternalErrorNoCtxf("runeBetween: unexpected type %s", oid)
	}
}
