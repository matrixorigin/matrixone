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
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// fixedCompareT are the fixed-width types whose SQL comparisons are Go's
// comparisons of the stored values. Not in it: bool, which the compare
// functions order themselves; decimals, UUIDs and row ids, which compare
// through methods. Scale-normalized float32 keeps its own path.
type fixedCompareT interface {
	types.BuiltinNumber | types.Times
}

// compareFixedColumns compares two columns of T, neither constant, with
// rows, a plain loop over all of them, and reports whether it did. A row
// where either argument is NULL is NULL, as in opBinaryFixedFixedToFixed.
// rows also compares the values under NULLs, which are defined memory; the
// NULLs mask what it writes there. Constant arguments take the generic path,
// and so do DICT columns: a slice of one would flatten it against the query
// budget, where the generic path reads it through its codes.
//
// The comparison operator lives in rows, so the loop compiles to a direct
// compare: only the call to rows, once per batch, is indirect.
func compareFixedColumns[T fixedCompareT](
	parameters []*vector.Vector, rs *vector.FunctionResult[bool], length int,
	rows func(a, b []T, r []bool),
) bool {
	left, right := parameters[0], parameters[1]
	if left.IsConst() || right.IsConst() || left.IsDict() || right.IsDict() {
		return false
	}
	if length == 0 {
		return true
	}
	a := vector.MustFixedColWithTypeCheck[T](left)
	b := vector.MustFixedColWithTypeCheck[T](right)
	rsVec := rs.GetResultVector()
	r := vector.MustFixedColNoTypeCheck[bool](rsVec)
	if len(a) < length || len(b) < length || len(r) < length {
		return false
	}
	rows(a[:length], b[:length], r[:length])
	if leftNulls, rightNulls := left.GetNulls(), right.GetNulls(); !leftNulls.IsEmpty() || !rightNulls.IsEmpty() {
		rsNull := rsVec.GetNulls()
		nulls.Or(rsNull, leftNulls, rsNull)
		nulls.Or(rsNull, rightNulls, rsNull)
	}
	return true
}

// The row loops. Each takes len(a) rows; b and r are at least as long.

func equalRows[T fixedCompareT](a, b []T, r []bool) {
	b, r = b[:len(a)], r[:len(a)]
	for i := range a {
		r[i] = a[i] == b[i]
	}
}

func notEqualRows[T fixedCompareT](a, b []T, r []bool) {
	b, r = b[:len(a)], r[:len(a)]
	for i := range a {
		r[i] = a[i] != b[i]
	}
}

func lessThanRows[T fixedCompareT](a, b []T, r []bool) {
	b, r = b[:len(a)], r[:len(a)]
	for i := range a {
		r[i] = a[i] < b[i]
	}
}

func lessEqualRows[T fixedCompareT](a, b []T, r []bool) {
	b, r = b[:len(a)], r[:len(a)]
	for i := range a {
		r[i] = a[i] <= b[i]
	}
}

func greatThanRows[T fixedCompareT](a, b []T, r []bool) {
	b, r = b[:len(a)], r[:len(a)]
	for i := range a {
		r[i] = a[i] > b[i]
	}
}

func greatEqualRows[T fixedCompareT](a, b []T, r []bool) {
	b, r = b[:len(a)], r[:len(a)]
	for i := range a {
		r[i] = a[i] >= b[i]
	}
}

// compareFixedColumnConst compares a column of T with a constant that is not
// NULL, in either order, with rows, a plain loop over the column against
// the constant, and reports whether it did. With the constant on the left,
// rows is the mirrored operator (c < x is x > c). A row where the column is
// NULL is NULL. Two columns, two constants, a NULL constant or a DICT
// column take the other paths: a slice of a DICT column would flatten it
// against the query budget.
//
// Without it, a filter such as l_shipdate <= DATE '1998-09-02' ran the
// generic loop, an indirect call per row: about 1.7 ns a row against 0.3 ns
// for two columns on Neoverse X925.
func compareFixedColumnConst[T fixedCompareT](
	parameters []*vector.Vector, rs *vector.FunctionResult[bool], length int,
	rows, mirrored func(a []T, c T, r []bool),
) bool {
	column, constant := parameters[0], parameters[1]
	if column.IsConst() {
		column, constant = constant, column
		rows = mirrored
	}
	if column.IsConst() || column.IsDict() || !constant.IsConst() || constant.IsConstNull() {
		return false
	}
	if length == 0 {
		return true
	}
	a := vector.MustFixedColWithTypeCheck[T](column)
	c := vector.MustFixedColWithTypeCheck[T](constant)
	rsVec := rs.GetResultVector()
	r := vector.MustFixedColNoTypeCheck[bool](rsVec)
	if len(a) < length || len(c) == 0 || len(r) < length {
		return false
	}
	rows(a[:length], c[0], r[:length])
	if columnNulls := column.GetNulls(); !columnNulls.IsEmpty() {
		rsNull := rsVec.GetNulls()
		nulls.Or(rsNull, columnNulls, rsNull)
	}
	return true
}

// The column-against-constant row loops. Each takes len(a) rows; r is at
// least as long.

func equalConstRows[T fixedCompareT](a []T, c T, r []bool) {
	r = r[:len(a)]
	for i := range a {
		r[i] = a[i] == c
	}
}

func notEqualConstRows[T fixedCompareT](a []T, c T, r []bool) {
	r = r[:len(a)]
	for i := range a {
		r[i] = a[i] != c
	}
}

func lessThanConstRows[T fixedCompareT](a []T, c T, r []bool) {
	r = r[:len(a)]
	for i := range a {
		r[i] = a[i] < c
	}
}

func lessEqualConstRows[T fixedCompareT](a []T, c T, r []bool) {
	r = r[:len(a)]
	for i := range a {
		r[i] = a[i] <= c
	}
}

func greatThanConstRows[T fixedCompareT](a []T, c T, r []bool) {
	r = r[:len(a)]
	for i := range a {
		r[i] = a[i] > c
	}
}

func greatEqualConstRows[T fixedCompareT](a []T, c T, r []bool) {
	r = r[:len(a)]
	for i := range a {
		r[i] = a[i] >= c
	}
}

// oneConstant reports whether exactly one argument is constant. Like
// bothColumns, it inlines, so other shapes skip the call.
func oneConstant(parameters []*vector.Vector) bool {
	return parameters[0].IsConst() != parameters[1].IsConst()
}

// bothColumns reports whether neither argument is constant. It inlines into
// each comparison below, so a constant argument goes straight to
// opBinaryFixedFixedToFixed without the call to compareFixedColumns.
func bothColumns(parameters []*vector.Vector) bool {
	return !parameters[0].IsConst() && !parameters[1].IsConst()
}

// The comparisons of two T arguments: two columns, or a column and a
// constant, through their row loops; anything else through
// opBinaryFixedFixedToFixed.

func equalFixed[T fixedCompareT](parameters []*vector.Vector, rs *vector.FunctionResult[bool], proc *process.Process, length int) error {
	if bothColumns(parameters) && compareFixedColumns(parameters, rs, length, equalRows[T]) {
		return nil
	}
	if oneConstant(parameters) && compareFixedColumnConst(parameters, rs, length, equalConstRows[T], equalConstRows[T]) {
		return nil
	}
	return opBinaryFixedFixedToFixed[T, T, bool](parameters, rs, proc, length, func(a, b T) bool {
		return a == b
	})
}

func notEqualFixed[T fixedCompareT](parameters []*vector.Vector, rs *vector.FunctionResult[bool], proc *process.Process, length int) error {
	if bothColumns(parameters) && compareFixedColumns(parameters, rs, length, notEqualRows[T]) {
		return nil
	}
	if oneConstant(parameters) && compareFixedColumnConst(parameters, rs, length, notEqualConstRows[T], notEqualConstRows[T]) {
		return nil
	}
	return opBinaryFixedFixedToFixed[T, T, bool](parameters, rs, proc, length, func(a, b T) bool {
		return a != b
	})
}

func lessThanFixed[T fixedCompareT](parameters []*vector.Vector, rs *vector.FunctionResult[bool], proc *process.Process, length int) error {
	if bothColumns(parameters) && compareFixedColumns(parameters, rs, length, lessThanRows[T]) {
		return nil
	}
	if oneConstant(parameters) && compareFixedColumnConst(parameters, rs, length, lessThanConstRows[T], greatThanConstRows[T]) {
		return nil
	}
	return opBinaryFixedFixedToFixed[T, T, bool](parameters, rs, proc, length, func(a, b T) bool {
		return a < b
	})
}

func lessEqualFixed[T fixedCompareT](parameters []*vector.Vector, rs *vector.FunctionResult[bool], proc *process.Process, length int) error {
	if bothColumns(parameters) && compareFixedColumns(parameters, rs, length, lessEqualRows[T]) {
		return nil
	}
	if oneConstant(parameters) && compareFixedColumnConst(parameters, rs, length, lessEqualConstRows[T], greatEqualConstRows[T]) {
		return nil
	}
	return opBinaryFixedFixedToFixed[T, T, bool](parameters, rs, proc, length, func(a, b T) bool {
		return a <= b
	})
}

func greatThanFixed[T fixedCompareT](parameters []*vector.Vector, rs *vector.FunctionResult[bool], proc *process.Process, length int) error {
	if bothColumns(parameters) && compareFixedColumns(parameters, rs, length, greatThanRows[T]) {
		return nil
	}
	if oneConstant(parameters) && compareFixedColumnConst(parameters, rs, length, greatThanConstRows[T], lessThanConstRows[T]) {
		return nil
	}
	return opBinaryFixedFixedToFixed[T, T, bool](parameters, rs, proc, length, func(a, b T) bool {
		return a > b
	})
}

func greatEqualFixed[T fixedCompareT](parameters []*vector.Vector, rs *vector.FunctionResult[bool], proc *process.Process, length int) error {
	if bothColumns(parameters) && compareFixedColumns(parameters, rs, length, greatEqualRows[T]) {
		return nil
	}
	if oneConstant(parameters) && compareFixedColumnConst(parameters, rs, length, greatEqualConstRows[T], lessEqualConstRows[T]) {
		return nil
	}
	return opBinaryFixedFixedToFixed[T, T, bool](parameters, rs, proc, length, func(a, b T) bool {
		return a >= b
	})
}
