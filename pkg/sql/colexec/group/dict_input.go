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

package group

import (
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// ReadsDictInput reports whether the group reads every input column that
// may be dictionary-coded through the dictionary, so a scan below it can
// pass DICT columns up instead of expanding them. A column qualifies when
// each use the group makes of it reads codes:
//   - a key of a group by one or two CHAR(1) or Rune1 columns (the compact
//     lookup);
//   - the argument of a SUM, or of an AVG filled as one, that runs on the
//     dictionary-reading SUM kernel;
//   - inside a key or argument expression that evaluation reads through
//     the dictionary (see dictReadingExpr).
//
// COUNT(*) reads no value. Any other use would flatten the column, which
// costs more than expanding it in the scan. A column of a type that is never
// coded always qualifies.
func (group *Group) ReadsDictInput() bool {
	if hasInactiveGroupingColumn(group.GroupingFlag) || group.DynamicGrouping || group.SortRollup {
		return false
	}
	reads := func(e *plan.Expr) bool {
		if e.GetCol() != nil {
			return !dictCodable(e.Typ)
		}
		return dictReadingExpr(e, 0)
	}
	if !compactKeys(group.GroupBy) {
		for _, e := range group.GroupBy {
			if !reads(e) {
				return false
			}
		}
	}
	for i := range group.Aggs {
		agg := &group.Aggs[i]
		args := agg.GetArgExpressions()
		id := agg.GetAggID()
		if id == aggexec.AggIdOfCountStar && agg.GetExtraConfig() == nil {
			continue
		}
		if (id == aggexec.AggIdOfSum || id == aggexec.AggIdOfAvg) && !agg.IsDistinct() && agg.GetExtraConfig() == nil &&
			len(args) == 1 && args[0].GetCol() != nil && sumReadsDict(args[0]) {
			continue
		}
		for _, e := range args {
			if !reads(e) {
				return false
			}
		}
	}
	return true
}

// sumReadsDict reports whether a SUM over the column col runs on the kernel
// that reads it through its dictionary.
func sumReadsDict(col *plan.Expr) bool {
	typ, err := types.TypeFromPlan(col.Typ)
	return err == nil && aggexec.SumReadsDict(typ)
}

// dictReadingExpr reports whether evaluating e reads each coded column in it
// through the dictionary, without flattening it: e is decimal +, - and *
// over columns and literals (the decimal chain), or each function in e that
// takes a column takes only that one column and constants, so it is
// evaluated once per dictionary entry (evalOnDict). Conditional functions,
// which evaluate branches on subsets of rows, do not qualify.
func dictReadingExpr(e *plan.Expr, depth int) bool {
	if depth > 32 {
		return false
	}
	if decimalArithmetic(e, 0) {
		return true
	}
	if e.GetCol() != nil {
		return false
	}
	f := e.GetF()
	if f == nil || f.Func == nil {
		// A literal, parameter or type reads no column.
		return !hasColumn(e)
	}
	switch fid, _ := function.DecodeOverloadID(f.Func.Obj); fid {
	case function.IFF, function.CASE, function.COALESCE, function.ELT:
		return !hasColumn(e)
	}
	var col *plan.ColRef
	nested := false
	for _, a := range f.Args {
		if c := a.GetCol(); c != nil {
			if col != nil && (c.RelPos != col.RelPos || c.ColPos != col.ColPos) {
				return false
			}
			col = c
			continue
		}
		if hasColumn(a) {
			if !dictReadingExpr(a, depth+1) {
				return false
			}
			nested = true
		}
	}
	// A column beside another row-aligned argument is read row by row.
	return col == nil || !nested
}

// hasColumn reports whether e references a column.
func hasColumn(e *plan.Expr) bool {
	found := false
	walkColumns(e, func(*plan.Expr) { found = true })
	return found
}

// compactKeys reports whether keys are one or two columns the compact lookup
// reads through their dictionaries: Rune1 or CHAR(1) ones
// (compactGroupExpressions).
func compactKeys(keys []*plan.Expr) bool {
	if !compactGroupExpressions(keys) {
		return false
	}
	for _, k := range keys {
		if k.GetCol() == nil {
			return false
		}
	}
	return true
}

// decimalArithmetic reports whether e is +, -, * and implicit casts over
// decimal columns and literals, the shape the decimal chain reads.
func decimalArithmetic(e *plan.Expr, depth int) bool {
	if depth > 16 || !types.T(e.Typ.Id).IsDecimal() {
		return false
	}
	if e.GetCol() != nil || e.GetLit() != nil {
		return true
	}
	f := e.GetF()
	if f == nil || f.Func == nil || len(f.Args) == 0 || len(f.Args) > 2 {
		return false
	}
	op, _ := function.DecodeOverloadID(f.Func.Obj)
	switch {
	case op == function.PLUS || op == function.MINUS || op == function.MULTI:
		return len(f.Args) == 2 && decimalArithmetic(f.Args[0], depth+1) && decimalArithmetic(f.Args[1], depth+1)
	case op == function.CAST && !f.SyntaxExplicitCast:
		return decimalArithmetic(f.Args[0], depth+1)
	}
	return false
}

// dictCodable reports whether a column of typ may hold a dictionary-coded
// vector: one of a type wider than two bytes, as the encoder requires.
func dictCodable(typ plan.Type) bool {
	return types.T(typ.Id).ToType().TypeSize() > 2
}

// walkColumns calls fn on each column reference in e.
func walkColumns(e *plan.Expr, fn func(col *plan.Expr)) {
	if e == nil {
		return
	}
	switch x := e.Expr.(type) {
	case *plan.Expr_Col:
		fn(e)
	case *plan.Expr_F:
		for _, a := range x.F.Args {
			walkColumns(a, fn)
		}
	case *plan.Expr_List:
		for _, a := range x.List.List {
			walkColumns(a, fn)
		}
	}
}
