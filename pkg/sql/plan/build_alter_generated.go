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
	"context"
	"reflect"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// ALTER's original catalog IDs survive renames and reordering. A dropped
// column and a new column with the same name have different identities.
func alterCopyColumnPositions(old, target *TableDef) func(int32) (int32, bool) {
	byID := make(map[uint64]int32, len(target.Cols))
	for i, col := range target.Cols {
		if !col.Hidden && col.ColId != UnKnownColId {
			byID[col.ColId] = int32(i)
		}
	}
	return func(pos int32) (int32, bool) {
		if pos < 0 || int(pos) >= len(old.Cols) {
			return 0, false
		}
		src := old.Cols[pos]
		p, ok := byID[src.ColId]
		return p, ok && !src.Hidden && target.Cols[p].Seqnum == src.Seqnum
	}
}

func remapAlterCopyExpressions(ctx context.Context, old, target *TableDef, retained map[*plan.GeneratedCol]*plan.GeneratedCol) error {
	position := alterCopyColumnPositions(old, target)
	for _, col := range target.Cols {
		if gen, ok := retained[col.GeneratedCol]; ok {
			col.GeneratedCol = DeepCopyGeneratedCol(gen)
			if !remapSchemaExprColumns(col.GeneratedCol.Expr, position) {
				return moerr.NewInvalidInputf(ctx, "generated column %q references a dropped column", col.Name)
			}
		}
	}
	for _, check := range target.Checks {
		if check == nil || check.Check == nil {
			continue
		}
		// Rebind a CHECK if an ALTER replaced a referenced column or changed
		// its name or type. Its origin SQL remains authoritative in that case.
		if !remapSchemaExprColumns(check.Check, func(pos int32) (int32, bool) {
			p, ok := position(pos)
			return p, ok && old.Cols[pos].Name == target.Cols[p].Name &&
				alterCopyTypeValueUnchanged(old.Cols[pos], target.Cols[p], false)
		}) {
			check.Check = nil
		}
	}
	return nil
}

// alterCopyPreservedGeneratedColumns identifies materialized values that can be
// copied without recomputing their expression. Both STORED and VIRTUAL columns
// are materialized on write. Use original dependency positions because ALTER
// may have reordered columns in the intermediate copy definition.
func alterCopyPreservedGeneratedColumns(old, target *TableDef, alterCtx *AlterTableContext) map[string]bool {
	result := make(map[string]bool)
	position := alterCopyColumnPositions(old, target)
	// 0 unknown, 1 visiting, 2 unchanged, 3 changed or unprovable.
	state := make([]uint8, len(old.Cols))
	var unchanged func(int32) bool
	var expressionUnchanged func(*plan.Expr) bool
	expressionUnchanged = func(expr *plan.Expr) bool {
		if expr == nil {
			return false
		}
		switch e := expr.Expr.(type) {
		case *plan.Expr_Col:
			return e.Col != nil && e.Col.RelPos == 0 && unchanged(e.Col.ColPos)
		case *plan.Expr_F:
			if e.F == nil {
				return false
			}
			for _, arg := range e.F.Args {
				if !expressionUnchanged(arg) {
					return false
				}
			}
			return true
		case *plan.Expr_List:
			if e.List == nil {
				return false
			}
			for _, arg := range e.List.List {
				if !expressionUnchanged(arg) {
					return false
				}
			}
			return true
		case *plan.Expr_Lit, *plan.Expr_Vec, *plan.Expr_Max, *plan.Expr_T:
			return true
		default:
			return false
		}
	}
	unchanged = func(pos int32) bool {
		if pos < 0 || int(pos) >= len(old.Cols) {
			return false
		}
		if state[pos] != 0 {
			return state[pos] == 2
		}
		state[pos] = 1
		defer func() {
			if state[pos] == 1 {
				state[pos] = 3
			}
		}()
		src := old.Cols[pos]
		if src == nil || src.Hidden || src.ColId == UnKnownColId {
			return false
		}
		mapped := alterCtx.changColDefMap[src.ColId]
		if mapped == nil {
			return false
		}
		dst := FindColumn(target.Cols, mapped.Name)
		if dst == nil || dst.Hidden || dst.ColId != src.ColId || dst.Seqnum != src.Seqnum {
			return false
		}
		source, ok := alterCtx.alterColMap[dst.Name]
		if !ok || source.sexprType != exprColumnName || !sqlcompat.EqualFold(source.sexprStr, src.Name) {
			return false
		}
		if !alterCopyTypeValueUnchanged(src, dst, true) {
			return false
		}
		// An ordinary destination reads the materialized source value. Only a
		// generated destination depends on the expression and its inputs.
		if gen := dst.GeneratedCol; gen != nil {
			if src.GeneratedCol == nil || src.GeneratedCol.IsStored != gen.IsStored ||
				src.GeneratedCol.OriginString != gen.OriginString || !expressionUnchanged(src.GeneratedCol.Expr) {
				return false
			}
			oldExpr := DeepCopyExpr(src.GeneratedCol.Expr)
			if !remapSchemaExprColumns(oldExpr, position) || !reflect.DeepEqual(oldExpr, gen.Expr) {
				return false
			}
		}

		state[pos] = 2
		return true
	}
	for i, col := range old.Cols {
		if col != nil && col.GeneratedCol != nil && unchanged(int32(i)) {
			result[alterCtx.changColDefMap[col.ColId].Name] = true
		}
	}
	return result
}
