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
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// alterCopyPreservedGeneratedColumns identifies materialized values that can be
// copied without recomputing their expression. Both STORED and VIRTUAL columns
// are materialized on write. Use original dependency positions because ALTER
// may have reordered columns in the intermediate copy definition.
func alterCopyPreservedGeneratedColumns(old, target *TableDef, alterCtx *AlterTableContext) map[string]bool {
	result := make(map[string]bool)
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
		if gen := dst.GeneratedCol; gen != nil && (src.GeneratedCol == nil ||
			alterCtx.redefinedGenerated[src.ColId] || src.GeneratedCol.IsStored != gen.IsStored ||
			src.GeneratedCol.OriginString != gen.OriginString ||
			!expressionUnchanged(src.GeneratedCol.Expr)) {
			return false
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

// Track the input type used by the existing expression across all CHANGE
// clauses. Later clauses can still inspect its dependencies via remapped ordinals.
func (alterCtx *AlterTableContext) recordGeneratedInputChange(table *TableDef, previous *ColDef) {
	current := FindColumn(table.Cols, previous.Name)
	if sameInheritedColumnType(previous.Typ, current.Typ) {
		return
	}
	for _, col := range table.Cols {
		gen := col.GeneratedCol
		if gen == nil || !exprReferencesColumn(gen.Expr, current.Name, table.Cols) {
			continue
		}
		if alterCtx.generatedInputTypes == nil {
			alterCtx.generatedInputTypes = make(map[*plan.GeneratedCol]map[string]plan.Type)
		}
		inputs := alterCtx.generatedInputTypes[gen]
		if inputs == nil {
			inputs = make(map[string]plan.Type)
			alterCtx.generatedInputTypes[gen] = inputs
		}
		if _, ok := inputs[current.Name]; !ok {
			inputs[current.Name] = previous.Typ
		}
	}
}

// Bind affected expressions from the same SQL and final schema that COPY
// will use. Unchanged inputs retain their bound overloads.
func (alterCtx *AlterTableContext) rebindGeneratedInputs(ctx CompilerContext, table *TableDef, create *tree.CreateTable) error {
	for _, def := range create.Defs {
		column, ok := def.(*tree.ColumnTableDef)
		if !ok {
			continue
		}
		col := FindColumn(table.Cols, column.Name.ColName())
		for name, boundType := range alterCtx.generatedInputTypes[col.GeneratedCol] {
			input := FindColumn(table.Cols, name)
			if sameInheritedColumnType(boundType, input.Typ) {
				continue
			}
			gen, err := buildGeneratedExpr(column, col.Typ, table.Cols, ctx.GetProcess(), nil)
			if err != nil {
				return err
			}
			col.GeneratedCol.Expr = gen.Expr
			break
		}
	}
	return nil
}
