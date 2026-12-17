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
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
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

func deferAlterCopyGeneratedCol(ctx context.Context, def *tree.ColumnTableDef) (*plan.GeneratedCol, error) {
	attr, err := generatedColumnDefinition(ctx, def)
	if err != nil {
		return nil, err
	}
	return &plan.GeneratedCol{IsStored: attr.Stored, OriginString: formatCheckConstraintExpr(attr.Expr)}, nil
}

func remapAlterCopyExpressions(cctx CompilerContext, old, target *TableDef, replaced map[uint64]bool) error {
	ctx := cctx.GetContext()
	position := alterCopyColumnPositions(old, target)
	retained := make(map[uint64]*ColDef)
	for _, col := range old.Cols {
		if col.ColId != UnKnownColId && col.GeneratedCol.GetExpr() != nil {
			retained[col.ColId] = col
		}
	}
	isGenerated := make([]bool, len(target.Cols))
	for i, col := range target.Cols {
		isGenerated[i] = col.GeneratedCol != nil
	}
	// Generated outputs can only depend on earlier generated outputs.
	// Resolve each definition before validating its dependents.
	for _, col := range target.Cols {
		if col.GeneratedCol == nil {
			continue
		}
		rebind := true
		src := retained[col.ColId]
		keepOrigin := src != nil && src.Seqnum == col.Seqnum && !replaced[col.ColId]
		if keepOrigin {
			col.GeneratedCol = DeepCopyGeneratedCol(src.GeneratedCol)
			rebind = false
			if !remapSchemaExprColumns(col.GeneratedCol.Expr, func(pos int32) (int32, bool) {
				p, ok := position(pos)
				if !ok {
					return 0, false
				}
				rebind = rebind || !alterCopyTypeValueUnchanged(old.Cols[pos], target.Cols[p], false)
				return p, true
			}) {
				return moerr.NewInvalidInputf(ctx, "generated column %q references a dropped column", col.Name)
			}
		}
		if rebind {
			rebound, err := rebindAlterCopyGeneratedCol(cctx, col, target.Cols)
			if err != nil {
				return err
			}
			if keepOrigin {
				rebound.OriginString = src.GeneratedCol.OriginString
			}
			col.GeneratedCol = rebound
		}
	}
	for i, col := range target.Cols {
		if col.GeneratedCol == nil {
			continue
		}
		if exprReferencesColumn(col.GeneratedCol.Expr, col.Name, target.Cols) {
			return moerr.NewInvalidInputf(ctx, "generated column '%s' has a circular dependency", col.Name)
		}
		if err := validateNoForwardGenRef(ctx, col.GeneratedCol.Expr, i, target.Cols, isGenerated); err != nil {
			if cycle := checkGeneratedColCycle(ctx, target, col.Name, col.GeneratedCol.Expr); cycle != nil {
				return cycle
			}
			return err
		}
		if err := checkGeneratedExprReferences(ctx, col.GeneratedCol.Expr, col.Name, target.Cols, make(map[int32]bool)); err != nil {
			return err
		}
	}
	for _, check := range target.Checks {
		if check == nil {
			continue
		}
		if check.Check == nil {
			return moerr.NewInvalidInputf(ctx, "cannot resolve CHECK constraint %q in the original schema", check.Name)
		}
		var renamed map[string]string
		rebind := false
		remapped := DeepCopyExpr(check.Check)
		if !remapSchemaExprColumns(remapped, func(pos int32) (int32, bool) {
			p, ok := position(pos)
			if !ok {
				return 0, false
			}
			src, dst := old.Cols[pos], target.Cols[p]
			if src.Name != dst.Name || src.OriginName != dst.OriginName {
				if renamed == nil {
					renamed = make(map[string]string)
				}
				name := dst.OriginName
				if name == "" {
					name = dst.Name
				}
				renamed[src.Name] = name
			}
			rebind = rebind || !alterCopyTypeValueUnchanged(src, dst, false)
			return p, true
		}) {
			return moerr.NewInvalidInputf(ctx, "CHECK constraint %q references a dropped column", check.Name)
		}
		if rebind || len(renamed) != 0 {
			if err := verifyCheckSQLDependencies(ctx, old, check); err != nil {
				return err
			}
		}
		if len(renamed) != 0 {
			sql, err := renameCheckSQL(ctx, check, renamed)
			if err != nil {
				return err
			}
			check.OriginSql = sql
		}
		if rebind {
			// The CREATE binder will resolve changed types using the rewritten names.
			check.Check = nil
		} else {
			check.Check = remapped
		}
	}
	return nil
}

func rebindAlterCopyGeneratedCol(cctx CompilerContext, col *ColDef, cols []*ColDef) (*plan.GeneratedCol, error) {
	ctx := cctx.GetContext()
	stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, "select "+col.GeneratedCol.OriginString, 1)
	if err != nil {
		return nil, err
	}
	defer stmt.Free()
	selectStmt, ok := stmt.(*tree.Select)
	if !ok {
		return nil, moerr.NewInvalidInputf(ctx, "invalid SQL for generated column %q", col.Name)
	}
	clause, ok := selectStmt.Select.(*tree.SelectClause)
	if !ok || len(clause.Exprs) != 1 {
		return nil, moerr.NewInvalidInputf(ctx, "invalid expression for generated column %q", col.Name)
	}
	name := col.OriginName
	if name == "" {
		name = col.Name
	}
	def := &tree.ColumnTableDef{
		Name: tree.NewUnresolvedColName(name),
		Attributes: []tree.ColumnAttribute{
			&tree.AttributeGeneratedAlways{
				Expr:   clause.Exprs[0].Expr,
				Stored: col.GeneratedCol.IsStored,
			},
		},
	}
	return buildGeneratedExpr(def, col.Typ, cols, cctx.GetProcess())
}

// A rebind may use fresh overloads, but every reference must still name
// the same catalog column as the persisted expression in the original schema.
func verifyCheckSQLDependencies(ctx context.Context, table *TableDef, check *plan.CheckDef) error {
	rebound, err := bindCheckConstraintSQL(ctx, table, check.OriginSql, -1)
	if err != nil {
		return moerr.NewInvalidInputf(ctx, "cannot resolve stored SQL for CHECK constraint %q: %v", check.Name, err)
	}
	positions := func(expr *Expr) ([]int32, bool) {
		var refs []int32
		valid := remapSchemaExprColumns(DeepCopyExpr(expr), func(pos int32) (int32, bool) {
			refs = append(refs, pos)
			return pos, pos >= 0 && int(pos) < len(table.Cols)
		})
		return refs, valid
	}
	boundRefs, boundOK := positions(check.Check)
	sqlRefs, sqlOK := positions(rebound)
	if !boundOK || !sqlOK || !slices.Equal(boundRefs, sqlRefs) {
		return moerr.NewInvalidInputf(ctx, "stored SQL disagrees with bound columns for CHECK constraint %q", check.Name)
	}
	return nil
}

func renameCheckSQL(ctx context.Context, check *plan.CheckDef, renamed map[string]string) (string, error) {
	stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, "select "+check.OriginSql, 1)
	if err != nil {
		return "", err
	}
	defer stmt.Free()
	selectStmt, ok := stmt.(*tree.Select)
	if !ok {
		return "", moerr.NewInvalidInputf(ctx, "invalid SQL for CHECK constraint %q", check.Name)
	}
	clause, ok := selectStmt.Select.(*tree.SelectClause)
	if !ok || len(clause.Exprs) != 1 {
		return "", moerr.NewInvalidInputf(ctx, "invalid expression for CHECK constraint %q", check.Name)
	}

	// The canonical formatter quotes column references, including in CASE,
	// ESCAPE and INTERVAL expressions. Scan whole tokens so literals, parser
	// keywords and quoted function names cannot be mistaken for a column.
	sql := formatCheckConstraintExpr(clause.Exprs[0].Expr)
	scanner := mysql.NewScanner(dialect.MYSQL, sql)
	defer mysql.PutScanner(scanner)
	var rewritten strings.Builder
	matched := make(map[string]bool, len(renamed))
	end := 0
	for token, name := scanner.Scan(); token != 0 && token != mysql.EofChar(); token, name = scanner.Scan() {
		if token == mysql.LEX_ERROR {
			return "", moerr.NewInvalidInputf(ctx, "invalid SQL for CHECK constraint %q", check.Name)
		}
		if token != mysql.QUOTE_ID {
			continue
		}
		name = sqlcompat.ToLower(name)
		replacement, ok := renamed[name]
		if !ok || strings.HasPrefix(strings.TrimSpace(sql[scanner.Pos:]), "(") {
			continue
		}
		ident := strings.TrimLeft(sql[scanner.PrePos:scanner.Pos], " \t\n\r")
		start := scanner.Pos - len(ident)
		rewritten.WriteString(sql[end:start])
		rewritten.WriteString(sqlquote.Ident(replacement))
		end = scanner.Pos
		matched[name] = true
	}
	if len(matched) != len(renamed) {
		return "", moerr.NewInvalidInputf(ctx, "cannot rewrite CHECK constraint %q", check.Name)
	}
	rewritten.WriteString(sql[end:])
	return rewritten.String(), nil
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
			if alterCtx.replacedGenerated[src.ColId] || src.GeneratedCol == nil || src.GeneratedCol.IsStored != gen.IsStored ||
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
