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
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/util/json"
)

// CreateTableMayReferenceSequence is used before opening a transaction.
// LIKE and CTAS can inherit a source column default that is not in the AST.
func CreateTableMayReferenceSequence(stmt *tree.CreateTable) bool {
	if stmt.IsAsLike || stmt.IsAsSelect {
		return true
	}
	for _, item := range stmt.Defs {
		col, ok := item.(*tree.ColumnTableDef)
		if !ok {
			continue
		}
		for _, attr := range col.Attributes {
			def, ok := attr.(*tree.AttributeDefault)
			if !ok || def.Expr == nil {
				continue
			}
			if _, literal := def.Expr.(*tree.NumVal); literal {
				continue
			}
			found := false
			visitSequenceLiterals(def.Expr, func(string, *tree.FuncExpr) { found = true })
			if found {
				return true
			}
		}
	}
	return false
}

// DefaultSequenceNames finds static references inside the bound expression,
// including assignment casts and nested calls. Never execute the default.
func DefaultSequenceNames(expr *planpb.Expr, names []string) []string {
	visitDefaultSequences(expr, func(name string, _ *planpb.Function) {
		names = append(names, name)
	})
	return names
}

func visitDefaultSequences(expr *planpb.Expr, visit func(string, *planpb.Function)) {
	visitSequenceCalls(expr, func(id int32, fn *planpb.Function) bool {
		if id != function.LASTVAL && len(fn.Args) > 0 {
			arg := fn.Args[0]
			// The binder promotes the empty CHAR literal to VARCHAR.
			cast := arg.GetF()
			if arg.GetTyp().Id == int32(types.T_varchar) && cast.GetFunc().GetObjName() == "cast" &&
				len(cast.Args) > 0 && cast.Args[0].GetTyp().Id == int32(types.T_char) {
				arg = cast.Args[0]
			}
			if name, ok := stringLiteral(arg); ok {
				visit(name, fn)
			}
		}
		return false
	})
}

// Only a literal first argument names an object at definition time. Columns,
// variables and other expressions retain their execution-time lookup.
func visitSequenceLiterals(node tree.NodeFormatter, visit func(string, *tree.FuncExpr)) {
	tree.VisitFunctionCalls(node, func(fn *tree.FuncExpr) {
		if fn.FuncName == nil || len(fn.Exprs) == 0 {
			return
		}
		if _, _, ok := sequenceFunctionPublicArity(fn.FuncName.Origin()); !ok {
			return
		}
		if name, ok := stripNameConstParens(fn.Exprs[0]).(*tree.NumVal); ok && name.ValType == tree.P_char {
			visit(name.String(), fn)
		}
	})
}

// ViewSequenceNames uses the view's creation database, which can differ
// from the database where the view itself is stored.
func ViewSequenceNames(ctx context.Context, definition string, lower int64) (string, []string, error) {
	text := strings.ToLower(definition)
	if !strings.Contains(text, "nextval") && !strings.Contains(text, "currval") && !strings.Contains(text, "setval") {
		return "", nil, nil
	}
	var names []string
	var db string
	err := visitSequenceView(ctx, definition, lower, func(data *ViewData, stmt *tree.CreateView, _ string) error {
		db = data.DefaultDatabase
		visitSequenceLiterals(stmt.AsSource, func(name string, _ *tree.FuncExpr) {
			names = append(names, name)
		})
		return nil
	})
	return db, names, err
}

func visitSequenceView(ctx context.Context, definition string, lower int64,
	visit func(*ViewData, *tree.CreateView, string) error) error {
	var data ViewData
	if err := json.Unmarshal([]byte(definition), &data); err != nil {
		return err
	}
	statements, _, mode, err := data.parseSQL(ctx, lower)
	defer func() {
		for _, stmt := range statements {
			stmt.Free()
		}
	}()
	if err != nil {
		return err
	}
	if len(statements) == 0 {
		return moerr.NewParseError(ctx, "missing view definition")
	}
	switch stmt := statements[0].(type) {
	case *tree.CreateView:
		return visit(&data, stmt, mode)
	case *tree.AlterView:
		return visit(&data, &tree.CreateView{Name: stmt.Name, ColNames: stmt.ColNames, AsSource: stmt.AsSource}, mode)
	default:
		return moerr.NewParseError(ctx, "persisted View statement is not CREATE/ALTER VIEW")
	}
}

// RenameSequenceReferences edits a private copy of a dependent's definition.
// Keep the executable and replay/display forms in sync, without replacing
// unrelated literals that happen to contain the same name.
func RenameSequenceReferences(ctx context.Context, def *planpb.TableDef, lower int64,
	matches func(string) bool, newName string) (bool, error) {
	changed := false
	rewrite := func(node tree.NodeFormatter) bool {
		found := false
		visitSequenceLiterals(node, func(name string, fn *tree.FuncExpr) {
			if matches(name) {
				fn.Exprs[0] = tree.NewNumVal(newName, newName, false, tree.P_char)
				found = true
			}
		})
		return found
	}
	if view := def.GetViewSql(); view != nil {
		err := visitSequenceView(ctx, view.View, lower, func(data *ViewData, stmt *tree.CreateView, mode string) error {
			if !rewriteSequenceViewCalls(stmt, rewrite) {
				return nil
			}
			// An unaliased expression's old heading is part of the public
			// schema, even if it contains the previous sequence name.
			if len(stmt.ColNames) == 0 {
				var headings []string
				for _, col := range def.Cols {
					if !col.Hidden {
						headings = append(headings, col.GetOriginCaseName())
					}
				}
				clause := viewTopLevelSelectClause(stmt.AsSource.Select)
				if selectClauseHasSampleExpr(clause) && len(clause.Exprs) != len(headings) {
					// A multi-column SAMPLE cannot take an AS alias.
					for _, heading := range headings {
						stmt.ColNames = append(stmt.ColNames, tree.Identifier(heading))
					}
				} else {
					stmt.AsSource = viewSelectWithStableOutputHeadings(stmt.AsSource, headings)
				}
			}
			data.Stmt = formatStableViewSQL(stmt, mode)
			data.Definition = formatViewSQL(tree.WithViewColumnNames(stmt.AsSource, stmt.ColNames), mode, tree.WithViewDefinition())
			payload, err := json.Marshal(data)
			if err != nil {
				return err
			}
			view.View = string(payload)
			changed = true
			return nil
		})
		return changed, err
	}

	for _, col := range def.GetCols() {
		d := col.GetDefault()
		updated := false
		visitDefaultSequences(d.GetExpr(), func(name string, fn *planpb.Function) {
			if matches(name) {
				fn.Args[0] = makePlan2StringConstExprWithType(newName)
				updated = true
			}
		})
		if !updated {
			continue
		}
		if err := rewriteDefaultSequenceSQL(ctx, d, lower, rewrite); err != nil {
			return false, err
		}
		changed = true
	}
	return changed, nil
}

// An outer query can refer to the implicit name of a derived column,
// e.g. d.`nextval(s)`. Capture each exposed projection before the rewrite.
// For a set operation only the leftmost SELECT supplies output names.
func rewriteSequenceViewCalls(stmt *tree.CreateView, rewrite func(tree.NodeFormatter) bool) bool {
	type projection struct {
		clause   *tree.SelectClause
		alias    *tree.AliasClause
		headings tree.IdentifierList
	}
	var outputs []projection
	tree.VisitQueryAliases(stmt.AsSource, func(query tree.SelectStatement, alias *tree.AliasClause) {
		if len(alias.Cols) != 0 {
			return
		}
		clause := viewTopLevelSelectClause(query)
		if clause == nil {
			return
		}
		outputs = append(outputs, projection{clause, alias, sequenceProjectionHeadings(clause.Exprs)})
	})
	if !rewrite(stmt.AsSource) {
		return false
	}
	for _, output := range outputs {
		exprs := output.clause.Exprs
		current := sequenceProjectionHeadings(exprs)
		if slices.Equal(current, output.headings) {
			continue
		}
		if len(exprs) != len(current) {
			// Multi-column SAMPLE has no per-column AS syntax. Name its
			// outputs at the derived table or CTE without changing its scope.
			output.alias.Cols = output.headings
			continue
		}
		for i, name := range output.headings {
			if name != current[i] {
				exprs[i].As = tree.NewCStr(string(name), 1)
			}
		}
	}
	return true
}

func sequenceProjectionHeadings(exprs tree.SelectExprs) tree.IdentifierList {
	names := make(tree.IdentifierList, 0, len(exprs))
	add := func(expr tree.Expr) {
		heading, _ := implicitSelectHeading(expr)
		names = append(names, tree.Identifier(heading))
	}
	for _, item := range exprs {
		if item.As != nil && !item.As.Empty() {
			names = append(names, tree.Identifier(item.As.Origin()))
		} else if sample, ok := item.Expr.(*tree.SampleExpr); ok {
			columns, star := sample.GetColumns()
			if star {
				// Legacy SAMPLE(*) has no expression children. Keep the
				// following items aligned without manufacturing a name.
				names = append(names, "")
				continue
			}
			for _, column := range columns {
				add(column)
			}
		} else {
			add(item.Expr)
		}
	}
	return names
}

func rewriteDefaultSequenceSQL(ctx context.Context, d *planpb.Default, lower int64, rewrite func(tree.NodeFormatter) bool) error {
	stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, "select "+d.OriginString, lower)
	if err != nil {
		return err
	}
	defer stmt.Free()
	sel, ok := stmt.(*tree.Select)
	if !ok {
		return moerr.NewInvalidInput(ctx, "invalid sequence default SQL")
	}
	clause, ok := sel.Select.(*tree.SelectClause)
	if !ok || len(clause.Exprs) != 1 || !rewrite(clause.Exprs[0].Expr) {
		return moerr.NewInvalidInput(ctx, "cannot rewrite sequence default SQL")
	}
	d.OriginString = tree.StringWithOpts(clause.Exprs[0].Expr, dialect.MYSQL, tree.WithSingleQuoteString(), tree.WithQuoteIdentifierIf(mysql.IdentifierNeedsQuoting))
	return nil
}
