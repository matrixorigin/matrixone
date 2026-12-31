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

package plan

import (
	"context"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func validatePublicDateCastReplay(ctx CompilerContext, def *plan.TableDef, sqlMode string) error {
	bindCtx := context.Background()
	for _, col := range def.Cols {
		if col.Hidden || col.GetOriginCaseName() == catalog.Row_ID {
			continue
		}
		if gen := col.GetGeneratedCol(); gen != nil && gen.Expr != nil {
			if !canReplayBoundDateCasts(bindCtx, gen.Expr, gen.OriginString, sqlMode, func(ast tree.Expr) (*plan.Expr, error) {
				var cols []*ColDef
				for _, candidate := range def.Cols {
					if !candidate.Hidden && candidate.Name != catalog.Row_ID {
						cols = append(cols, candidate)
					}
				}
				return bindGeneratedExprAST(bindCtx, ast, col.GetOriginCaseName(), col.Typ, cols, "", nil)
			}) {
				return publicDateCastReplayError("generated column", col.Name)
			}
		} else if d := col.Default; !col.Typ.AutoIncr && d != nil && d.OriginString != "" &&
			!strings.EqualFold(d.OriginString, "null") && !canReplayDefaultDateCasts(ctx, def, col) {
			return publicDateCastReplayError("default for column", col.Name)
		}
	}

	if def.TableType == catalog.SystemExternalRel {
		return nil
	}
	structured := false
	for i, check := range def.Checks {
		if check == nil || check.OriginSql == "" {
			continue
		}
		structured = true
		if !canReplayBoundDateCasts(bindCtx, check.Check, check.OriginSql, sqlMode, nil) {
			return publicDateCastReplayError("CHECK constraint", publicCheckName(check.Name, i))
		}
	}
	if !structured {
		for i, sql := range extractTopLevelCheckDefs(def) {
			// Inspect exactly the legacy table-level definitions the formatter
			// would use. There is no separate bound expression in this path.
			if name, ok := canReplayUnboundCheck(bindCtx, sql, sqlMode); !ok {
				return publicDateCastReplayError("CHECK constraint", publicCheckName(name, i))
			}
		}
	}
	return nil
}

func publicDateCastReplayError(kind, name string) error {
	return moerr.NewNotSupportedNoCtxf(
		"cannot emit CREATE TABLE for %s %s: SQL cannot preserve the stored text-to-DATE semantics", kind, name)
}

func publicCheckName(name string, index int) string {
	if name != "" {
		return name
	}
	return "#" + strconv.Itoa(index+1)
}

func canReplayUnboundCheck(ctx context.Context, sql, sqlMode string) (string, bool) {
	stmt, err := mysql.ParseOneWithSQLMode(ctx, "create table _check_replay ("+sql+")", 1, sqlMode)
	if err != nil {
		return "", false
	}
	defer stmt.Free()
	create, ok := stmt.(*tree.CreateTable)
	if !ok || len(create.Defs) != 1 {
		return "", false
	}
	check, ok := create.Defs[0].(*tree.CheckIndex)
	if !ok {
		return "", false
	}
	probe := publicDateCastSyntax{}
	_, ok = check.Expr.Accept(&probe)
	return check.ConstraintSymbol, ok && !probe.dateSensitive
}

func canReplayBoundDateCasts(
	ctx context.Context, expr *plan.Expr, origin, sqlMode string, rebind func(tree.Expr) (*plan.Expr, error),
) bool {
	// CAST.0 also implements implicit assignment. A syntax-marked call
	// identifies an explicit old cast. Markerless calls require the SQL.
	marked, unmarked := legacyPublicDateCasts(expr)
	if marked {
		return false
	}
	if expr != nil && !unmarked {
		return true
	}
	stmt, ast, visit, err := parseTableDumpExpression(ctx, origin, sqlMode)
	if err != nil {
		return false
	}
	defer stmt.Free()
	if visit.dateCasts == 0 {
		return true
	}
	probe := publicDateCastSyntax{}
	if _, ok := ast.Accept(&probe); !ok {
		return false
	}
	if !probe.dateSensitive {
		return true
	}
	if rebind == nil || expr == nil {
		return false
	}
	// A generated assignment can contain both an implicit CAST.0 and a
	// current explicit CAST.14. Require positional binding equivalence.
	candidate, err := rebind(ast)
	return err == nil && sameTableDumpBoundExpression(expr, candidate)
}

func legacyPublicDateCasts(expr *plan.Expr) (marked, unmarked bool) {
	_ = plan.VisitExprTree(expr, func(node *plan.Expr) error {
		if isTextDateCast(node, 0) && !stableBoundDateCastSource(node.GetF().Args[0]) {
			if node.GetF().GetSyntaxExplicitCast() {
				marked = true
			} else {
				unmarked = true
			}
		}
		return nil
	})
	return
}

func stableBoundDateCastSource(source *plan.Expr) bool {
	lit := source.GetLit()
	if lit == nil {
		return false
	}
	text, ok := lit.Value.(*plan.Literal_Sval)
	return lit.Isnull || ok && stableDateCastText(text.Sval)
}

func stableDateCastText(text string) bool {
	old, oldErr := types.ParseDateCast(text)
	current, currentErr := types.ParseExplicitDateCast(text)
	// Both lexical errors become NULL. If both parsers recognize a zero
	// sentinel, the same runtime mode controls both results.
	return (oldErr != nil && currentErr != nil) || (oldErr == nil && currentErr == nil && old == current)
}

type publicDateCastSyntax struct {
	dateSensitive bool
	unsafeToFold  bool
}

func (p *publicDateCastSyntax) Enter(expr tree.Expr) (tree.Expr, bool) {
	switch n := expr.(type) {
	case *tree.CastExpr:
		if isPublicDateCast(n) {
			lit, ok := unwrapParenExpr(n.Expr).(*tree.NumVal)
			p.dateSensitive = p.dateSensitive || !ok || (lit.ValType == tree.P_char && !stableDateCastText(lit.String()))
		} else {
			p.unsafeToFold = true
		}
	case *tree.FuncExpr:
		name := numericAstFunctionName(n)
		ref, ok := n.Func.FunctionReference.(*tree.UnresolvedName)
		p.unsafeToFold = p.unsafeToFold || !ok || ref.NumParts != 1 || n.WindowSpec != nil ||
			len(n.OrderBy) != 0 || (name != "year" && name != "concat")
	case *tree.NumVal, *tree.ParenExpr, *tree.UnresolvedName:
	default:
		p.unsafeToFold = true
	}
	return expr, false
}

func (*publicDateCastSyntax) Exit(expr tree.Expr) (tree.Expr, bool) {
	return expr, true
}

func isPublicDateCast(cast *tree.CastExpr) bool {
	typ, ok := cast.Type.(*tree.T)
	return ok && typ.InternalType.Oid == uint32(defines.MYSQL_TYPE_DATE)
}

func canReplayDefaultDateCasts(ctx CompilerContext, def *plan.TableDef, col *plan.ColDef) bool {
	d := col.Default
	bindCtx := context.Background()
	// Persisted default SQL always uses ordinary escaping. The renderer
	// transcodes it for NO_BACKSLASH_ESCAPES after this check.
	stmt, ast, visit, err := parseTableDumpExpression(bindCtx, d.OriginString, "")
	if err != nil {
		return false
	}
	defer stmt.Free()

	marked, _ := legacyPublicDateCasts(d.Expr)
	if marked {
		return false
	}
	if visit.dateCasts == 0 {
		return true
	}
	if cast, ok := unwrapParenExpr(ast).(*tree.CastExpr); ok && isPublicDateCast(cast) &&
		d.Expr != nil && d.Expr.Typ.Id == int32(types.T_date) && d.Expr.GetLit() != nil {
		if text, ok := unwrapParenExpr(cast.Expr).(*tree.NumVal); ok && text.ValType == tree.P_char {
			candidate, err := types.ParseExplicitDateCast(text.String())
			saved := d.Expr.GetLit()
			if err != nil {
				return saved.Isnull
			}
			// Six-zero text acquired a mode-dependent value. A folded
			// legacy NULL cannot describe both ordinary CREATE modes.
			if candidate == types.ZeroDate {
				return stableDateCastText(text.String())
			}
			value, ok := saved.Value.(*plan.Literal_Dateval)
			return !saved.Isnull && ok && value.Dateval == int32(candidate)
		}
	}

	probe := publicDateCastSyntax{}
	if _, ok := ast.Accept(&probe); !ok {
		return false
	}
	if !probe.dateSensitive {
		return true
	}

	// A current executable expression can prove equivalence even when
	// it contains a volatile sibling. Binding alone does not fold it.
	binder := NewDefaultBinderWithColumns(bindCtx, col.Typ, def.Cols)
	binder.suppressDefaultValueBindType = isAttributedDecimalPlanType(col.Typ)
	if d.Expr != nil && d.Expr.GetLit() == nil {
		bound, err := binder.bindPersistedExpr(unwrapParenExpr(ast), 0, false)
		if err == nil {
			assigned, err := makePlan2AssignmentCastExprForColumn(bindCtx, bound, col.Typ, col.GetOriginCaseName())
			if err == nil && sameTableDumpBoundExpression(d.Expr, assigned) {
				return true
			}
		}
	}
	if probe.unsafeToFold || ctx == nil || ctx.GetProcess() == nil {
		return false
	}

	// Reproduce the ordinary author's folding and assignment on a private
	// process, for the restricted DATE/YEAR/CONCAT expression grammar only.
	proc := newTableDumpProofProcess(ctx)
	defer proc.Free()
	bindCtx = context.WithValue(ctx.GetContext(), dateCastBindingKey{}, dateCastBinding{})
	column := &tree.ColumnTableDef{
		Name: tree.NewUnresolvedColName(col.GetOriginCaseName()),
		Attributes: []tree.ColumnAttribute{
			&tree.AttributeNull{Is: d.NullAbility},
			&tree.AttributeDefault{Expr: ast},
		},
	}
	bound, err := buildDefaultExprWithColumns(bindCtx, column, col.Typ, proc, def.Cols)
	return err == nil && sameTableDumpBoundExpression(d.Expr, bound.Expr)
}
