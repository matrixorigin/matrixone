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
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// NeedsDateCastReplayCheck keeps SHOW independent of the source catalog
// for current views and legacy SQL without a possible explicit DATE cast.
// This is only a prefilter. The binder determines the operand's actual type.
func (viewData *ViewData) NeedsDateCastReplayCheck() bool {
	if viewData.CompactDateCast {
		return false
	}
	mode := legacyViewParserSQLMode
	if viewData.SQLMode != nil {
		mode = *viewData.SQLMode
	}
	scanner := mysql.NewScannerWithSQLMode(dialect.MYSQL, viewData.Stmt, mysql.ParseSQLModeFlags(mode))
	defer mysql.PutScanner(scanner)
	previous, sawCast := 0, false
	for {
		afterBrace := previous == '{'
		token, value := scanSQLToken(scanner, &previous)
		// ODBC {d expr} produces a DATE cast without either keyword.
		if afterBrace && strings.EqualFold(value, "d") {
			return true
		}
		switch token {
		case 0:
			return false
		case mysql.LEX_ERROR:
			return true
		case mysql.CAST, mysql.CONVERT, mysql.TYPECAST:
			sawCast = true
		case mysql.DATE:
			if sawCast {
				return true
			}
		}
	}
}

func canReplayViewDateCast(ctx context.Context, cast *plan.Expr) bool {
	args := cast.GetF().GetArgs()
	if len(args) != 2 || args[0].GetLit().GetSrc() != nil || !stableBoundDateCastSource(args[0]) {
		return false
	}
	// A zero or invalid literal may give the same value but different
	// nullability. Compare the two overloads before advertising portable SQL.
	current := function.EncodeOverloadID(function.CAST, function.CompactDateCastOverload)
	return cast.Typ.NotNullable == function.DeduceNotNullableForBinding(ctx, current, args)
}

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
		if !canReplayBoundDateCasts(bindCtx, check.Check, check.OriginSql, sqlMode, func(ast tree.Expr) (*plan.Expr, error) {
			return rebindPublicDateCheck(bindCtx, def, ast)
		}) {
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
	// CHECK comparisons and generated assignments can contain an implicit
	// CAST.0 as well as a current explicit CAST.14 at another position.
	candidate, err := rebind(ast)
	return err == nil && sameTableDumpBoundExpression(expr, candidate)
}

func rebindPublicDateCheck(ctx context.Context, def *plan.TableDef, ast tree.Expr) (*plan.Expr, error) {
	syntax := publicDateCheckSyntax{supported: true}
	// Cluster definitions can omit an account column according to the caller
	// and snapshot. This proof only uses a fixed public column layout.
	if def.TableType == catalog.SystemClusterRel {
		return nil, moerr.NewNotSupportedNoCtx("cluster CHECK replay")
	}
	if _, ok := ast.Accept(&syntax); !ok || !syntax.supported {
		return nil, moerr.NewNotSupportedNoCtx("CHECK replay requires session-independent DATE comparisons")
	}
	scratch := plan.TableDef{Cols: make([]*plan.ColDef, 0, len(def.Cols))}
	for _, col := range def.Cols {
		if !col.Hidden && col.GetOriginCaseName() != catalog.Row_ID {
			scratch.Cols = append(scratch.Cols, col)
		}
	}
	bound, err := bindCanonicalCheckExpression(ctx, ctx, scratch.Cols, ast)
	if err != nil {
		return nil, err
	}
	if err := validateCheckExpr(ctx, &scratch, bound, -1); err != nil {
		return nil, err
	}
	return castCheckResult(ctx, bound)
}

// Only rebind the comparison grammar whose types can be obtained from the
// displayed declarations and literals, without a process or a session.
type publicDateCheckSyntax struct {
	supported bool
}

func (s *publicDateCheckSyntax) Enter(expr tree.Expr) (tree.Expr, bool) {
	switch node := expr.(type) {
	case *tree.ComparisonExpr:
		s.supported = s.supported && (node.Op <= tree.NOT_EQUAL || node.Op == tree.NULL_SAFE_EQUAL)
	case *tree.CastExpr:
		s.supported = s.supported && isPublicDateCast(node)
	case *tree.UnresolvedName, *tree.NumVal, *tree.ParenExpr,
		*tree.AndExpr, *tree.OrExpr, *tree.NotExpr,
		*tree.IsNullExpr, *tree.IsNotNullExpr, *tree.IsUnknownExpr, *tree.IsNotUnknownExpr,
		*tree.IsTrueExpr, *tree.IsFalseExpr, *tree.IsNotTrueExpr, *tree.IsNotFalseExpr:
	default:
		s.supported = false
	}
	return expr, !s.supported
}

func (s *publicDateCheckSyntax) Exit(expr tree.Expr) (tree.Expr, bool) {
	return expr, s.supported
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
	// Bind in the destination column's domain. A numeric token may reach
	// CAST as text, and a nested CAST may produce a non-text DATE input.
	binder := NewDefaultBinderWithColumns(bindCtx, col.Typ, def.Cols)
	binder.suppressDefaultValueBindType = isAttributedDecimalPlanType(col.Typ)
	source, err := binder.bindPersistedExpr(unwrapParenExpr(ast), 0, false)
	if err != nil {
		return false
	}
	sensitive, compactZero := false, false
	_ = plan.VisitExprTree(source, func(node *plan.Expr) error {
		if isTextDateCast(node, function.CompactDateCastOverload) {
			input := node.GetF().Args[0]
			text, ok := publicDefaultDateText(input)
			sensitive = sensitive || !ok || !stableDateCastText(text)
			compactZero = compactZero || publicDefaultCompactZero(input, text)
		}
		return nil
	})
	if compactZero {
		return false
	}
	if !sensitive {
		return true
	}
	// A non-NULL TIMESTAMP literal freezes the assigning session's time zone.
	// Re-folding the source in the SHOW session cannot make its spelling
	// portable to a CREATE in another session.
	if lit := d.Expr.GetLit(); lit != nil && !lit.GetIsnull() {
		if _, frozen := lit.GetValue().(*plan.Literal_Timestampval); frozen {
			return false
		}
	}
	if isTextDateCast(source, function.CompactDateCastOverload) && d.Expr != nil && d.Expr.GetLit() != nil {
		if text, ok := publicDefaultDateText(source.GetF().Args[0]); ok {
			if matches, known := matchesPublicDateDefault(text, d.Expr); known {
				return matches
			}
		}
	}

	// An executable tree can prove equivalence without evaluating a default
	// or reading a variable from the SHOW session.
	if d.Expr != nil && d.Expr.GetLit() == nil {
		assigned, err := makePlan2AssignmentCastExprForColumn(bindCtx, source, col.Typ, col.GetOriginCaseName())
		if err == nil && sameTableDumpBoundExpression(d.Expr, assigned) {
			return true
		}
	}
	probe := publicDateCastSyntax{}
	if _, ok := ast.Accept(&probe); !ok {
		return false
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
	resolve := proc.GetResolveVariableFunc()
	for _, mode := range []string{"STRICT_TRANS_TABLES", "STRICT_TRANS_TABLES,NO_ZERO_DATE"} {
		proc.GetSessionInfo().SqlMode = mode
		proc.SetResolveVariableFunc(func(name string, system, global bool) (any, error) {
			if system && !global && strings.EqualFold(name, "sql_mode") {
				return mode, nil
			}
			return resolve(name, system, global)
		})
		bound, err := buildDefaultExprWithColumns(bindCtx, column, col.Typ, proc, def.Cols)
		if err != nil || !sameTableDumpBoundExpression(d.Expr, bound.Expr) {
			return false
		}
	}
	return true
}

// Recognize literal text and the exact decimal spelling of an INT64 literal
// pre-coerced to VARCHAR by DefaultBinder. No runtime conversion is evaluated.
func publicDefaultDateText(expr *plan.Expr) (string, bool) {
	if value, ok := expr.GetLit().GetValue().(*plan.Literal_Sval); ok {
		return value.Sval, true
	}
	if expr.Typ.Id != int32(types.T_varchar) || !isCastOverload(expr, 0) {
		return "", false
	}
	arg := expr.GetF().Args[0]
	if arg.GetLit().GetIsnull() {
		return "", false
	}
	value, ok := arg.GetLit().GetValue().(*plan.Literal_I64Val)
	if !ok {
		return "", false
	}
	text := strconv.FormatInt(value.I64Val, 10)
	return text, int32(len(text)) <= expr.Typ.Width
}

// A six-zero input acquires a value only in some SQL modes. Detect literal
// concatenation before an executable-tree match can hide that difference.
func publicDefaultCompactZero(input *plan.Expr, text string) bool {
	if strings.TrimSpace(text) == "000000" {
		return true
	}
	fn := input.GetF()
	id, _ := function.DecodeOverloadID(fn.GetFunc().GetObj())
	if id != function.CONCAT {
		return false
	}
	var length int
	for _, arg := range fn.Args {
		part, ok := publicDefaultDateText(arg)
		if !ok || strings.Trim(part, "0") != "" {
			return false
		}
		length += len(part)
	}
	return length == 6
}

// A saved literal can belong to the destination column rather than to the
// inner DATE cast. Defer other destination conversions to the assignment proof.
func matchesPublicDateDefault(text string, saved *plan.Expr) (matches, known bool) {
	candidate, err := types.ParseExplicitDateCast(text)
	lit := saved.GetLit()
	if err != nil {
		return lit.Isnull, true
	}
	if lit.Isnull || candidate == types.ZeroDate {
		return false, true
	}
	// typeswitch:partial Other temporal targets need the full assignment proof.
	switch types.T(saved.Typ.Id) {
	case types.T_date:
		value, ok := lit.Value.(*plan.Literal_Dateval)
		return ok && value.Dateval == int32(candidate), true
	case types.T_varchar:
		value, ok := lit.Value.(*plan.Literal_Sval)
		return ok && value.Sval == candidate.String(), true
	default:
		return false, false
	}
}
