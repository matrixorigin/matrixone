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
	"sync"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// Validate each COPY clause before recording its generated column. Bind
// its expression once the final positions and types are known.
func deferAlterCopyGeneratedCol(ctx context.Context, def *tree.ColumnTableDef) (*plan.GeneratedCol, error) {
	attr, err := generatedColumnDefinition(ctx, def)
	if err != nil {
		return nil, err
	}
	return &plan.GeneratedCol{IsStored: attr.Stored}, nil
}

// remapAlterCopyExpressions binds new generated expressions in the final schema
// and maps retained generated expressions and CHECKs by catalog column identity.
func remapAlterCopyExpressions(
	cctx CompilerContext, old, target *TableDef, ids map[uint64]*ColDef,
	fresh map[string]*tree.ColumnTableDef,
) error {
	ctx := cctx.GetContext()
	positions := alterCopyGeneratedPositions(old, target, ids)
	sources := make(map[int]*ColDef, len(positions))
	for i, dst := range positions {
		if dst >= 0 {
			sources[int(dst)] = old.Cols[i]
		}
	}
	for i, col := range target.Cols {
		if col.GeneratedCol == nil {
			continue
		}
		if spec := fresh[col.Name]; spec != nil {
			bound, err := buildGeneratedExpr(spec, col.Typ, target.Cols, ctx)
			if err != nil {
				return err
			}
			col.GeneratedCol = bound
			continue
		}
		if col.GeneratedCol.Expr == nil {
			return moerr.NewInternalErrorf(ctx, "missing fresh generated column specification for %s", col.Name)
		}
		src := sources[i]
		if src.GetGeneratedCol().GetExpr() == nil {
			return moerr.NewInternalErrorf(ctx, "missing original generated column %s", col.Name)
		}
		gen := DeepCopyGeneratedCol(src.GeneratedCol)
		retyped := false
		if err := visitGeneratedColumnRefs(gen.Expr, func(ref *plan.ColRef, _ *Expr) error {
			pos := ref.ColPos
			if ref.RelPos != 0 || pos < 0 || int(pos) >= len(positions) || positions[pos] < 0 {
				return moerr.NewInvalidInputf(ctx, "missing dependency of generated column '%s'", col.Name)
			}
			ref.ColPos = positions[pos]
			retyped = retyped || !alterCopyTypeValueUnchanged(old.Cols[pos], target.Cols[ref.ColPos], false)
			return nil
		}); err != nil {
			return err
		}
		if retyped {
			var err error
			gen, err = rebindAlterCopyGeneratedColumn(ctx, src, col, old.Cols, target.Cols)
			if err != nil {
				return err
			}
		}
		col.GeneratedCol = gen
	}
	// Inspect the completed graph, including chains of freshly bound columns.
	generated := make([]bool, len(target.Cols))
	for i, col := range target.Cols {
		generated[i] = col.GeneratedCol != nil
	}
	for i, col := range target.Cols {
		if gen := col.GeneratedCol; gen != nil {
			if exprReferencesColumn(gen.Expr, col.Name, target.Cols) {
				return moerr.NewInvalidInputf(ctx, "generated column '%s' has a circular dependency", col.Name)
			}
			if err := validateNoForwardGenRef(ctx, gen.Expr, i, target.Cols, generated); err != nil {
				if cycle := checkGeneratedColCycle(ctx, target, col.Name, gen.Expr); cycle != nil {
					return cycle
				}
				return err
			}
			if err := checkGeneratedExprReferences(ctx, gen.Expr, col.Name, target.Cols, make(map[int32]bool)); err != nil {
				return err
			}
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
			if pos < 0 || int(pos) >= len(positions) || positions[pos] < 0 {
				return 0, false
			}
			p := positions[pos]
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

func alterCopyGeneratedPositions(old, target *TableDef, ids map[uint64]*ColDef) []int32 {
	byName := make(map[string]int32, len(target.Cols))
	for i, col := range target.Cols {
		if !col.Hidden && col.ColId != UnKnownColId {
			byName[col.Name] = int32(i)
		}
	}
	positions := make([]int32, len(old.Cols))
	for i, col := range old.Cols {
		positions[i] = -1
		if mapped := ids[col.ColId]; !col.Hidden && mapped != nil {
			if pos, ok := byName[mapped.Name]; ok &&
				target.Cols[pos].ColId == col.ColId && target.Cols[pos].Seqnum == col.Seqnum {
				positions[i] = pos
			}
		}
	}
	return positions
}

// Rebind from SQL because the stored plan already contains type-dependent
// lowerings, including folded ENUM ordinals and implicit temporal casts.
func rebindAlterCopyGeneratedColumn(ctx context.Context, src, dst *ColDef, old, target []*ColDef) (*plan.GeneratedCol, error) {
	origin, verified := resolveGeneratedColumnOrigin(ctx, src, old, true)
	if verified {
		bound, err := bindGeneratedColumnOrigin(ctx, origin, dst, target, src.GeneratedCol.IsStored)
		if err == nil {
			return bound, nil
		}
		return nil, moerr.NewNotSupportedf(ctx,
			"cannot rebind generated column '%s' after a dependency type change (%v); redefine it with MODIFY COLUMN", dst.Name, err)
	}
	return nil, moerr.NewNotSupportedf(ctx,
		"cannot rebind generated column '%s' after a dependency type change; redefine it with MODIFY COLUMN", dst.Name)
}

func alterCopyGeneratedExprEqual(src, dst *Expr, positions []int32) bool {
	ctx := context.Background()
	src, dst = DeepCopyExpr(src), DeepCopyExpr(dst)
	if err := visitGeneratedColumnRefs(src, func(ref *plan.ColRef, _ *Expr) error {
		if ref.RelPos != 0 || ref.ColPos < 0 || int(ref.ColPos) >= len(positions) || positions[ref.ColPos] < 0 {
			return moerr.NewInternalError(ctx, "invalid original generated column reference")
		}
		ref.ColPos, ref.Name = positions[ref.ColPos], ""
		return nil
	}); err != nil {
		return false
	}
	_ = visitGeneratedColumnRefs(dst, func(ref *plan.ColRef, _ *Expr) error {
		ref.Name = ""
		return nil
	})
	return proto.Equal(src, dst)
}

// AlterCopyPreservedGeneratedColumns identifies destination columns whose
// values survive the COPY under the supplied recomputation set.
func AlterCopyPreservedGeneratedColumns(qry *plan.AlterTable, recompute map[string]bool) map[string]bool {
	old, target := qry.TableDef, qry.CopyTableDef
	ctx := initAlterTableContext(old, target, qry.Database)
	for _, col := range old.Cols {
		if mapped := qry.ChangeTblColIdMap[col.ColId]; mapped != nil {
			ctx.alterColMap[mapped.Name] = selectExpr{sexprType: exprColumnName, sexprStr: col.Name}
		}
	}
	ctx.changColDefMap = qry.ChangeTblColIdMap
	ctx.recomputeGenerated = recompute
	return alterCopyPreservedGeneratedColumns(old, target, ctx)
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
	positions := alterCopyGeneratedPositions(old, target, alterCtx.changColDefMap)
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
		if gen := dst.GeneratedCol; gen != nil && (alterCtx.replacedGenerated[src.ColId] || src.GeneratedCol == nil ||
			src.GeneratedCol.IsStored != gen.IsStored || src.GeneratedCol.OriginString != gen.OriginString ||
			alterCtx.recomputeGenerated[src.Name] ||
			!expressionUnchanged(src.GeneratedCol.Expr) ||
			!alterCopyGeneratedExprEqual(src.GeneratedCol.Expr, gen.Expr, positions)) {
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

// Keep the uncommon parser classifications bounded across tables and tenants.
var generatedIdentifierQuotes = struct {
	sync.Mutex
	quotes map[string]bool
}{quotes: make(map[string]bool)}

func quoteGeneratedIdentifier(name string) bool {
	if isPlainGeneratedIdentifier(name) && !mysql.IsKeyword(name) {
		return false
	}
	generatedIdentifierQuotes.Lock()
	quote, ok := generatedIdentifierQuotes.quotes[name]
	generatedIdentifierQuotes.Unlock()
	if ok {
		return quote
	}
	quote = !generatedIdentIsBareColumn(name)
	generatedIdentifierQuotes.Lock()
	if len(generatedIdentifierQuotes.quotes) >= 2048 {
		clear(generatedIdentifierQuotes.quotes)
	}
	generatedIdentifierQuotes.quotes[name] = quote
	generatedIdentifierQuotes.Unlock()
	return quote
}

func isPlainGeneratedIdentifier(name string) bool {
	for i := 0; i < len(name); i++ {
		c := name[i]
		if 'A' <= c && c <= 'Z' || 'a' <= c && c <= 'z' ||
			i > 0 && (c == '_' || c == '$' || '0' <= c && c <= '9') {
			continue
		}
		return false
	}
	return name != ""
}

func generatedIdentIsBareColumn(name string) bool {
	stmt, err := mysql.ParseOne(context.Background(), "SELECT "+name, 1)
	if err != nil {
		return false
	}
	defer stmt.Free()
	selectStmt, ok := stmt.(*tree.Select)
	if !ok {
		return false
	}
	clause, ok := selectStmt.Select.(*tree.SelectClause)
	if !ok || len(clause.Exprs) != 1 {
		return false
	}
	expr := clause.Exprs[0]
	if expr.As != nil && !expr.As.Empty() {
		return false
	}
	ref, ok := expr.Expr.(*tree.UnresolvedName)
	return ok && ref.NumParts == 1 && ref.ColName() == sqlcompat.ToLower(name)
}

func formatGeneratedColumnExpr(expr tree.Expr, options ...tree.FmtCtxOption) string {
	options = append(options, tree.WithSingleQuoteString(), tree.WithQuoteSpecialIdentifiers(quoteGeneratedIdentifier))
	fmtCtx := tree.NewFmtCtx(dialect.MYSQL, options...)
	fmtCtx.PrintExpr(expr, expr, false)
	return fmtCtx.String()
}

func formatReplayableGeneratedColumnExpr(expr tree.Expr, options ...tree.FmtCtxOption) string {
	return formatGeneratedColumnExpr(expr, append(options, tree.WithReplayableComparisonOps())...)
}

func parseGeneratedColumnOrigin(ctx context.Context, origin string, stored bool) (*tree.CreateTable, *tree.ColumnTableDef, error) {
	sql := "CREATE TABLE g (g INT AS (" + origin + ")"
	if stored {
		sql += " STORED"
	}
	stmt, err := mysql.ParseOne(ctx, sql+")", 1)
	if err != nil {
		return nil, nil, err
	}
	if create, ok := stmt.(*tree.CreateTable); ok && len(create.Defs) == 1 {
		if spec, ok := create.Defs[0].(*tree.ColumnTableDef); ok && extractGeneratedAttr(spec) != nil {
			return create, spec, nil
		}
	}
	stmt.Free()
	return nil, nil, moerr.NewInvalidInput(ctx, "invalid generated column expression")
}

func bindGeneratedColumnOrigin(ctx context.Context, origin string, col *ColDef, cols []*ColDef, stored bool) (*plan.GeneratedCol, error) {
	stmt, spec, err := parseGeneratedColumnOrigin(ctx, origin, stored)
	if err != nil {
		return nil, err
	}
	defer stmt.Free()
	spec.Name = tree.NewUnresolvedColName(col.Name)
	return buildGeneratedExpr(spec, col.Typ, cols, ctx)
}

// generatedColumnOrigin returns display SQL and verifies any spelling that
// could be ambiguous. On recovery failure it returns the stored text.
func generatedColumnOrigin(ctx context.Context, col *ColDef, cols []*ColDef) (string, bool) {
	return resolveGeneratedColumnOrigin(ctx, col, cols, false)
}

func resolveGeneratedColumnOrigin(ctx context.Context, col *ColDef, cols []*ColDef, verifySource bool) (string, bool) {
	gen := col.GeneratedCol
	origin := gen.OriginString
	names := make(map[string]string)
	if err := visitGeneratedColumnRefs(gen.Expr, func(ref *plan.ColRef, _ *Expr) error {
		if ref.RelPos != 0 || ref.ColPos < 0 || int(ref.ColPos) >= len(cols) {
			return moerr.NewInternalError(ctx, "invalid generated column reference")
		}
		name := cols[ref.ColPos].GetOriginCaseName()
		if quoteGeneratedIdentifier(name) {
			names[sqlcompat.ToLower(name)] = name
		}
		return nil
	}); err != nil {
		return origin, false
	}
	hasLegacyRegMatch := strings.Contains(sqlcompat.ToLower(origin), "reg_match")
	if len(names) == 0 && !verifySource && !hasLegacyRegMatch {
		return origin, true
	}
	matches := func(sql string) bool {
		bound, err := bindGeneratedColumnOrigin(ctx, sql, col, cols, gen.IsStored)
		return err == nil && generatedOriginExprEqual(ctx, gen.Expr, bound.Expr)
	}
	// Current catalog SQL can already contain literal keywords alongside
	// quoted identifiers, or syntax that uses a reserved keyword.
	if matches(origin) {
		return origin, true
	}
	candidate, literals := quoteGeneratedKeywordTokens(origin, names)
	if candidate != origin && matches(candidate) {
		return candidate, true
	}
	if literals {
		stmt, spec, err := parseGeneratedColumnOrigin(ctx, candidate, gen.IsStored)
		if err == nil {
			defer stmt.Free()
			attr := extractGeneratedAttr(spec)
			attr.Expr = recoverGeneratedKeywordLiterals(attr.Expr, gen.Expr, cols)
			if recovered := formatReplayableGeneratedColumnExpr(attr.Expr); matches(recovered) {
				return recovered, true
			}
		}
	}
	return origin, false
}

// Bare literal keywords survive parsing. Leave them for the AST walk. Other
// reserved column names cannot be parsed in operand positions without quotes.
func quoteGeneratedKeywordTokens(origin string, names map[string]string) (string, bool) {
	type token struct {
		kind, start, end int
		word             string
	}
	scanner := mysql.NewScanner(dialect.MYSQL, origin)
	defer mysql.PutScanner(scanner)
	var tokens []token
	for {
		kind, word := scanner.ScanWithComments()
		if kind <= 0 || kind == mysql.EofChar() || kind == mysql.LEX_ERROR {
			break
		}
		if kind != mysql.COMMENT {
			tokens = append(tokens, token{kind, scanner.Pos - len(word), scanner.Pos, word})
		}
	}
	var sql strings.Builder
	start := 0
	literals := false
	for i, tok := range tokens {
		// Quoted identifiers and strings end at their closing delimiter.
		if tok.start < start || origin[tok.start:tok.end] != tok.word {
			continue
		}
		key := sqlcompat.ToLower(tok.word)
		var prev, next int
		if i > 0 {
			prev = tokens[i-1].kind
		}
		if i+1 < len(tokens) {
			next = tokens[i+1].kind
		}
		// Older formatters emitted the internal operator name.
		if key == "reg_match" && next != 0 && generatedKeywordSyntax("regexp", prev, next) {
			sql.WriteString(origin[start:tok.start])
			sql.WriteString("regexp")
			start = tok.end
			continue
		}
		name, ok := names[key]
		if !ok || !mysql.IsKeyword(key) {
			// A numeric token can be a literal even when a referenced
			// column has the same spelling.
			continue
		}
		switch key {
		case "null", "true", "false":
			literals = true
			continue
		}
		if next == '(' || generatedKeywordSyntax(key, prev, next) {
			continue
		}
		sql.WriteString(origin[start:tok.start])
		sql.WriteString(sqlquote.Ident(name))
		start = tok.end
	}
	sql.WriteString(origin[start:])
	return sql.String(), literals
}

// Recognize the keywords used by the expression grammar itself. The initial
// and final bind checks also guard against treating syntax as a column.
func generatedKeywordSyntax(word string, prev, next int) bool {
	if prev == mysql.AS || prev == mysql.COLLATE {
		return true
	}
	switch word {
	case "as", "and", "or", "xor", "is", "in", "like", "regexp", "rlike", "between",
		"div", "mod", "collate", "escape", "when", "then", "else", "end", "from":
		switch prev {
		case 0, '(', ',', '+', '-', '*', '/', '%', '=', '<', '>', mysql.THEN, mysql.ELSE, mysql.WHEN:
			return false
		}
		return true
	case "case", "interval", "not", "binary":
		switch next {
		case 0, ')', ',':
			return false
		}
		return true
	}
	return false
}

// Walk the SQL AST and the stored plan together. A lowering that duplicates
// an operand (such as IFNULL) supplies one authoritative copy for that AST
// child. The rebound comparison checks the entire lowering afterwards.
func recoverGeneratedKeywordLiterals(ast tree.Expr, bound *Expr, cols []*ColDef) tree.Expr {
	if ast == nil || bound == nil {
		return ast
	}
	for {
		fn := bound.GetF()
		if fn == nil {
			break
		}
		if catalogCastFunction(fn.GetFunc().GetObjName()) && len(fn.Args) == 2 {
			bound = fn.Args[0]
		} else if validMySQLSpecialDisplayCall(fn) {
			bound = fn.Args[1]
		} else {
			break
		}
	}
	if literal, ok := ast.(*tree.NumVal); ok {
		ref := bound.GetCol()
		if ref == nil || ref.RelPos != 0 || ref.ColPos < 0 || int(ref.ColPos) >= len(cols) {
			return ast
		}
		name := cols[ref.ColPos].GetOriginCaseName()
		if (literal.ValType == tree.P_null && sqlcompat.EqualFold(name, "null")) ||
			(literal.ValType == tree.P_bool && sqlcompat.EqualFold(name, literal.String())) {
			return tree.NewUnresolvedColName(name)
		}
		return ast
	}
	walk := func(expr tree.Expr, plan *Expr) tree.Expr {
		return recoverGeneratedKeywordLiterals(expr, plan, cols)
	}
	args := bound.GetF().GetArgs()
	pair := func(left, right *tree.Expr) {
		if len(args) == 2 {
			*left, *right = walk(*left, args[0]), walk(*right, args[1])
		}
	}
	unary := func(expr *tree.Expr) {
		if len(args) == 1 {
			*expr = walk(*expr, args[0])
		}
	}
	walkList := func(items tree.Exprs, operands []*Expr) {
		if len(items) == len(operands) {
			for i := range items {
				items[i] = walk(items[i], operands[i])
			}
		}
	}
	switch node := ast.(type) {
	case *tree.ParenExpr:
		node.Expr = walk(node.Expr, bound)
	case *tree.CastExpr:
		node.Expr = walk(node.Expr, bound)
	case *tree.BitCastExpr:
		if len(args) == 2 {
			node.Expr = walk(node.Expr, args[0])
		}
	case *tree.FuncExpr:
		name := ""
		if node.FuncName != nil {
			name = node.FuncName.Compare()
		} else if ref, ok := node.Func.FunctionReference.(*tree.UnresolvedName); ok {
			name = ref.ColName()
		}
		switch {
		case name == "ifnull" && len(node.Exprs) == 2 && len(args) == 3:
			node.Exprs[0], node.Exprs[1] = walk(node.Exprs[0], args[2]), walk(node.Exprs[1], args[1])
		case name == "nullif" && len(node.Exprs) == 2 && len(args) == 3:
			if cmp := args[0].GetF().GetArgs(); len(cmp) == 2 {
				node.Exprs[0], node.Exprs[1] = walk(node.Exprs[0], args[2]), walk(node.Exprs[1], cmp[1])
			}
		case (name == "date_add" || name == "date_sub") && len(node.Exprs) == 2 && len(args) == 3:
			node.Exprs[0] = walk(node.Exprs[0], args[0])
			recoverGeneratedInterval(node.Exprs[1], args[1], cols)
		default:
			walkList(node.Exprs, args)
		}
	case *tree.BinaryExpr:
		if len(args) == 3 && (bound.GetF().GetFunc().GetObjName() == "date_add" ||
			bound.GetF().GetFunc().GetObjName() == "date_sub") {
			node.Left = walk(node.Left, args[0])
			recoverGeneratedInterval(node.Right, args[1], cols)
		} else {
			pair(&node.Left, &node.Right)
		}
	case *tree.UnaryExpr:
		unary(&node.Expr)
	case *tree.ComparisonExpr:
		cmp := bound.GetF()
		if cmp.GetFunc().GetObjName() == "not" && len(args) == 1 {
			cmp = args[0].GetF()
		}
		cmpArgs := cmp.GetArgs()
		switch len(cmpArgs) {
		case 2:
			node.Left = walk(node.Left, cmpArgs[0])
			op := cmp.GetFunc().GetObjName()
			if tuple, ok := node.Right.(*tree.Tuple); ok && len(tuple.Exprs) == 1 &&
				(node.Op == tree.IN || node.Op == tree.NOT_IN) && (op == "=" || op == "!=") {
				tuple.Exprs[0] = walk(tuple.Exprs[0], cmpArgs[1])
			} else {
				node.Right = walk(node.Right, cmpArgs[1])
			}
		case 3:
			if node.Escape != nil {
				node.Left = walk(node.Left, cmpArgs[0])
				node.Right = walk(node.Right, cmpArgs[1])
				node.Escape = walk(node.Escape, cmpArgs[2])
			}
		}
	case *tree.AndExpr:
		pair(&node.Left, &node.Right)
	case *tree.OrExpr:
		pair(&node.Left, &node.Right)
	case *tree.XorExpr:
		pair(&node.Left, &node.Right)
	case *tree.NotExpr:
		unary(&node.Expr)
	case *tree.IsNullExpr:
		unary(&node.Expr)
	case *tree.IsNotNullExpr:
		unary(&node.Expr)
	case *tree.IsUnknownExpr:
		unary(&node.Expr)
	case *tree.IsNotUnknownExpr:
		unary(&node.Expr)
	case *tree.IsTrueExpr:
		unary(&node.Expr)
	case *tree.IsNotTrueExpr:
		unary(&node.Expr)
	case *tree.IsFalseExpr:
		unary(&node.Expr)
	case *tree.IsNotFalseExpr:
		unary(&node.Expr)
	case *tree.Tuple:
		walkList(node.Exprs, bound.GetList().GetList())
	case *tree.RangeCond:
		if len(args) == 3 {
			node.Left, node.From, node.To = walk(node.Left, args[0]), walk(node.From, args[1]), walk(node.To, args[2])
		} else if len(args) == 2 {
			lower, upper := args[0].GetF().GetArgs(), args[1].GetF().GetArgs()
			if len(lower) == 2 && len(upper) == 2 {
				node.Left, node.From, node.To = walk(node.Left, lower[0]), walk(node.From, lower[1]), walk(node.To, upper[1])
			}
		}
	case *tree.CaseExpr:
		if len(args) == 2*len(node.Whens)+1 {
			for i, when := range node.Whens {
				cond := args[2*i]
				if node.Expr == nil {
					when.Cond = walk(when.Cond, cond)
				} else if cmp := cond.GetF().GetArgs(); len(cmp) == 2 {
					if i == 0 {
						node.Expr = walk(node.Expr, cmp[0])
					}
					when.Cond = walk(when.Cond, cmp[1])
				}
				when.Val = walk(when.Val, args[2*i+1])
			}
			node.Else = walk(node.Else, args[len(args)-1])
		}
	}
	return ast
}

func recoverGeneratedInterval(ast tree.Expr, amount *Expr, cols []*ColDef) {
	if node, ok := ast.(*tree.FuncExpr); ok && node.FuncName != nil && node.FuncName.Compare() == "interval" && len(node.Exprs) == 2 {
		node.Exprs[0] = recoverGeneratedKeywordLiterals(node.Exprs[0], amount, cols)
	}
}

func generatedOriginExprEqual(ctx context.Context, stored, bound *Expr) bool {
	// Rebinding from catalog columns can attach relation names and derive
	// different nullability and coercibility hints from the released plan.
	// Compare the operation, overload, column positions and literal values
	// on copies so both catalogs retain their original metadata.
	normalize := func(expr *Expr) *Expr {
		expr = DeepCopyExpr(expr)
		_ = visitPlanExprTree(expr, func(node *Expr) error {
			node.Typ.NotNullable = false
			node.Typ.Table = ""
			node.Typ.CollationCoercibility = 0
			node.Typ.CollationCoercibilitySet = false
			if ref := node.GetCol(); ref != nil {
				ref.Name = ""
			}
			// The released FROM_UNIXTIME slots and their fractional successors
			// have the same SQL spelling and parameter carriers. Match the
			// spelling without changing the stored executable plan.
			if fn := node.GetF(); fn.GetFunc() != nil {
				id, slot := function.DecodeOverloadID(fn.Func.Obj)
				if id == function.FROM_UNIXTIME {
					switch slot {
					case 2, 8:
						fn.Func.Obj = function.EncodeOverloadID(id, 8)
						node.Typ.Scale = 0
					case 3, 9:
						fn.Func.Obj = function.EncodeOverloadID(id, 9)
						node.Typ.Scale = 0
					case 6, 10:
						fn.Func.Obj = function.EncodeOverloadID(id, 10)
					case 7, 11:
						fn.Func.Obj = function.EncodeOverloadID(id, 11)
					}
				}
			}
			return nil
		})
		return expr
	}
	if proto.Equal(normalize(stored), normalize(bound)) {
		return true
	}
	expected, _, err := normalizeCatalogColumnExpr(ctx, stored)
	if err != nil {
		return false
	}
	actual, _, err := normalizeCatalogColumnExpr(ctx, bound)
	if err != nil {
		return false
	}
	if proto.Equal(normalize(expected), normalize(actual)) {
		return true
	}
	// An older binder inserted the DATETIME assignment cast when the call
	// returned whole seconds. The fresh call can already have the column scale.
	if expected != nil && actual != nil && isSameColumnType(expected.Typ, actual.Typ) {
		if call := legacyGeneratedFromUnixTimeAssignment(expected); call != nil {
			return proto.Equal(normalize(call), normalize(actual))
		}
	}
	return false
}

func legacyGeneratedFromUnixTimeAssignment(expr *Expr) *Expr {
	cast := expr.GetF()
	if cast.GetFunc() == nil || len(cast.Args) != 2 || cast.Args[1].GetT() == nil ||
		expr.Typ.Id != int32(types.T_datetime) {
		return nil
	}
	id, slot := function.DecodeOverloadID(cast.Func.Obj)
	if slot != 0 || (id != function.CAST && id != function.CAST_STRICT) {
		return nil
	}
	call := cast.Args[0]
	if call.GetF().GetFunc() == nil || call.Typ.Id != int32(types.T_datetime) || call.Typ.Scale != 0 {
		return nil
	}
	id, slot = function.DecodeOverloadID(call.GetF().Func.Obj)
	if id == function.FROM_UNIXTIME && (slot == 2 || slot == 3) {
		return call
	}
	return nil
}

func hasLegacyGeneratedComparison(origin string) bool {
	if !strings.Contains(sqlcompat.ToLower(origin), "reg_match") {
		return false
	}
	// With no column names to quote, only legacy comparison tokens are replaced.
	replayed, _ := quoteGeneratedKeywordTokens(origin, nil)
	return replayed != origin
}

func visitGeneratedColumnRefs(expr *Expr, visit func(*plan.ColRef, *Expr) error) error {
	if ref := expr.GetCol(); ref != nil {
		return visit(ref, expr)
	}
	for _, arg := range expr.GetF().GetArgs() {
		if err := visitGeneratedColumnRefs(arg, visit); err != nil {
			return err
		}
	}
	for _, arg := range expr.GetList().GetList() {
		if err := visitGeneratedColumnRefs(arg, visit); err != nil {
			return err
		}
	}
	return nil
}

// GeneratedDecimalCandidates reads the unnormalized table definition. Extra
// names come from a historical clone source whose destination is normalized.
func GeneratedDecimalCandidates(ctx context.Context, table *TableDef, extra []string) ([]string, error) {
	selected := make(map[string]bool, len(extra))
	for _, name := range extra {
		selected[name] = true
	}
	var names []string
	for _, col := range table.GetCols() {
		if col.GetGeneratedCol() == nil || col.Hidden {
			continue
		}
		changed, err := LegacyCatalogGeneratedExprChanged(ctx, col.GeneratedCol)
		if err != nil {
			return nil, err
		}
		if changed || selected[col.Name] {
			names = append(names, col.Name)
		}
	}
	return names, nil
}

// GeneratedDecimalChecks returns position-bound predicates. The scanner
// supplies the ordinary query tags, without interpreting display SQL.
func GeneratedDecimalChecks(ctx context.Context, table *TableDef, names []string, allowHistoricalRange bool, storedOnly map[string]bool) ([]*Expr, error) {
	result := make([]*Expr, 0, len(names))
	for _, name := range names {
		var col *ColDef
		var pos int
		for i, candidate := range table.Cols {
			if candidate.Name == name {
				col, pos = candidate, i
				break
			}
		}
		if col.GetGeneratedCol().GetExpr() == nil {
			return nil, moerr.NewInternalErrorf(ctx, "missing generated column %s", name)
		}
		stored := GetColExpr(col.Typ, 0, int32(pos))
		assigned := DeepCopyExpr(col.GeneratedCol.Expr)
		if storedOnly[name] {
			assigned = DeepCopyExpr(stored)
		}
		raw := assigned
		isDecimal := types.T(col.Typ.Id).IsDecimal()
		if wrap := catalogImplicitCast(assigned); isDecimal && wrap != nil && isSameColumnType(assigned.Typ, col.Typ) {
			raw = wrap.Args[0]
		}
		var err error
		if isDecimal {
			assigned, err = makePlan2AssignmentCastExpr(ctx, assigned, col.Typ)
			if err != nil {
				return nil, err
			}
			// A same-type DECIMAL cast can trust its input declaration. A
			// released coefficient can violate that declaration. Validate it
			// through the lossless base-10 representation even in that case.
			text, err := forceCastExpr(ctx, assigned, Type{Id: int32(types.T_varchar), Width: 128})
			if err != nil {
				return nil, err
			}
			assigned, err = forceAssignmentCastExpr(ctx, text, col.Typ)
			if err != nil {
				return nil, err
			}
		}
		equal, err := BindFuncExprImplByPlanExpr(ctx, "<=>", []*Expr{DeepCopyExpr(stored), assigned})
		if err != nil {
			return nil, err
		}
		diff, err := BindFuncExprImplByPlanExpr(ctx, "not", []*Expr{equal})
		if err != nil {
			return nil, err
		}
		rawType := types.T(raw.Typ.Id)
		if allowHistoricalRange && isDecimal && (rawType.IsDecimal() || rawType.IsInteger() || rawType == types.T_bit) {
			same, err := BindFuncExprImplByPlanExpr(ctx, "<=>", []*Expr{stored, DeepCopyExpr(raw)})
			if err != nil {
				return nil, err
			}
			diff, err = BindFuncExprImplByPlanExpr(ctx, "case", []*Expr{same, MakePlan2BoolConstExprWithType(false), diff})
			if err != nil {
				return nil, err
			}
		}
		result = append(result, diff)
	}
	return result, nil
}
