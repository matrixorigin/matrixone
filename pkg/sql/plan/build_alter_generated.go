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
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func alterCopyGeneratedPositions(old, target *TableDef, ids map[uint64]*ColDef) []int32 {
	byName := make(map[string]int32, len(target.Cols))
	for i, col := range target.Cols {
		byName[col.Name] = int32(i)
	}
	positions := make([]int32, len(old.Cols))
	for i, col := range old.Cols {
		positions[i] = -1
		if mapped := ids[col.ColId]; mapped != nil {
			if pos, ok := byName[mapped.Name]; ok && target.Cols[pos].ColId == col.ColId {
				positions[i] = pos
			}
		}
	}
	return positions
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
		if !ok || source.sexprType != exprColumnName || !SameColumnName(source.sexprStr, src.Name) {
			return false
		}
		if !alterCopyTypeValueUnchanged(src, dst, true) {
			return false
		}
		// An ordinary destination reads the materialized source value. Only a
		// generated destination requires proof that its final binding and
		// every input preserve the source value, even after a redefinition.
		if gen := dst.GeneratedCol; gen != nil && (src.GeneratedCol == nil ||
			src.GeneratedCol.IsStored != gen.IsStored ||
			src.GeneratedCol.OriginString != gen.OriginString ||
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
	return buildGeneratedExpr(spec, col.Typ, cols, ctx, nil)
}

// generatedColumnOrigin returns display SQL and verifies any spelling that
// could be ambiguous. On recovery failure it returns the stored text.
func generatedColumnOrigin(ctx context.Context, col *ColDef, cols []*ColDef) (string, bool) {
	return resolveGeneratedColumnOrigin(ctx, col, cols, false)
}

func resolveGeneratedColumnOrigin(ctx context.Context, col *ColDef, cols []*ColDef, verifySource bool) (string, bool) {
	candidate, verified := generatedColumnOriginCandidate(ctx, col, cols, verifySource)
	if !verified {
		return col.GeneratedCol.OriginString, false
	}
	return candidate, true
}

// generatedColumnOriginCandidate retains the ALTER/SHOW replay fallback for
// parseable legacy SQL whose spelling does not bind to the archived expression.
func generatedColumnOriginCandidate(ctx context.Context, col *ColDef, cols []*ColDef, verifySource bool) (string, bool) {
	names, err := generatedColumnOriginNames(ctx, col.GeneratedCol.Expr, cols)
	if err != nil {
		return col.GeneratedCol.OriginString, false
	}
	return generatedColumnOriginCandidateWithNames(ctx, col, cols, names, verifySource, true)
}

// Only names referenced by the persisted expression can recover lost delimiters.
func generatedColumnOriginNames(ctx context.Context, expr *Expr, cols []*ColDef) (map[string]string, error) {
	var names map[string]string
	err := visitGeneratedColumnRefs(expr, func(ref *plan.ColRef, _ *Expr) error {
		if ref.RelPos != 0 || ref.ColPos < 0 || int(ref.ColPos) >= len(cols) {
			return moerr.NewInternalError(ctx, "invalid generated column reference")
		}
		name := cols[ref.ColPos].GetOriginCaseName()
		if quoteGeneratedIdentifier(name) {
			if names == nil {
				names = make(map[string]string)
			}
			names[sqlcompat.ToLower(name)] = name
		}
		return nil
	})
	return names, err
}

// Write-time provenance must also recover parseable names: the archived
// spelling can imitate a completely different expression, including CAST.
func generatedColumnOriginCandidateWithNames(ctx context.Context, col *ColDef, cols []*ColDef, names map[string]string, verifySource, preserveParseableFallback bool) (string, bool) {
	gen := col.GeneratedCol
	origin := gen.OriginString
	hasLegacyRegMatch := strings.Contains(sqlcompat.ToLower(origin), "reg_match")
	if len(names) == 0 && !verifySource && !hasLegacyRegMatch {
		return origin, true
	}
	ctx = schemaExprRebindContext(ctx, gen.Expr)
	matches := func(sql string) bool {
		bound, err := bindGeneratedColumnOrigin(ctx, sql, col, cols, gen.IsStored)
		return err == nil && generatedOriginExprEqual(ctx, gen.Expr, bound.Expr)
	}
	// Current catalog SQL can already contain literal keywords alongside
	// quoted identifiers, or syntax that uses a reserved keyword.
	if matches(origin) {
		return origin, true
	}
	// Existing replay deliberately falls back for parseable but different
	// expressions, such as a legacy column name "a-b" parsed as subtraction.
	// Complete-name recovery repairs lexical loss; preserve that fallback
	// when the archive already has valid expression syntax.
	var parseErr error
	if preserveParseableFallback {
		var stmt *tree.CreateTable
		stmt, _, parseErr = parseGeneratedColumnOrigin(ctx, origin, gen.IsStored)
		if parseErr == nil {
			stmt.Free()
			for name := range names {
				if !mysql.IsKeyword(name) {
					delete(names, name)
				}
			}
		}
	}
	verifyCandidate := func(candidate string, literals bool) (string, bool, error) {
		if candidate != origin && matches(candidate) {
			return candidate, true, nil
		}
		stmt, spec, err := parseGeneratedColumnOrigin(ctx, candidate, gen.IsStored)
		if err != nil {
			return candidate, false, err
		}
		defer stmt.Free()
		if literals {
			attr := extractGeneratedAttr(spec)
			attr.Expr = schemaExprRecovery{cols: cols}.rewrite(attr.Expr, gen.Expr)
			if recovered := formatReplayableGeneratedColumnExpr(attr.Expr); matches(recovered) {
				return recovered, true, nil
			}
		}
		return candidate, false, nil
	}
	candidate, literals := quoteGeneratedKeywordTokens(origin, names)
	candidate, verified, err := verifyCandidate(candidate, literals)
	if verified {
		return candidate, true
	}
	if len(names) != 0 && (!preserveParseableFallback || err != nil && parseErr != nil) {
		// Splitting complete literals requires a verified binding unless
		// the literal-preserving candidate has no valid syntax.
		recovered, recoveredLiterals := quoteGeneratedTokens(origin, names, true)
		if recovered != candidate {
			recovered, verified, recoveredErr := verifyCandidate(recovered, recoveredLiterals)
			if verified || err != nil && recoveredErr == nil {
				return recovered, verified
			}
		}
	}
	return candidate, false
}

// Bare literal keywords survive parsing. Leave them for the AST walk. Other
// reserved column names cannot be parsed in operand positions without quotes.
func quoteGeneratedKeywordTokens(origin string, names map[string]string) (string, bool) {
	return quoteGeneratedTokens(origin, names, false)
}

func quoteGeneratedTokens(origin string, names map[string]string, allowLiteralCollision bool) (string, bool) {
	type token struct {
		kind, start, end int
		word             string
		replacement      string
	}
	// The old formatter removed identifier delimiters even when the name
	// contained whitespace, operators or a backtick. Match the complete
	// bound name before interpreting its remaining bytes as SQL tokens.
	var complexNames []string
	for name := range names {
		for i := 0; i < len(name); i++ {
			if !generatedIdentifierWordByte(name[i]) || name[i] >= 0x80 {
				complexNames = append(complexNames, name)
				break
			}
		}
	}
	sort.Slice(complexNames, func(i, j int) bool {
		return len(complexNames[i]) > len(complexNames[j])
	})
	scanner := mysql.NewScanner(dialect.MYSQL, origin)
	defer mysql.PutScanner(scanner)
	var tokens []token
	// Both scan phases use the same complete-name and word-boundary rules.
	// minEnd expresses how much of the current SQL token must be consumed.
	matchComplexName := func(prePos, offset, minEnd int) bool {
		for _, name := range complexNames {
			spelling := names[name]
			leadingWS := len(spelling) - len(strings.TrimLeft(spelling, " \t\r\n"))
			start := offset - leadingWS
			end := start + len(spelling)
			if start < prePos || end > len(origin) || end < minEnd ||
				leadingWS == 0 && start > 0 && generatedIdentifierWordByte(origin[start-1]) ||
				end < len(origin) && generatedIdentifierWordByte(origin[end]) ||
				sqlcompat.ToLower(origin[start:end]) != name {
				continue
			}
			tokens = append(tokens, token{kind: mysql.QUOTE_ID, start: start, end: end, replacement: sqlquote.Ident(spelling)})
			scanner.Pos = end
			scanner.CommentFlag = false
			return true
		}
		return false
	}
	for {
		prePos := scanner.Pos
		offset := len(origin) - len(strings.TrimLeft(origin[prePos:], " \t\r\n"))
		if offset >= len(origin) {
			break
		}
		var prev int
		if len(tokens) > 0 {
			prev = tokens[len(tokens)-1].kind
		}
		operand := len(complexNames) > 0 && canPrecedeGeneratedColumnOperand(prev)
		// An executable comment can recursively scan past its terminator
		// to the next token or EOF. Recover any bound comment-shaped name
		// before letting the scanner interpret the opening delimiter.
		if operand && (strings.HasPrefix(origin[offset:], "/*") || strings.HasPrefix(origin[offset:], "#") ||
			strings.HasPrefix(origin[offset:], "--") || strings.HasPrefix(origin[offset:], "//")) &&
			matchComplexName(prePos, offset, offset) {
			continue
		}
		kind, word := scanner.ScanWithComments()
		if kind <= 0 || kind == mysql.EofChar() {
			break
		}
		if operand {
			prePos = scanner.PrePos
			offset = len(origin) - len(strings.TrimLeft(origin[prePos:], " \t\r\n"))
			minEnd := scanner.Pos
			switch kind {
			case mysql.COMMENT, mysql.LEX_ERROR:
				// The scanner may consume the whole remaining expression.
				minEnd = offset
			case mysql.STRING, mysql.QUOTE_ID, mysql.HEXNUM, mysql.BIT_LITERAL:
				if allowLiteralCollision {
					minEnd = offset
				} else {
					minEnd++
				}
			}
			if matchComplexName(prePos, offset, minEnd) {
				continue
			}
		}
		if kind == mysql.COMMENT {
			continue
		}
		if kind == mysql.LEX_ERROR {
			break
		}
		tokens = append(tokens, token{kind: kind, start: scanner.Pos - len(word), end: scanner.Pos, word: word})
	}
	var sql strings.Builder
	start := 0
	literals := false
	for i, tok := range tokens {
		if tok.replacement != "" {
			sql.WriteString(origin[start:tok.start])
			sql.WriteString(tok.replacement)
			start = tok.end
			continue
		}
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

// These are the expression tokens after which an operand can begin.
func canPrecedeGeneratedColumnOperand(prev int) bool {
	switch prev {
	case 0, '(', ',', '+', '-', '*', '/', '%', '=', '<', '>', '!', '&', '|', '^', '~',
		mysql.NE, mysql.LE, mysql.GE, mysql.NULL_SAFE_EQUAL, mysql.SHIFT_LEFT, mysql.SHIFT_RIGHT,
		mysql.PIPE_CONCAT, mysql.ARROW, mysql.LONG_ARROW, mysql.ASSIGNMENT,
		mysql.AND, mysql.OR, mysql.XOR, mysql.NOT, mysql.IS, mysql.IN, mysql.LIKE, mysql.ILIKE,
		mysql.REGEXP, mysql.BETWEEN, mysql.DIV, mysql.MOD, mysql.BINARY, mysql.INTERVAL,
		mysql.CASE, mysql.WHEN, mysql.THEN, mysql.ELSE, mysql.ESCAPE, mysql.FROM,
		mysql.DISTINCT, mysql.DISTINCTROW, mysql.SEPARATOR:
		return true
	default:
		return false
	}
}

// Use byte boundaries so a recovered name cannot match part of a word,
// including a non-ASCII identifier.
func generatedIdentifierWordByte(c byte) bool {
	return c >= 0x80 || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' ||
		c >= '0' && c <= '9' || c == '_' || c == '$'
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

type schemaExprRecovery struct {
	cols              []*ColDef
	foldedLiteralZone *time.Location
}

// Walk the SQL AST and the stored plan together. A lowering that duplicates
// an operand (such as IFNULL) supplies one authoritative copy for that AST
// child. The rebound comparison checks the entire lowering afterwards.
func (r schemaExprRecovery) rewrite(ast tree.Expr, bound *Expr) tree.Expr {
	if ast == nil || bound == nil {
		return ast
	}
	if r.foldedLiteralZone != nil && bound.GetLit() != nil && bound.GetLit().Src == nil {
		switch ast.(type) {
		case *tree.NumVal:
			return ast
		case *tree.ParenExpr:
			// Keep the parentheses that distinguish an expression default.
		default:
			lit := planLiteralToAST(bound.GetLit(), bound.Typ, r.foldedLiteralZone)
			if lit == nil {
				return ast
			}
			// A string literal alone would acquire its byte length as width.
			if bound.Typ.Id == int32(types.T_varchar) && bound.Typ.Width > 0 {
				return schemaVarcharCast(lit, bound.Typ.Width)
			}
			return lit
		}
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
		if ref == nil || ref.RelPos != 0 || ref.ColPos < 0 || int(ref.ColPos) >= len(r.cols) {
			return ast
		}
		name := r.cols[ref.ColPos].GetOriginCaseName()
		if (literal.ValType == tree.P_null && SameColumnName(name, "null")) ||
			(literal.ValType == tree.P_bool && SameColumnName(name, literal.String())) {
			return tree.NewUnresolvedColName(name)
		}
		return ast
	}
	walk := r.rewrite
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
		name := astFuncName(node)
		switch {
		case name == "ifnull" && len(node.Exprs) == 2 && len(args) == 3:
			node.Exprs[0], node.Exprs[1] = walk(node.Exprs[0], args[2]), walk(node.Exprs[1], args[1])
		case name == "nullif" && len(node.Exprs) == 2 && len(args) == 3:
			if cmp := args[0].GetF().GetArgs(); len(cmp) == 2 {
				node.Exprs[0], node.Exprs[1] = walk(node.Exprs[0], args[2]), walk(node.Exprs[1], cmp[1])
			}
		case (name == "date_add" || name == "date_sub") && len(node.Exprs) == 2 && len(args) == 3:
			node.Exprs[0] = walk(node.Exprs[0], args[0])
			r.rewriteInterval(node.Exprs[1], args[1])
		default:
			// Some builtins (e.g. unix_timestamp, str_to_date) append internal
			// trailing arguments in the bound plan. Walk the SQL prefix.
			if len(node.Exprs) <= len(args) {
				for i := range node.Exprs {
					node.Exprs[i] = walk(node.Exprs[i], args[i])
				}
			}
		}
	case *tree.BinaryExpr:
		if len(args) == 3 && (bound.GetF().GetFunc().GetObjName() == "date_add" ||
			bound.GetF().GetFunc().GetObjName() == "date_sub") {
			node.Left = walk(node.Left, args[0])
			r.rewriteInterval(node.Right, args[1])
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

func astFuncName(node *tree.FuncExpr) string {
	if node.FuncName != nil {
		return node.FuncName.Compare()
	}
	if ref, ok := node.Func.FunctionReference.(*tree.UnresolvedName); ok {
		return ref.ColName()
	}
	return ""
}

func schemaVarcharCast(expr tree.Expr, width int32) tree.Expr {
	target := *tree.TYPE_VARCHAR
	target.InternalType.FamilyString = "varchar"
	target.InternalType.DisplayWith = width
	return tree.NewCastExpr(expr, &target)
}

// combineASTExprsBalanced mirrors combinePlanExprsBalanced so expanded IN
// and tuple-IN lists reproduce the exact Boolean grouping of the binder.
func combineASTExprsBalanced(op string, exprs []tree.Expr) tree.Expr {
	if len(exprs) == 0 {
		return nil
	}
	level := exprs
	for len(level) > 1 {
		next := make([]tree.Expr, 0, (len(level)+1)/2)
		for i := 0; i < len(level); i += 2 {
			if i+1 == len(level) {
				next = append(next, level[i])
				continue
			}
			if op == "and" {
				next = append(next, tree.NewAndExpr(level[i], level[i+1]))
			} else {
				next = append(next, tree.NewOrExpr(level[i], level[i+1]))
			}
		}
		level = next
	}
	return level[0]
}

// rewriteLegacyJSONStringComparisons rewrites an AST bottom-up so every
// equality comparison between a JSON expression and a character string spells
// out v4.2.9's implicit CAST(... AS VARCHAR(65535)). Walking the SQL AST
// directly handles arbitrary nesting (tuple BETWEEN/NOT BETWEEN, packed IN,
// nested NULLIF, mixed simple CASE, builtins with implicit trailing plan args)
// without depending on binder-specific plan lowering shapes.
func rewriteLegacyJSONStringComparisons(ast tree.Expr, bind func(tree.Expr) (*Expr, error)) tree.Expr {
	// Delegate every operand's type to the legacy binder so literal kinds
	// (including hex/bit VARCHAR literals vs _binary VARBINARY literals and
	// target-typed DEFAULT literals) never diverge from binder rules.
	typeOf := func(expr tree.Expr) (types.T, bool) {
		if expr == nil {
			return types.T_any, false
		}
		bound, err := bind(expr)
		if err != nil || bound == nil {
			return types.T_any, false
		}
		return types.T(bound.Typ.Id), true
	}
	pairNeedsCast := func(lt types.T, lok bool, rt types.T, rok bool) (castLeft, castRight bool) {
		if !lok || !rok {
			return false, false
		}
		if lt == types.T_json && isCharacterStringType(int32(rt)) {
			return true, false
		}
		if rt == types.T_json && isCharacterStringType(int32(lt)) {
			return false, true
		}
		return false, false
	}
	legacyJSONPair := func(left, right tree.Expr) (castLeft, castRight bool) {
		lt, lok := typeOf(left)
		if !lok {
			return false, false
		}
		rt, rok := typeOf(right)
		return pairNeedsCast(lt, lok, rt, rok)
	}
	applyPairCast := func(left, right tree.Expr, castLeft, castRight bool) (tree.Expr, tree.Expr, bool) {
		if castLeft {
			left = schemaVarcharCast(left, types.MaxVarcharLen)
		}
		if castRight {
			right = schemaVarcharCast(right, types.MaxVarcharLen)
		}
		return left, right, castLeft || castRight
	}
	castPair := func(left, right tree.Expr) (tree.Expr, tree.Expr, bool) {
		castLeft, castRight := legacyJSONPair(left, right)
		return applyPairCast(left, right, castLeft, castRight)
	}

	var walk func(tree.Expr) tree.Expr
	walk = func(expr tree.Expr) tree.Expr {
		if expr == nil {
			return nil
		}
		switch node := expr.(type) {
		case *tree.ParenExpr:
			node.Expr = walk(node.Expr)
		case *tree.CastExpr:
			node.Expr = walk(node.Expr)
		case *tree.BitCastExpr:
			node.Expr = walk(node.Expr)
		case *tree.UnaryExpr:
			node.Expr = walk(node.Expr)
		case *tree.BinaryExpr:
			node.Left, node.Right = walk(node.Left), walk(node.Right)
		case *tree.AndExpr:
			node.Left, node.Right = walk(node.Left), walk(node.Right)
		case *tree.OrExpr:
			node.Left, node.Right = walk(node.Left), walk(node.Right)
		case *tree.XorExpr:
			node.Left, node.Right = walk(node.Left), walk(node.Right)
		case *tree.NotExpr:
			node.Expr = walk(node.Expr)
		case *tree.IsNullExpr:
			node.Expr = walk(node.Expr)
		case *tree.IsNotNullExpr:
			node.Expr = walk(node.Expr)
		case *tree.IsUnknownExpr:
			node.Expr = walk(node.Expr)
		case *tree.IsNotUnknownExpr:
			node.Expr = walk(node.Expr)
		case *tree.IsTrueExpr:
			node.Expr = walk(node.Expr)
		case *tree.IsNotTrueExpr:
			node.Expr = walk(node.Expr)
		case *tree.IsFalseExpr:
			node.Expr = walk(node.Expr)
		case *tree.IsNotFalseExpr:
			node.Expr = walk(node.Expr)
		case *tree.RangeCond:
			node.Left, node.From, node.To = walk(node.Left), walk(node.From), walk(node.To)
		case *tree.Tuple:
			for i := range node.Exprs {
				node.Exprs[i] = walk(node.Exprs[i])
			}
		case *tree.ExprList:
			for i := range node.Exprs {
				node.Exprs[i] = walk(node.Exprs[i])
			}
		case *tree.SerialExtractExpr:
			node.SerialExpr, node.IndexExpr = walk(node.SerialExpr), walk(node.IndexExpr)
		case *tree.FuncExpr:
			for i := range node.Exprs {
				node.Exprs[i] = walk(node.Exprs[i])
			}
			if astFuncName(node) == "nullif" && len(node.Exprs) == 2 {
				if left, right, changed := castPair(node.Exprs[0], node.Exprs[1]); changed {
					// Only the equality sees the cast; NULLIF returns the original first operand.
					cond := tree.NewComparisonExpr(tree.EQUAL, left, right)
					null := tree.NewNumVal("", "", false, tree.P_null)
					return tree.NewCaseExpr(nil, []*tree.When{tree.NewWhen(cond, null)}, node.Exprs[0])
				}
			}
		case *tree.CaseExpr:
			node.Expr = walk(node.Expr)
			for _, when := range node.Whens {
				when.Cond = walk(when.Cond)
				when.Val = walk(when.Val)
			}
			node.Else = walk(node.Else)
			if node.Expr != nil && len(node.Whens) > 0 {
				if subjType, ok := typeOf(node.Expr); ok && subjType == types.T_json {
					castMask := make([]bool, len(node.Whens))
					textArms := 0
					for i, when := range node.Whens {
						rt, rok := typeOf(when.Cond)
						if cl, _ := pairNeedsCast(subjType, true, rt, rok); cl {
							castMask[i] = true
							textArms++
						}
					}
					switch {
					case textArms == 0:
					case textArms == len(node.Whens):
						node.Expr = schemaVarcharCast(node.Expr, types.MaxVarcharLen)
					default:
						operand := node.Expr
						for i, when := range node.Whens {
							left := operand
							if castMask[i] {
								left = schemaVarcharCast(left, types.MaxVarcharLen)
							}
							when.Cond = tree.NewComparisonExpr(tree.EQUAL, left, when.Cond)
						}
						node.Expr = nil
					}
				}
			}
		case *tree.ComparisonExpr:
			node.Left = walk(node.Left)
			node.Right = walk(node.Right)
			node.Escape = walk(node.Escape)
			switch node.Op {
			case tree.EQUAL, tree.NOT_EQUAL, tree.NULL_SAFE_EQUAL:
				leftRow, lok := unwrapParenExpr(node.Left).(*tree.Tuple)
				rightRow, rok := unwrapParenExpr(node.Right).(*tree.Tuple)
				if lok && rok && len(leftRow.Exprs) == len(rightRow.Exprs) {
					for i := range leftRow.Exprs {
						leftRow.Exprs[i], rightRow.Exprs[i], _ = castPair(leftRow.Exprs[i], rightRow.Exprs[i])
					}
				} else {
					node.Left, node.Right, _ = castPair(node.Left, node.Right)
				}
			case tree.IN, tree.NOT_IN:
				rightTuple, ok := unwrapParenExpr(node.Right).(*tree.Tuple)
				if !ok || len(rightTuple.Exprs) == 0 {
					return node
				}
				if leftRow, ok := unwrapParenExpr(node.Left).(*tree.Tuple); ok && len(leftRow.Exprs) > 0 {
					leftTypes := make([]types.T, len(leftRow.Exprs))
					leftOK := make([]bool, len(leftRow.Exprs))
					for j, item := range leftRow.Exprs {
						leftTypes[j], leftOK[j] = typeOf(item)
					}
					type pairCast struct{ left, right bool }
					rows := make([]*tree.Tuple, 0, len(rightTuple.Exprs))
					casts := make([][]pairCast, 0, len(rightTuple.Exprs))
					needsExpand := false
					for _, item := range rightTuple.Exprs {
						candidate, ok := unwrapParenExpr(item).(*tree.Tuple)
						if !ok || len(candidate.Exprs) != len(leftRow.Exprs) {
							return node
						}
						rows = append(rows, candidate)
						rowCasts := make([]pairCast, len(leftRow.Exprs))
						for j := range leftRow.Exprs {
							rt, rok := typeOf(candidate.Exprs[j])
							cl, cr := pairNeedsCast(leftTypes[j], leftOK[j], rt, rok)
							rowCasts[j] = pairCast{cl, cr}
							needsExpand = needsExpand || cl || cr
						}
						casts = append(casts, rowCasts)
					}
					if !needsExpand {
						return node
					}
					candidates := make([]tree.Expr, 0, len(rows))
					for rIdx, row := range rows {
						eqs := make([]tree.Expr, len(leftRow.Exprs))
						for j := range leftRow.Exprs {
							l, r, _ := applyPairCast(leftRow.Exprs[j], row.Exprs[j], casts[rIdx][j].left, casts[rIdx][j].right)
							eqs[j] = tree.NewComparisonExpr(tree.EQUAL, l, r)
						}
						candidates = append(candidates, combineASTExprsBalanced("and", eqs))
					}
					combined := combineASTExprsBalanced("or", candidates)
					if node.Op == tree.NOT_IN {
						combined = tree.NewNotExpr(tree.NewParentExpr(combined))
					}
					return tree.NewParentExpr(combined)
				}
				leftType, lok := typeOf(node.Left)
				if !lok {
					return node
				}
				type pairCast struct{ left, right bool }
				itemCasts := make([]pairCast, len(rightTuple.Exprs))
				needsExpand := false
				for i, item := range rightTuple.Exprs {
					rt, rok := typeOf(item)
					cl, cr := pairNeedsCast(leftType, true, rt, rok)
					itemCasts[i] = pairCast{cl, cr}
					needsExpand = needsExpand || cl || cr
				}
				if !needsExpand {
					return node
				}
				cmpOp, joinOp := tree.EQUAL, "or"
				if node.Op == tree.NOT_IN {
					cmpOp, joinOp = tree.NOT_EQUAL, "and"
				}
				items := make([]tree.Expr, len(rightTuple.Exprs))
				for i, item := range rightTuple.Exprs {
					l, r, _ := applyPairCast(node.Left, item, itemCasts[i].left, itemCasts[i].right)
					items[i] = tree.NewComparisonExpr(cmpOp, l, r)
				}
				return tree.NewParentExpr(combineASTExprsBalanced(joinOp, items))
			}
		}
		return expr
	}
	return walk(ast)
}

func (r schemaExprRecovery) rewriteInterval(ast tree.Expr, amount *Expr) {
	if node, ok := ast.(*tree.FuncExpr); ok && node.FuncName != nil && node.FuncName.Compare() == "interval" && len(node.Exprs) == 2 {
		node.Exprs[0] = r.rewrite(node.Exprs[0], amount)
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
			// NOT IN uses != internally. Parsing the equivalent scalar
			// comparison produces <> with the same function and overload ID.
			if fn := node.GetF().GetFunc(); fn.GetObjName() == "!=" {
				fn.ObjName = "<>"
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
	return err == nil && proto.Equal(normalize(expected), normalize(actual))
}

// inheritGeneratedColumn translates the bound expression into the CREATE
// skeleton's positions and retains legacy comparison spellings for archives.
func inheritGeneratedColumn(ctx context.Context, source tree.InheritedSchemaExpr, target []*ColDef) (*plan.GeneratedCol, error) {
	col := source.ResultColumn
	if col.GetGeneratedCol() == nil {
		return nil, nil
	}
	gen := DeepCopyGeneratedCol(col.GeneratedCol)
	if !hasLegacyGeneratedComparison(gen.OriginString) {
		gen.OriginString, _ = generatedColumnOrigin(ctx, col, source.Columns)
	}
	positions := make(map[string]int32, len(target))
	for pos, col := range target {
		positions[col.Name] = int32(pos)
	}
	if err := visitGeneratedColumnRefs(gen.Expr, func(ref *plan.ColRef, _ *Expr) error {
		if ref.RelPos != 0 || ref.ColPos < 0 || int(ref.ColPos) >= len(source.Columns) {
			return moerr.NewInternalError(ctx, "invalid generated column reference")
		}
		pos, ok := positions[source.Columns[ref.ColPos].Name]
		if !ok {
			return moerr.NewInternalErrorf(ctx, "missing inherited generated column dependency %s", source.Columns[ref.ColPos].Name)
		}
		ref.ColPos = pos
		return nil
	}); err != nil {
		return nil, err
	}
	return gen, nil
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
	return visitPlanExprTree(expr, func(node *Expr) error {
		if ref := node.GetCol(); ref != nil {
			return visit(ref, node)
		}
		return nil
	})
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
