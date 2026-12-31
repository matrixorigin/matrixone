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
	jsonTextCasts     map[*Expr]bool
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
				return schemaVarcharCast(lit, bound)
			}
			return lit
		}
	}
	if r.jsonTextCasts[bound] {
		cast, ok := unwrapParenExpr(ast).(*tree.CastExpr)
		if !ok || cast.Type.(*tree.T).InternalType.Family != tree.StringFamily {
			return schemaVarcharCast(r.rewrite(ast, bound.GetF().Args[0]), bound)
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
				if r.jsonTextCasts[cmp[0]] || r.jsonTextCasts[cmp[1]] {
					// Only the comparison sees the cast. NULLIF returns the original operand.
					cond := tree.NewComparisonExpr(tree.EQUAL, walk(node.Exprs[0], cmp[0]), walk(node.Exprs[1], cmp[1]))
					null := tree.NewNumVal("", "", false, tree.P_null)
					return tree.NewCaseExpr(nil, []*tree.When{tree.NewWhen(cond, null)}, node.Exprs[0])
				}
				node.Exprs[0], node.Exprs[1] = walk(node.Exprs[0], args[2]), walk(node.Exprs[1], cmp[1])
			}
		case (name == "date_add" || name == "date_sub") && len(node.Exprs) == 2 && len(args) == 3:
			node.Exprs[0] = walk(node.Exprs[0], args[0])
			r.rewriteInterval(node.Exprs[1], args[1])
		default:
			walkList(node.Exprs, args)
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
		if tuple, ok := unwrapParenExpr(node.Right).(*tree.Tuple); ok && len(r.jsonTextCasts) != 0 {
			if recovered := r.rewriteTupleComparison(node, tuple, bound); recovered != nil {
				return recovered
			}
		}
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
			r.rewriteCaseConditions(node, args)
			for i, when := range node.Whens {
				when.Val = walk(when.Val, args[2*i+1])
			}
			node.Else = walk(node.Else, args[len(args)-1])
		}
	}
	return ast
}

func schemaVarcharCast(expr tree.Expr, bound *Expr) tree.Expr {
	target := *tree.TYPE_VARCHAR
	target.InternalType.FamilyString = "varchar"
	target.InternalType.DisplayWith = bound.Typ.Width
	return tree.NewCastExpr(expr, &target)
}

// The binder compares a simple CASE operand independently in each WHEN.
// If only some comparisons used text, a single cast on CASE would change
// the others. Recover the shared operand once and expose those equalities.
func (r schemaExprRecovery) rewriteCaseConditions(node *tree.CaseExpr, args []*Expr) {
	var plain, text *Expr
	for i, when := range node.Whens {
		cond := args[2*i]
		if node.Expr == nil {
			when.Cond = r.rewrite(when.Cond, cond)
			continue
		}
		cmp := cond.GetF().GetArgs()
		if len(cmp) != 2 {
			return
		}
		if r.jsonTextCasts[cmp[0]] {
			text = cmp[0]
		} else if plain == nil {
			plain = cmp[0]
		}
		when.Cond = r.rewrite(when.Cond, cmp[1])
	}
	if text == nil {
		node.Expr = r.rewrite(node.Expr, plain)
		return
	}
	if plain == nil {
		node.Expr = r.rewrite(node.Expr, text)
		return
	}
	operand := r.rewrite(node.Expr, plain)
	for i, when := range node.Whens {
		left := operand
		if bound := args[2*i].GetF().Args[0]; r.jsonTextCasts[bound] {
			left = schemaVarcharCast(left, bound)
		}
		when.Cond = tree.NewComparisonExpr(tree.EQUAL, left, when.Cond)
	}
	node.Expr = nil
}

// The binder lowers (a, ...) < (b, ...) to (suffix AND a = b) OR a < b.
// Recover each pair once from the ordering leaves. Keeping the tuple intact
// lets the binder reproduce both uses of each prefix, including NULL behavior,
// when the caller verifies the complete expression.
func (r schemaExprRecovery) rewriteOrderedRow(left, right tree.Exprs, bound *Expr) {
	if len(left) != len(right) {
		return
	}
	for i := range left {
		pair := bound
		if i+1 < len(left) {
			orExpr := bound.GetF()
			if orExpr.GetFunc().GetObjName() != "or" || len(orExpr.Args) != 2 {
				return
			}
			andExpr := orExpr.Args[0].GetF()
			if andExpr.GetFunc().GetObjName() != "and" || len(andExpr.Args) != 2 {
				return
			}
			pair, bound = orExpr.Args[1], andExpr.Args[0]
		}
		args := pair.GetF().GetArgs()
		if len(args) != 2 {
			return
		}
		left[i] = r.rewrite(left[i], args[0])
		right[i] = r.rewrite(right[i], args[1])
	}
}

func (r schemaExprRecovery) rewriteTupleComparison(node *tree.ComparisonExpr, right *tree.Tuple, bound *Expr) tree.Expr {
	lhs, rhs := tree.Exprs{node.Left}, right.Exprs
	if row, ok := unwrapParenExpr(node.Left).(*tree.Tuple); ok {
		lhs = row.Exprs
		switch node.Op {
		case tree.LESS_THAN, tree.LESS_THAN_EQUAL, tree.GREAT_THAN, tree.GREAT_THAN_EQUAL:
			r.rewriteOrderedRow(lhs, rhs, bound)
			return node
		case tree.IN, tree.NOT_IN:
			// Tuple IN binds one row at a time, in column order.
			rhs = nil
			for _, item := range right.Exprs {
				candidate, ok := unwrapParenExpr(item).(*tree.Tuple)
				if !ok || len(candidate.Exprs) != len(lhs) {
					return nil
				}
				rhs = append(rhs, candidate.Exprs...)
			}
		}
	} else if node.Op != tree.IN && node.Op != tree.NOT_IN {
		return nil
	}
	if len(lhs) == 0 {
		return nil
	}
	// Row equality and IN bind in input order. Recreate the grouping and
	// cast each operand where it was used. Casting the IN probe instead
	// could let the binder pack a different list.
	var i int
	var changed bool
	var expand func(*Expr) tree.Expr
	expand = func(expr *Expr) tree.Expr {
		fn := expr.GetF()
		op, args := fn.GetFunc().GetObjName(), fn.GetArgs()
		if op == "not" && len(args) == 1 {
			if child := expand(args[0]); child != nil {
				return tree.NewNotExpr(tree.NewParentExpr(child))
			}
			return nil
		}
		if len(args) != 2 {
			return nil
		}
		if op == "and" || op == "or" {
			a, b := expand(args[0]), expand(args[1])
			if a == nil || b == nil {
				return nil
			}
			if op == "and" {
				return tree.NewAndExpr(a, b)
			}
			return tree.NewOrExpr(a, b)
		}
		if i >= len(rhs) {
			return nil
		}
		a, b := lhs[i%len(lhs)], rhs[i]
		i++
		var cmp tree.ComparisonOp
		switch op {
		case "=":
			cmp = tree.EQUAL
		case "!=", "<>":
			cmp = tree.NOT_EQUAL
		case "<=>":
			cmp = tree.NULL_SAFE_EQUAL
		default:
			return nil
		}
		changed = changed || r.jsonTextCasts[args[0]] || r.jsonTextCasts[args[1]]
		return tree.NewComparisonExpr(cmp, r.rewrite(a, args[0]), r.rewrite(b, args[1]))
	}
	if ast := expand(bound); changed && ast != nil && i == len(rhs) {
		return tree.NewParentExpr(ast)
	}
	return nil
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
