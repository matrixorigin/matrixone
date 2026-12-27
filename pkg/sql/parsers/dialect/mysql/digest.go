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

package mysql

import (
	"context"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// Digest-only roles use negative IDs, distinct from scanner tokens.
const (
	digestNumericSign = -iota - 1
	digestOrdinal
	digestInList
	digestRow
	digestHintPrefix
	digestUserHost
	digestDelimiter
	digestKeyword
)

type digestRolesKey struct{}

type digestToken struct {
	id   int
	text string
}

// Only a digest parse allocates these annotations. Token positions are end
// offsets (yySymType.pos). Expression identity distinguishes a typed literal
// such as DATE '2022-01-01' from a DATE(...) call with the same AST shape.
type digestRoles struct {
	tokens   map[int]digestRole
	literals map[tree.Expr]digestLiteralKind
	integers map[tree.Expr]int // source positions of potential positional references
}

type digestRole struct {
	id      int
	listEnd int // end of the closing parenthesis for a complete literal list
	width   int // number of columns in a literal row
}

type digestLiteralKind uint8

const (
	digestNonLiteral digestLiteralKind = iota
	digestValue
	digestNumber
)

func (l *Lexer) markDigestToken(pos, id int) {
	if l.digestRoles != nil {
		l.digestRoles.tokens[pos] = digestRole{id: id}
	}
}

func (l *Lexer) markDigestNames(positions ...int) {
	if l.digestRoles == nil {
		return
	}
	for _, pos := range positions {
		l.markDigestToken(pos, ID)
	}
}

func (l *Lexer) markDigestLiteral(expr tree.Expr, kind digestLiteralKind) {
	if l.digestRoles == nil {
		return
	}
	if l.digestRoles.literals == nil {
		l.digestRoles.literals = make(map[tree.Expr]digestLiteralKind)
	}
	l.digestRoles.literals[expr] = kind
}

// An integer becomes an ordinal only when the enclosing clause binds it
// to a column. Remember its position until that clause has been reduced.
func (l *Lexer) markDigestInteger(pos int, expr tree.Expr) {
	r := l.digestRoles
	if r == nil {
		return
	}
	if r.integers == nil {
		r.integers = make(map[tree.Expr]int)
	}
	r.integers[expr] = pos
}

// Only query and argument ordering use bare integers as positions. Window,
// ordered-set and DML ordering share the grammar but bind constant expressions.
func (l *Lexer) markDigestOrderBy(orders tree.OrderBy) {
	r := l.digestRoles
	if r == nil {
		return
	}
	for _, order := range orders {
		if pos, ok := r.integers[order.Expr]; ok {
			l.markDigestToken(pos, digestOrdinal)
		}
	}
}

func (l *Lexer) markDigestSelect(pos int, group *tree.GroupByClause) {
	if l.digestRoles == nil {
		return
	}
	l.markDigestToken(pos, digestHintPrefix)
	if group == nil {
		return
	}
	// GroupBinder also accepts parentheses and one unary plus.
	for _, set := range group.GroupByExprsList {
		for _, expr := range set {
			expr = unwrapDigestParens(expr)
			if unary, ok := expr.(*tree.UnaryExpr); ok && unary.Op == tree.UNARY_PLUS {
				expr = unwrapDigestParens(unary.Expr)
			}
			if offset, ok := l.digestRoles.integers[expr]; ok {
				l.markDigestToken(offset, digestOrdinal)
			}
		}
	}
}

func (l *Lexer) markDigestSign(pos int, signed, operand tree.Expr) {
	if l.digestRoles == nil || l.digestRoles.literalKind(operand) != digestNumber {
		return
	}
	l.markDigestToken(pos, digestNumericSign)
	// Record each reduction once, so an outer sign need not walk the chain.
	l.markDigestLiteral(signed, digestNumber)
}

func unwrapDigestParens(expr tree.Expr) tree.Expr {
	for {
		paren, ok := expr.(*tree.ParenExpr)
		if !ok {
			return expr
		}
		expr = paren.Expr
	}
}

func (r *digestRoles) literalKind(expr tree.Expr) digestLiteralKind {
	switch e := unwrapDigestParens(expr).(type) {
	case *tree.UnaryExpr, *tree.FuncExpr:
		return r.literals[e]
	case *tree.NumVal:
		switch e.ValType {
		case tree.P_int64, tree.P_uint64, tree.P_float64, tree.P_decimal, tree.P_hexnum, tree.P_bit:
			return digestNumber
		case tree.P_null, tree.P_char, tree.P_ScoreBinary, tree.P_ScoreBinaryHexnum:
			return digestValue
		}
	}
	return digestNonLiteral
}

func (r *digestRoles) literalRowWidth(exprs tree.Exprs) int {
	for _, expr := range exprs {
		if r.literalKind(expr) == digestNonLiteral {
			return 0
		}
	}
	return len(exprs)
}

// A scalar has width one. Only an IN list can contain literal rows as
// elements. Treating tuples as scalar literals would hide nested row shapes.
func (r *digestRoles) literalInWidth(expr tree.Expr) int {
	expr = unwrapDigestParens(expr)
	if row, ok := expr.(*tree.Tuple); ok {
		return r.literalRowWidth(row.Exprs)
	}
	if r.literalKind(expr) == digestNonLiteral {
		return 0
	}
	return 1
}

func (l *Lexer) markDigestList(open, close int, exprs tree.Exprs, id int) {
	r := l.digestRoles
	if r == nil || len(exprs) == 0 {
		return
	}
	// Collapsing runs within a mixed list would erase the position of
	// intervening expressions. Subqueries never reduce through these rules.
	var width int
	if id == digestInList {
		for i, expr := range exprs {
			n := r.literalInWidth(expr)
			if n == 0 || (i > 0 && n != width) {
				return
			}
			width = n
		}
	} else {
		width = r.literalRowWidth(exprs)
	}
	if width > 0 {
		r.tokens[open] = digestRole{id: id, listEnd: close, width: width}
	}
}

func (role digestRole) listText() string {
	if role.id == digestInList && role.width == 1 {
		return "(...)"
	}
	row := "( ?" + strings.Repeat(" , ?", role.width-1) + " )"
	if role.id == digestInList {
		return "( " + row + " , ... )"
	}
	return row
}

// ComputeStatementDigestText validates one statement and normalizes the source
// tokens using the roles recorded by the same grammar that built the AST.
func ComputeStatementDigestText(ctx context.Context, sql string, sqlMode string, maxDigestLength int) (string, bool, error) {
	roles := &digestRoles{tokens: make(map[int]digestRole)}
	stmts, err := ParseWithSQLMode(context.WithValue(ctx, digestRolesKey{}, roles), sql, 1, sqlMode)
	if err != nil {
		return "", false, err
	}
	defer func() {
		for _, s := range stmts {
			if s != nil {
				s.Free()
			}
		}
	}()
	if len(stmts) != 1 {
		return "", false, moerr.NewParseError(ctx, "digest function requires a single SQL statement")
	}
	if _, empty := stmts[0].(*tree.EmptyStmt); empty {
		return "", false, moerr.NewParseError(ctx, "digest function requires a non-empty SQL statement")
	}

	// Rescan with comments to preserve optimizer hints and original spelling.
	// The parser records only top-level delimiters, including leading empty
	// statements that don't appear in stmts. Only a final delimiter is legal.
	flags := ParseSQLModeFlags(sqlMode)
	scanner := NewScannerWithSQLMode(dialect.MYSQL, sql, flags)
	defer PutScanner(scanner)
	terminated := false
	items := make([]digestToken, 0, 32)
	prev, listEnd := 0, 0
	for {
		var tok int
		var val string
		if prev == '.' {
			tok, val = scanner.ScanWithCommentsAfterDot()
		} else {
			tok, val = scanner.ScanWithComments()
		}
		if tok == 0 {
			break
		}
		if tok == LEX_ERROR {
			return "", false, moerr.NewParseError(ctx, "lexical error in digest function")
		}
		if tok == VALUE_ARG || tok == LIST_ARG {
			return "", false, moerr.NewParseError(ctx, "parameter markers are not supported in digest function")
		}
		if tok == COMMENT {
			if prev == digestHintPrefix && isOptimizerHintComment(val) {
				items = append(items, digestToken{COMMENT, normalizeOptimizerHint(val, flags)})
				prev = COMMENT
			}
			continue
		}
		if terminated {
			return "", false, moerr.NewParseError(ctx, "digest function requires a single SQL statement")
		}
		if scanner.Pos <= listEnd {
			continue
		}
		if role, ok := roles.tokens[scanner.Pos]; ok {
			tok, listEnd = role.id, role.listEnd
			if listEnd != 0 {
				val = role.listText()
			}
		}
		// Even an omitted sign closes the statement's hint position.
		prev = tok
		if tok == digestDelimiter {
			terminated = true
			continue
		}
		if tok == digestNumericSign || maxDigestLength == 0 {
			continue
		}
		items = appendDigestToken(items, tok, val)
	}
	if maxDigestLength == 0 {
		return "", true, nil
	}
	return renderDigestItems(items, maxDigestLength), false, nil
}

func isOptimizerHintComment(comment string) bool {
	return strings.HasPrefix(comment, "/*+") && strings.HasSuffix(comment, "*/")
}

func quoteDigestIdent(ident string) string {
	return "`" + strings.ReplaceAll(ident, "`", "``") + "`"
}

func formatDigestSystemVar(raw string) string {
	lower := strings.ToLower(raw)
	for _, scope := range []string{"global.", "session.", "local.", "persist_only.", "persist."} {
		if strings.HasPrefix(lower, scope) {
			scopeUpper := strings.ToUpper(strings.TrimSuffix(scope, "."))
			rest := raw[len(scope):]
			return "@@" + scopeUpper + " . " + quoteDigestIdent(rest)
		}
	}
	return "@@" + quoteDigestIdent(raw)
}

func normalizeOptimizerHint(comment string, flags SQLModeFlags) string {
	inner := strings.TrimSpace(comment[3 : len(comment)-2])
	if inner == "" {
		return "/*+ */"
	}
	scanner := NewScannerWithSQLMode(dialect.MYSQL, inner, flags)
	defer PutScanner(scanner)

	raw := make([]digestToken, 0, 8)
	for {
		tok, val := scanner.Scan()
		if tok == 0 || tok == LEX_ERROR {
			break
		}
		raw = append(raw, digestToken{id: tok, text: val})
	}
	parts := make([]string, 0, len(raw))
	for i, tok := range raw {
		// Hints bypass the SQL grammar. A sign starts a numeric value
		// only at an argument boundary or after an assignment.
		if (tok.id == '+' || tok.id == '-') && i > 0 && isHintNumericLiteral(raw[i+1:]) {
			switch raw[i-1].id {
			case '(', ',', '=':
				continue
			}
		}
		switch {
		case tok.id == STRING || isHintNumericLiteral(raw[i:]):
			parts = append(parts, "?")
		case tok.id == ID && i+1 < len(raw) && raw[i+1].id == '(':
			parts = append(parts, strings.ToUpper(tok.text))
		case tok.id == ID || tok.id == QUOTE_ID:
			parts = append(parts, quoteDigestIdent(tok.text))
		default:
			if tok.text != "" {
				parts = append(parts, strings.ToUpper(tok.text))
			} else if tok.id > 0 && tok.id < 256 {
				parts = append(parts, string(byte(tok.id)))
			}
		}
	}
	if len(parts) == 0 {
		return "/*+ */"
	}
	return "/*+ " + strings.Join(parts, " ") + " */"
}

func isHintNumericLiteral(tokens []digestToken) bool {
	if len(tokens) == 0 {
		return false
	}
	switch tokens[0].id {
	case INTEGRAL, FLOAT, HEXNUM, BIT_LITERAL:
		return true
	case ID:
		// The scanner returns sizes such as 16M as identifiers.
		if len(tokens) > 1 && tokens[1].id == '(' {
			return false
		}
	default:
		return false
	}
	s := tokens[0].text
	if len(s) < 2 {
		return false
	}
	switch s[len(s)-1] {
	case 'k', 'K', 'm', 'M', 'g', 'G':
	default:
		return false
	}
	for i := 0; i < len(s)-1; i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func appendDigestToken(items []digestToken, id int, text string) []digestToken {
	switch id {
	case INTEGRAL, FLOAT, HEXNUM, BIT_LITERAL, DECIMAL_VALUE, STRING:
		text = "?"
	case ID, QUOTE_ID:
		text = quoteDigestIdent(text)
	case digestRow:
		if n := len(items); n > 0 && items[n-1].id == ROW {
			items = items[:n-1]
			text = "ROW " + text
		}
	case digestOrdinal:
		// The scanner returns f(x).1 as a single FLOAT after the call.
		// Emit the same two tokens as f(x). 1, even at a truncation boundary.
		if digits, ok := strings.CutPrefix(text, "."); ok {
			items = append(items, digestToken{'.', "."})
			text = digits
		}
		text = strings.TrimLeft(text, "0")
		if text == "" {
			text = "0"
		}
	case digestUserHost:
		// Match the two tokens of @'host', including the truncation boundary.
		items = append(items, digestToken{'@', "@"})
		id, text = ID, quoteDigestIdent(text)
	case AT_ID:
		text = "@?"
	case AT_AT_ID:
		text = formatDigestSystemVar(text)
	case AND:
		if text != "&&" {
			text = "AND"
		}
	case OR:
		if text != "||" {
			text = "OR"
		}
	case PIPE_CONCAT:
		text = "||"
	case LE:
		text = "<="
	case GE:
		text = ">="
	case NE:
		text = "!="
	case NULL_SAFE_EQUAL:
		text = "<=>"
	case SHIFT_LEFT:
		text = "<<"
	case SHIFT_RIGHT:
		text = ">>"
	case ARROW:
		text = "->"
	case LONG_ARROW:
		text = "->>"
	case ASSIGNMENT:
		text = ":="
	case TYPECAST:
		text = "::"
	default:
		if text != "" {
			text = strings.ToUpper(text)
		} else if id > 0 && id < 256 {
			text = string(rune(id))
		} else {
			return items
		}
	}
	return append(items, digestToken{id, text})
}

func renderDigestItems(items []digestToken, maxDigestLength int) string {
	var b strings.Builder
	truncated := false
	for i := 0; i < len(items); i++ {
		item := items[i]
		// Collapse a whole VALUES sequence only when all rows have the
		// same literal shape. A computed row must retain its position.
		if item.id == digestRow && (i == 0 || items[i-1].id != ',') {
			last := i
			for last+2 < len(items) && items[last+1].id == ',' && items[last+2] == item {
				last += 2
			}
			if last > i && (last+1 == len(items) || items[last+1].id != ',') {
				item.text += " , ..."
				i = last
			}
		}
		sepLen := 0
		if b.Len() > 0 {
			sepLen = 1
		}
		if maxDigestLength > 0 && b.Len()+sepLen+len(item.text) > maxDigestLength {
			truncated = true
			break
		}
		if sepLen > 0 {
			b.WriteByte(' ')
		}
		b.WriteString(item.text)
	}
	if truncated {
		if b.Len() > 0 {
			b.WriteString(" ...")
		} else {
			b.WriteString("...")
		}
	}
	return b.String()
}
