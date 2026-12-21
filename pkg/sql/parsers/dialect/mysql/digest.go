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

type digestTokenKind uint8

type digestParenKind uint8

const (
	digestParenOther digestParenKind = iota
	digestParenInList
	digestParenValuesTuple
)

const (
	digestTokKeyword digestTokenKind = iota + 1
	digestTokIdent
	digestTokValue
	digestTokValueList
	digestTokInList
	digestTokRowSingle
	digestTokRowSingleList
	digestTokRowMulti
	digestTokRowMultiList
	digestTokPunct
	digestTokHint
)

type digestItem struct {
	kind digestTokenKind
	text string
}

type digestToken struct {
	id   int
	text string
}

// ComputeStatementDigestText validates sql as a single legal SQL statement under
// sqlMode using MatrixOne's parser and scanner, normalizes its token stream in
// MySQL digest style, and truncates to maxDigestLength (returning isNull=true
// when maxDigestLength == 0).
func ComputeStatementDigestText(ctx context.Context, sql string, sqlMode string, maxDigestLength int) (string, bool, error) {
	stmts, err := ParseWithSQLMode(ctx, sql, 1, sqlMode)
	defer func() {
		for _, s := range stmts {
			if s != nil {
				s.Free()
			}
		}
	}()
	if err != nil {
		return "", false, err
	}
	if len(stmts) != 1 {
		return "", false, moerr.NewParseError(ctx, "digest function requires a single SQL statement")
	}
	if _, isEmpty := stmts[0].(*tree.EmptyStmt); isEmpty {
		return "", false, moerr.NewParseError(ctx, "digest function requires a non-empty SQL statement")
	}

	flags := ParseSQLModeFlags(sqlMode)
	scanner := NewScannerWithSQLMode(dialect.MYSQL, sql, flags)
	defer PutScanner(scanner)

	rawTokens := make([]digestToken, 0, 32)
	prevNonCommentTok := 0
	hintSlotOpen := false
	for {
		var tok int
		var val string
		if prevNonCommentTok == '.' {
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
			if hintSlotOpen && isOptimizerHintComment(val) {
				rawTokens = append(rawTokens, digestToken{id: COMMENT, text: val})
				prevNonCommentTok = COMMENT
			}
			hintSlotOpen = false
			continue
		}
		rawTokens = append(rawTokens, digestToken{id: tok, text: val})
		prevNonCommentTok = tok
		hintSlotOpen = isOptimizerHintPrefixToken(tok)
	}

	// Strip a single trailing semicolon; reject empty or multi-semicolon inputs.
	if len(rawTokens) > 0 && rawTokens[len(rawTokens)-1].id == ';' {
		rawTokens = rawTokens[:len(rawTokens)-1]
	}
	if len(rawTokens) == 0 {
		return "", false, moerr.NewParseError(ctx, "digest function requires a non-empty SQL statement")
	}
	for _, tok := range rawTokens {
		if tok.id == ';' {
			return "", false, moerr.NewParseError(ctx, "digest function requires a single SQL statement")
		}
	}

	if maxDigestLength == 0 {
		return "", true, nil
	}

	items := normalizeDigestTokens(rawTokens, flags)
	return renderDigestItems(items, maxDigestLength), false, nil
}

func isOptimizerHintComment(comment string) bool {
	return strings.HasPrefix(comment, "/*+") && strings.HasSuffix(comment, "*/")
}

func isOptimizerHintPrefixToken(tok int) bool {
	switch tok {
	case SELECT, UPDATE, INSERT, REPLACE, DELETE:
		return true
	default:
		return false
	}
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

func isUnarySignPrefixToken(tok int) bool {
	switch tok {
	case 0, '(', ',', '+', '-', '*', '/', '%', '=', '<', '>', '!',
		LE, GE, NE, NULL_SAFE_EQUAL, SHIFT_LEFT, SHIFT_RIGHT,
		'&', '|', '^', '~', PIPE_CONCAT, ASSIGNMENT,
		AND, OR, XOR, NOT,
		SELECT, ALL, DISTINCT, DISTINCTROW,
		HIGH_PRIORITY, STRAIGHT_JOIN,
		SQL_SMALL_RESULT, SQL_BIG_RESULT, SQL_BUFFER_RESULT,
		SQL_CALC_FOUND_ROWS, SQL_NO_CACHE,
		WHERE, HAVING, ON, SET, VALUES, VALUE,
		CASE, WHEN, THEN, ELSE, BETWEEN, LIKE, ILIKE, REGEXP,
		DIV, MOD, INTERVAL, DEFAULT, BY:
		return true
	default:
		return false
	}
}

func isSyntacticNullContext(prevPrevLogicTok, prevLogicTok int, inDDLClause bool, parenDepth, ddlExprStartDepth int) bool {
	if prevLogicTok == IS || (prevPrevLogicTok == IS && prevLogicTok == NOT) {
		return true
	}
	if prevLogicTok == SET && (prevPrevLogicTok == DELETE || prevPrevLogicTok == UPDATE) {
		return true
	}
	if inDDLClause && ddlExprStartDepth == 0 && parenDepth <= 1 &&
		prevLogicTok != DEFAULT &&
		prevLogicTok != '=' &&
		prevLogicTok != '(' &&
		prevLogicTok != ',' {
		return true
	}
	return false
}

func isDDLExprParenPrefix(tok int) bool {
	switch tok {
	case DEFAULT, CHECK, AS:
		return true
	default:
		return false
	}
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
		switch tok.id {
		case INTEGRAL, FLOAT, HEXNUM, BIT_LITERAL, STRING:
			parts = append(parts, "?")
		case ID:
			if i+1 < len(raw) && raw[i+1].id == '(' {
				parts = append(parts, strings.ToUpper(tok.text))
			} else if isHintSuffixedNumericLiteral(tok.text) {
				parts = append(parts, "?")
			} else {
				parts = append(parts, quoteDigestIdent(tok.text))
			}
		case QUOTE_ID:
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

func isHintSuffixedNumericLiteral(s string) bool {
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

func isDigestValuesRowKind(k digestTokenKind) bool {
	return k == digestTokRowSingle || k == digestTokRowSingleList ||
		k == digestTokRowMulti || k == digestTokRowMultiList
}

func nextNonCommentTokenID(raw []digestToken, start int) int {
	for i := start; i < len(raw); i++ {
		if raw[i].id != COMMENT {
			return raw[i].id
		}
	}
	return 0
}

func isSelectListTerminator(tok int) bool {
	switch tok {
	case FROM, WHERE, GROUP, HAVING, WINDOW, ORDER, LIMIT, INTO,
		UNION, INTERSECT, MINUS, EXCEPT, FOR, LOCK:
		return true
	default:
		return false
	}
}

func isSelectAliasExprEnd(tok int) bool {
	switch tok {
	case ID, QUOTE_ID, INTEGRAL, FLOAT, HEXNUM, BIT_LITERAL,
		NULL, TRUE, FALSE, END, ')', AT_ID, AT_AT_ID:
		return true
	default:
		return false
	}
}

func isSelectItemEnd(tok int) bool {
	if tok == 0 || tok == ',' || tok == ')' || tok == ';' {
		return true
	}
	return isSelectListTerminator(tok)
}

func appendReducedDigestItem(items []digestItem, item digestItem, allowListCollapse bool) []digestItem {
	// Collapse adjacent generic values only inside IN (...) and VALUES (...) lists.
	if allowListCollapse && item.kind == digestTokValue && len(items) >= 2 && items[len(items)-1].text == "," {
		prev := items[len(items)-2].kind
		if prev == digestTokValue {
			items[len(items)-2] = digestItem{kind: digestTokValueList, text: "? , ..."}
			return items[:len(items)-1]
		}
		if prev == digestTokValueList {
			return items[:len(items)-1]
		}
	}

	// Collapse parenthesized value lists:
	//   IN (?) / IN (?, ...) -> IN (...)
	//   VALUES (?) / VALUES (?, ...) repeated tuples -> (...) , ...
	if allowListCollapse && item.kind == digestTokPunct && item.text == ")" && len(items) >= 2 && items[len(items)-2].text == "(" {
		inner := items[len(items)-1].kind
		if inner == digestTokValue || inner == digestTokValueList {
			// Check for `IN (...)`
			if len(items) >= 3 && items[len(items)-3].kind == digestTokKeyword && items[len(items)-3].text == "IN" {
				items = items[:len(items)-2]
				return append(items, digestItem{kind: digestTokInList, text: "(...)"})
			}

			// Row tuple inside VALUES or tuple list
			isValuesTuple := false
			if len(items) >= 3 {
				before := items[len(items)-3]
				if before.kind == digestTokKeyword && (before.text == "VALUES" || before.text == "VALUE") {
					isValuesTuple = true
				} else if before.text == "," && len(items) >= 4 && isDigestValuesRowKind(items[len(items)-4].kind) {
					isValuesTuple = true
				}
			}

			if isValuesTuple {
				items = items[:len(items)-2]
				rowKind := digestTokRowSingle
				rowText := "( ? )"
				if inner == digestTokValueList {
					rowKind = digestTokRowMulti
					rowText = "( ? , ... )"
				}
				if len(items) >= 2 && items[len(items)-1].text == "," {
					prevRow := items[len(items)-2].kind
					if rowKind == digestTokRowSingle && (prevRow == digestTokRowSingle || prevRow == digestTokRowSingleList) {
						items[len(items)-2] = digestItem{kind: digestTokRowSingleList, text: "( ? ) , ..."}
						return items[:len(items)-1]
					}
					if rowKind == digestTokRowMulti && (prevRow == digestTokRowMulti || prevRow == digestTokRowMultiList) {
						items[len(items)-2] = digestItem{kind: digestTokRowMultiList, text: "( ? , ... ) , ..."}
						return items[:len(items)-1]
					}
				}
				return append(items, digestItem{kind: rowKind, text: rowText})
			}
		}
	}

	return append(items, item)
}

func normalizeDigestTokens(raw []digestToken, flags SQLModeFlags) []digestItem {
	items := make([]digestItem, 0, len(raw))
	prevLogicTok := 0
	prevPrevLogicTok := 0
	unaryRun := 0
	parenStack := make([]digestParenKind, 0, 8)
	selectListStack := []bool{false}
	ddlExprStartDepth := 0
	inDDLClause := len(raw) > 0 && (raw[0].id == CREATE || raw[0].id == ALTER)

	allowListCollapse := func() bool {
		return len(parenStack) > 0 && parenStack[len(parenStack)-1] != digestParenOther
	}

	for i, tok := range raw {
		logicalTokID := tok.id
		switch tok.id {
		case COMMENT:
			if isOptimizerHintComment(tok.text) {
				items = append(items, digestItem{kind: digestTokHint, text: normalizeOptimizerHint(tok.text, flags)})
			}
			continue

		case '+', '-':
			isUnary := unaryRun > 0 || isUnarySignPrefixToken(prevLogicTok)
			items = append(items, digestItem{kind: digestTokPunct, text: string(byte(tok.id))})
			if isUnary {
				unaryRun++
			} else {
				unaryRun = 0
			}

		case INTEGRAL, FLOAT, HEXNUM, BIT_LITERAL:
			if unaryRun > 0 && len(items) >= unaryRun {
				items = items[:len(items)-unaryRun]
				unaryRun = 0
			}
			items = appendReducedDigestItem(items, digestItem{kind: digestTokValue, text: "?"}, allowListCollapse())

		case STRING:
			unaryRun = 0
			isQuotedAlias := prevLogicTok == AS ||
				(selectListStack[len(selectListStack)-1] &&
					isSelectAliasExprEnd(prevLogicTok) &&
					isSelectItemEnd(nextNonCommentTokenID(raw, i+1)))
			if isQuotedAlias {
				items = append(items, digestItem{kind: digestTokIdent, text: quoteDigestIdent(tok.text)})
				logicalTokID = ID
			} else {
				items = appendReducedDigestItem(items, digestItem{kind: digestTokValue, text: "?"}, allowListCollapse())
			}

		case VALUE_ARG, LIST_ARG:
			unaryRun = 0
			items = appendReducedDigestItem(items, digestItem{kind: digestTokValue, text: "?"}, allowListCollapse())

		case NULL:
			unaryRun = 0
			if isSyntacticNullContext(prevPrevLogicTok, prevLogicTok, inDDLClause, len(parenStack), ddlExprStartDepth) {
				items = append(items, digestItem{kind: digestTokKeyword, text: "NULL"})
			} else {
				items = appendReducedDigestItem(items, digestItem{kind: digestTokValue, text: "?"}, allowListCollapse())
			}

		case TRUE:
			unaryRun = 0
			items = append(items, digestItem{kind: digestTokKeyword, text: "TRUE"})

		case FALSE:
			unaryRun = 0
			items = append(items, digestItem{kind: digestTokKeyword, text: "FALSE"})

		case ID, QUOTE_ID:
			unaryRun = 0
			items = append(items, digestItem{kind: digestTokIdent, text: quoteDigestIdent(tok.text)})

		case AT_ID:
			unaryRun = 0
			items = append(items, digestItem{kind: digestTokValue, text: "@?"})

		case AT_AT_ID:
			unaryRun = 0
			items = append(items, digestItem{kind: digestTokIdent, text: formatDigestSystemVar(tok.text)})

		case AND:
			unaryRun = 0
			if tok.text == "&&" {
				items = append(items, digestItem{kind: digestTokPunct, text: "&&"})
			} else {
				items = append(items, digestItem{kind: digestTokKeyword, text: "AND"})
			}

		case OR:
			unaryRun = 0
			if tok.text == "||" {
				items = append(items, digestItem{kind: digestTokPunct, text: "||"})
			} else {
				items = append(items, digestItem{kind: digestTokKeyword, text: "OR"})
			}

		case PIPE_CONCAT:
			unaryRun = 0
			items = append(items, digestItem{kind: digestTokPunct, text: "||"})
		case LE:
			unaryRun = 0
			items = append(items, digestItem{kind: digestTokPunct, text: "<="})
		case GE:
			unaryRun = 0
			items = append(items, digestItem{kind: digestTokPunct, text: ">="})
		case NE:
			unaryRun = 0
			items = append(items, digestItem{kind: digestTokPunct, text: "!="})
		case NULL_SAFE_EQUAL:
			unaryRun = 0
			items = append(items, digestItem{kind: digestTokPunct, text: "<=>"})
		case SHIFT_LEFT:
			unaryRun = 0
			items = append(items, digestItem{kind: digestTokPunct, text: "<<"})
		case SHIFT_RIGHT:
			unaryRun = 0
			items = append(items, digestItem{kind: digestTokPunct, text: ">>"})
		case ARROW:
			unaryRun = 0
			items = append(items, digestItem{kind: digestTokPunct, text: "->"})
		case LONG_ARROW:
			unaryRun = 0
			items = append(items, digestItem{kind: digestTokPunct, text: "->>"})
		case ASSIGNMENT:
			unaryRun = 0
			items = append(items, digestItem{kind: digestTokPunct, text: ":="})
		case TYPECAST:
			unaryRun = 0
			items = append(items, digestItem{kind: digestTokPunct, text: "::"})

		default:
			unaryRun = 0
			if tok.id == ')' {
				items = appendReducedDigestItem(items, digestItem{kind: digestTokPunct, text: ")"}, allowListCollapse())
			} else if tok.text != "" {
				items = append(items, digestItem{kind: digestTokKeyword, text: strings.ToUpper(tok.text)})
			} else if tok.id > 0 && tok.id < 256 {
				items = append(items, digestItem{kind: digestTokPunct, text: string(byte(tok.id))})
			}
		}

		if tok.id == SELECT {
			selectListStack[len(selectListStack)-1] = true
		} else if isSelectListTerminator(tok.id) {
			selectListStack[len(selectListStack)-1] = false
		}

		if tok.id == '(' {
			kind := digestParenOther
			if prevLogicTok == IN {
				nextTok := nextNonCommentTokenID(raw, i+1)
				if nextTok != SELECT && nextTok != WITH && nextTok != '(' && nextTok != TABLE {
					kind = digestParenInList
				}
			} else if prevLogicTok == VALUES || prevLogicTok == VALUE {
				kind = digestParenValuesTuple
			} else if prevLogicTok == ',' && len(items) >= 3 && isDigestValuesRowKind(items[len(items)-3].kind) {
				// items ends with: [..., rowTuple, ",", "("]
				kind = digestParenValuesTuple
			}
			parenStack = append(parenStack, kind)
			selectListStack = append(selectListStack, false)
			if inDDLClause && ddlExprStartDepth == 0 && isDDLExprParenPrefix(prevLogicTok) {
				ddlExprStartDepth = len(parenStack)
			}
		} else if tok.id == ')' && len(parenStack) > 0 {
			parenStack = parenStack[:len(parenStack)-1]
			if len(selectListStack) > 1 {
				selectListStack = selectListStack[:len(selectListStack)-1]
			}
			if ddlExprStartDepth > 0 && len(parenStack) < ddlExprStartDepth {
				ddlExprStartDepth = 0
			}
		}
		prevPrevLogicTok = prevLogicTok
		prevLogicTok = logicalTokID
	}

	return items
}

func renderDigestItems(items []digestItem, maxDigestLength int) string {
	var b strings.Builder
	truncated := false
	for i, item := range items {
		sepLen := 0
		if i > 0 {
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
