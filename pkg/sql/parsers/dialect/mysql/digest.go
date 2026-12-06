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
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"strings"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

type digestToken struct {
	id      int
	text    string
	rawText string
}

func prepareDigestTokens(ctx context.Context, sql string, sqlMode string, maxDigestLength int) ([]digestToken, bool, error) {
	stmts, err := ParseWithSQLMode(ctx, sql, 1, sqlMode)
	defer func() {
		for _, s := range stmts {
			if s != nil {
				s.Free()
			}
		}
	}()
	if err != nil {
		return nil, false, err
	}
	if len(stmts) != 1 {
		return nil, false, moerr.NewParseError(ctx, "digest function requires a single SQL statement")
	}
	if _, isEmpty := stmts[0].(*tree.EmptyStmt); isEmpty {
		return nil, false, moerr.NewParseError(ctx, "digest function requires a non-empty SQL statement")
	}

	flags := ParseSQLModeFlags(sqlMode)
	scanner := NewScannerWithSQLMode(dialect.MYSQL, sql, flags)
	defer PutScanner(scanner)

	rawTokens := make([]digestToken, 0, 32)
	prevNonCommentTok := 0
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
			return nil, false, moerr.NewParseError(ctx, "lexical error in digest function")
		}
		if tok == VALUE_ARG || tok == LIST_ARG {
			return nil, false, moerr.NewParseError(ctx, "parameter markers are not supported in digest function")
		}
		if tok == COMMENT {
			if isOptimizerHintComment(val) {
				rawTokens = append(rawTokens, digestToken{id: COMMENT, text: val})
				prevNonCommentTok = COMMENT
			}
			continue
		}
		rawTokens = append(rawTokens, digestToken{id: tok, text: val})
		prevNonCommentTok = tok
	}

	// Strip a single trailing semicolon; reject empty or multi-semicolon inputs.
	if len(rawTokens) > 0 && rawTokens[len(rawTokens)-1].id == ';' {
		rawTokens = rawTokens[:len(rawTokens)-1]
	}
	if len(rawTokens) == 0 {
		return nil, false, moerr.NewParseError(ctx, "digest function requires a non-empty SQL statement")
	}
	for _, tok := range rawTokens {
		if tok.id == ';' {
			return nil, false, moerr.NewParseError(ctx, "digest function requires a single SQL statement")
		}
	}

	if maxDigestLength == 0 {
		return nil, true, nil
	}

	norm := normalizeDigestTokens(rawTokens, flags)
	norm = collapseDigestLists(norm)
	return norm, false, nil
}

// ComputeStatementDigestText validates sql as a single legal SQL statement under
// sqlMode, normalizes its token stream according to MySQL 8.4 statement digest
// rules, and truncates to maxDigestLength (returning isNull=true when
// maxDigestLength == 0).
func ComputeStatementDigestText(ctx context.Context, sql string, sqlMode string, maxDigestLength int) (string, bool, error) {
	norm, isNull, err := prepareDigestTokens(ctx, sql, sqlMode, maxDigestLength)
	if err != nil || isNull {
		return "", isNull, err
	}

	var sb strings.Builder
	for i, tok := range norm {
		if i > 0 {
			sb.WriteByte(' ')
		}
		sb.WriteString(tok.text)
	}
	digestText := sb.String()
	if maxDigestLength > 0 && len(digestText) > maxDigestLength {
		digestText = truncateDigestText(digestText, maxDigestLength)
	}
	return digestText, false, nil
}

// ComputeStatementDigest computes the lowercase 64-char SHA-256 hex digest of
// the binary normalized token array (MySQL 8.4 sql_digest_storage::m_token_array).
func ComputeStatementDigest(ctx context.Context, sql string, sqlMode string, maxDigestLength int) (string, bool, error) {
	norm, isNull, err := prepareDigestTokens(ctx, sql, sqlMode, maxDigestLength)
	if err != nil || isNull {
		return "", isNull, err
	}
	tokenArray := buildDigestTokenArray(norm, maxDigestLength)
	sum := sha256.Sum256(tokenArray)
	return hex.EncodeToString(sum[:]), false, nil
}

func appendDigestUint16(buf []byte, v uint16, maxDigestLength int) ([]byte, bool) {
	if maxDigestLength > 0 && len(buf)+2 > maxDigestLength {
		return buf, false
	}
	return binary.LittleEndian.AppendUint16(buf, v), true
}

func appendDigestIdent(buf []byte, tokID uint16, ident string, maxDigestLength int) ([]byte, bool) {
	if maxDigestLength > 0 && len(buf)+4+len(ident) > maxDigestLength {
		if len(buf)+4 >= maxDigestLength {
			return buf, false
		}
		ident = ident[:maxDigestLength-len(buf)-4]
		buf = binary.LittleEndian.AppendUint16(buf, tokID)
		buf = binary.LittleEndian.AppendUint16(buf, uint16(len(ident)))
		buf = append(buf, ident...)
		return buf, false
	}
	buf = binary.LittleEndian.AppendUint16(buf, tokID)
	buf = binary.LittleEndian.AppendUint16(buf, uint16(len(ident)))
	buf = append(buf, ident...)
	return buf, true
}

func mapDigestTokenID(tok digestToken) uint16 {
	switch tok.id {
	case VALUE_ARG:
		return mysqlDigestTokGenericValue
	case NULL:
		return mysqlTokNULL_SYM
	case TRUE:
		return mysqlTokTRUE_SYM
	case FALSE:
		return mysqlTokFALSE_SYM
	case AND:
		if tok.text == "&&" {
			return mysqlTokAND_AND_SYM
		}
		return mysqlDigestKeywordTokens["AND"]
	case OR:
		if tok.text == "||" {
			return mysqlTokOR2
		}
		return mysqlDigestKeywordTokens["OR"]
	case PIPE_CONCAT:
		return mysqlTokOR_OR_SYM
	case LE:
		return mysqlTokLE
	case GE:
		return mysqlTokGE
	case NE:
		return mysqlTokNE
	case NULL_SAFE_EQUAL:
		return mysqlTokEQUAL_SYM
	case SHIFT_LEFT:
		return mysqlTokSHIFT_LEFT
	case SHIFT_RIGHT:
		return mysqlTokSHIFT_RIGHT
	case ARROW:
		return mysqlTokJSON_SEPARATOR
	case LONG_ARROW:
		return mysqlTokJSON_UNQUOTED_SEPARATOR
	case ASSIGNMENT:
		return mysqlTokSET_VAR
	case '!':
		return mysqlTokNOT2
	}

	if tok.text != "" {
		if id, ok := mysqlDigestKeywordTokens[tok.text]; ok {
			return id
		}
	}
	if tok.id > 0 && tok.id < 256 {
		return uint16(tok.id)
	}
	return 0x8000 | uint16(tok.id)
}

func buildDigestTokenArray(tokens []digestToken, maxDigestLength int) []byte {
	buf := make([]byte, 0, len(tokens)*4)
	var ok bool
	for i := 0; i < len(tokens); i++ {
		tok := tokens[i]
		switch tok.id {
		case VALUE_ARG:
			if i+1 < len(tokens) && tokens[i+1].id == COMMENT && tokens[i+1].text == "/* , ... */" {
				buf, ok = appendDigestUint16(buf, mysqlDigestTokGenericValueList, maxDigestLength)
				i++
			} else {
				buf, ok = appendDigestUint16(buf, mysqlDigestTokGenericValue, maxDigestLength)
			}
		case VALUES, VALUE:
			buf, ok = appendDigestUint16(buf, mapDigestTokenID(tok), maxDigestLength)
			if ok && i+1 < len(tokens) && tokens[i+1].id == '(' && isValuesClausePosition(tokens, i) {
				if endParen, matched := matchBalancedParens(tokens, i+1); matched &&
					endParen+1 < len(tokens) &&
					tokens[endParen+1].id == COMMENT &&
					tokens[endParen+1].text == "/* , ... */" {
					// In MySQL 8.4 sql_digest.cc, TOK_ROW_SINGLE_VALUE_LIST (1103) and
					// TOK_ROW_MULTIPLE_VALUE_LIST (1105) replace the entire collapsed
					// row tuple(s), rather than being appended after "( ... )".
					rowTok := mysqlDigestTokRowMultipleValueList
					if endParen == i+3 {
						rowTok = mysqlDigestTokRowSingleValueList
					}
					buf, ok = appendDigestUint16(buf, rowTok, maxDigestLength)
					i = endParen + 1
				}
			}
		case ID:
			buf, ok = appendDigestIdent(buf, mysqlDigestTokIdent, tok.rawText, maxDigestLength)
		case AT_AT_ID:
			buf, ok = appendDigestUint16(buf, uint16('@'), maxDigestLength)
			if ok {
				buf, ok = appendDigestUint16(buf, uint16('@'), maxDigestLength)
			}
		case COMMENT:
			if isOptimizerHintComment(tok.text) {
				buf, ok = appendDigestUint16(buf, mysqlDigestTokHintCommentOpen, maxDigestLength)
				if ok {
					inner := strings.TrimSpace(strings.TrimSuffix(strings.TrimPrefix(tok.text, "/*+"), "*/"))
					if inner != "" {
						buf, ok = appendDigestIdent(buf, mysqlDigestTokIdent, inner, maxDigestLength)
					}
				}
				if ok {
					buf, ok = appendDigestUint16(buf, mysqlDigestTokHintCommentClose, maxDigestLength)
				}
			}
		default:
			buf, ok = appendDigestUint16(buf, mapDigestTokenID(tok), maxDigestLength)
		}
		if !ok {
			break
		}
	}
	return buf
}

func isOptimizerHintComment(comment string) bool {
	return strings.HasPrefix(comment, "/*+") && strings.HasSuffix(comment, "*/")
}

func truncateDigestText(s string, maxLen int) string {
	if len(s) <= maxLen {
		return s
	}
	if maxLen <= 0 {
		return ""
	}
	if maxLen <= 3 {
		limit := maxLen
		for limit > 0 && !utf8.RuneStart(s[limit]) {
			limit--
		}
		return s[:limit]
	}
	limit := maxLen - 3
	// Back up to a valid UTF-8 rune boundary.
	for limit > 0 && !utf8.RuneStart(s[limit]) {
		limit--
	}
	return s[:limit] + "..."
}

func quoteDigestIdent(ident string) string {
	return "`" + strings.ReplaceAll(ident, "`", "``") + "`"
}

func isUnarySignPrefixToken(tok int) bool {
	switch tok {
	case 0, '(', ',', '+', '-', '*', '/', '%', '=', NE, LE, GE, NULL_SAFE_EQUAL,
		'<', '>', SHIFT_LEFT, SHIFT_RIGHT, '&', '|', '^', '~', '!',
		ASSIGNMENT, AND, OR, XOR, NOT, PIPE_CONCAT,
		SELECT, WHERE, HAVING, ON, SET, VALUES, VALUE,
		CASE, WHEN, THEN, ELSE, IN, BETWEEN, LIKE, REGEXP,
		IS, LIMIT, OFFSET, ORDER, BY, GROUP, DISTINCT, ALL, ANY, SOME, EXISTS,
		DIV, MOD, INTERVAL:
		return true
	default:
		return false
	}
}

func isNumericLiteralToken(tok int) bool {
	return tok == INTEGRAL || tok == FLOAT
}

func isSyntacticNullContext(prevPrevLogicTok, prevLogicTok int, inDDLClause bool) bool {
	if prevLogicTok == IS || (prevPrevLogicTok == IS && prevLogicTok == NOT) {
		return true
	}
	if prevLogicTok == SET && (prevPrevLogicTok == DELETE || prevPrevLogicTok == UPDATE) {
		return true
	}
	if inDDLClause && prevLogicTok != DEFAULT {
		// In DDL column/constraint definitions (before SELECT/AS query bodies),
		// both `col TYPE NULL` and `col TYPE NOT NULL` are syntactic attributes,
		// while `DEFAULT NULL` remains a literal value.
		return true
	}
	return false
}

func normalizeDigestTokens(raw []digestToken, flags SQLModeFlags) []digestToken {
	out := make([]digestToken, 0, len(raw))
	prevPrevLogicTok := 0
	prevLogicTok := 0
	inDDLClause := false
	for i := 0; i < len(raw); i++ {
		tok := raw[i]

		if prevLogicTok == 0 && (tok.id == CREATE || tok.id == ALTER) {
			inDDLClause = true
		} else if tok.id == SELECT || tok.id == VALUES || tok.id == VALUE {
			inDDLClause = false
		}

		// Fold unary + / - immediately preceding a numeric literal into "?".
		if (tok.id == '+' || tok.id == '-') &&
			isUnarySignPrefixToken(prevLogicTok) &&
			i+1 < len(raw) &&
			isNumericLiteralToken(raw[i+1].id) {
			out = append(out, digestToken{id: VALUE_ARG, text: "?"})
			prevPrevLogicTok = prevLogicTok
			prevLogicTok = raw[i+1].id
			i++
			continue
		}

		switch tok.id {
		case COMMENT:
			out = append(out, digestToken{id: COMMENT, text: tok.text})
			// Comments do not change unary-sign or predicate context for adjacent tokens.
			continue

		case INTEGRAL, FLOAT, HEXNUM, BIT_LITERAL, STRING, VALUE_ARG, LIST_ARG:
			out = append(out, digestToken{id: VALUE_ARG, text: "?"})

		case NULL:
			if isSyntacticNullContext(prevPrevLogicTok, prevLogicTok, inDDLClause) {
				out = append(out, digestToken{id: NULL, text: "NULL"})
			} else {
				out = append(out, digestToken{id: VALUE_ARG, text: "?"})
			}

		case TRUE:
			out = append(out, digestToken{id: TRUE, text: "TRUE"})

		case FALSE:
			out = append(out, digestToken{id: FALSE, text: "FALSE"})

		case ID, QUOTE_ID:
			out = append(out, digestToken{id: ID, text: quoteDigestIdent(tok.text), rawText: tok.text})

		case AT_ID:
			out = append(out, digestToken{id: '@', text: "@"})
			if tok.text != "" {
				out = append(out, digestToken{id: ID, text: quoteDigestIdent(tok.text), rawText: tok.text})
			}

		case AT_AT_ID:
			out = append(out, digestToken{id: AT_AT_ID, text: "@@"})
			if tok.text != "" {
				out = append(out, digestToken{id: ID, text: quoteDigestIdent(tok.text), rawText: tok.text})
			}

		case AND:
			if tok.text == "" {
				out = append(out, digestToken{id: AND, text: "&&"})
			} else {
				out = append(out, digestToken{id: AND, text: "AND"})
			}

		case OR:
			if tok.text == "" {
				out = append(out, digestToken{id: OR, text: "||"})
			} else {
				out = append(out, digestToken{id: OR, text: "OR"})
			}

		case PIPE_CONCAT:
			out = append(out, digestToken{id: PIPE_CONCAT, text: "||"})

		case LE:
			out = append(out, digestToken{id: LE, text: "<="})
		case GE:
			out = append(out, digestToken{id: GE, text: ">="})
		case NE:
			out = append(out, digestToken{id: NE, text: "!="})
		case NULL_SAFE_EQUAL:
			out = append(out, digestToken{id: NULL_SAFE_EQUAL, text: "<=>"})
		case SHIFT_LEFT:
			out = append(out, digestToken{id: SHIFT_LEFT, text: "<<"})
		case SHIFT_RIGHT:
			out = append(out, digestToken{id: SHIFT_RIGHT, text: ">>"})
		case ARROW:
			out = append(out, digestToken{id: ARROW, text: "->"})
		case LONG_ARROW:
			out = append(out, digestToken{id: LONG_ARROW, text: "->>"})
		case ASSIGNMENT:
			out = append(out, digestToken{id: ASSIGNMENT, text: ":="})
		case TYPECAST:
			out = append(out, digestToken{id: TYPECAST, text: "::"})

		default:
			if tok.text != "" {
				out = append(out, digestToken{id: tok.id, text: strings.ToUpper(tok.text)})
			} else if tok.id > 0 && tok.id < 256 {
				out = append(out, digestToken{id: tok.id, text: string(byte(tok.id))})
			}
		}

		prevPrevLogicTok = prevLogicTok
		prevLogicTok = tok.id
	}
	return out
}

func collapseDigestLists(tokens []digestToken) []digestToken {
	out := make([]digestToken, 0, len(tokens))
	i := 0
	for i < len(tokens) {
		// Collapse IN ( ? , ? , ... ) -> IN ( ? /* , ... */ )
		if tokens[i].id == IN && i+1 < len(tokens) && tokens[i+1].id == '(' {
			if endIdx, ok := matchDigestInLiteralList(tokens, i+1); ok {
				out = append(out, tokens[i], tokens[i+1], digestToken{id: VALUE_ARG, text: "?"}, digestToken{id: COMMENT, text: "/* , ... */"}, tokens[endIdx])
				i = endIdx + 1
				continue
			}
		}

		// Collapse VALUES ( ... ) , ( ... ) -> VALUES ( ... ) /* , ... */
		// only in INSERT/REPLACE VALUES clause position and when all tuples match.
		if (tokens[i].id == VALUES || tokens[i].id == VALUE) && isValuesClausePosition(tokens, i) && i+1 < len(tokens) && tokens[i+1].id == '(' {
			firstEnd, endIdx, count, ok := matchDigestValuesRowList(tokens, i+1)
			if ok && count > 1 {
				out = append(out, tokens[i])
				out = append(out, tokens[i+1:firstEnd+1]...)
				out = append(out, digestToken{id: COMMENT, text: "/* , ... */"})
				i = endIdx + 1
				continue
			}
		}

		out = append(out, tokens[i])
		i++
	}
	return out
}

// matchDigestInLiteralList checks whether tokens[openIdx:] starts with
// ( ? , ? [, ? ...] ) and returns the index of the closing ')'.
func matchDigestInLiteralList(tokens []digestToken, openIdx int) (int, bool) {
	if openIdx >= len(tokens) || tokens[openIdx].id != '(' {
		return 0, false
	}
	j := openIdx + 1
	count := 0
	for j < len(tokens) {
		if tokens[j].id != VALUE_ARG {
			return 0, false
		}
		count++
		j++
		if j >= len(tokens) {
			return 0, false
		}
		if tokens[j].id == ')' {
			return j, count > 1
		}
		if tokens[j].id != ',' {
			return 0, false
		}
		j++
	}
	return 0, false
}

func isValuesClausePosition(tokens []digestToken, idx int) bool {
	if idx == 0 {
		return true
	}
	switch tokens[idx-1].id {
	case '(', ',', '=', NE, LE, GE, NULL_SAFE_EQUAL, '<', '>', '+', '-', '*', '/', '%',
		ASSIGNMENT, AND, OR, XOR, NOT, WHEN, THEN, ELSE, CASE, SELECT, WHERE, ON, HAVING, SET:
		return false
	default:
		return true
	}
}

func digestTuplesEqual(a, b []digestToken) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].id != b[i].id || a[i].text != b[i].text {
			return false
		}
	}
	return true
}

// matchDigestValuesRowList checks whether tokens[openIdx:] starts with one or
// more comma-separated parenthesized tuples having identical normalized shape:
// ( ... ) , ( ... ) ...
// Returns (endOfFirstTuple, endOfLastTuple, tupleCount, ok).
func matchDigestValuesRowList(tokens []digestToken, openIdx int) (int, int, int, bool) {
	firstEnd, ok := matchBalancedParens(tokens, openIdx)
	if !ok {
		return 0, 0, 0, false
	}
	firstTuple := tokens[openIdx : firstEnd+1]
	count := 1
	lastEnd := firstEnd
	j := firstEnd + 1
	for j+1 < len(tokens) && tokens[j].id == ',' && tokens[j+1].id == '(' {
		nextEnd, ok := matchBalancedParens(tokens, j+1)
		if !ok {
			return 0, 0, 0, false
		}
		if !digestTuplesEqual(firstTuple, tokens[j+1:nextEnd+1]) {
			return 0, 0, 0, false
		}
		count++
		lastEnd = nextEnd
		j = nextEnd + 1
	}
	return firstEnd, lastEnd, count, true
}

func matchBalancedParens(tokens []digestToken, openIdx int) (int, bool) {
	if openIdx >= len(tokens) || tokens[openIdx].id != '(' {
		return 0, false
	}
	depth := 0
	for j := openIdx; j < len(tokens); j++ {
		switch tokens[j].id {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				return j, true
			}
		}
	}
	return 0, false
}
