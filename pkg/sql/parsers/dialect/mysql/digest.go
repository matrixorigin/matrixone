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
	"sort"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

var mysqlDigestTokenStrings map[uint16]string

func init() {
	mysqlDigestTokenStrings = map[uint16]string{
		mysqlTokAND_AND_SYM:             "&&",
		mysqlTokEQ:                      "=",
		mysqlTokEQUAL_SYM:               "<=>",
		mysqlTokFALSE_SYM:               "FALSE",
		mysqlTokGE:                      ">=",
		mysqlTokLE:                      "<=",
		mysqlTokNE:                      "!=",
		mysqlTokNOT2:                    "!",
		mysqlTokNULL_SYM:                "NULL",
		mysqlTokOR2:                     "||",
		mysqlTokOR_OR_SYM:               "||",
		mysqlTokSET_VAR:                 ":=",
		mysqlTokSHIFT_LEFT:              "<<",
		mysqlTokSHIFT_RIGHT:             ">>",
		mysqlTokJSON_SEPARATOR:          "->",
		mysqlTokJSON_UNQUOTED_SEPARATOR: "->>",
		mysqlTokTRUE_SYM:                "TRUE",
		mysqlTokUNDERSCORE_CHARSET:      "(_charset)",
		mysqlTokVALUES:                  "VALUES",
		mysqlTokVALUE_SYM:               "VALUE",
		357:                             "CURRENT_DATE",
		878:                             "VARCHAR",
		880:                             "VARIANCE",
	}
	keys := make([]string, 0, len(mysqlDigestKeywordTokens))
	for k := range mysqlDigestKeywordTokens {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		id := mysqlDigestKeywordTokens[k]
		if _, exists := mysqlDigestTokenStrings[id]; !exists {
			mysqlDigestTokenStrings[id] = k
		}
	}
	for k, id := range mysqlDigestHintTokens {
		if _, exists := mysqlDigestTokenStrings[id]; !exists {
			mysqlDigestTokenStrings[id] = k
		}
	}
}

type digestToken struct {
	id               int
	text             string
	rawText          string
	hintTokID        uint16
	quoted           bool
	isIdentAt        bool
	sysVarScope      string
	sysVarComponents []string
}

type digestStorage struct {
	data        []byte
	maxBytes    int
	full        bool
	offsets     []int
	customTexts map[uint16]string
}

func newDigestStorage(maxBytes int) *digestStorage {
	return &digestStorage{
		data:     make([]byte, 0, 64),
		maxBytes: maxBytes,
		offsets:  make([]int, 0, 32),
	}
}

func (s *digestStorage) peekLastToken() (uint16, bool) {
	if len(s.offsets) == 0 {
		return 0, false
	}
	off := s.offsets[len(s.offsets)-1]
	return binary.LittleEndian.Uint16(s.data[off : off+2]), true
}

func (s *digestStorage) peekLastTwoTokens() (uint16, uint16, bool) {
	n := len(s.offsets)
	if n < 2 {
		return 0, 0, false
	}
	off1 := s.offsets[n-2]
	off2 := s.offsets[n-1]
	return binary.LittleEndian.Uint16(s.data[off1 : off1+2]),
		binary.LittleEndian.Uint16(s.data[off2 : off2+2]), true
}

func (s *digestStorage) popTokens(n int) {
	if n <= 0 || n > len(s.offsets) {
		return
	}
	cut := s.offsets[len(s.offsets)-n]
	s.data = s.data[:cut]
	s.offsets = s.offsets[:len(s.offsets)-n]
}

func (s *digestStorage) storeToken(tokID uint16) {
	if s.full {
		return
	}
	if s.maxBytes > 0 && len(s.data)+2 > s.maxBytes {
		s.full = true
		return
	}
	s.offsets = append(s.offsets, len(s.data))
	s.data = binary.LittleEndian.AppendUint16(s.data, tokID)
}

func (s *digestStorage) addIdent(tokID uint16, ident string) {
	if s.full {
		return
	}
	if len(ident) > 0xffff || (s.maxBytes > 0 && len(s.data)+4+len(ident) > s.maxBytes) {
		s.full = true
		return
	}
	s.offsets = append(s.offsets, len(s.data))
	s.data = binary.LittleEndian.AppendUint16(s.data, tokID)
	s.data = binary.LittleEndian.AppendUint16(s.data, uint16(len(ident)))
	s.data = append(s.data, ident...)
}

// addToken appends a non-identifier token to the bounded token array while
// applying MySQL 8.4 sql/sql_digest.cc:470-571 stack reductions.
func (s *digestStorage) addToken(tokID uint16) {
	if s.full {
		return
	}
	if tokID == mysqlDigestTokGenericValue {
		if prev, last, ok := s.peekLastTwoTokens(); ok &&
			last == uint16(',') &&
			(prev == mysqlDigestTokGenericValue || prev == mysqlDigestTokGenericValueList) {
			s.popTokens(2)
			s.storeToken(mysqlDigestTokGenericValueList)
			return
		}
	} else if tokID == uint16(')') {
		if prev, last, ok := s.peekLastTwoTokens(); ok && prev == uint16('(') {
			switch last {
			case mysqlDigestTokGenericValue:
				s.popTokens(2)
				if before, ok := s.peekLastToken(); ok && before == mysqlTokIN_SYM {
					s.popTokens(1)
					s.storeToken(mysqlDigestTokInGenericValueExpr)
					return
				}
				if prev2, last2, ok := s.peekLastTwoTokens(); ok &&
					last2 == uint16(',') &&
					(prev2 == mysqlDigestTokRowSingleValue || prev2 == mysqlDigestTokRowSingleValueList) {
					s.popTokens(2)
					s.storeToken(mysqlDigestTokRowSingleValueList)
					return
				}
				s.storeToken(mysqlDigestTokRowSingleValue)
				return
			case mysqlDigestTokGenericValueList:
				s.popTokens(2)
				if before, ok := s.peekLastToken(); ok && before == mysqlTokIN_SYM {
					s.popTokens(1)
					s.storeToken(mysqlDigestTokInGenericValueExpr)
					return
				}
				if prev2, last2, ok := s.peekLastTwoTokens(); ok &&
					last2 == uint16(',') &&
					(prev2 == mysqlDigestTokRowMultipleValue || prev2 == mysqlDigestTokRowMultipleValueList) {
					s.popTokens(2)
					s.storeToken(mysqlDigestTokRowMultipleValueList)
					return
				}
				s.storeToken(mysqlDigestTokRowMultipleValue)
				return
			}
		}
	}
	s.storeToken(tokID)
}

func (s *digestStorage) recordCustomText(tokID uint16, text string) {
	if tokID&0x8000 == 0 || text == "" {
		return
	}
	if s.customTexts == nil {
		s.customTexts = make(map[uint16]string)
	}
	if _, exists := s.customTexts[tokID]; !exists {
		s.customTexts[tokID] = text
	}
}

func (s *digestStorage) tokenString(tokID uint16) string {
	switch tokID {
	case mysqlDigestTokGenericValue:
		return "?"
	case mysqlDigestTokGenericValueList:
		return "?, ..."
	case mysqlDigestTokRowSingleValue:
		return "(?)"
	case mysqlDigestTokRowSingleValueList:
		return "(?) /* , ... */"
	case mysqlDigestTokRowMultipleValue:
		return "(...)"
	case mysqlDigestTokRowMultipleValueList:
		return "(...) /* , ... */"
	case mysqlDigestTokInGenericValueExpr:
		return "IN (...)"
	}
	if tokID < 256 {
		return string(byte(tokID))
	}
	if text, ok := mysqlDigestTokenStrings[tokID]; ok {
		return text
	}
	if text, ok := s.customTexts[tokID]; ok {
		return text
	}
	return ""
}

func (s *digestStorage) renderText() string {
	var sb strings.Builder
	pos := 0
	first := true
	noSpaceBeforeNext := false
	writePart := func(part string) {
		if part == "" {
			return
		}
		if !first && !noSpaceBeforeNext {
			sb.WriteByte(' ')
		}
		sb.WriteString(part)
		first = false
		noSpaceBeforeNext = false
	}
	for pos+2 <= len(s.data) {
		tokID := binary.LittleEndian.Uint16(s.data[pos : pos+2])
		pos += 2
		if tokID == mysqlDigestTokIdent || tokID == mysqlDigestTokIdentAt {
			if pos+2 > len(s.data) {
				break
			}
			identLen := int(binary.LittleEndian.Uint16(s.data[pos : pos+2]))
			pos += 2
			if pos+identLen > len(s.data) {
				break
			}
			ident := string(s.data[pos : pos+identLen])
			pos += identLen
			writePart(quoteDigestIdent(ident))
			if tokID == mysqlDigestTokIdentAt {
				noSpaceBeforeNext = true
			}
			continue
		}
		if tokID == mysqlDigestTokHintCommentOpen {
			writePart("/*+")
			continue
		}
		if tokID == mysqlDigestTokHintCommentClose {
			writePart("*/")
			continue
		}
		if tokID == uint16('@') && pos+2 <= len(s.data) && binary.LittleEndian.Uint16(s.data[pos:pos+2]) == uint16('@') {
			pos += 2
			writePart("@@")
			noSpaceBeforeNext = true
			continue
		}
		if tokID == uint16('@') {
			writePart("@")
			noSpaceBeforeNext = true
			continue
		}
		writePart(s.tokenString(tokID))
	}
	return sb.String()
}

func prepareDigestStorage(ctx context.Context, sql string, sqlMode string, maxDigestLength int) (*digestStorage, bool, error) {
	stmts, err := parseWithSQLModeForDigest(ctx, sql, 1, sqlMode)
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
	scanner.digestMode = true
	scanner.preserveCharsetIntroducer = true
	scanner.digestSQLModeSensitiveFunctions = true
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
			return nil, false, moerr.NewParseError(ctx, "lexical error in digest function")
		}
		if tok == VALUE_ARG || tok == LIST_ARG {
			return nil, false, moerr.NewParseError(ctx, "parameter markers are not supported in digest function")
		}
		if tok == COMMENT {
			if hintSlotOpen && isOptimizerHintComment(val) {
				rawTokens = append(rawTokens, digestToken{id: COMMENT, text: val})
				prevNonCommentTok = COMMENT
			}
			hintSlotOpen = false
			continue
		}
		if tok == NOT && flags.Has(SQLModeHighNotPrecedence) {
			tok = HIGH_NOT
			val = "!"
		}
		rawTokens = append(rawTokens, newDigestToken(tok, val, scanner))
		prevNonCommentTok = tok
		hintSlotOpen = isOptimizerHintPrefixToken(tok)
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

	storage := newDigestStorage(maxDigestLength)
	appendRawDigestTokens(storage, rawTokens, flags, false)
	return storage, false, nil
}

// ComputeStatementDigestText validates sql as a single legal SQL statement under
// sqlMode, normalizes its token stream according to MySQL 8.4 statement digest
// rules, and renders the text from the bounded token storage (returning isNull=true
// when maxDigestLength == 0).
func ComputeStatementDigestText(ctx context.Context, sql string, sqlMode string, maxDigestLength int) (string, bool, error) {
	storage, isNull, err := prepareDigestStorage(ctx, sql, sqlMode, maxDigestLength)
	if err != nil || isNull {
		return "", isNull, err
	}
	return storage.renderText(), false, nil
}

// ComputeStatementDigest computes the lowercase 64-char SHA-256 hex digest of
// the binary normalized token array (MySQL 8.4 sql_digest_storage::m_token_array).
func ComputeStatementDigest(ctx context.Context, sql string, sqlMode string, maxDigestLength int) (string, bool, error) {
	storage, isNull, err := prepareDigestStorage(ctx, sql, sqlMode, maxDigestLength)
	if err != nil || isNull {
		return "", isNull, err
	}
	sum := sha256.Sum256(storage.data)
	return hex.EncodeToString(sum[:]), false, nil
}

func appendNormalizedDigestToken(s *digestStorage, tok digestToken) {
	if tok.hintTokID != 0 {
		s.addToken(tok.hintTokID)
		return
	}
	switch tok.id {
	case VALUE_ARG:
		s.addToken(mysqlDigestTokGenericValue)
	case ID:
		if tok.isIdentAt {
			s.addIdent(mysqlDigestTokIdentAt, tok.rawText)
		} else {
			s.addIdent(mysqlDigestTokIdent, tok.rawText)
		}
	case AT_AT_ID:
		s.addToken(uint16('@'))
		if !s.full {
			s.addToken(uint16('@'))
		}
	default:
		tokID := mapDigestTokenID(tok)
		if tokID&0x8000 != 0 {
			s.recordCustomText(tokID, tok.text)
		}
		s.addToken(tokID)
	}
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

func scanAndAppendHintTokens(s *digestStorage, inner string, flags SQLModeFlags) {
	scanner := NewScannerWithSQLMode(dialect.MYSQL, inner, flags)
	defer PutScanner(scanner)

	raw := make([]digestToken, 0, 8)
	followedByAt := make([]bool, 0, 8)
	prevTok := 0
	for {
		var tok int
		var val string
		if prevTok == '.' {
			tok, val = scanner.ScanWithCommentsAfterDot()
		} else {
			tok, val = scanner.ScanWithComments()
		}
		if tok == 0 || tok == LEX_ERROR {
			break
		}
		if tok == COMMENT {
			continue
		}
		nextIsAt := scanner.cur() == '@'
		if tok == ID && isHintSuffixedNumericLiteral(val) {
			raw = append(raw, digestToken{id: INTEGRAL, text: val})
			followedByAt = append(followedByAt, nextIsAt)
			prevTok = INTEGRAL
			continue
		}
		if tok != QUOTE_ID && val != "" {
			upper := strings.ToUpper(val)
			if hintID, ok := mysqlDigestHintTokens[upper]; ok {
				raw = append(raw, digestToken{id: tok, text: upper, hintTokID: hintID})
				followedByAt = append(followedByAt, nextIsAt)
				prevTok = tok
				continue
			}
		}
		switch tok {
		case STRING, INTEGRAL, FLOAT, HEXNUM, BIT_LITERAL, VALUE_ARG, LIST_ARG, AT_ID, AT_AT_ID, ID, QUOTE_ID:
		default:
			if tok >= 256 && val != "" {
				tok = ID
			}
		}
		raw = append(raw, newDigestToken(tok, val, scanner))
		followedByAt = append(followedByAt, nextIsAt)
		prevTok = tok
	}
	for i := 1; i < len(raw); i++ {
		if raw[i].id == AT_ID && raw[i].text != "" && followedByAt[i-1] {
			prev := &raw[i-1]
			if (prev.id == ID || prev.id == QUOTE_ID) && prev.hintTokID == 0 {
				prev.isIdentAt = true
			}
		}
	}
	appendRawDigestTokens(s, raw, flags, true)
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
	case HIGH_NOT:
		return mysqlTokNOT2
	case UNDERSCORE_BINARY:
		return mysqlTokUNDERSCORE_CHARSET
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

func isExprAllowedSystemVarScope(scope string) bool {
	switch strings.ToUpper(scope) {
	case "GLOBAL", "SESSION", "LOCAL":
		return true
	default:
		return false
	}
}

func systemVarScopeKeyword(scope string) (int, string, bool) {
	switch strings.ToUpper(scope) {
	case "GLOBAL":
		return GLOBAL, "GLOBAL", true
	case "SESSION":
		return SESSION, "SESSION", true
	case "LOCAL":
		return LOCAL, "LOCAL", true
	case "PERSIST":
		return PERSIST, "PERSIST", true
	case "PERSIST_ONLY":
		return int(mysqlDigestKeywordTokens["PERSIST_ONLY"]), "PERSIST_ONLY", true
	default:
		return 0, "", false
	}
}

func newDigestToken(tok int, val string, scanner *Scanner) digestToken {
	dt := digestToken{
		id:     tok,
		text:   val,
		quoted: (tok == AT_ID || tok == AT_AT_ID) && scanner.lastAtQuoted,
	}
	if tok == AT_AT_ID {
		dt.sysVarScope = scanner.lastSysVarScope
		if len(scanner.lastSysVarComponents) > 0 {
			dt.sysVarComponents = append([]string(nil), scanner.lastSysVarComponents...)
		}
	}
	return dt
}

func quoteDigestIdent(ident string) string {
	return "`" + strings.ReplaceAll(ident, "`", "``") + "`"
}

func isUnarySignPrefixToken(tok int) bool {
	switch tok {
	case 0, '(', ',', '+', '-', '*', '/', '%',
		SHIFT_LEFT, SHIFT_RIGHT, '&', '|', '^',
		AND, OR, XOR, NOT,
		SELECT,
		CASE, WHEN, BETWEEN, LIKE, REGEXP,
		DIV, MOD, INTERVAL, DEFAULT:
		return true
	default:
		return false
	}
}

func isSyntacticNullContext(prevPrevLogicTok, prevLogicTok int, inDDLClause bool, parenDepth, ddlExprStartDepth int) bool {
	if prevLogicTok == IS || (prevPrevLogicTok == IS && (prevLogicTok == NOT || prevLogicTok == HIGH_NOT)) {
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
		// In DDL column/constraint definitions (top-level attribute position,
		// either CREATE TABLE parenDepth==1 or ALTER TABLE parenDepth==0),
		// both `col TYPE NULL` and `col TYPE NOT NULL` are syntactic attributes,
		// while `DEFAULT NULL` and expression sub-parens (`DEFAULT (...)`,
		// `CHECK (...)`, `AS (...)`) normalize literal NULL to `?`.
		return true
	}
	return false
}

func isDDLExprParenPrefix(tok int) bool {
	switch tok {
	case DEFAULT, CHECK, AS, GENERATED, '=':
		return true
	default:
		return false
	}
}

func nextNonCommentTokenID(raw []digestToken, start int) int {
	for i := start; i < len(raw); i++ {
		if raw[i].id != COMMENT {
			return raw[i].id
		}
	}
	return 0
}

func appendRawDigestTokens(s *digestStorage, raw []digestToken, flags SQLModeFlags, inHint bool) {
	prevPrevLogicTok := 0
	prevLogicTok := 0
	inDDLClause := false
	inSetStmt := false
	expectSetLHS := false
	parenDepth := 0
	ddlExprStartDepth := 0
	unaryRun := 0
	for i := 0; i < len(raw) && !s.full; i++ {
		tok := raw[i]
		logicalTokID := tok.id

		if prevLogicTok == 0 && (tok.id == CREATE || tok.id == ALTER) {
			inDDLClause = true
		} else if tok.id == SELECT || tok.id == VALUES || tok.id == VALUE {
			inDDLClause = false
		}
		if prevLogicTok == 0 && tok.id == SET {
			inSetStmt = true
			expectSetLHS = true
		} else if inSetStmt && parenDepth == 0 {
			switch tok.id {
			case '=', ASSIGNMENT:
				expectSetLHS = false
			case ',':
				expectSetLHS = true
			}
		}

		if tok.hintTokID != 0 {
			unaryRun = 0
			appendNormalizedDigestToken(s, tok)
			prevPrevLogicTok = prevLogicTok
			prevLogicTok = tok.id
			continue
		}

		switch tok.id {
		case COMMENT:
			if !inHint && isOptimizerHintComment(tok.text) {
				unaryRun = 0
				s.addToken(mysqlDigestTokHintCommentOpen)
				if !s.full {
					inner := strings.TrimSpace(strings.TrimSuffix(strings.TrimPrefix(tok.text, "/*+"), "*/"))
					if inner != "" {
						scanAndAppendHintTokens(s, inner, flags)
					}
				}
				if !s.full {
					s.addToken(mysqlDigestTokHintCommentClose)
				}
			}
			// Comments do not change unary-sign or predicate context for adjacent tokens.
			continue

		case '+', '-':
			isUnary := unaryRun > 0 || isUnarySignPrefixToken(prevLogicTok)
			appendNormalizedDigestToken(s, digestToken{id: tok.id, text: string(byte(tok.id))})
			if !s.full && isUnary {
				unaryRun++
			} else {
				unaryRun = 0
			}

		case INTEGRAL, FLOAT, HEXNUM, BIT_LITERAL:
			// Fold consecutive unary + / - immediately preceding a numeric literal
			// while respecting the bounded digest storage (MySQL 8.4 sql/sql_digest.cc:370-428).
			if unaryRun > 0 {
				s.popTokens(unaryRun)
				unaryRun = 0
			}
			appendNormalizedDigestToken(s, digestToken{id: VALUE_ARG, text: "?"})

		case STRING, VALUE_ARG, LIST_ARG:
			unaryRun = 0
			appendNormalizedDigestToken(s, digestToken{id: VALUE_ARG, text: "?"})

		case NULL:
			unaryRun = 0
			if isSyntacticNullContext(prevPrevLogicTok, prevLogicTok, inDDLClause, parenDepth, ddlExprStartDepth) {
				appendNormalizedDigestToken(s, digestToken{id: NULL, text: "NULL"})
			} else {
				appendNormalizedDigestToken(s, digestToken{id: VALUE_ARG, text: "?"})
			}

		case TRUE:
			unaryRun = 0
			appendNormalizedDigestToken(s, digestToken{id: TRUE, text: "TRUE"})

		case FALSE:
			unaryRun = 0
			appendNormalizedDigestToken(s, digestToken{id: FALSE, text: "FALSE"})

		case ID, QUOTE_ID:
			unaryRun = 0
			appendNormalizedDigestToken(s, digestToken{id: ID, text: quoteDigestIdent(tok.text), rawText: tok.text, isIdentAt: tok.isIdentAt})

		case AT_ID:
			unaryRun = 0
			appendNormalizedDigestToken(s, digestToken{id: '@', text: "@"})
			if tok.text != "" && !s.full {
				if inHint || tok.quoted {
					appendNormalizedDigestToken(s, digestToken{id: ID, text: quoteDigestIdent(tok.text), rawText: tok.text})
				} else {
					appendNormalizedDigestToken(s, digestToken{id: VALUE_ARG, text: "?"})
				}
			}

		case AT_AT_ID:
			unaryRun = 0
			appendNormalizedDigestToken(s, digestToken{id: AT_AT_ID, text: "@@"})
			if tok.text != "" && !s.full {
				scope := tok.sysVarScope
				components := tok.sysVarComponents
				if scope != "" && !isExprAllowedSystemVarScope(scope) && !(inSetStmt && expectSetLHS) {
					merged := make([]string, 0, 1+len(components))
					merged = append(merged, scope)
					merged = append(merged, components...)
					components = merged
					scope = ""
				}
				if scope != "" {
					if scopeTokID, upperScope, ok := systemVarScopeKeyword(scope); ok {
						appendNormalizedDigestToken(s, digestToken{id: scopeTokID, text: upperScope})
						if !s.full {
							appendNormalizedDigestToken(s, digestToken{id: '.', text: "."})
						}
					}
				}
				if len(components) > 0 {
					for i, comp := range components {
						if s.full {
							break
						}
						if i > 0 {
							appendNormalizedDigestToken(s, digestToken{id: '.', text: "."})
							if s.full {
								break
							}
						}
						appendNormalizedDigestToken(s, digestToken{id: ID, text: quoteDigestIdent(comp), rawText: comp})
					}
				} else {
					appendNormalizedDigestToken(s, digestToken{id: ID, text: quoteDigestIdent(tok.text), rawText: tok.text})
				}
			}

		case AND:
			unaryRun = 0
			if tok.text == "" {
				appendNormalizedDigestToken(s, digestToken{id: AND, text: "&&"})
			} else {
				appendNormalizedDigestToken(s, digestToken{id: AND, text: "AND"})
			}

		case OR:
			unaryRun = 0
			if tok.text == "" {
				appendNormalizedDigestToken(s, digestToken{id: OR, text: "||"})
			} else {
				appendNormalizedDigestToken(s, digestToken{id: OR, text: "OR"})
			}

		case PIPE_CONCAT:
			unaryRun = 0
			appendNormalizedDigestToken(s, digestToken{id: PIPE_CONCAT, text: "||"})

		case LE:
			unaryRun = 0
			appendNormalizedDigestToken(s, digestToken{id: LE, text: "<="})
		case GE:
			unaryRun = 0
			appendNormalizedDigestToken(s, digestToken{id: GE, text: ">="})
		case NE:
			unaryRun = 0
			appendNormalizedDigestToken(s, digestToken{id: NE, text: "!="})
		case NULL_SAFE_EQUAL:
			unaryRun = 0
			appendNormalizedDigestToken(s, digestToken{id: NULL_SAFE_EQUAL, text: "<=>"})
		case SHIFT_LEFT:
			unaryRun = 0
			appendNormalizedDigestToken(s, digestToken{id: SHIFT_LEFT, text: "<<"})
		case SHIFT_RIGHT:
			unaryRun = 0
			appendNormalizedDigestToken(s, digestToken{id: SHIFT_RIGHT, text: ">>"})
		case ARROW:
			unaryRun = 0
			appendNormalizedDigestToken(s, digestToken{id: ARROW, text: "->"})
		case LONG_ARROW:
			unaryRun = 0
			appendNormalizedDigestToken(s, digestToken{id: LONG_ARROW, text: "->>"})
		case ASSIGNMENT:
			unaryRun = 0
			appendNormalizedDigestToken(s, digestToken{id: ASSIGNMENT, text: ":="})
		case TYPECAST:
			unaryRun = 0
			appendNormalizedDigestToken(s, digestToken{id: TYPECAST, text: "::"})

		default:
			unaryRun = 0
			if !inHint && tok.id != ID && tok.id != QUOTE_ID && tok.text != "" &&
				isDigestSQLModeSensitiveFunctionName(tok.text) && nextNonCommentTokenID(raw, i+1) != '(' {
				appendNormalizedDigestToken(s, digestToken{id: ID, text: quoteDigestIdent(tok.text), rawText: tok.text, isIdentAt: tok.isIdentAt})
				logicalTokID = ID
				break
			}
			if tok.text != "" {
				appendNormalizedDigestToken(s, digestToken{id: tok.id, text: strings.ToUpper(tok.text)})
			} else if tok.id > 0 && tok.id < 256 {
				appendNormalizedDigestToken(s, digestToken{id: tok.id, text: string(byte(tok.id))})
			}
		}

		if tok.id == '(' {
			parenDepth++
			if inDDLClause && ddlExprStartDepth == 0 && isDDLExprParenPrefix(prevLogicTok) {
				ddlExprStartDepth = parenDepth
			}
		} else if tok.id == ')' && parenDepth > 0 {
			parenDepth--
			if ddlExprStartDepth > 0 && parenDepth < ddlExprStartDepth {
				ddlExprStartDepth = 0
			}
		}
		prevPrevLogicTok = prevLogicTok
		prevLogicTok = logicalTokID
	}
}
