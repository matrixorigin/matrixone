// Copyright 2021 Matrix Origin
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
	"bytes"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/version"
)

const eofChar = 0x100

// maxPoolSQLSize is the size threshold beyond which a scanner will not be kept
// in the pool and large fields will be cleared to release memory.
const maxPoolSQLSize = 1 << 20 // 1 MiB

var scannerPool = sync.Pool{
	New: func() any {
		return &Scanner{}
	},
}

type Scanner struct {
	LastToken           string
	LastError           error
	posVarIndex         int
	dialectType         dialect.DialectType
	sqlMode             SQLModeFlags
	MysqlSpecialComment *Scanner

	CommentFlag          bool
	Pos                  int
	Line                 int
	Col                  int
	PrePos               int
	buf                  string
	executableCommentEnd int

	strBuilder                      bytes.Buffer
	parseControl                    *parseControl
	aliasFollowerLookahead          bool
	soundsPhraseLookahead           bool
	identifierAfterDot              bool
	digestMode                      bool
	preserveCharsetIntroducer       bool
	digestSQLModeSensitiveFunctions bool
	lastAtQuoted                    bool
	lastSysVarScope                 string
	lastSysVarComponents            []string
}

func (s *Scanner) reset(clearLargeOnly bool, oversized bool) {
	// Reset light-weight state shared by both setSql and PutScanner
	s.LastToken = ""
	s.LastError = nil
	s.posVarIndex = 0
	s.MysqlSpecialComment = nil
	s.CommentFlag = false
	s.Pos = 0
	s.Line = 0
	s.Col = 0
	s.PrePos = 0
	s.executableCommentEnd = 0
	s.sqlMode = 0
	s.parseControl = nil
	s.aliasFollowerLookahead = false
	s.soundsPhraseLookahead = false
	s.identifierAfterDot = false
	s.digestMode = false
	s.preserveCharsetIntroducer = false
	s.digestSQLModeSensitiveFunctions = false
	s.lastAtQuoted = false
	s.lastSysVarScope = ""
	clear(s.lastSysVarComponents)
	s.lastSysVarComponents = s.lastSysVarComponents[:0]

	if clearLargeOnly {
		if oversized {
			// Oversized by SQL size: drop both to avoid retaining huge memory.
			s.buf = ""
			s.strBuilder = bytes.Buffer{}
		}
	}
}

func (s *Scanner) setSql(sql string) {
	// This is a mysql scanner, so we set the dialect type to mysql
	s.dialectType = dialect.MYSQL
	// Reset transient fields but do not aggressively clear buffers here so that
	// small capacities can be reused.
	s.reset(false, false)
	s.buf = sql
	// Reset length to 0; this keeps capacity for small cases.
	s.strBuilder.Reset()
}

func (s *Scanner) setSQLMode(mode SQLModeFlags) {
	s.sqlMode = mode
}

func NewScanner(dialectType dialect.DialectType, sql string) *Scanner {
	scanner := scannerPool.Get().(*Scanner)
	scanner.setSql(sql)
	return scanner
}

func NewScannerWithSQLMode(dialectType dialect.DialectType, sql string, sqlMode SQLModeFlags) *Scanner {
	scanner := NewScanner(dialectType, sql)
	scanner.setSQLMode(sqlMode)
	return scanner
}

func PutScanner(scanner *Scanner) {
	oversized := len(scanner.buf) > maxPoolSQLSize
	// Reset shared state. Only clear buffers/strings when oversized.
	scanner.reset(true, oversized)
	if oversized {
		return
	}
	scannerPool.Put(scanner)
}

const skippedScannerToken = -1

func (s *Scanner) Scan() (int, string) { return s.scan(false) }

// ScanAfterDot classifies identifier words before keyword-specific lookahead.
// Keep this context scoped so standalone scanner consumers retain their rules.
func (s *Scanner) ScanAfterDot() (int, string) {
	return s.scanQualified(false)
}

// ScanWithCommentsAfterDot applies qualified-identifier rules while returning
// ordinary comments. Callers must retain dot context across those comments.
func (s *Scanner) ScanWithCommentsAfterDot() (int, string) {
	return s.scanQualified(true)
}

func (s *Scanner) scanQualified(comments bool) (int, string) {
	s.identifierAfterDot = true
	defer func() { s.identifierAfterDot = false }()
	return s.scan(comments)
}

// ScanWithComments retains the authoritative lexer rules while exposing ordinary comments.
func (s *Scanner) ScanWithComments() (int, string) { return s.scan(true) }

func (s *Scanner) scan(comments bool) (int, string) {
	for {
		s.scanCheckpoint()
		token, value := s.scanToken(comments)
		if token != skippedScannerToken {
			return token, value
		}
	}
}
func (s *Scanner) scanToken(comments bool) (int, string) {
	if s.MysqlSpecialComment != nil {
		msc := s.MysqlSpecialComment
		tok, val := msc.scan(comments)
		if tok != 0 {
			s.lastAtQuoted = msc.lastAtQuoted
			s.lastSysVarScope = msc.lastSysVarScope
			s.lastSysVarComponents = append(s.lastSysVarComponents[:0], msc.lastSysVarComponents...)
			return tok, val
		}
		s.MysqlSpecialComment = nil
	}
	s.PrePos = s.Pos
	s.skipBlank()
	if size := supplementaryUTF8SequenceSizeAt(s.buf, s.Pos); size != 0 {
		start := s.Pos
		s.incN(size)
		return LEX_ERROR, s.buf[start:s.Pos]
	}
	switch ch := s.cur(); {
	case ch == '@':
		s.lastAtQuoted = false
		s.lastSysVarScope = ""
		s.lastSysVarComponents = s.lastSysVarComponents[:0]
		tokenID := AT_ID
		s.inc()
		s.skipBlank()
		if s.cur() == '@' {
			tokenID = AT_AT_ID
			s.inc()
		} else if s.cur() == '\'' || s.cur() == '"' {
			return int('@'), ""
		} else if s.cur() == ',' {
			return tokenID, ""
		}
		var tID int
		var tBytes string
		if s.cur() == '`' {
			s.lastAtQuoted = true
			s.inc()
			tID, tBytes = s.scanLiteralIdentifier()
		} else if s.cur() == eofChar {
			return LEX_ERROR, ""
		} else {
			tID, tBytes = s.scanIdentifier(tokenID != AT_AT_ID)
		}
		if tID == LEX_ERROR {
			return tID, ""
		}
		if tokenID == AT_AT_ID {
			var ok bool
			tBytes, ok = s.scanSystemVarTail(tBytes, s.lastAtQuoted)
			if !ok {
				return LEX_ERROR, ""
			}
		}
		return tokenID, tBytes
	case isUnquotedIdentifierLetterAt(s.buf, s.Pos):
		if ch == 'X' || ch == 'x' {
			if s.peek(1) == '\'' {
				s.incN(2)
				return s.scanHex()
			}
		}
		if ch == 'B' || ch == 'b' {
			if s.peek(1) == '\'' {
				s.incN(2)
				return s.scanBitLiteral()
			}
		}
		if (ch == 'N' || ch == 'n') && s.digestMode && !s.identifierAfterDot {
			if s.peek(1) == '\'' {
				s.incN(2)
				return s.scanString('\'', STRING)
			}
		}
		if ch == '$' {
			typ, str := s.scanIdentifier(false)
			if s.cur() != '$' {
				return typ, str
			} else {
				// this is a dollar sign string
				strTyp, strStr := s.scanString('$', STRING)
				tagTyp, tagStr := s.scanIdentifier(false)
				if tagTyp == LEX_ERROR {
					return tagTyp, tagStr
				}
				if tagStr != str {
					return LEX_ERROR, string(byte(s.cur()))
				}
				s.inc()
				return strTyp, strStr
			}

		}

		if ch == '_' {
			// A qualified-name component never consumes the introducer: after
			// `t.`, `_utf8mb4` must stay a plain identifier even when an
			// introducer-shaped literal follows, preserving the token stream
			// qualified names had before introducer consumption (issue #22157).
			if !s.identifierAfterDot {
				if introducerLen, ok := s.matchCharsetIntroducer(); ok {
					if s.preserveCharsetIntroducer {
						val := s.buf[s.Pos : s.Pos+introducerLen]
						s.incN(introducerLen)
						return UNDERSCORE_BINARY, val
					}
					s.incN(introducerLen)
					if !s.skipBlankAndCommentsInPlace() {
						return LEX_ERROR, ""
					}
					if s.cur() == '\'' {
						s.inc()
						return s.scanString('\'', STRING)
					}
					if s.cur() == '"' && !s.sqlMode.Has(SQLModeANSIQuotes) {
						s.inc()
						return s.scanString('"', STRING)
					}
					if (s.cur() == 'b' || s.cur() == 'B') && s.peek(1) == '\'' {
						s.incN(2)
						return s.scanBitLiteral()
					}
					if s.cur() == '0' && (s.peek(1) == 'b' || s.peek(1) == 'B') {
						token, value := s.scanNumber()
						if token != BIT_LITERAL {
							return LEX_ERROR, value
						}
						return token, value
					}
					// A character-set-introduced hex literal is text, not a
					// binary HEXNUM or a width-constrained CAST. Decode through
					// STRING so binding infers the original character width.
					if s.cur() == '0' && (s.peek(1) == 'x' || s.peek(1) == 'X') {
						token, value := s.scanNumber()
						if token != HEXNUM {
							return LEX_ERROR, value
						}
						digits := value[2:]
						if len(digits)%2 == 1 {
							digits = "0" + digits
						}
						decoded, err := hex.DecodeString(digits)
						if err != nil {
							return LEX_ERROR, value
						}
						return STRING, string(decoded)
					}
					s.incN(2) // X'
					token, value := s.scanHex()
					if token != HEXNUM {
						return token, value
					}
					decoded, err := hex.DecodeString(value[2:])
					if err != nil {
						return LEX_ERROR, value
					}
					return STRING, string(decoded)
				}
			}
			return s.scanIdentifier(false)
		}
		return s.scanIdentifier(false)

	case isDigit(ch):
		return s.scanNumber()
	case ch == ':':
		if s.peek(1) == '=' {
			s.incN(2)
			return ASSIGNMENT, ""
		}
		if s.peek(1) == ':' {
			s.incN(2)
			return TYPECAST, ""
		}

		// Like mysql -h ::1 ?
		id, str := s.scanBindVar()
		if id == LEX_ERROR {
			// test for 'label:'
			s.skipBlank()
			// LOOP WHILE REPEAT
			if s.cur() != 'L' && s.cur() != 'l' && s.cur() != 'W' && s.cur() != 'w' && s.cur() != 'R' && s.cur() != 'r' {
				return id, str
			}
			return ':', ""
		} else {
			return id, str
		}
	case ch == ';':
		s.inc()
		return ';', ""
	case ch == '.' && isDigit(s.peek(1)):
		return s.scanNumber()
	case ch == '/':
		s.inc()
		switch s.cur() {
		case '/':
			s.inc()
			id, str := s.scanCommentTypeLine(2)
			if comments || id == LEX_ERROR {
				return id, str
			}
			return skippedScannerToken, ""
		case '*':
			s.inc()
			start := s.Pos - 2
			switch s.cur() {
			case '!':
				s.inc()
				commentVersion, valid := s.readVersion()
				if !valid {
					return LEX_ERROR, ""
				}
				if commentVersion > version.MySQLCompatibilityVersion {
					id, str := s.scanCommentTypeBlock(start)
					if comments || id == LEX_ERROR {
						return id, str
					}
					return skippedScannerToken, ""
				}
				s.CommentFlag = true
				return skippedScannerToken, ""
			default:
				id, str := s.scanCommentTypeBlock(start)
				if comments || id == LEX_ERROR {
					return id, str
				}
				return skippedScannerToken, ""
			}
		default:
			return int(ch), ""
		}
	case ch == '*':
		if !s.CommentFlag {
			return s.stepBackOneChar(ch, comments)
		}
		s.inc()
		switch s.cur() {
		case '/':
			s.CommentFlag = false
			s.inc()
			if s.executableCommentEnd == 0 {
				s.executableCommentEnd = s.Pos
			}
			return skippedScannerToken, ""
		default:
			return s.stepBackOneChar(ch, comments)
		}
	case ch == '\'':
		if !s.CommentFlag || s.digestMode {
			return s.stepBackOneChar(ch, comments)
		}
		s.inc()
		if s.cur() == '+' {
			s.inc()
			if s.cur() == '\'' {
				s.inc()
				return skippedScannerToken, ""
			}
			return s.scanStringAddPlus(ch, STRING)
		}
		return s.scanString(ch, STRING)
	case ch == '#':
		s.inc()
		id, str := s.scanCommentTypeLine(1)
		if comments || id == LEX_ERROR {
			return id, str
		}
		return skippedScannerToken, ""
	default:
		return s.stepBackOneChar(ch, comments)
	}
}

// TakeExecutableCommentEnd returns the byte offset immediately after the first
// executable-comment terminator scanned since the previous call.
func (s *Scanner) TakeExecutableCommentEnd() int {
	end := s.executableCommentEnd
	s.executableCommentEnd = 0
	return end
}

// mysqlCharsetIntroducers lists all MySQL 8.4 character set introducers
// (with leading '_', lowercased), excluding _binary which is handled as the
// UNDERSCORE_BINARY keyword token.
var mysqlCharsetIntroducers = map[string]struct{}{
	"_armscii8": {},
	"_ascii":    {},
	"_big5":     {},
	"_cp1250":   {},
	"_cp1251":   {},
	"_cp1256":   {},
	"_cp1257":   {},
	"_cp850":    {},
	"_cp852":    {},
	"_cp866":    {},
	"_cp932":    {},
	"_dec8":     {},
	"_eucjpms":  {},
	"_euckr":    {},
	"_gb18030":  {},
	"_gb2312":   {},
	"_gbk":      {},
	"_geostd8":  {},
	"_greek":    {},
	"_hebrew":   {},
	"_hp8":      {},
	"_keybcs2":  {},
	"_koi8r":    {},
	"_koi8u":    {},
	"_latin1":   {},
	"_latin2":   {},
	"_latin5":   {},
	"_latin7":   {},
	"_macce":    {},
	"_macroman": {},
	"_sjis":     {},
	"_swe7":     {},
	"_tis620":   {},
	"_ucs2":     {},
	"_ujis":     {},
	"_utf16":    {},
	"_utf16le":  {},
	"_utf32":    {},
	"_utf8":     {},
	"_utf8mb3":  {},
	"_utf8mb4":  {},
}

func (s *Scanner) isCharsetIntroducer() bool {
	// The introducer name is matched case-insensitively, like MySQL.
	const charsetIntroducer = "_utf8mb4"
	end := s.Pos + len(charsetIntroducer)
	if end > len(s.buf) || !strings.EqualFold(s.buf[s.Pos:end], charsetIntroducer) {
		return false
	}

	pos := end
	for pos < len(s.buf) {
		switch s.buf[pos] {
		case ' ', '\n', '\r', '\t':
			pos++
			continue
		}
		break
	}
	return pos < len(s.buf) && (s.buf[pos] == '\'' ||
		(pos > end && pos+1 < len(s.buf) && (s.buf[pos] == 'x' || s.buf[pos] == 'X') && s.buf[pos+1] == '\'') ||
		(pos > end && pos+1 < len(s.buf) && s.buf[pos] == '0' && (s.buf[pos+1] == 'x' || s.buf[pos+1] == 'X')))
}

func (s *Scanner) matchCharsetIntroducer() (int, bool) {
	if !s.digestMode && !s.preserveCharsetIntroducer {
		if s.isCharsetIntroducer() {
			return len("_utf8mb4"), true
		}
		return 0, false
	}
	if s.Pos >= len(s.buf) || s.buf[s.Pos] != '_' {
		return 0, false
	}
	end := s.Pos + 1
	for end < len(s.buf) {
		ch := s.buf[end]
		if ('a' <= ch && ch <= 'z') || ('A' <= ch && ch <= 'Z') || ('0' <= ch && ch <= '9') {
			end++
			continue
		}
		break
	}
	introducerLen := end - s.Pos
	if introducerLen < 4 || introducerLen > 9 {
		return 0, false
	}
	if end < len(s.buf) && isUnquotedIdentifierLetterAt(s.buf, end) {
		return 0, false
	}
	if _, ok := mysqlCharsetIntroducers[toLowerASCII(s.buf[s.Pos:end])]; !ok {
		return 0, false
	}

	lookahead := *s
	lookahead.Pos = end
	if !lookahead.skipBlankAndCommentsInPlace() {
		return 0, false
	}
	pos := lookahead.Pos
	if pos >= len(s.buf) {
		return 0, false
	}
	if s.buf[pos] == '\'' || (s.buf[pos] == '"' && !s.sqlMode.Has(SQLModeANSIQuotes)) {
		return introducerLen, true
	}
	if pos > end && pos+1 < len(s.buf) {
		ch := s.buf[pos]
		next := s.buf[pos+1]
		if ((ch == 'x' || ch == 'X' || ch == 'b' || ch == 'B') && next == '\'') ||
			(ch == '0' && (next == 'x' || next == 'X' || next == 'b' || next == 'B')) {
			return introducerLen, true
		}
	}
	return 0, false
}

// ScanComment finds all Comment (/*  */, //) until gets EOF or LEX_ERROR
func (s *Scanner) ScanComment() (int, string) {
	s.PrePos = s.Pos
	for {
		s.skipBlank()
		ch := s.cur()
		for ch != '/' && ch != eofChar {
			s.inc()
			ch = s.cur()
		}

		if ch == eofChar {
			break
		}

		s.inc()
		switch s.cur() {
		case '/': // //
			s.inc()
			return s.scanCommentTypeLine(2)
		case '*': // /*
			s.inc()
			return s.scanCommentTypeBlock(s.Pos - 2)
		}
	}
	return eofChar, ""
}

func EofChar() int {
	return eofChar
}

// readVersion consumes the complete immediate ASCII digit run. Unlike MySQL's
// five-digit format, longer guards are compared as a whole, including leading
// zeros, so version digits never become SQL tokens. Short guards remain invalid.
func (s *Scanner) readVersion() (int, bool) {
	start := s.Pos
	value := 0
	const cap = version.MySQLCompatibilityVersion + 1
	for isDigit(s.cur()) {
		if value < cap {
			// value is bounded before multiplication, even for arbitrarily long runs.
			value = min(value*10+int(s.cur()-'0'), cap)
		}
		s.inc()
	}
	return value, s.Pos == start || s.Pos-start >= 5
}

func (s *Scanner) stepBackOneChar(ch uint16, comments bool) (int, string) {
	s.inc()
	switch ch {
	case eofChar:
		if s.CommentFlag {
			return LEX_ERROR, ""
		}
		return 0, ""
	case '=', ',', '(', ')', '+', '*', '%', '^', '~', '{', '}', '[', ']':
		// '[' and ']' delimit SQL/PGQ edge patterns in GRAPH_TABLE.
		return int(ch), ""
	case '&':
		if s.cur() == '&' {
			s.inc()
			return AND, ""
		}
		return int(ch), ""
	case '|':
		if s.cur() == '|' {
			s.inc()
			if s.sqlMode.Has(SQLModePipesAsConcat) {
				return PIPE_CONCAT, ""
			}
			return OR, ""
		}
		return int(ch), ""
	case '?':
		// mysql's situation
		s.posVarIndex++
		buf := make([]byte, 0, 8)
		buf = append(buf, ":v"...)
		buf = strconv.AppendInt(buf, int64(s.posVarIndex), 10)
		return VALUE_ARG, string(buf)
	case '.':
		return int(ch), ""
	case '#':
		return s.scanCommentTypeLine(1)
	case '-':
		switch s.cur() {
		case '-':
			nextChar := s.peek(1)
			if nextChar == ' ' || nextChar == '\n' || nextChar == '\t' || nextChar == '\r' || nextChar == eofChar {
				s.inc()
				id, str := s.scanCommentTypeLine(2)
				if comments || id == LEX_ERROR {
					return id, str
				}
				return skippedScannerToken, ""
			}
		case '>':
			s.inc()
			if s.cur() == '>' {
				s.inc()
				return LONG_ARROW, ""
			}
			return ARROW, ""
		}
		return int(ch), ""
	case '<':
		switch s.cur() {
		case '>':
			s.inc()
			return NE, ""
		case '<':
			s.inc()
			return SHIFT_LEFT, ""
		case '=':
			s.inc()
			switch s.cur() {
			case '>':
				s.inc()
				return NULL_SAFE_EQUAL, ""
			default:
				return LE, ""
			}
		default:
			return int(ch), ""
		}
	case '>':
		switch s.cur() {
		case '=':
			s.inc()
			return GE, ""
		case '>':
			s.inc()
			return SHIFT_RIGHT, ""
		default:
			return int(ch), ""
		}
	case '!':
		if s.cur() == '=' {
			s.inc()
			return NE, ""
		}
		return int(ch), ""
	case '\'':
		return s.scanString(ch, STRING)
	case '"':
		if s.sqlMode.Has(SQLModeANSIQuotes) {
			return s.scanLiteralIdentifierWithDelim('"')
		}
		return s.scanString(ch, STRING)
	case '`':
		return s.scanLiteralIdentifier()
	default:
		return LEX_ERROR, string(byte(ch))
	}
}

func (s *Scanner) scanString(delim uint16, typ int) (int, string) {
	if delim == '$' {
		s.inc() // advance the first '$'
	}
	ch := s.cur()
	buf := &s.strBuilder
	defer s.strBuilder.Reset()
	for s.Pos < len(s.buf) {
		if ch == delim {
			if delim != '$' {
				s.inc()
			} else {
				return typ, buf.String()
			}
			if s.cur() != delim {
				return typ, buf.String()
			}
		} else if ch == '\\' && delim != '$' && !s.sqlMode.Has(SQLModeNoBackslashEscapes) {
			ch = handleEscape(s, buf)
			if ch == eofChar {
				break
			}
		}
		buf.WriteByte(byte(ch))
		if s.Pos < len(s.buf) {
			s.inc()
			ch = s.cur()
		}
	}
	return LEX_ERROR, buf.String()
}

func (s *Scanner) scanStringAddPlus(delim uint16, typ int) (int, string) {
	if delim == '$' {
		s.inc() // advance the first '$'
	}
	ch := s.cur()
	buf := &s.strBuilder
	defer s.strBuilder.Reset()
	buf.WriteByte(byte('+'))
	for s.Pos < len(s.buf) {
		if ch == delim {
			if delim != '$' {
				s.inc()
			} else {
				return typ, buf.String()
			}
			if s.cur() != delim {
				return typ, buf.String()
			}
		} else if ch == '\\' && delim != '$' && !s.sqlMode.Has(SQLModeNoBackslashEscapes) {
			ch = handleEscape(s, buf)
			if ch == eofChar {
				break
			}
		}
		buf.WriteByte(byte(ch))
		if s.Pos < len(s.buf) {
			s.inc()
			ch = s.cur()
		}
	}
	return LEX_ERROR, buf.String()
}

func handleEscape(s *Scanner, buf *bytes.Buffer) uint16 {
	s.inc()
	ch0 := s.cur()
	switch ch0 {
	case 'n':
		ch0 = '\n'
	case '0':
		ch0 = 0
	case 'b':
		ch0 = 8
	case 'Z':
		ch0 = 26
	case 'r':
		ch0 = '\r'
	case 't':
		ch0 = '\t'
	case '%', '_':
		buf.WriteByte('\\')
	}
	return ch0
}

// scanLiteralIdentifier scans an identifier enclosed by backticks. If the identifier
// is a simple literal, it'll be returned as a slice of the input buffer. If the identifier
// contains escape sequences, this function will fall back to scanLiteralIdentifierSlow
func (s *Scanner) scanLiteralIdentifier() (int, string) {
	return s.scanLiteralIdentifierWithDelim('`')
}

func (s *Scanner) scanLiteralIdentifierWithDelim(delim uint16) (int, string) {
	start := s.Pos
	for {
		switch s.cur() {
		case delim:
			if s.peek(1) != delim {
				if s.Pos == start {
					return LEX_ERROR, ""
				}
				s.inc()
				return QUOTE_ID, s.buf[start : s.Pos-1]
			}

			var buf strings.Builder
			buf.WriteString(s.buf[start:s.Pos])
			s.inc()
			return s.scanLiteralIdentifierSlow(&buf, delim)
		case eofChar:
			// Premature EOF.
			return LEX_ERROR, s.buf[start:s.Pos]
		default:
			s.inc()
		}
	}
}

// scanLiteralIdentifierSlow scans an identifier surrounded by backticks which may
// contain escape sequences instead of it. This method is only called from
// scanLiteralIdentifier once the first escape sequence is found in the identifier.
// The provided `buf` contains the contents of the identifier that have been scanned
// so far.
func (s *Scanner) scanLiteralIdentifierSlow(buf *strings.Builder, delim uint16) (int, string) {
	delimSeen := true
	for {
		if delimSeen {
			if s.cur() != delim {
				break
			}
			delimSeen = false
			buf.WriteByte(byte(delim))
			s.inc()
			continue
		}
		// The previous char was not the identifier delimiter.
		switch s.cur() {
		case delim:
			delimSeen = true
		case eofChar:
			// Premature EOF.
			return LEX_ERROR, buf.String()
		default:
			buf.WriteByte(byte(s.cur()))
			// keep scanning
		}
		s.inc()
	}
	return QUOTE_ID, buf.String()
}

// scanCommentTypeBlock scans a '/*' delimited comment;
// assumes the opening prefix has already been scanned. start is the opening
// slash, including for ignored executable comments whose guard was consumed.
// Like ordinary block comments, ignored guards end at the first */; they do not
// interpret SQL quotes or add support for nested comments.
func (s *Scanner) scanCommentTypeBlock(start int) (int, string) {
	for {
		if s.cur() == '*' {
			s.inc()
			if s.cur() == '/' {
				s.inc()
				break
			}
			continue
		}
		if s.cur() == eofChar {
			return LEX_ERROR, s.buf[start:s.Pos]
		}
		s.inc()
	}
	return COMMENT, s.buf[start:s.Pos]
}

// scanMySQLSpecificComment scans a MySQL comment pragma, which always starts with '//*`
/*func (s *Scanner) scanMySQLSpecificComment() (int, string) {
	start := s.Pos - 3
	for {
		if s.cur() == '*' {
			s.inc()
			if s.cur() == '/' {
				s.inc()
				break
			}
			continue
		}
		if s.cur() == eofChar {
			return LEX_ERROR, s.buf[start:s.Pos]
		}
		s.inc()
	}

	_, sql := ExtractMysqlComment(s.buf[start:s.Pos])

	s.MysqlSpecialComment = NewScanner(s.dialectType, sql)

	return skippedScannerToken, ""
}*/

// ExtractMysqlComment extracts the version and SQL from a comment-only query
// such as /*!50708 sql here */
func ExtractMysqlComment(sql string) (string, string) {
	sql = sql[3 : len(sql)-2]

	digitCount := 0
	endOfVersionIndex := strings.IndexFunc(sql, func(c rune) bool {
		digitCount++
		return !unicode.IsDigit(c) || digitCount == 6
	})
	if endOfVersionIndex < 0 {
		return "", ""
	}
	if endOfVersionIndex < 5 {
		endOfVersionIndex = 0
	}
	version := sql[0:endOfVersionIndex]
	innerSQL := strings.TrimFunc(sql[endOfVersionIndex:], unicode.IsSpace)

	return version, innerSQL
}

// scanCommentTypeLine scans a SQL line-comment, which is applied until the end
// of the line. The given prefix length varies based on whether the comment
// is started with '//', '--' or '#'.
func (s *Scanner) scanCommentTypeLine(prefixLen int) (int, string) {
	start := s.Pos - prefixLen
	for s.cur() != eofChar {
		if s.cur() == '\n' {
			s.inc()
			break
		}
		s.inc()
	}
	return COMMENT, s.buf[start:s.Pos]
}

// ?
// scanBindVar scans a bind variable; assumes a ':' has been scanned right before
func (s *Scanner) scanBindVar() (int, string) {
	start := s.Pos
	token := VALUE_ARG

	s.inc()
	if s.cur() == ':' {
		token = LIST_ARG
		s.inc()
	}
	if !isLetter(s.cur()) {
		return LEX_ERROR, s.buf[start:s.Pos]
	}
	for {
		ch := s.cur()
		if !isLetter(ch) && !isDigit(ch) && ch != '.' {
			break
		}
		s.inc()
	}
	return token, s.buf[start:s.Pos]
}

// scanNumber scans any SQL numeric literal, either floating point or integer
func (s *Scanner) scanNumber() (int, string) {
	start := s.Pos
	token := INTEGRAL
	canPromoteToIdentifier := true

	if s.cur() == '.' {
		token = FLOAT
		canPromoteToIdentifier = false
		s.inc()
		s.scanMantissa(10)
		goto exponent
	}

	// 0x construct.
	if s.cur() == '0' {
		s.inc()
		if s.cur() == 'x' || s.cur() == 'X' {
			token = HEXNUM
			s.inc()
			p1 := s.Pos
			s.scanMantissa(16)
			p2 := s.Pos
			if p1 == p2 || isDigit(s.cur()) {
				token = ID
				if s.cur() != eofChar {
					if typ, str := s.scanIdentifier(false); typ == LEX_ERROR {
						return typ, str
					}
				}
				return token, toLowerASCII(s.buf[start:s.Pos])
			}

			goto exit
		} else if s.cur() == 'b' || s.cur() == 'B' {
			token = BIT_LITERAL
			s.inc()
			p1 := s.Pos
			s.scanMantissa(2)
			p2 := s.Pos
			if p1 == p2 || isDigit(s.cur()) {
				token = ID
				if s.cur() != eofChar {
					if typ, str := s.scanIdentifier(false); typ == LEX_ERROR {
						return typ, str
					}
				}
				return token, toLowerASCII(s.buf[start:s.Pos])
			}

			goto exit
		}
	}

	s.scanMantissa(10)

	if s.cur() == '.' {
		token = FLOAT
		canPromoteToIdentifier = false
		s.inc()
		s.scanMantissa(10)
	}

exponent:
	if s.cur() == 'e' || s.cur() == 'E' {
		if s.peek(1) == '+' || s.peek(1) == '-' {
			token = FLOAT
			canPromoteToIdentifier = false
			s.incN(2)
		} else if digitVal(s.peek(1)) < 10 {
			token = FLOAT
			s.inc()
		} else {
			if !canPromoteToIdentifier {
				// A dotted mantissa cannot leave an invalid exponent as an alias.
				s.inc()
				return LEX_ERROR, s.buf[start:s.Pos]
			}
			goto exit
		}
		s.scanMantissa(10)
	}

exit:
	if canPromoteToIdentifier && isUnquotedIdentifierLetterAt(s.buf, s.Pos) {
		// TODO: optimize
		token = ID
		s.scanIdentifier(false)
	}

	return token, toLowerASCII(s.buf[start:s.Pos])
}

func (s *Scanner) scanIdentifier(isVariable bool) (int, string) {
	token, text := s.scanIdentifierToken(isVariable)
	if token != BEGIN || s.aliasFollowerLookahead {
		return token, text
	}
	// BEGIN's transaction/block lookahead used to recursively scan a chain of
	// BEGIN identifiers. Only the first follower can make this token a plain
	// transaction BEGIN; deeper success means SPBEGIN. Every error propagates
	// without rewinding. Match the existing position-only rewind, including
	// the intentionally unchanged Line/Col produced by lookahead.
	position := s.Pos
	nested := false
	for {
		s.scanCheckpoint()
		s.skipBlank()
		if s.cur() == ';' || s.cur() == eofChar {
			s.Pos = position
			if nested {
				return SPBEGIN, text
			}
			return BEGIN, text
		}
		// A quoted label can start the block body. Leave it for Scan to consume.
		if ch := s.cur(); ch == '`' || ch == '"' && s.sqlMode.Has(SQLModeANSIQuotes) {
			s.Pos = position
			return SPBEGIN, text
		}
		next, nextText := s.scanIdentifierToken(false)
		if next == LEX_ERROR {
			return next, nextText
		}
		if next == BEGIN {
			nested = true
			continue
		}
		s.Pos = position
		if !nested && (next == WORK || next == TRANSACTION) {
			return BEGIN, text
		}
		return SPBEGIN, text
	}
}

// scanIdentifierToken recognizes one identifier without BEGIN lookahead.
func (s *Scanner) scanIdentifierToken(isVariable bool) (int, string) {
	start := s.Pos
	if size := supplementaryUTF8SequenceSizeAt(s.buf, s.Pos); size != 0 {
		s.incN(size)
		return LEX_ERROR, s.buf[start:s.Pos]
	}
	if ch := s.cur(); !isUnquotedIdentifierLetterAt(s.buf, s.Pos) && !isDigit(ch) && !(isVariable && isCarat(ch)) {
		s.inc()
		return LEX_ERROR, s.buf[start:s.Pos]
	}

	dollarFlag := false
	if s.cur() == '$' {
		dollarFlag = true
	}
	s.inc()

	for {
		s.scanCheckpoint()
		ch := s.cur()
		if ch == '$' && dollarFlag {
			break
		}
		if !isUnquotedIdentifierLetterAt(s.buf, s.Pos) && !isDigit(ch) && ch != '@' && !(isVariable && isCarat(ch)) {
			break
		}
		if ch == '@' {
			break
		}

		s.inc()
	}
	keywordName := s.buf[start:s.Pos]
	// MySQL permits even reserved words as unquoted qualified name components.
	// Classify here so BEGIN and other contextual keywords cannot look ahead.
	if s.identifierAfterDot && !isVariable {
		return ID, keywordName
	}
	lower := strings.ToLower(keywordName)
	if keywordID, found := keywords[lower]; found {
		isSensitive := isSQLModeSensitiveFunctionName(lower)
		if !isSensitive && s.digestSQLModeSensitiveFunctions {
			isSensitive = isDigestSQLModeSensitiveFunctionName(lower)
		}
		if isSensitive && !s.sqlMode.Has(SQLModeIgnoreSpace) {
			pos := s.skipBlankAndCommentsFrom(s.Pos)
			if pos != s.Pos && pos < len(s.buf) && s.buf[pos] == '(' {
				return ID, keywordName
			}
		}
		if lower == "within" {
			if s.withinGroupPhraseAhead(s.Pos) {
				return keywordID, keywordName
			}
			return ID, keywordName
		}
		// SOUNDS is non-reserved, including as an implicit SELECT alias.
		// Only the two-word predicate needs the keyword token.
		if lower == "sounds" {
			if s.soundsPhraseLookahead {
				return ID, keywordName
			}
			lookahead := *s
			lookahead.soundsPhraseLookahead = true
			next, _ := lookahead.Scan()
			if next != LIKE {
				return ID, keywordName
			}
		}
		if lower == "offset" && !s.aliasFollowerLookahead && !s.offsetClauseAhead() {
			return ID, keywordName
		}
		return keywordID, keywordName
	}
	// dual must always be case-insensitive
	if lower == "dual" {
		return ID, keywordName
	}
	return ID, keywordName
}

// offsetClauseAhead distinguishes the query clause from OFFSET used as an
// implicit alias. OFFSET is intentionally non-reserved, so a trailing OFFSET
// or one followed by another clause must remain an identifier. If the next
// token can start an expression, the parser receives the OFFSET keyword.
func (s *Scanner) offsetClauseAhead() bool {
	lookahead := *s
	lookahead.aliasFollowerLookahead = true
	negated := false
	for {
		// Preserve OFFSET(...) as a non-reserved function name. OFFSET
		// followed by a parenthesized expression with whitespace is different.
		if lookahead.Pos < len(lookahead.buf) && lookahead.buf[lookahead.Pos] == '(' {
			return negated
		}
		pos := lookahead.skipBlankAndCommentsFrom(lookahead.Pos)
		if hasKeywordAt(lookahead.buf, pos, "offset") {
			return negated
		}
		next, _ := lookahead.Scan()
		if next != OFFSET {
			return (!isOffsetAliasFollower(next)) != negated
		}
		// The next OFFSET is a follower iff its own classification returns
		// OFFSET rather than ID. Each deferred level therefore negates the
		// next boolean; no input-sized Go call stack or work slice is needed.
		negated = !negated
	}
}

// isOffsetAliasFollower is the complete union of tokens that may immediately
// follow a projection or table alias in the query grammar. Keep the groups in
// grammar order: SELECT clauses, query suffixes, set operations, joins, table
// index hints, and statement/table-reference terminators.
func isOffsetAliasFollower(next int) bool {
	switch next {
	case 0, int(','), int(')'), int('}'), int(';'),
		FROM, WHERE, GROUP, HAVING,
		INTERVAL, FILL, ORDER, LIMIT, OFFSET, BY, INTO, FOR, LOCK,
		UNION, EXCEPT, INTERSECT, MINUS, RETURNING,
		JOIN, STRAIGHT_JOIN, LEFT, RIGHT, FULL, INNER, OUTER, CROSS, NATURAL,
		APPLY, DEDUP, CENTROIDX, ON, USING, SET, USE, FORCE, IGNORE:
		return true
	default:
		return false
	}
}

func isTableFactorStart(previous int) bool {
	switch previous {
	case FROM, JOIN, STRAIGHT_JOIN, APPLY, USING:
		return true
	default:
		return false
	}
}

// offsetAliasColumnListAhead reports whether the text following OFFSET is a
// parenthesized identifier list. The lexer uses it only after a closing ')'
// to preserve the pre-existing derived-table form `(...) offset (c1, c2)`.
func (s *Scanner) offsetAliasColumnListAhead() bool {
	pos := s.skipBlankAndCommentsFrom(s.Pos)
	if pos >= len(s.buf) || s.buf[pos] != '(' {
		return false
	}
	pos++

	for {
		pos = s.skipBlankAndCommentsFrom(pos)
		var ok bool
		pos, ok = scanAliasIdentifierFrom(s.buf, pos, s.sqlMode.Has(SQLModeANSIQuotes))
		if !ok {
			return false
		}
		pos = s.skipBlankAndCommentsFrom(pos)
		if pos >= len(s.buf) {
			return false
		}
		switch s.buf[pos] {
		case ')':
			return true
		case ',':
			pos++
		default:
			return false
		}
	}
}

func scanAliasIdentifierFrom(sql string, pos int, ansiQuotes bool) (int, bool) {
	if pos >= len(sql) {
		return pos, false
	}
	if sql[pos] == '`' || (sql[pos] == '"' && ansiQuotes) {
		quote := sql[pos]
		for pos = pos + 1; pos < len(sql); pos++ {
			if sql[pos] != quote {
				continue
			}
			if pos+1 < len(sql) && sql[pos+1] == quote {
				pos++
				continue
			}
			return pos + 1, true
		}
		return pos, false
	}
	if !isLetter(uint16(sql[pos])) {
		return pos, false
	}
	for pos++; pos < len(sql); pos++ {
		ch := uint16(sql[pos])
		if !isLetter(ch) && !isDigit(ch) && ch != '@' {
			break
		}
	}
	return pos, true
}

func (s *Scanner) withinGroupPhraseAhead(pos int) bool {
	pos = s.skipBlankAndCommentsFrom(pos)
	if !hasKeywordAt(s.buf, pos, "group") {
		return false
	}
	pos += len("group")
	pos = s.skipBlankAndCommentsFrom(pos)
	return pos < len(s.buf) && s.buf[pos] == '('
}

func isSystemVarScopeName(name string) bool {
	switch strings.ToLower(name) {
	case "global", "session", "local", "persist", "persist_only":
		return true
	default:
		return false
	}
}

func (s *Scanner) scanSystemVarIdent(adjacentToDot bool) (string, bool) {
	if s.Pos >= len(s.buf) {
		return "", false
	}
	if s.cur() == '`' {
		s.inc()
		varID, varName := s.scanLiteralIdentifier()
		if varID == LEX_ERROR || varName == "" {
			return "", false
		}
		return varName, true
	}
	if s.cur() == '"' && s.sqlMode.Has(SQLModeANSIQuotes) {
		s.inc()
		varID, varName := s.scanLiteralIdentifierWithDelim('"')
		if varID == LEX_ERROR || varName == "" {
			return "", false
		}
		return varName, true
	}
	if isUnquotedIdentifierLetterAt(s.buf, s.Pos) {
		varID, varName := s.scanIdentifierToken(false)
		if varID == LEX_ERROR || varName == "" {
			return "", false
		}
		return varName, true
	}
	if isDigit(s.cur()) {
		if adjacentToDot {
			varID, varName := s.scanIdentifierToken(false)
			if varID == LEX_ERROR || varName == "" {
				return "", false
			}
			return varName, true
		}
		start := s.Pos
		tok, _ := s.scanNumber()
		if tok != ID {
			return "", false
		}
		return s.buf[start:s.Pos], true
	}
	return "", false
}

func (s *Scanner) scanDottedSystemVarComponent() (string, bool) {
	savedPos, savedLine, savedCol := s.Pos, s.Line, s.Col
	savedCommentFlag, savedExecEnd := s.CommentFlag, s.executableCommentEnd
	restore := func() (string, bool) {
		s.Pos, s.Line, s.Col = savedPos, savedLine, savedCol
		s.CommentFlag, s.executableCommentEnd = savedCommentFlag, savedExecEnd
		return "", false
	}
	if !s.skipBlankAndCommentsInPlace() || s.Pos >= len(s.buf) || s.cur() != '.' {
		return restore()
	}
	s.inc()
	afterDotPos := s.Pos
	if !s.skipBlankAndCommentsInPlace() || s.Pos >= len(s.buf) {
		return restore()
	}
	if comp, ok := s.scanSystemVarIdent(s.Pos == afterDotPos); ok {
		return comp, true
	}
	return restore()
}

func (s *Scanner) scanSystemVarTail(prefix string, firstQuoted bool) (string, bool) {
	s.lastSysVarScope = ""
	s.lastSysVarComponents = s.lastSysVarComponents[:0]
	if firstQuoted && isExprAllowedSystemVarScope(prefix) {
		s.lastSysVarComponents = append(s.lastSysVarComponents, prefix)
		return prefix, true
	}
	if !firstQuoted && isSystemVarScopeName(prefix) {
		if comp1, ok := s.scanDottedSystemVarComponent(); ok {
			s.lastSysVarScope = prefix
			s.lastSysVarComponents = append(s.lastSysVarComponents, comp1)
			if comp2, ok2 := s.scanDottedSystemVarComponent(); ok2 {
				if isExprAllowedSystemVarScope(comp1) {
					return "", false
				}
				s.lastSysVarComponents = append(s.lastSysVarComponents, comp2)
				return prefix + "." + comp1 + "." + comp2, true
			}
			return prefix + "." + comp1, true
		}
	}
	s.lastSysVarComponents = append(s.lastSysVarComponents, prefix)
	if comp2, ok2 := s.scanDottedSystemVarComponent(); ok2 {
		s.lastSysVarComponents = append(s.lastSysVarComponents, comp2)
		return prefix + "." + comp2, true
	}
	return prefix, true
}

// skipBlankAndCommentsInPlace advances the scanner past whitespace and comments,
// preserving MySQL executable-comment version-guard semantics and CommentFlag.
func (s *Scanner) skipBlankAndCommentsInPlace() bool {
	for s.Pos < len(s.buf) {
		s.skipBlank()
		if s.Pos >= len(s.buf) {
			return true
		}
		if s.CommentFlag && s.cur() == '*' && s.peek(1) == '/' {
			s.CommentFlag = false
			s.incN(2)
			if s.executableCommentEnd == 0 {
				s.executableCommentEnd = s.Pos
			}
			continue
		}
		if s.cur() == '/' {
			switch s.peek(1) {
			case '/':
				s.incN(2)
				if id, _ := s.scanCommentTypeLine(2); id == LEX_ERROR {
					return false
				}
				continue
			case '*':
				start := s.Pos
				s.incN(2)
				if s.cur() == '!' {
					s.inc()
					commentVersion, valid := s.readVersion()
					if !valid {
						return false
					}
					if commentVersion > version.MySQLCompatibilityVersion {
						if id, _ := s.scanCommentTypeBlock(start); id == LEX_ERROR {
							return false
						}
						continue
					}
					s.CommentFlag = true
					continue
				}
				if id, _ := s.scanCommentTypeBlock(start); id == LEX_ERROR {
					return false
				}
				continue
			}
		}
		if s.cur() == '#' {
			s.inc()
			if id, _ := s.scanCommentTypeLine(1); id == LEX_ERROR {
				return false
			}
			continue
		}
		if s.cur() == '-' && s.peek(1) == '-' &&
			(s.Pos+2 == len(s.buf) || isMySQLDashCommentBlank(s.buf[s.Pos+2])) {
			s.incN(2)
			if id, _ := s.scanCommentTypeLine(2); id == LEX_ERROR {
				return false
			}
			continue
		}
		return true
	}
	return true
}

func (s *Scanner) skipBlankAndCommentsFrom(pos int) int {
	for {
		for pos < len(s.buf) {
			switch s.buf[pos] {
			case ' ', '\n', '\r', '\t':
				pos++
				continue
			}
			break
		}
		if pos >= len(s.buf) {
			return pos
		}
		switch {
		case strings.HasPrefix(s.buf[pos:], "/*"):
			end := strings.Index(s.buf[pos+2:], "*/")
			if end < 0 {
				return pos
			}
			pos += 2 + end + 2
			continue
		case strings.HasPrefix(s.buf[pos:], "//"):
			pos = skipLineCommentFrom(s.buf, pos+2)
			continue
		case s.buf[pos] == '#':
			pos = skipLineCommentFrom(s.buf, pos+1)
			continue
		case strings.HasPrefix(s.buf[pos:], "--") &&
			(pos+2 == len(s.buf) || isMySQLDashCommentBlank(s.buf[pos+2])):
			pos = skipLineCommentFrom(s.buf, pos+2)
			continue
		}
		return pos
	}
}

func hasKeywordAt(sql string, pos int, keyword string) bool {
	if pos+len(keyword) > len(sql) {
		return false
	}
	if !strings.EqualFold(sql[pos:pos+len(keyword)], keyword) {
		return false
	}
	if pos+len(keyword) == len(sql) {
		return true
	}
	nextPos := pos + len(keyword)
	next := uint16(sql[nextPos])
	return !isUnquotedIdentifierLetterAt(sql, nextPos) && !isDigit(next) && next != '@'
}

func skipLineCommentFrom(sql string, pos int) int {
	for pos < len(sql) {
		if sql[pos] == '\n' {
			return pos + 1
		}
		pos++
	}
	return pos
}

func isMySQLDashCommentBlank(ch byte) bool {
	return ch == ' ' || ch == '\n' || ch == '\r' || ch == '\t'
}

func (s *Scanner) scanBitLiteral() (int, string) {
	start := s.Pos
	s.scanMantissa(2)
	bit := "0b" + s.buf[start:s.Pos]
	if s.cur() != '\'' {
		return LEX_ERROR, bit
	}
	s.inc()
	return BIT_LITERAL, bit
}

func (s *Scanner) scanHex() (int, string) {
	start := s.Pos
	s.scanMantissa(16)
	hex := "0x" + s.buf[start:s.Pos]
	if s.cur() != '\'' {
		return LEX_ERROR, hex
	}
	s.inc()
	if len(hex)%2 != 0 {
		return LEX_ERROR, hex
	}
	return HEXNUM, hex
}

func (s *Scanner) scanMantissa(base int) {
	for digitVal(s.cur()) < base {
		s.inc()
	}
}

// PositionedErr holds context related to parser errros
type PositionedErr struct {
	Err    string
	Line   int
	Col    int
	Near   string
	LenStr string
}

func (p PositionedErr) Error() string {
	return fmt.Sprintf("%s at line %d column %d near \"%s\"%s;", p.Err, p.Line+1, p.Col, p.Near, p.LenStr)
}

func (s *Scanner) skipBlank() {
	ch := s.cur()
	for ch == ' ' || ch == '\n' || ch == '\r' || ch == '\t' {
		s.inc()
		ch = s.cur()
	}
}

func (s *Scanner) cur() uint16 {
	return s.peek(0)
}

func (s *Scanner) inc() {
	s.scanCheckpoint()
	if s.Pos >= len(s.buf) {
		return
	}
	if s.buf[s.Pos] == '\n' {
		s.Line++
		s.Col = 0
	}
	s.Pos++
	s.Col++
}

func (s *Scanner) incN(dist int) {
	for i := 0; i < dist; i++ {
		s.inc()
	}
}

func (s *Scanner) peek(dist int) uint16 {
	if s.Pos+dist >= len(s.buf) {
		return eofChar
	}
	return uint16(s.buf[s.Pos+dist])
}

// isUnquotedIdentifierLetterAt preserves invalid UTF-8 bytes from single-byte
// client encodings while rejecting valid supplementary UTF-8 sequences. MySQL
// permits Unicode identifier characters only in the BMP.
func isUnquotedIdentifierLetterAt(sql string, pos int) bool {
	if pos < 0 || pos >= len(sql) {
		return false
	}
	ch := uint16(sql[pos])
	if isLetter(ch) {
		return true
	}
	if ch < utf8.RuneSelf {
		return false
	}
	r, size := utf8.DecodeRuneInString(sql[pos:])
	return (size == 1 && r == utf8.RuneError) || r <= '\uFFFF'
}

func supplementaryUTF8SequenceSizeAt(sql string, pos int) int {
	if pos < 0 || pos >= len(sql) || sql[pos] < utf8.RuneSelf {
		return 0
	}
	r, size := utf8.DecodeRuneInString(sql[pos:])
	if size == 4 && r > '\uFFFF' {
		return size
	}
	return 0
}

// toLowerASCII retains raw client bytes. strings.ToLower cannot be used on an
// identifier that may contain invalid UTF-8 because it replaces those bytes
// with utf8.RuneError.
func toLowerASCII(value string) string {
	for i := 0; i < len(value); i++ {
		if value[i] >= 'A' && value[i] <= 'Z' {
			lower := []byte(value)
			for j := i; j < len(lower); j++ {
				if lower[j] >= 'A' && lower[j] <= 'Z' {
					lower[j] += 'a' - 'A'
				}
			}
			return string(lower)
		}
	}
	return value
}

func isLetter(ch uint16) bool {
	return 'a' <= ch && ch <= 'z' || 'A' <= ch && ch <= 'Z' || ch == '_' || ch == '$'
}

func isCarat(ch uint16) bool {
	return ch == '.' || ch == '"' || ch == '`' || ch == '\''
}

func digitVal(ch uint16) int {
	switch {
	case '0' <= ch && ch <= '9':
		return int(ch) - '0'
	case 'a' <= ch && ch <= 'f':
		return int(ch) - 'a' + 10
	case 'A' <= ch && ch <= 'F':
		return int(ch) - 'A' + 10
	}
	return 16 // larger than any legal digit val
}

func isDigit(ch uint16) bool {
	return '0' <= ch && ch <= '9'
}
