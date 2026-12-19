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
	"context"
	"encoding/hex"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"strings"
	"unicode"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	commonutil "github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

type MySQLParser struct {
	scanner Scanner
	lexer   Lexer
	// use this will save some memory allocation
	// parser  yyParserImpl
}

// JSONTablePolicyWarnings returns counts by statement index from the last
// successful parse. Statements without deprecated clause order have no entry.
func (p *MySQLParser) JSONTablePolicyWarnings() map[int]uint64 {
	return p.lexer.jsonTablePolicyWarnings
}

// MayHaveMultipleStatements is a conservative lexical preflight, not a syntax
// validator or statement splitter. Strings, identifiers and comments follow the
// same scanner and SQL mode as parsing. Compound statements and lexical errors
// can return true; only the parser can decide their actual statement boundaries.
func MayHaveMultipleStatements(sql, sqlMode string) bool {
	scanner := NewScannerWithSQLMode(dialect.MYSQL, sql, ParseSQLModeFlags(sqlMode))
	defer PutScanner(scanner)
	seenToken, delimiter := false, false
	for {
		token, _ := scanner.Scan()
		switch token {
		case 0, EofChar():
			return false
		case LEX_ERROR:
			return true
		case int(';'):
			delimiter = seenToken
		default:
			if delimiter {
				return true
			}
			seenToken = true
		}
	}
}

func integralToUint64(v any) uint64 {
	switch value := v.(type) {
	case int64:
		return uint64(value)
	case uint64:
		return value
	default:
		panic(fmt.Sprintf("unexpected integral type %T", v))
	}
}

func (p *MySQLParser) Parse(ctx context.Context, sql string, lower int64) ([]tree.Statement, error) {
	return p.ParseWithSQLMode(ctx, sql, lower, "")
}

func (p *MySQLParser) ParseWithSQLMode(ctx context.Context, sql string, lower int64, sqlMode string) ([]tree.Statement, error) {
	p.scanner.setSql(sql)
	p.scanner.setSQLMode(ParseSQLModeFlags(sqlMode))
	p.lexer.setScanner(&p.scanner, lower, ParseSQLModeFlags(sqlMode))

	/*
		The following can potentially save some memory allocation, but it exposes too much
		of yyParser internals, which is really yacc's business, not ours.
		I don't think it's worth it.

		p.parser.yySymType = &yySymType{}
		for i := 0; i < len(p.parser.stack); i++ {
			p.parser.stack[i] = yySymType{}
		}
		p.parser.char = 0
	*/

	if yyParse(&p.lexer) != 0 {
		for _, s := range p.lexer.stmts {
			s.Free()
		}
		return nil, p.lexer.scanner.LastError
	}
	if err := validateSelectIntoStatements(&p.lexer); err != nil {
		for _, s := range p.lexer.stmts {
			s.Free()
		}
		return nil, err
	}
	if len(p.lexer.stmts) == 0 {
		/**
		For CORNER CASE like:

		mysql> -- MySQL dump 10.13  Distrib 8.1.0, for macos11.7 (arm64)

		the input will be stripped to empty string, and the parser will return 0 stmts.
		but, the mysql server responds ok to the client.
		so, we return an EmptyStmt that does nothing beside responding ok.
		*/
		return []tree.Statement{&tree.EmptyStmt{}}, nil
	}
	return p.lexer.stmts, nil
}

// ParseWithSQLModeAndFragments returns the statements and their source spans
// from the same parse. The caller owns the statements just as for ParseWithSQLMode;
// the fragments do not refer to the parser's reusable lexer state.
func (p *MySQLParser) ParseWithSQLModeAndFragments(ctx context.Context, sql string, lower int64, sqlMode string) ([]tree.Statement, []SQLFragment, error) {
	stmts, err := p.ParseWithSQLMode(ctx, sql, lower, sqlMode)
	if err != nil {
		return nil, nil, err
	}
	return stmts, statementFragments(&p.lexer, sql, sqlMode), nil
}

// ParseFirstWithSQLMode parses the first top-level statement and returns the
// byte offset immediately after its delimiter. It stops the lexer as soon as
// the first statement is reduced, so compound statements are scanned once.
func (p *MySQLParser) ParseFirstWithSQLMode(ctx context.Context, sql string, lower int64, sqlMode string) (tree.Statement, int, error) {
	return p.parseFirstWithSQLMode(ctx, sql, lower, sqlMode, false)
}

// SQLContinuation retains the original unconsumed SQL and its lexical context.
// Keeping the suffix as a slice avoids copying it for every staged statement.
type SQLContinuation struct {
	SQL                 string
	InExecutableComment bool
}

// ParseFirstStatementWithSQLMode returns independently parseable statement text
// and the original continuation. Callers can execute SET sql_mode before parsing
// the continuation under the new mode, without scanning future SQL prematurely.
func (p *MySQLParser) ParseFirstStatementWithSQLMode(ctx context.Context, input SQLContinuation, lower int64, sqlMode string) (tree.Statement, string, SQLContinuation, error) {
	stmt, end, err := p.parseFirstWithSQLMode(ctx, input.SQL, lower, sqlMode, input.InExecutableComment)
	if err != nil {
		return nil, "", input, err
	}
	inComment := p.scanner.CommentFlag
	first := balanceExecutableComment(input.SQL[:end], input.InExecutableComment, inComment)
	return stmt, first, SQLContinuation{SQL: input.SQL[end:], InExecutableComment: inComment}, nil
}

func (p *MySQLParser) parseFirstWithSQLMode(ctx context.Context, sql string, lower int64, sqlMode string, inComment bool) (tree.Statement, int, error) {
	p.scanner.setSql(sql)
	p.scanner.CommentFlag = inComment
	p.scanner.setSQLMode(ParseSQLModeFlags(sqlMode))
	p.lexer.setScanner(&p.scanner, lower, ParseSQLModeFlags(sqlMode))
	p.lexer.parseFirst = true

	if yyParse(&p.lexer) != 0 {
		for _, s := range p.lexer.stmts {
			s.Free()
		}
		return nil, 0, p.lexer.scanner.LastError
	}
	if err := validateSelectIntoStatements(&p.lexer); err != nil {
		for _, s := range p.lexer.stmts {
			s.Free()
		}
		return nil, 0, err
	}
	if len(p.lexer.stmts) == 0 {
		return &tree.EmptyStmt{}, len(sql), nil
	}
	end := p.lexer.statementEnd
	if p.lexer.lastToken != int(';') && end < len(sql) {
		token, _ := p.scanner.Scan()
		switch token {
		case int(';'):
			end = p.scanner.Pos
		case 0, EofChar():
			end = len(sql)
		default:
			p.lexer.stmts[0].Free()
			p.lexer.Error("syntax error")
			return nil, 0, p.lexer.scanner.LastError
		}
	}
	return p.lexer.stmts[0], end, nil
}

func Parse(ctx context.Context, sql string, lower int64) ([]tree.Statement, error) {
	return ParseWithSQLMode(ctx, sql, lower, "")
}

func ParseWithSQLMode(ctx context.Context, sql string, lower int64, sqlMode string) (statements []tree.Statement, err error) {
	lexer := NewLexerWithSQLMode(dialect.MYSQL, sql, lower, ParseSQLModeFlags(sqlMode))
	defer PutScanner(lexer.scanner)
	if limits, ok := ctx.Value(parseLimitsKey{}).(ParseLimits); ok {
		if cause := context.Cause(ctx); cause != nil {
			return nil, cause
		}
		if len(sql) > limits.Input {
			return nil, ErrParseLimit
		}
		control := &parseControl{ctx: ctx, limits: limits}
		lexer.scanner.parseControl = control
		defer func() {
			if failure := recover(); failure != nil {
				abort, own := failure.(parseAbort)
				if !own || abort.control != control {
					panic(failure)
				}
				for _, statement := range lexer.stmts {
					statement.Free()
				}
				statements, err = nil, abort.err
			}
		}()
	}

	if yyParse(lexer) != 0 {
		for _, s := range lexer.stmts {
			s.Free()
		}
		return nil, lexer.scanner.LastError
	}
	if err := validateSelectIntoStatements(lexer); err != nil {
		for _, s := range lexer.stmts {
			s.Free()
		}
		return nil, err
	}
	if len(lexer.stmts) == 0 {
		/**
		For CORNER CASE like:

		mysql> -- MySQL dump 10.13  Distrib 8.1.0, for macos11.7 (arm64)

		the input will be stripped to empty string, and the parser will return 0 stmts.
		but, the mysql server responds ok to the client.
		so, we return an EmptyStmt that does nothing beside responding ok.
		*/
		return []tree.Statement{&tree.EmptyStmt{}}, nil
	}
	if lexer.jsonTablePolicyWarnings != nil {
		if warnings, ok := ctx.Value(jsonTablePolicyWarningsKey{}).(*map[int]uint64); ok {
			*warnings = lexer.jsonTablePolicyWarnings
		}
	}
	return lexer.stmts, nil
}

type jsonTablePolicyWarningsKey struct{}

// ParseWithSQLModeAndJSONTablePolicyWarnings returns syntax warning counts by
// statement index for callers using a parser local to this call.
func ParseWithSQLModeAndJSONTablePolicyWarnings(ctx context.Context, sql string, lower int64, sqlMode string) (
	[]tree.Statement, map[int]uint64, error,
) {
	var warnings map[int]uint64
	statements, err := ParseWithSQLMode(context.WithValue(ctx, jsonTablePolicyWarningsKey{}, &warnings), sql, lower, sqlMode)
	return statements, warnings, err
}

func ParseOne(ctx context.Context, sql string, lower int64) (tree.Statement, error) {
	return ParseOneWithSQLMode(ctx, sql, lower, "")
}

func ParseOneWithSQLMode(ctx context.Context, sql string, lower int64, sqlMode string) (tree.Statement, error) {
	return ParseOneWithSQLModeFlags(ctx, sql, lower, ParseSQLModeFlags(sqlMode))
}

// ParseOneWithSQLModeFlags parses one statement with the given lexer flags.
func ParseOneWithSQLModeFlags(ctx context.Context, sql string, lower int64, flags SQLModeFlags) (tree.Statement, error) {
	lexer := NewLexerWithSQLMode(dialect.MYSQL, sql, lower, flags)
	defer PutScanner(lexer.scanner)
	return parseOne(ctx, lexer)
}

// WhereSource identifies a WHERE expression in the original SQL. Its offsets
// include trivia between WHERE and the first expression token.
type WhereSource struct {
	start, end                   int
	startInComment, endInComment bool
}

// Split returns independently embeddable SQL before, inside, and after the
// predicate. MySQL executable comments can cross either grammar boundary.
func (w WhereSource) Split(sql string, keepWhere bool) (prefix, predicate, suffix string, ok bool) {
	if w.start < len("where") || w.end <= w.start || w.end > len(sql) ||
		!strings.EqualFold(sql[w.start-len("where"):w.start], "where") {
		return "", "", "", false
	}
	prefixEnd := w.start
	if !keepWhere {
		prefixEnd -= len("where")
	}
	return balanceExecutableComment(sql[:prefixEnd], false, w.startInComment),
		balanceExecutableComment(sql[w.start:w.end], w.startInComment, w.endInComment),
		balanceExecutableComment(sql[w.end:], w.endInComment, false), true
}

// rewriteMergeName folds names consumed by case-insensitive SQL catalogs.
func (l *Lexer) rewriteMergeName(name string) string {
	if l.whereSources != nil {
		return strings.ToLower(name)
	}
	return name
}

// ParseOneForRewriteMerge parses comparison trees and records WHERE source ranges.
// Mode 1 folds identifier tokens for shape comparison. Literals retain their type and bytes.
func ParseOneForRewriteMerge(ctx context.Context, sql string, lower int64, mode SQLModeFlags) (tree.Statement, map[*tree.Where]WhereSource, error) {
	l := NewLexerWithSQLMode(dialect.MYSQL, sql, lower, mode)
	defer PutScanner(l.scanner)
	l.whereSources = make(map[*tree.Where]WhereSource)
	stmt, err := parseOne(ctx, l)
	return stmt, l.whereSources, err
}

func (l *Lexer) whereClause(expr tree.Expr, start int, lookahead bool) *tree.Where {
	w := &tree.Where{Type: tree.AstWhere, Expr: expr}
	if l.whereSources != nil {
		end, inside := l.scanner.Pos, l.scanner.CommentFlag
		if lookahead {
			end, inside = l.beforeLookahead, l.beforeInComment
		}
		l.whereSources[w] = WhereSource{start, end, l.whereInComment[start], inside}
	}
	return w
}

func parseOne(ctx context.Context, lexer *Lexer) (tree.Statement, error) {
	if yyParse(lexer) != 0 {
		for _, s := range lexer.stmts {
			s.Free()
		}
		return nil, lexer.scanner.LastError
	}
	if err := validateSelectIntoStatements(lexer); err != nil {
		for _, s := range lexer.stmts {
			s.Free()
		}
		return nil, err
	}
	if len(lexer.stmts) != 1 {
		for _, s := range lexer.stmts {
			s.Free()
		}
		return nil, moerr.NewParseError(ctx, "syntax error, or too many sql to parse")
	}
	return lexer.stmts[0], nil
}

type Lexer struct {
	scanner               *Scanner
	stmts                 []tree.Statement
	paramIndex            int
	statementParamStart   int
	lower                 int64
	lastToken             int
	previousToken         int
	syntaxLastToken       int
	syntaxDepth           int
	syntaxInFrom          []bool
	tableParenStack       []bool
	lastClosedTableParen  bool
	topLevelSemicolonEnds []int
	sqlMode               SQLModeFlags
	parseFirst            bool
	stopLexing            bool
	statementEnd          int
	whereSources          map[*tree.Where]WhereSource
	whereInComment        map[int]bool
	beforeLookahead       int
	beforeInComment       bool

	jsonTablePolicyWarnings map[int]uint64
}

// reservedKeywordsAfterAS lists tokens that represent reserved keywords
// which should be treated as identifiers when they follow AS (aliases).
// This allows statements like SELECT 1 AS rows or SELECT NOW() AS current_time.
var reservedKeywordsAfterAS = map[int]bool{
	ROWS:              true,
	CURRENT_TIME:      true,
	CURRENT_TIMESTAMP: true,
	LOCALTIME:         true,
	LOCALTIMESTAMP:    true,
}

func NewLexer(dialectType dialect.DialectType, sql string, lower int64) *Lexer {
	return NewLexerWithSQLMode(dialectType, sql, lower, 0)
}

func NewLexerWithSQLMode(dialectType dialect.DialectType, sql string, lower int64, sqlMode SQLModeFlags) *Lexer {
	scanner := NewScanner(dialectType, sql)
	scanner.setSQLMode(sqlMode)
	return &Lexer{
		scanner:    scanner,
		paramIndex: 0,
		lower:      lower,
		sqlMode:    sqlMode,
	}
}

func (l *Lexer) setScanner(s *Scanner, lower int64, sqlMode SQLModeFlags) {
	l.scanner = s
	l.stmts = nil
	l.jsonTablePolicyWarnings = nil
	l.paramIndex = 0
	l.statementParamStart = 0
	l.lower = lower
	l.lastToken = 0
	l.previousToken = 0
	l.syntaxLastToken = 0
	l.syntaxDepth = 0
	l.syntaxInFrom = l.syntaxInFrom[:0]
	l.tableParenStack = l.tableParenStack[:0]
	l.lastClosedTableParen = false
	l.topLevelSemicolonEnds = nil
	l.sqlMode = sqlMode
	l.parseFirst = false
	l.stopLexing = false
	l.statementEnd = 0
}

func (l *Lexer) HasSQLMode(flag SQLModeFlag) bool {
	return l.sqlMode.Has(flag)
}

func (l *Lexer) isSQLModeReservedFunctionName(name string) bool {
	if !isSQLModeSensitiveFunctionName(name) {
		return false
	}
	// MySQL permits a reserved function name as a component after the
	// qualification dot, for example `src.count`. The identifier reduction is
	// shared by unqualified names and qualified-name components, so preserve
	// that distinction before applying the function-name rule.
	if l.previousToken == int('.') {
		return false
	}
	if l.HasSQLMode(SQLModeIgnoreSpace) {
		return true
	}

	// Without IGNORE_SPACE, a sensitive function token is still reserved when
	// it is followed immediately by `(`. The lexer turns the whitespace form
	// into ID, but leaves the no-whitespace form as the keyword token. During
	// ident reduction the scanner may still point at `(`; the token-state
	// fallback covers the case where that lookahead has already been fetched.
	keywordID, ok := keywords[strings.ToLower(name)]
	if !ok {
		return false
	}
	if l.scanner.Pos < len(l.scanner.buf) && l.scanner.buf[l.scanner.Pos] == '(' {
		return true
	}
	return l.lastToken == int('(') && l.previousToken == keywordID
}

func rejectSQLModeReservedFunctionName(yylex yyLexer, name string) bool {
	lexer := yylex.(*Lexer)
	if !lexer.isSQLModeReservedFunctionName(name) {
		return false
	}
	message := fmt.Sprintf("function name '%s' is reserved", name)
	if lexer.HasSQLMode(SQLModeIgnoreSpace) {
		message += " in IGNORE_SPACE mode"
	}
	lexer.Error(message)
	return true
}

func (l *Lexer) GetParamIndex() int {
	l.paramIndex = l.paramIndex + 1
	return l.paramIndex
}

func (l *Lexer) Lex(lval *yySymType) int {
	l.scanner.parseControl.token()
	if l.stopLexing {
		return 0
	}
	if l.whereSources != nil {
		l.beforeLookahead, l.beforeInComment = l.scanner.Pos, l.scanner.CommentFlag
	}
	var typ int
	var str string
	if l.lastToken == int('.') {
		typ, str = l.scanner.ScanAfterDot()
	} else {
		typ, str = l.scanner.Scan()
	}
	lval.pos = l.scanner.Pos
	if l.whereSources != nil && typ == WHERE && l.scanner.CommentFlag {
		if l.whereInComment == nil {
			l.whereInComment = make(map[int]bool)
		}
		l.whereInComment[lval.pos] = true
	}
	l.scanner.LastToken = str
	// yacc precedence is static, so HIGH_NOT_PRECEDENCE uses a distinct token
	// that the grammar places at the unary-operator precedence.
	if typ == NOT && l.HasSQLMode(SQLModeHighNotPrecedence) {
		typ = HIGH_NOT
	}
	if typ == OFFSET && l.syntaxLastToken == int(')') && l.lastClosedTableParen && l.scanner.offsetAliasColumnListAhead() {
		// OFFSET is non-reserved. In a table-factor context, the established
		// `(...) offset (c1, c2)` syntax is an implicit alias plus column list,
		// not an offset-only query clause.
		typ = ID
	}

	if typ == FOR {
		snapshot := *l.scanner
		nextTyp, nextStr := l.scanner.Scan()
		if nextTyp == ICEBERG {
			afterIceberg := *l.scanner
			afterTyp, _ := l.scanner.Scan()
			if afterTyp == SNAPSHOT || afterTyp == TIMESTAMP || afterTyp == REF {
				l.previousToken = l.lastToken
				l.lastToken = FOR_ICEBERG
				lval.str = str + " " + nextStr
				l.scanner.LastToken = lval.str
				*l.scanner = afterIceberg
				l.recordSyntaxToken(FOR_ICEBERG)
				return FOR_ICEBERG
			}
		}
		*l.scanner = snapshot
	}

	if l.lastToken == FOR && (typ == UPDATE || typ == SHARE) {
		str = l.scanLockModePhrase(str)
		lval.pos = l.scanner.Pos
		l.scanner.LastToken = str
	}

	switch typ {
	case INTEGRAL:
		lval.str = str // Preserve lexical precision independently of the integer value.
		// A number ends any qualified name: f(x). 2 FROM must not scan FROM
		// as the identifier after a dot.
		l.lastToken = typ
		l.recordSyntaxToken(typ)
		return l.toInt(lval, str)
	case FLOAT:
		// f(x).k reads k from the token text. Only a ".k" written right
		// after the call's ')' is a value index: f(x) .5 stays an error.
		lval.str = ""
		if start := l.scanner.Pos - len(str); start > 0 && start <= len(l.scanner.buf) && l.scanner.buf[start-1] == ')' {
			lval.str = str
		}
		l.lastToken = typ
		l.recordSyntaxToken(typ)
		return l.toFloat(lval, str)
	}

	// Allow reserved keywords as aliases after AS.
	// MySQL treats most keywords as identifiers in alias context, e.g.:
	//   SELECT NOW() AS current_time, COUNT(*) AS rows FROM t
	if reservedKeywordsAfterAS[typ] && l.lastToken == AS {
		typ = ID
	}
	// CONFIG is a MatrixOne contextual keyword used by SHOW CONFIG and ALTER
	// ACCOUNT CONFIG. MySQL otherwise treats it as a non-reserved identifier.
	if typ == CONFIG && l.lastToken != SHOW &&
		!(l.previousToken == ALTER && l.lastToken == ACCOUNT && l.alterAccountConfigPhraseAhead()) {
		typ = ID
	}
	// ASOF stays contextual. The grammar resolves whether the phrase starts a
	// native join or whether ASOF still occupies the current table's alias slot.
	// This preserves legacy `t asof JOIN u`, while an already completed alias or
	// table-factor suffix makes the same phrase a native ASOF JOIN.
	if typ == ID && l.lastToken != int('.') && strings.EqualFold(str, "asof") && l.asofJoinPhraseAhead() {
		typ = ASOF
	}
	if typ == ID && l.lastToken != int('.') && strings.EqualFold(str, "unpivot") && l.unpivotClauseAhead() {
		typ = UNPIVOT
	}
	// ADMIN is contextual to the role-grant clause `WITH ADMIN OPTION`
	// (MySQL 8.0 GRANT role TO user WITH ADMIN OPTION). Everywhere else the
	// word stays a plain identifier: users, roles, CTEs, tables and columns
	// named admin keep parsing unchanged.
	if typ == ID && l.lastToken == WITH && strings.EqualFold(str, "admin") && l.adminOptionAhead() {
		typ = ADMIN
	}

	icebergRefName := l.previousToken == FOR_ICEBERG && l.lastToken == REF
	if l.whereSources != nil && !icebergRefName {
		// Both binary introducer forms bind as the same category, even when
		// the byte string is empty. This token never goes back into the SQL.
		if typ == STRING && l.lastToken == UNDERSCORE_BINARY {
			typ, str = HEXNUM, "0x"+hex.EncodeToString([]byte(str))
		}
		switch {
		case typ == HEXNUM:
			// Binding pads a partial byte without removing leading zero bytes.
			if len(str)%2 != 0 {
				str = "0x0" + str[2:]
			}
			str = strings.ToLower(str)
		case typ == BIT_LITERAL:
			digits := str[2:]
			padding := (8 - len(digits)%8) % 8
			str = "0b" + strings.Repeat("0", padding) + digits
		case l.lower == 1 && (typ == ID || typ == QUOTE_ID):
			str = tree.NewCStr(str, 1).Compare()
		case l.lower == 1 && typ != 0 && keywords[strings.ToLower(str)] == typ:
			str = strings.ToLower(str)
		}
	}
	l.previousToken = l.lastToken
	l.lastToken = typ
	lval.str = str
	l.recordSyntaxToken(typ)
	return typ
}

// scanLockModePhrase keeps modifiers contextual without new global keywords or
// parser states. Failed speculation leaves the scanner in its original state;
// shared parse-control accounting still charges the lookahead work.
func (l *Lexer) scanLockModePhrase(mode string) string {
	lookahead := *l.scanner
	token, word := lookahead.Scan()
	consumed := 1
	switch {
	case token == ID && strings.EqualFold(word, "nowait"):
		mode += " nowait"
	case token == CONFLICT_SKIP && strings.EqualFold(mode, "share"):
		token, word = lookahead.Scan()
		if token != ID || !strings.EqualFold(word, "locked") {
			return mode
		}
		mode += " skip locked"
		consumed++
	default:
		return mode
	}
	for range consumed {
		lookahead.parseControl.token()
	}
	*l.scanner = lookahead
	return mode
}

func (l *Lexer) alterAccountConfigPhraseAhead() bool {
	lookahead := *l.scanner

	// ALTER ACCOUNT CONFIG SET MYSQL_COMPATIBILITY_MODE ...
	next, _ := lookahead.Scan()
	if next == SET {
		next, _ = lookahead.Scan()
		return next == MYSQL_COMPATIBILITY_MODE
	}

	// ALTER ACCOUNT CONFIG account_name SET MYSQL_COMPATIBILITY_MODE ...
	next, _ = lookahead.Scan()
	if next != SET {
		return false
	}
	next, _ = lookahead.Scan()
	return next == MYSQL_COMPATIBILITY_MODE
}

func (l *Lexer) asofJoinPhraseAhead() bool {
	lookahead := Scanner{}
	lookahead.setSql(l.scanner.buf[l.scanner.Pos:])
	lookahead.setSQLMode(l.sqlMode)

	next, _ := lookahead.Scan()
	if next == JOIN {
		return true
	}
	if next != LEFT {
		return false
	}
	next, _ = lookahead.Scan()
	if next == JOIN {
		return true
	}
	if next != OUTER {
		return false
	}
	next, _ = lookahead.Scan()
	return next == JOIN
}

// adminOptionAhead reports whether the identifier `admin` currently follows
// WITH and precedes OPTION, i.e. whether the phrase is the role-grant clause
// `WITH ADMIN OPTION` rather than an identifier use such as a CTE named
// admin (`WITH admin AS (...)`).
func (l *Lexer) adminOptionAhead() bool {
	// Peek from the LIVE scanner's lexical state. A freshly built Scanner{}
	// drops the executable-comment context (CommentFlag and the comment end
	// position), so inside `/*!80000 admin */ option` the peek would read the
	// closing '*' instead of skipping '*/' to OPTION, and the clause would
	// degenerate into a bare identifier. Copying the live scanner value is the
	// same peek mechanism the other phrase lookaheads in this file use; the
	// copy also detaches the MySQL special-comment sub-scanner so the peek can
	// never move shared state, and a peek never commits the live scanner.
	lookahead := *l.scanner
	if lookahead.MysqlSpecialComment != nil {
		sub := *lookahead.MysqlSpecialComment
		lookahead.MysqlSpecialComment = &sub
	}

	next, _ := lookahead.Scan()
	return next == OPTION
}

// unpivotClauseAhead distinguishes a table suffix from a bare identifier,
// function call, or derived table alias with a column list.
func (l *Lexer) unpivotClauseAhead() bool {
	lookahead := *l.scanner
	lookahead.strBuilder = bytes.Buffer{}
	if lookahead.MysqlSpecialComment != nil {
		sub := *lookahead.MysqlSpecialComment
		sub.strBuilder = bytes.Buffer{}
		lookahead.MysqlSpecialComment = &sub
	}
	if token, _ := lookahead.Scan(); token != int('(') {
		return false
	}
	token, word := lookahead.Scan()
	// The grammar checks whether a keyword in this position is a valid ident.
	if token != ID && token != QUOTE_ID && (token <= 0 || !isUnquotedIdentifierLetterAt(word, 0)) {
		return false
	}
	token, _ = lookahead.Scan()
	return token == FOR
}

// hasAsofLeftFactorAlias follows the right edge of a table-reference chain,
// which is the table factor immediately preceding an ASOF modifier.
func hasAsofLeftFactorAlias(expr tree.TableExpr) bool {
	for expr != nil {
		switch e := expr.(type) {
		case *tree.AliasedTableExpr:
			return e.As.Alias != ""
		case *tree.UnpivotTableExpr:
			return e.Alias != ""
		case *tree.JoinTableExpr:
			if e.Right != nil {
				expr = e.Right
			} else {
				expr = e.Left
			}
		case *tree.ApplyTableExpr:
			expr = e.Right
		default:
			return false
		}
	}
	return false
}

func (l *Lexer) recordSyntaxToken(token int) {
	if token == int(';') {
		l.syntaxLastToken = token
		l.syntaxDepth = 0
		l.syntaxInFrom = l.syntaxInFrom[:0]
		l.tableParenStack = l.tableParenStack[:0]
		l.lastClosedTableParen = false
		return
	}
	for len(l.syntaxInFrom) <= l.syntaxDepth {
		l.syntaxInFrom = append(l.syntaxInFrom, false)
	}

	switch token {
	case SELECT:
		l.syntaxInFrom[l.syntaxDepth] = false
	case FROM:
		l.syntaxInFrom[l.syntaxDepth] = true
	case WHERE, GROUP, HAVING, ORDER, LIMIT, OFFSET,
		UNION, EXCEPT, INTERSECT, MINUS, RETURNING, SET:
		l.syntaxInFrom[l.syntaxDepth] = false
	case int('('):
		tableStart := isTableFactorStart(l.syntaxLastToken) ||
			(l.syntaxLastToken == int('(') && len(l.tableParenStack) > 0 && l.tableParenStack[len(l.tableParenStack)-1]) ||
			(l.syntaxLastToken == int(',') && l.syntaxInFrom[l.syntaxDepth])
		l.tableParenStack = append(l.tableParenStack, tableStart)
		l.syntaxDepth++
	case int(')'):
		l.lastClosedTableParen = false
		if l.syntaxDepth > 0 {
			l.syntaxDepth--
			if len(l.syntaxInFrom) > l.syntaxDepth+1 {
				l.syntaxInFrom = l.syntaxInFrom[:l.syntaxDepth+1]
			}
		}
		if len(l.tableParenStack) > 0 {
			l.lastClosedTableParen = l.tableParenStack[len(l.tableParenStack)-1]
			l.tableParenStack = l.tableParenStack[:len(l.tableParenStack)-1]
		}
	}
	l.syntaxLastToken = token
}

func (l *Lexer) GetDbOrTblName(origin string) string {
	if l.lower == 1 {
		return tree.NewCStr(origin, l.lower).Compare()
	}
	return origin
}

func (l *Lexer) GetDbOrTblNameCStr(origin string) *tree.CStr {
	return tree.NewCStr(origin, l.lower)
}

var CaseInsensitiveDbs = []string{"information_schema", "mysql"}

func (l *Lexer) Error(err string) {
	errMsg := fmt.Sprintf("You have an error in your SQL syntax; check the manual that corresponds to your MatrixOne server version for the right syntax to use. %s", err)
	near := l.scanner.buf[l.scanner.PrePos:]
	var lenStr string
	if len(near) > 1024 {
		lenStr = " (total length " + strconv.Itoa(len(lenStr)) + ")"
		near = near[:commonutil.UTF8PrefixLen(near, 1024)]
	}
	near = commonutil.Abbreviate(near, -1)
	l.scanner.LastError = PositionedErr{Err: errMsg, Line: l.scanner.Line, Col: l.scanner.Col, Near: near, LenStr: lenStr}
}

func (l *Lexer) AppendStmt(stmt tree.Statement) {
	if l.paramIndex > l.statementParamStart {
		if do, ok := stmt.(*tree.Do); ok {
			do.HasParameterMarkers = true
		} else {
			markNestedDoParameters(stmt)
		}
	}
	l.statementParamStart = l.paramIndex
	l.stmts = append(l.stmts, stmt)
	if l.parseFirst && len(l.stmts) == 1 {
		l.statementEnd = l.scanner.Pos
		l.stopLexing = true
	}
}

// A CREATE PROCEDURE holds its body as SQL text. When the interpreter
// parses that text under the stored SQL mode, the resulting statements pass
// through AppendStmt before the interpreter can borrow any DO nodes.
func markNestedDoParameters(stmts ...tree.Statement) {
	for _, stmt := range stmts {
		switch node := stmt.(type) {
		case *tree.Do:
			seen := make(map[reflect.Value]struct{})
			for _, item := range node.Exprs {
				if containsDOParameter(reflect.ValueOf(item.Expr), seen) {
					node.HasParameterMarkers = true
					break
				}
			}
		case *tree.CompoundStmt:
			markNestedDoParameters(node.Stmts...)
		case *tree.IfStmt:
			markNestedDoParameters(node.Body...)
			for _, branch := range node.Elifs {
				markNestedDoParameters(branch.Body...)
			}
			markNestedDoParameters(node.Else...)
		case *tree.CaseStmt:
			for _, branch := range node.Whens {
				markNestedDoParameters(branch.Body...)
			}
			markNestedDoParameters(node.Else...)
		case *tree.LoopStmt:
			markNestedDoParameters(node.Body...)
		case *tree.WhileStmt:
			markNestedDoParameters(node.Body...)
		case *tree.RepeatStmt:
			markNestedDoParameters(node.Body...)
		case *tree.PrepareStmt:
			markNestedDoParameters(node.Stmt)
		}
	}
}

// Expr.Accept does not traverse SELECT bodies inside subqueries. Inspect
// those AST fields here, while parsing a statement known to contain a marker.
func containsDOParameter(node reflect.Value, seen map[reflect.Value]struct{}) bool {
	switch node.Kind() {
	case reflect.Interface:
		return containsDOParameter(node.Elem(), seen)
	case reflect.Pointer:
		if node.IsNil() {
			return false
		}
		if node.Type() == reflect.TypeFor[*tree.ParamExpr]() {
			return true
		}
		if _, visited := seen[node]; visited {
			return false
		}
		seen[node] = struct{}{}
		return containsDOParameter(node.Elem(), seen)
	case reflect.Struct:
		for i := range node.NumField() {
			if containsDOParameter(node.Field(i), seen) {
				return true
			}
		}
	case reflect.Slice, reflect.Array:
		for i := range node.Len() {
			if containsDOParameter(node.Index(i), seen) {
				return true
			}
		}
	case reflect.Map:
		iter := node.MapRange()
		for iter.Next() {
			if containsDOParameter(iter.Value(), seen) {
				return true
			}
		}
	}
	return false
}

func (l *Lexer) AppendTopLevelSemicolon(end int) {
	l.topLevelSemicolonEnds = append(l.topLevelSemicolonEnds, end)
}

func (l *Lexer) recordJSONTablePolicyWarning() {
	if l.jsonTablePolicyWarnings == nil {
		l.jsonTablePolicyWarnings = make(map[int]uint64)
	}
	l.jsonTablePolicyWarnings[len(l.stmts)]++
}

func SplitSqlByStatement(ctx context.Context, sql string, lower int64) ([]string, error) {
	return SplitSqlByStatementWithSQLMode(ctx, sql, lower, "")
}

func SplitSqlByStatementWithSQLMode(ctx context.Context, sql string, lower int64, sqlMode string) ([]string, error) {
	fragments, err := SplitSqlByStatementFragmentsWithSQLMode(ctx, sql, lower, sqlMode)
	if err != nil {
		return nil, err
	}
	parts := make([]string, len(fragments))
	for i, fragment := range fragments {
		parts[i] = fragment.SQL
	}
	return parts, nil
}

// SQLFragment pairs standalone executable text with its trimmed raw source span.
// Only executable-comment wrappers may be synthesized at the span endpoints.
type SQLFragment struct {
	SQL                            string
	Start, End                     int
	startsInComment, endsInComment bool
}

// MatchesSource verifies the raw source without allocating another balanced copy.
func (f SQLFragment) MatchesSource(sql string) bool {
	if f.Start < 0 || f.End < f.Start || f.End > len(sql) {
		return false
	}
	text := f.SQL
	if f.startsInComment {
		if !strings.HasPrefix(text, "/*! ") {
			return false
		}
		text = text[len("/*! "):]
	}
	if f.endsInComment {
		if !strings.HasSuffix(text, " */") {
			return false
		}
		text = text[:len(text)-len(" */")]
	}
	return text == sql[f.Start:f.End]
}

func balanceExecutableComment(sql string, startsInside, endsInside bool) string {
	if startsInside {
		sql = "/*! " + sql
	}
	if endsInside {
		sql += " */"
	}
	return sql
}

func SplitSqlByStatementFragmentsWithSQLMode(ctx context.Context, sql string, lower int64, sqlMode string) ([]SQLFragment, error) {
	lexer := NewLexerWithSQLMode(dialect.MYSQL, sql, lower, ParseSQLModeFlags(sqlMode))
	defer PutScanner(lexer.scanner)
	if yyParse(lexer) != 0 {
		for _, stmt := range lexer.stmts {
			stmt.Free()
		}
		return nil, lexer.scanner.LastError
	}
	if err := validateSelectIntoStatements(lexer); err != nil {
		for _, stmt := range lexer.stmts {
			stmt.Free()
		}
		return nil, err
	}
	defer func() {
		for _, stmt := range lexer.stmts {
			stmt.Free()
		}
	}()

	return statementFragments(lexer, sql, sqlMode), nil
}

func statementFragments(lexer *Lexer, sql string, sqlMode string) []SQLFragment {
	// Grammar semicolons are real AST boundaries even inside executable comments.
	// Preserve their raw spans, but balance wrappers so each SQL fragment can be
	// reparsed independently. Only the final inner delimiter extends to the close.
	var executableCommentEnds map[int]int
	if lexer.scanner.executableCommentEnd != 0 {
		executableCommentEnds = executableCommentSemicolonEnds(sql, sqlMode)
	}
	fragments := make([]SQLFragment, 0, len(lexer.topLevelSemicolonEnds)+1)
	start := 0
	startsInComment := false
	appendFragment := func(end int, endsInComment bool) {
		raw := sql[start:end]
		trimmed := strings.TrimSpace(raw)
		trimStart := start + len(raw) - len(strings.TrimLeftFunc(raw, unicode.IsSpace))
		fragments = append(fragments, SQLFragment{
			SQL:   balanceExecutableComment(trimmed, startsInComment, endsInComment),
			Start: trimStart, End: trimStart + len(trimmed),
			startsInComment: startsInComment, endsInComment: endsInComment,
		})
	}
	for _, end := range lexer.topLevelSemicolonEnds {
		fragmentEnd, nextStart := end-1, end
		commentEnd, insideComment := executableCommentEnds[end]
		endsInComment := insideComment && commentEnd == 0
		if commentEnd != 0 {
			fragmentEnd, nextStart = commentEnd, commentEnd
		}
		appendFragment(fragmentEnd, endsInComment)
		start = nextStart
		startsInComment = endsInComment
	}
	tail := strings.TrimSpace(sql[start:])
	if len(lexer.topLevelSemicolonEnds) == 0 || tail != "" {
		appendFragment(len(sql), false)
	}
	return fragments
}

// validateSelectIntoStatements is the final parser boundary for SELECT INTO
// ownership.  Individual grammar productions validate their local shape, but
// only after the complete statement is assembled can we see ON DUPLICATE,
// RETURNING, EXPLAIN, and statement roots such as SET/DO/CALL/SHOW.
func validateSelectIntoStatements(lexer *Lexer) error {
	for _, stmt := range lexer.stmts {
		if errMsg := tree.ValidateSelectIntoStatementRoot(stmt); errMsg != "" {
			lexer.Error(errMsg)
			return lexer.scanner.LastError
		}
	}
	return nil
}

// executableCommentSemicolonEnds records every inner semicolon. A zero value
// means the boundary still needs balancing; a nonzero value extends the final
// inner delimiter through the real closing wrapper. Quoted terminators and
// qualification use the same SQL-mode-aware scanner as the parser.
func executableCommentSemicolonEnds(sql string, sqlMode string) map[int]int {
	scanner := NewScannerWithSQLMode(dialect.MYSQL, sql, ParseSQLModeFlags(sqlMode))
	defer PutScanner(scanner)

	var ends map[int]int
	finalSemicolonEnd := 0
	previousToken := 0
	for {
		// Match Lex's qualification context before keyword-specific lookahead
		// so accepted names such as t.begin cannot stop this boundary rescan.
		var typ int
		if previousToken == int('.') {
			typ, _ = scanner.ScanAfterDot()
		} else {
			typ, _ = scanner.Scan()
		}
		previousToken = typ
		if commentEnd := scanner.TakeExecutableCommentEnd(); commentEnd != 0 {
			if finalSemicolonEnd != 0 && commentEnd >= 2 && finalSemicolonEnd <= commentEnd-2 &&
				strings.TrimSpace(sql[finalSemicolonEnd:commentEnd-2]) == "" {
				if ends == nil {
					ends = make(map[int]int)
				}
				ends[finalSemicolonEnd] = commentEnd
			}
			finalSemicolonEnd = 0
		}
		if typ == ';' && scanner.CommentFlag {
			finalSemicolonEnd = scanner.Pos
			if ends == nil {
				ends = make(map[int]int)
			}
			ends[finalSemicolonEnd] = 0
		}
		if typ == 0 || typ == EofChar() || typ == LEX_ERROR {
			break
		}
	}
	return ends
}

func (l *Lexer) toInt(lval *yySymType, str string) int {
	ival, err := strconv.ParseUint(str, 10, 64)
	if err != nil {
		// TODO: toDecimal()
		// l.scanner.LastError = err
		lval.str = str
		return DECIMAL_VALUE
	}
	switch {
	case ival <= math.MaxInt64:
		lval.item = int64(ival)
	default:
		lval.item = ival
	}
	lval.str = str
	return INTEGRAL
}

func (l *Lexer) toFloat(lval *yySymType, str string) int {
	fval, err := strconv.ParseFloat(str, 64)
	if err != nil {
		l.scanner.LastError = err
		return LEX_ERROR
	}
	lval.item = fval
	return FLOAT
}
