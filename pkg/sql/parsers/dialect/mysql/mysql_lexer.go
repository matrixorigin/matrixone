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
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

type MySQLParser struct {
	scanner Scanner
	lexer   Lexer
	// use this will save some memory allocation
	// parser  yyParserImpl
}

// JSONTablePolicyWarnings returns warning counts indexed by statement position
// from the last successful parse.
func (p *MySQLParser) JSONTablePolicyWarnings() map[int]uint64 {
	return p.lexer.jsonTablePolicyWarnings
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

// ParseFirstWithSQLMode parses the first top-level statement and returns the
// byte offset immediately after its delimiter. It stops the lexer as soon as
// the first statement is reduced, so compound statements are scanned once.
func (p *MySQLParser) ParseFirstWithSQLMode(ctx context.Context, sql string, lower int64, sqlMode string) (tree.Statement, int, error) {
	p.scanner.setSql(sql)
	p.scanner.setSQLMode(ParseSQLModeFlags(sqlMode))
	p.lexer.setScanner(&p.scanner, lower, ParseSQLModeFlags(sqlMode))
	p.lexer.parseFirst = true

	if yyParse(&p.lexer) != 0 {
		for _, s := range p.lexer.stmts {
			s.Free()
		}
		return nil, 0, p.lexer.scanner.LastError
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

func ParseWithSQLMode(ctx context.Context, sql string, lower int64, sqlMode string) ([]tree.Statement, error) {
	stmts, _, err := ParseWithSQLModeAndParamCount(ctx, sql, lower, sqlMode)
	return stmts, err
}

// ParseWithSQLModeAndParamCount also returns the number of parameter markers
// assigned by the parser. Callers preparing SQL require exactly one statement.
func ParseWithSQLModeAndParamCount(ctx context.Context, sql string, lower int64, sqlMode string) ([]tree.Statement, int, error) {
	stmts, diagnostics, err := ParseWithSQLModeAndDiagnostics(ctx, sql, lower, sqlMode)
	return stmts, diagnostics.ParamCount, err
}

type ParseDiagnostics struct {
	ParamCount              int
	JSONTablePolicyWarnings map[int]uint64
}

// ParseWithSQLModeAndDiagnostics returns diagnostics from this parse. Counts
// are published only after the complete statement batch parses successfully.
func ParseWithSQLModeAndDiagnostics(ctx context.Context, sql string, lower int64, sqlMode string) ([]tree.Statement, ParseDiagnostics, error) {
	lexer := NewLexerWithSQLMode(dialect.MYSQL, sql, lower, ParseSQLModeFlags(sqlMode))
	defer PutScanner(lexer.scanner)
	if yyParse(lexer) != 0 {
		for _, s := range lexer.stmts {
			s.Free()
		}
		return nil, ParseDiagnostics{}, lexer.scanner.LastError
	}
	if len(lexer.stmts) == 0 {
		/**
		For CORNER CASE like:

		mysql> -- MySQL dump 10.13  Distrib 8.1.0, for macos11.7 (arm64)

		the input will be stripped to empty string, and the parser will return 0 stmts.
		but, the mysql server responds ok to the client.
		so, we return an EmptyStmt that does nothing beside responding ok.
		*/
		return []tree.Statement{&tree.EmptyStmt{}}, ParseDiagnostics{}, nil
	}
	return lexer.stmts, ParseDiagnostics{
		ParamCount:              lexer.paramIndex,
		JSONTablePolicyWarnings: lexer.jsonTablePolicyWarnings,
	}, nil
}

func ParseOne(ctx context.Context, sql string, lower int64) (tree.Statement, error) {
	return ParseOneWithSQLMode(ctx, sql, lower, "")
}

func ParseOneWithSQLMode(ctx context.Context, sql string, lower int64, sqlMode string) (tree.Statement, error) {
	lexer := NewLexerWithSQLMode(dialect.MYSQL, sql, lower, ParseSQLModeFlags(sqlMode))
	defer PutScanner(lexer.scanner)
	if yyParse(lexer) != 0 {
		for _, s := range lexer.stmts {
			s.Free()
		}
		return nil, lexer.scanner.LastError
	}
	if len(lexer.stmts) != 1 {
		return nil, moerr.NewParseError(ctx, "syntax error, or too many sql to parse")
	}
	return lexer.stmts[0], nil
}

type selectEffects uint8

const (
	hasLockingRead selectEffects = 1 << iota
	hasForUpdate
	hasExecutionEffectCall
)

type selectEffectAt struct {
	end     int
	effects selectEffects
}

type cteEffectBinding struct {
	declaration *tree.CTE
	previous    selectEffects
}

type Lexer struct {
	selectAssignment        string
	scanner                 *Scanner
	stmts                   []tree.Statement
	paramIndex              int
	statementParamStart     int
	lower                   int64
	lastToken               int
	previousToken           int
	changeColState          uint8
	inAlterTable            bool
	parenDepth              int
	alterCheckName          tree.Identifier
	topLevelSemicolonEnds   []int
	sqlMode                 SQLModeFlags
	parseFirst              bool
	stopLexing              bool
	statementEnd            int
	effects                 []selectEffectAt
	cteEffects              map[string]selectEffects
	cteBindings             []cteEffectBinding
	calcFoundRowsCount      int
	pendingSelectLockMod    selectLockModifier
	jsonTablePolicyWarnings map[int]uint64
	lateralFrame            lateralFrameState
	lateralStack            []lateralFrameState
}

type lateralClauseState uint8

const (
	lateralClauseExpr lateralClauseState = iota
	lateralClauseTableRef
	lateralClauseJoinOn
	lateralClauseUpdateMod
	lateralClauseFuncFrom
)

type lateralStmtState uint8

const (
	lateralStmtStart lateralStmtState = iota
	lateralStmtBody
	lateralStmtWith
	lateralStmtMergePending
	lateralStmtWhileCond
)

type lateralMergePhase uint8

const (
	lateralMergeNone lateralMergePhase = iota
	lateralMergeBeforeAction
	lateralMergeAction
)

type lateralFrameState struct {
	clause         lateralClauseState
	stmtState      lateralStmtState
	mergePhase     lateralMergePhase
	delim          byte
	caseExprDepth  int
	allowReturning bool
}

type selectLockModifier uint8

const (
	selectLockModNone selectLockModifier = iota
	selectLockModSkipLocked
	selectLockModNoWait
)

func isUnquotedWord(s *Scanner, scanned, want string) bool {
	return strings.EqualFold(scanned, want) &&
		s.Pos >= len(want) &&
		strings.EqualFold(s.buf[s.Pos-len(want):s.Pos], want)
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
	l.selectAssignment = ""
	l.previousToken = 0
	l.changeColState = 0
	l.inAlterTable = false
	l.parenDepth = 0
	l.alterCheckName = ""
	l.topLevelSemicolonEnds = nil
	l.sqlMode = sqlMode
	l.parseFirst = false
	l.stopLexing = false
	l.statementEnd = 0
	l.effects = nil
	l.cteEffects = nil
	l.cteBindings = nil
	l.calcFoundRowsCount = 0
	l.pendingSelectLockMod = selectLockModNone
	l.lateralFrame = lateralFrameState{}
	l.lateralStack = l.lateralStack[:0]
}

func (l *Lexer) HasSQLMode(flag SQLModeFlag) bool {
	return l.sqlMode.Has(flag)
}

func (l *Lexer) GetParamIndex() int {
	l.paramIndex = l.paramIndex + 1
	return l.paramIndex
}

func (l *Lexer) Lex(lval *yySymType) int {
	if l.stopLexing {
		return 0
	}
	typ, str := l.scanner.Scan()
	lval.pos = l.scanner.Pos
	l.scanner.LastToken = str

	// Only consume an assignment prefix at the first outer projection.
	// Let the ordinary expression parser handle the RHS and parameter markers.
	if typ == AT_ID && l.lastToken == SELECT && (l.previousToken == 0 || l.previousToken == ';') {
		ahead := *l.scanner
		if next, _ := ahead.Scan(); next == ASSIGNMENT {
			l.selectAssignment = str
			*l.scanner = ahead
			l.lastToken = ASSIGNMENT
			return l.Lex(lval)
		}
	}

	// Otherwise the parser shifts an implicit alias (SELECT x member FROM t)
	// as the start of the MEMBER [OF] (...) predicate.
	if typ == MEMBER {
		lookahead := *l.scanner
		if next, _ := lookahead.Scan(); next != OF && next != '(' {
			typ = ID
		}
	}

	// Stored 4.2 views can use lateral as an identifier, including after
	// a qualifier or before an alias column list. Reserve it only when
	// introducing a derived query.
	if typ == LATERAL {
		typ = ID
		if l.lateralTableAhead() {
			typ = LATERAL
		}
	}

	// NOWAIT and LOCKED remain valid identifiers outside contextual locking-clause suffixes.
	if l.lastToken == FOR && (typ == UPDATE || typ == SHARE) {
		l.pendingSelectLockMod = selectLockModNone
		snapshot := *l.scanner
		nextTok, word := l.scanner.Scan()
		switch {
		case nextTok == ID && isUnquotedWord(l.scanner, word, "nowait"):
			l.pendingSelectLockMod = selectLockModNoWait
			lval.pos = l.scanner.Pos
		case typ == UPDATE && nextTok == CONFLICT_SKIP:
			if token, lockedWord := l.scanner.Scan(); token == ID && isUnquotedWord(l.scanner, lockedWord, "locked") {
				l.pendingSelectLockMod = selectLockModSkipLocked
				lval.pos = l.scanner.Pos
			}
		}
		if l.pendingSelectLockMod == selectLockModNone {
			*l.scanner = snapshot
		}
	}
	// Disambiguate a user-variable target from INTO OUTFILE without
	// consuming the variable or changing the grammar of nested SELECTs.
	if typ == INTO {
		lookahead := *l.scanner
		if next, _ := lookahead.Scan(); next == AT_ID {
			typ = INTO_USER_VARIABLE
		}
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
				return FOR_ICEBERG
			}
		}
		*l.scanner = snapshot
	}

	switch typ {
	case INTEGRAL:
		l.advanceWindowDDLContext(typ)
		l.previousToken = l.lastToken
		l.lastToken = typ
		return l.toInt(lval, str)
	case FLOAT:
		l.advanceWindowDDLContext(typ)
		l.previousToken = l.lastToken
		l.lastToken = typ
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

	isChangeNewCol := l.advanceWindowDDLContext(typ)

	// WINDOW remains a valid unquoted identifier everywhere except when it
	// introduces a SELECT ... WINDOW <name> AS (...) clause.
	if typ == ID && !isChangeNewCol && strings.EqualFold(str, "window") && l.isWindowClauseAhead() {
		typ = WINDOW
	}

	// Both ALTER CHECK and ALTER CONSTRAINT accept an identifier before ENFORCED or NOT ENFORCED.
	if l.previousToken == ALTER && (l.lastToken == CHECK || l.lastToken == CONSTRAINT) {
		l.alterCheckName = tree.Identifier(str)
	}
	l.advanceLateralContext(typ)
	l.previousToken = l.lastToken
	l.lastToken = typ
	lval.str = str
	return typ
}

// A query may also follow an INSERT target or be a function argument.
// Check the table-factor position before looking through nested parentheses.
func (l *Lexer) lateralTablePos() bool {
	switch l.lastToken {
	case FROM:
		return l.lateralFrame.clause != lateralClauseFuncFrom
	case USING:
		return true
	case JOIN, STRAIGHT_JOIN, APPLY:
		return l.lateralFrame.clause == lateralClauseTableRef && l.previousToken != FOR
	case UPDATE, LOW_PRIORITY, HIGH_PRIORITY, DELAYED, IGNORE:
		return l.lateralFrame.clause == lateralClauseUpdateMod
	case ',', '(':
		return l.lateralFrame.clause == lateralClauseTableRef
	case ID:
		return l.previousToken == '{' && l.lateralFrame.clause == lateralClauseTableRef // { OJ table_reference }
	default:
		return false
	}
}

func (l *Lexer) lateralTableAhead() bool {
	if !l.lateralTablePos() {
		return false
	}
	ahead := *l.scanner
	if open, _ := ahead.Scan(); open != '(' {
		return false
	}
	for {
		switch next, _ := ahead.Scan(); next {
		case '(':
			continue
		case SELECT, WITH, VALUES, TABLE:
			return true
		default:
			return false
		}
	}
}

func (l *Lexer) nextTokenIs(want int) bool {
	ahead := *l.scanner
	next, _ := ahead.Scan()
	return next == want
}

func (l *Lexer) resetLateralFrame(stmtState lateralStmtState) {
	l.lateralFrame = lateralFrameState{
		clause:    lateralClauseExpr,
		stmtState: stmtState,
		delim:     l.lateralFrame.delim,
	}
}

// advanceLateralContext maintains a per-parenthesis/brace frame state tracking
// table-reference vs expression clauses, statement boundaries (including
// semicolon-free compound branches), SQL CASE expression nesting, and
// RETURNING-capable DML eligibility so LATERAL and non-reserved RETURNING
// stay accurate across nested subqueries, table snapshot braces, CTE DML
// statements, and compound blocks.
func (l *Lexer) advanceLateralContext(typ int) {
	f := &l.lateralFrame
	switch typ {
	case 0:
		l.lateralFrame = lateralFrameState{}
		l.lateralStack = l.lateralStack[:0]
		return
	case ';':
		l.resetLateralFrame(lateralStmtStart)
		return
	case '(', '{':
		nextClause := lateralClauseExpr
		if l.lateralTablePos() {
			nextClause = lateralClauseTableRef
		} else if typ == '(' {
			switch l.lastToken {
			case SUBSTRING, SUBSTR, MID, TRIM, EXTRACT:
				nextClause = lateralClauseFuncFrom
			}
		}
		outer := *f
		if outer.clause == lateralClauseUpdateMod {
			outer.clause = lateralClauseTableRef
		}
		if outer.stmtState == lateralStmtStart || outer.stmtState == lateralStmtMergePending {
			outer.stmtState = lateralStmtBody
		}
		l.lateralStack = append(l.lateralStack, outer)
		nextStmt := lateralStmtStart
		if typ == '{' {
			nextStmt = lateralStmtBody
		}
		*f = lateralFrameState{
			clause:    nextClause,
			stmtState: nextStmt,
			delim:     byte(typ),
		}
		return
	case ')', '}':
		open := byte('(')
		if typ == '}' {
			open = '{'
		}
		if n := len(l.lateralStack); n > 0 && f.delim == open {
			*f = l.lateralStack[n-1]
			l.lateralStack = l.lateralStack[:n-1]
		}
		return
	}
	if f.clause == lateralClauseFuncFrom {
		// A function name can also be a table target, as in INSERT INTO
		// trim (SELECT ...). Only a query term in this frame disambiguates
		// it. VALUES(col) is a scalar expression, unlike VALUES ROW(...).
		if typ == SELECT || typ == WITH || typ == TABLE || (typ == VALUES && l.nextTokenIs(ROW)) {
			f.clause = lateralClauseExpr
		} else {
			return
		}
	}

	switch typ {
	case SPBEGIN, ':':
		if f.caseExprDepth == 0 {
			l.resetLateralFrame(lateralStmtStart)
			return
		}
	case LOOP:
		if f.caseExprDepth == 0 && l.lastToken != END {
			l.resetLateralFrame(lateralStmtStart)
			return
		}
	case REPEAT:
		if f.caseExprDepth == 0 && l.lastToken != END && !l.nextTokenIs('(') {
			l.resetLateralFrame(lateralStmtStart)
			return
		}
	case WHILE:
		if f.caseExprDepth == 0 && l.lastToken != END {
			l.resetLateralFrame(lateralStmtWhileCond)
			return
		}
	case DO:
		if f.caseExprDepth == 0 {
			if f.stmtState == lateralStmtWhileCond && l.lastToken != WHILE && !l.exprExpectsOperand() {
				l.resetLateralFrame(lateralStmtStart)
				return
			}
			if f.stmtState == lateralStmtStart {
				f.stmtState = lateralStmtBody
			}
		}
	case ELSE:
		if f.caseExprDepth == 0 {
			l.resetLateralFrame(lateralStmtStart)
			return
		}
	case ELSEIF, UNTIL, END:
		if f.caseExprDepth > 0 {
			if typ == END {
				f.caseExprDepth--
			}
		} else {
			l.resetLateralFrame(lateralStmtBody)
			return
		}
	case CASE:
		if l.lastToken != END {
			if f.stmtState == lateralStmtStart {
				f.stmtState = lateralStmtBody
			} else {
				f.caseExprDepth++
			}
		}
	case WHEN:
		if f.caseExprDepth == 0 {
			if f.mergePhase != lateralMergeNone {
				f.mergePhase = lateralMergeBeforeAction
				f.clause = lateralClauseExpr
				return
			}
			l.resetLateralFrame(lateralStmtBody)
			return
		}
	case THEN:
		if f.caseExprDepth == 0 {
			if f.mergePhase != lateralMergeNone {
				f.mergePhase = lateralMergeAction
				f.clause = lateralClauseExpr
				return
			}
			l.resetLateralFrame(lateralStmtStart)
			return
		}
	case WITH:
		if f.stmtState == lateralStmtStart {
			f.stmtState = lateralStmtWith
		}
	case MERGE:
		if f.stmtState == lateralStmtStart || (f.stmtState == lateralStmtWith && l.lastToken == ')') {
			f.stmtState = lateralStmtMergePending
		}
	case INTO:
		if f.stmtState == lateralStmtMergePending && l.lastToken == MERGE && !l.nextTokenIs(OUTFILE) {
			f.allowReturning = true
			f.mergePhase = lateralMergeBeforeAction
			f.stmtState = lateralStmtBody
		}
	case DELETE:
		if l.lastToken != ON {
			f.allowReturning = true
			f.stmtState = lateralStmtBody
		}
	case UPDATE:
		if l.lastToken != FOR && l.lastToken != KEY && l.lastToken != ON {
			f.allowReturning = true
			f.stmtState = lateralStmtBody
		}
	case INSERT:
		if !l.nextTokenIs('(') {
			f.allowReturning = true
			f.stmtState = lateralStmtBody
		}
	case REPLACE:
		if l.lastToken != OR && !l.nextTokenIs('(') {
			f.allowReturning = true
			f.stmtState = lateralStmtBody
		}
	default:
		if f.stmtState == lateralStmtStart || f.stmtState == lateralStmtMergePending {
			f.stmtState = lateralStmtBody
		} else if f.stmtState == lateralStmtWith && l.lastToken == ')' && typ != ',' && typ != AS {
			f.stmtState = lateralStmtBody
		}
	}

	switch typ {
	case FROM, USING:
		f.clause = lateralClauseTableRef
	case JOIN, STRAIGHT_JOIN, APPLY:
		if f.clause != lateralClauseExpr {
			f.clause = lateralClauseTableRef
		}
	case UPDATE:
		if l.lastToken != FOR && l.lastToken != KEY && l.lastToken != ON {
			f.clause = lateralClauseUpdateMod
		} else if l.lastToken == KEY {
			f.clause = lateralClauseExpr
		}
	case LOW_PRIORITY, HIGH_PRIORITY, DELAYED, IGNORE:
	case ON:
		if f.clause != lateralClauseExpr {
			f.clause = lateralClauseJoinOn
		}
	case ',':
		if f.clause == lateralClauseJoinOn {
			f.clause = lateralClauseTableRef
		}
	case ORDER, GROUP:
		if l.lastToken != FOR {
			f.clause = lateralClauseExpr
		}
	case VALUES:
		if f.clause == lateralClauseJoinOn && l.nextTokenIs('(') {
			return
		}
		f.clause = lateralClauseExpr
	case RETURNING:
		l.advanceReturningContext()
	case SET:
		if l.lastToken != TYPECAST {
			f.clause = lateralClauseExpr
		}
	case SELECT, WITH, WHERE, HAVING, LIMIT, INTO, INTO_USER_VARIABLE,
		WINDOW, UNION, INTERSECT, EXCEPT, MINUS:
		f.clause = lateralClauseExpr
	default:
		if f.clause == lateralClauseUpdateMod {
			f.clause = lateralClauseTableRef
		}
	}
}

// advanceReturningContext distinguishes a DML RETURNING clause in the current
// paren frame from the non-reserved identifier `returning` used as a table
// name, alias, or ON operand.
func (l *Lexer) advanceReturningContext() {
	f := &l.lateralFrame
	if f.clause == lateralClauseUpdateMod {
		f.clause = lateralClauseTableRef
		return
	}
	if !f.allowReturning || f.mergePhase == lateralMergeBeforeAction {
		return
	}
	switch f.clause {
	case lateralClauseTableRef:
		if !l.lateralTablePos() && l.lastToken != '.' && l.lastToken != AS && l.lastToken != '=' {
			f.clause = lateralClauseExpr
		}
	case lateralClauseJoinOn:
		if !l.exprExpectsOperand() {
			f.clause = lateralClauseExpr
		}
	case lateralClauseExpr:
		if f.mergePhase == lateralMergeAction && l.lastToken != SET && l.lastToken != ',' && !l.exprExpectsOperand() {
			f.mergePhase = lateralMergeNone
		}
	}
}

// exprExpectsOperand reports whether the previous token in an expression still
// expects an operand, so a following non-reserved RETURNING or DO token is an
// identifier rather than a DML RETURNING or WHILE ... DO clause terminator.
func (l *Lexer) exprExpectsOperand() bool {
	switch l.lastToken {
	case '.', ON, '=', '<', '>', NE, LE, GE, NULL_SAFE_EQUAL,
		AND, OR, XOR, NOT, '!', '+', '-', '*', '/', '%', '&', '|', '^', '~',
		SHIFT_LEFT, SHIFT_RIGHT, ARROW, LONG_ARROW, PIPE_CONCAT,
		DIV, MOD, BETWEEN, CASE, WHEN, THEN, ELSE,
		LIKE, ILIKE, REGEXP, ESCAPE, COLLATE, INTERVAL, OVER:
		return true
	case BINARY:
		return l.previousToken != COLLATE && l.previousToken != TYPECAST
	default:
		return false
	}
}

// advanceWindowDDLContext tracks statement-level ALTER TABLE context,
// parenthesis nesting, and `ALTER TABLE ... CHANGE [COLUMN] old_col new_col`
// so generated-column definitions named `window` followed by `<type> AS (...)`
// stay ordinary identifiers without blocking SELECT ... <ident> WINDOW clauses.
func (l *Lexer) advanceWindowDDLContext(typ int) bool {
	if typ == ';' || typ == 0 {
		l.changeColState = 0
		l.inAlterTable = false
		l.parenDepth = 0
		return false
	}
	if typ == '(' {
		l.parenDepth++
	} else if typ == ')' && l.parenDepth > 0 {
		l.parenDepth--
	}
	if l.lastToken == ALTER && typ == TABLE && l.parenDepth == 0 {
		l.inAlterTable = true
	}
	switch l.changeColState {
	case 0:
		if typ == CHANGE {
			l.changeColState = 1
		}
		return false
	case 1:
		if typ == COLUMN {
			l.changeColState = 4
		} else {
			l.changeColState = 2
		}
		return false
	case 4:
		l.changeColState = 2
		return false
	case 2:
		if typ == '.' {
			l.changeColState = 3
			return false
		}
		l.changeColState = 0
		return true
	case 3:
		l.changeColState = 2
		return false
	default:
		l.changeColState = 0
		return false
	}
}

func (l *Lexer) isWindowClauseAhead() bool {
	if l.inAlterTable && l.parenDepth == 0 && l.lastToken == MODIFY {
		return false
	}
	// Only punctuation and strictly reserved keywords appear here; no
	// non-reserved identifier token may suppress a SELECT WINDOW clause.
	switch l.lastToken {
	case 0, '(', ',', '.', AS, OVER, WINDOW,
		ADD, CHANGE, COLUMN,
		SELECT, FROM, JOIN, WHERE, HAVING, GROUP, ORDER, BY, ON, USING,
		WITH, RECURSIVE, TABLE, CREATE, ALTER, DROP, INTO, SET,
		RENAME, TO, AND, OR, NOT, XOR, BETWEEN, CASE, WHEN, THEN, ELSE,
		UNION, INTERSECT, EXCEPT, MINUS, VALUES,
		UPDATE, DELETE, INSERT, REPLACE:
		return false
	}
	lookahead := *l.scanner
	nameTyp, _ := lookahead.Scan()
	switch nameTyp {
	case 0, '(', ')', ',', ';', AS:
		return false
	}
	asTyp, _ := lookahead.Scan()
	if asTyp != AS {
		return false
	}
	openTyp, _ := lookahead.Scan()
	return openTyp == '('
}

func newAttributeCheckConstraint(expr tree.Expr, enforced bool, name string) *tree.AttributeCheckConstraint {
	check := tree.NewAttributeCheckConstraint(expr, enforced, name)
	check.BareName = bareCheckName(name)
	return check
}

func bareCheckName(name string) string {
	if name == "" || (!isLetter(uint16(name[0])) && !isDigit(uint16(name[0]))) {
		return ""
	}
	scanner := Scanner{buf: name}
	token, spelling := scanner.Scan()
	if token == ID && spelling == name && scanner.Pos == len(name) {
		return name
	}
	return ""
}

func (l *Lexer) finishAlterOption(option tree.AlterTableOption) tree.AlterTableOption {
	if check, ok := option.(*tree.AlterOptionAlterCheck); ok {
		if check.Name == "" {
			check.Name = l.alterCheckName
		}
		l.alterCheckName = ""
	}
	return option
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

func (l *Lexer) GetDbOrTblName(origin string) string {
	if l.lower == 1 {
		return sqlcompat.ToLower(origin)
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
		near = near[:1024]
	}
	l.scanner.LastError = PositionedErr{Err: errMsg, Line: l.scanner.Line, Col: l.scanner.Col, Near: near, LenStr: lenStr}
}

// Called by the locking-clause reductions, including those inside subqueries.
func (l *Lexer) selectLockType(lockType tree.SelectLockType) tree.SelectLockType {
	effects := hasLockingRead
	if lockType == tree.SelectLockForUpdate {
		effects |= hasForUpdate
	}
	l.recordSelectEffects(effects)
	mod := l.pendingSelectLockMod
	l.pendingSelectLockMod = selectLockModNone
	switch mod {
	case selectLockModSkipLocked:
		if lockType == tree.SelectLockForUpdate {
			return tree.SelectLockForUpdateSkipLocked
		}
	case selectLockModNoWait:
		switch lockType {
		case tree.SelectLockForUpdate:
			return tree.SelectLockForUpdateNoWait
		case tree.SelectLockForShare:
			return tree.SelectLockForShareNoWait
		}
	}
	return lockType
}

func (l *Lexer) selectFunctionName(origin string) *tree.CStr {
	name := tree.NewCStr(origin, 1)
	if tree.HasKnownBuiltinExecutionEffect(name.Compare()) {
		l.recordSelectEffects(hasExecutionEffectCall)
	}
	return name
}

func (l *Lexer) tableFunctionName(name *tree.CStr) *tree.UnresolvedName {
	if tree.HasKnownTableExecutionEffect(name.Origin()) {
		l.recordSelectEffects(hasExecutionEffectCall)
	}
	return tree.NewUnresolvedName(name)
}

func (l *Lexer) recordSelectEffects(effects selectEffects) {
	if effects != 0 {
		l.effects = append(l.effects, selectEffectAt{end: l.scanner.Pos, effects: effects})
	}
}

func (l *Lexer) finishCTE(decl *tree.CTE, bodyStart int) {
	// Grammar actions observe increasing token positions. The effects after
	// the opening parenthesis belong to this body until its alias is used.
	var effects selectEffects
	for len(l.effects) != 0 && l.effects[len(l.effects)-1].end > bodyStart {
		last := len(l.effects) - 1
		effects |= l.effects[last].effects
		l.effects = l.effects[:last]
	}
	name := string(decl.Name.Alias)
	previous := l.cteEffects[name]
	if effects != previous {
		l.cteBindings = append(l.cteBindings, cteEffectBinding{decl, previous})
		l.setCTEEffects(name, effects)
	}
}

// Each WITH reduction closes its own declarations in reverse order. A pure
// inner CTE can also shadow an outer CTE that has effects.
func (l *Lexer) closeWith(with *tree.With) *tree.With {
	for i := len(with.CTEs) - 1; i >= 0 && len(l.cteBindings) > 0; i-- {
		last := len(l.cteBindings) - 1
		binding := l.cteBindings[last]
		if binding.declaration == with.CTEs[i] {
			l.setCTEEffects(string(binding.declaration.Name.Alias), binding.previous)
			l.cteBindings = l.cteBindings[:last]
		}
	}
	return with
}

func (l *Lexer) setCTEEffects(name string, effects selectEffects) {
	if effects == 0 {
		delete(l.cteEffects, name)
		return
	}
	if l.cteEffects == nil {
		l.cteEffects = make(map[string]selectEffects)
	}
	l.cteEffects[name] = effects
}

// Each executable statement (including a block member) may account for
// exactly its own leftmost option. Nested queries and later arms never
// reduce as executable statements and leave an unmatched option.
func (l *Lexer) acceptCalcFoundRows(stmt tree.Statement) {
	if l.calcFoundRowsCount == 0 {
		return
	}
	query := stmt
	// COM_STMT_PREPARE can wrap an EXPLAIN ANALYZE statement.
	if prepared, ok := query.(*tree.PrepareStmt); ok {
		query = prepared.Stmt
	}
	switch wrapped := query.(type) {
	case *tree.ExplainStmt:
		query = wrapped.Statement
	case *tree.ExplainAnalyze:
		query = wrapped.Statement
	case *tree.ExplainPhyPlan:
		query = wrapped.Statement
	}
	if clause := tree.LeftmostSelectClause(query); clause != nil && clause.Option&tree.QuerySpecOptionSqlCalcFoundRows != 0 {
		l.calcFoundRowsCount--
	}
}

func (l *Lexer) AppendStmt(stmt tree.Statement) bool {
	l.stmts = append(l.stmts, stmt) // The parser also frees invalid statements.
	if l.selectAssignment != "" {
		sel, ok := stmt.(*tree.Select)
		if !ok || len(sel.IntoVariables()) != 0 {
			l.Error("invalid SELECT assignment")
			return false
		}
		if _, ok := sel.Select.(*tree.SelectClause); !ok {
			l.Error("assignment requires a simple SELECT")
			return false
		}
		sel.Select.(*tree.SelectClause).AssignmentTarget = l.selectAssignment
		l.selectAssignment = ""
	}
	l.acceptCalcFoundRows(stmt)
	if l.calcFoundRowsCount != 0 {
		l.Error("SQL_CALC_FOUND_ROWS is only allowed in the outer SELECT or the first arm of its UNION")
		return false
	}
	switch s := stmt.(type) {
	case *tree.Do:
		s.HasParameterMarkers = l.paramIndex > l.statementParamStart
	case *tree.PrepareStmt:
		s.Parameters = &tree.ParameterRange{
			First: l.statementParamStart + 1,
			Count: l.paramIndex - l.statementParamStart,
		}
	}
	l.statementParamStart = l.paramIndex
	if len(l.effects) != 0 {
		query := stmt
		if prepared, ok := query.(*tree.PrepareStmt); ok {
			query = prepared.Stmt
		}
		var effects selectEffects
		for _, effect := range l.effects {
			effects |= effect.effects
		}
		switch st := query.(type) {
		case *tree.Select:
			st.HasLockingRead = effects&hasLockingRead != 0
			st.HasExecutionEffectCall = effects&hasExecutionEffectCall != 0
		case *tree.SetVar:
			st.HasForUpdate = effects&hasForUpdate != 0
		case *tree.Do:
			st.HasForUpdate = effects&hasForUpdate != 0
		}
	}
	l.effects = nil
	l.cteEffects = nil
	l.cteBindings = nil
	if l.parseFirst && len(l.stmts) == 1 {
		l.statementEnd = l.scanner.Pos
		l.stopLexing = true
	}
	return true
}

func (l *Lexer) recordJSONTablePolicyWarning() {
	if l.jsonTablePolicyWarnings == nil {
		l.jsonTablePolicyWarnings = make(map[int]uint64)
	}
	l.jsonTablePolicyWarnings[len(l.stmts)]++
}

func (l *Lexer) AppendTopLevelSemicolon(end int) {
	l.topLevelSemicolonEnds = append(l.topLevelSemicolonEnds, end)
}

func SplitSqlByStatement(ctx context.Context, sql string, lower int64) ([]string, error) {
	return SplitSqlByStatementWithSQLMode(ctx, sql, lower, "")
}

func SplitSqlByStatementWithSQLMode(ctx context.Context, sql string, lower int64, sqlMode string) ([]string, error) {
	lexer := NewLexerWithSQLMode(dialect.MYSQL, sql, lower, ParseSQLModeFlags(sqlMode))
	defer PutScanner(lexer.scanner)
	if yyParse(lexer) != 0 {
		for _, stmt := range lexer.stmts {
			stmt.Free()
		}
		return nil, lexer.scanner.LastError
	}
	defer func() {
		for _, stmt := range lexer.stmts {
			stmt.Free()
		}
	}()

	// A MySQL executable comment is SQL lexical space, so a statement-ending
	// semicolon can occur before the raw /*! ... */ wrapper closes. The parser
	// records that semicolon's byte offset, but slicing there would turn one
	// statement into two invalid raw fragments ("/*! ..." and "*/"). Extend
	// only a comment's final semicolon through its terminator. Earlier
	// semicolons, if any, remain genuine statement boundaries.
	var executableCommentEnds map[int]int
	if lexer.scanner.executableCommentEnd != 0 {
		executableCommentEnds = executableCommentEndsByFinalSemicolon(sql, sqlMode)
	}
	fragments := make([]string, 0, len(lexer.topLevelSemicolonEnds)+1)
	start := 0
	for _, end := range lexer.topLevelSemicolonEnds {
		fragmentEnd := end - 1
		nextStart := end
		if commentEnd, ok := executableCommentEnds[end]; ok {
			fragmentEnd = commentEnd
			nextStart = commentEnd
		}
		fragments = append(fragments, strings.TrimSpace(sql[start:fragmentEnd]))
		start = nextStart
	}
	tail := strings.TrimSpace(sql[start:])
	if len(lexer.topLevelSemicolonEnds) == 0 || tail != "" {
		fragments = append(fragments, tail)
	}
	if len(fragments) == 0 {
		return []string{""}, nil
	}
	return fragments, nil
}

// executableCommentEndsByFinalSemicolon maps the final semicolon inside each
// executable comment to the byte offset immediately after its closing */. The
// scanner supplies both SQL-mode-aware tokenization and a terminator offset
// that is not confused by comment-looking text inside quoted values.
func executableCommentEndsByFinalSemicolon(sql string, sqlMode string) map[int]int {
	scanner := NewScannerWithSQLMode(dialect.MYSQL, sql, ParseSQLModeFlags(sqlMode))
	defer PutScanner(scanner)

	var ends map[int]int
	finalSemicolonEnd := 0
	for {
		typ, _ := scanner.Scan()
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
