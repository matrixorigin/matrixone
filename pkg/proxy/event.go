// Copyright 2021 - 2023 Matrix Origin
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

package proxy

import (
	"bytes"
	"context"
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// eventType alias uint8, which indicates the type of event.
type eventType uint8

// String returns the string of event type.
func (t eventType) String() string {
	switch t {
	case TypeSetVar:
		return "SetVar"
	case TypeQuit:
		return "Quit"
	case TypeUpgrade:
		return "Upgrade"
	case TypeIdentityChange:
		return "IdentityChange"
	}
	return "Unknown"
}

const (
	// TypeSetVar indicates the set variable statement.
	TypeSetVar eventType = 2
	// TypeQuit indicates the exit cmd.
	TypeQuit eventType = 3
	// TypeUpgrade indicates the "upgrade account all" statement.
	TypeUpgrade eventType = 4
	// TypeIdentityChange indicates a statement that changes the authenticated
	// principal of the backend session and therefore disables cache publication.
	TypeIdentityChange eventType = 5
)

// IEvent is the event interface.
type IEvent interface {
	// notify notifies the event is finished.
	notify()
	// wait waits until is event is finished.
	wait()
}

// baseEvent describes the base event information which happens in tunnel data flow.
type baseEvent struct {
	// typ is the event type.
	typ eventType
	// waitC is used to control the event waiter.
	waitC chan struct{}
}

// notify implements the IEvent interface.
func (e *baseEvent) notify() {
	e.waitC <- struct{}{}
}

// wait implements the IEvent interface.
func (e *baseEvent) wait() {
	<-e.waitC
}

// sendResp receives an event response from the channel.
func sendResp(r []byte, c chan<- []byte) {
	c <- r
}

func sendRespContext(ctx context.Context, r []byte, c chan<- []byte) {
	select {
	case c <- r:
	case <-ctx.Done():
	}
}

// needsQueryCapture checks a fragmented client command. ALTER ACCOUNT CONFIG
// can also produce a SetVar, and UPGRADE must be intercepted before forwarding.
func needsQueryCapture(msg []byte) bool {
	if !isCmdQuery(msg) {
		return false
	}
	sql := bytes.TrimLeft(msg[preRecvLen:], " \t\r\n;")
	if len(sql) > 0 && (sql[0] == '/' || sql[0] == '-' || sql[0] == '#') {
		// Let the MySQL scanner distinguish executable and ordinary comments.
		s := mysql.NewScanner(dialect.MYSQL, string(sql))
		defer mysql.PutScanner(s)
		token, word := s.Scan()
		for token == ';' {
			token, word = s.Scan()
		}
		if token == mysql.LEX_ERROR {
			return true
		}
		sql = []byte(word)
	}
	// The read may have ended before or in the middle of the keyword.
	if len(sql) == 0 {
		return true
	}
	for _, keyword := range [...]string{"set", "alter", "upgrade"} {
		n := min(len(sql), len(keyword))
		if bytes.EqualFold(sql[:n], []byte(keyword[:n])) {
			return true
		}
	}
	return false
}

const (
	journalANSIQuotes = mysql.SQLModeFlags(mysql.SQLModeANSIQuotes)
	journalNoEscapes  = mysql.SQLModeFlags(mysql.SQLModeNoBackslashEscapes)
)

var journalQuoteModes = [...]mysql.SQLModeFlags{0, journalNoEscapes, journalANSIQuotes, journalANSIQuotes | journalNoEscapes}

// A parser miss may still be a valid SET under the CN's session mode.
// Only match statement starts, so UPDATE ... SET and quoted text are safe.
// After a successful single-statement parse, only consider alternate modes,
// and require a second statement.
func containsSetStatement(sql string, alternateBatch bool) bool {
	modes := journalQuoteModes[:]
	if alternateBatch {
		modes = modes[1:]
	}
	for _, mode := range modes {
		scanner := mysql.NewScannerWithSQLMode(dialect.MYSQL, sql, mode)
		start, seenStatement, seenSet := true, false, false
		for {
			token, _ := scanner.Scan()
			if token == mysql.LEX_ERROR || token == 0 || token == mysql.EofChar() {
				break
			}
			if token == ';' {
				start = true
				continue
			}
			if start {
				if seenSet || token == mysql.SET && (!alternateBatch || seenStatement) {
					mysql.PutScanner(scanner)
					return true
				}
				seenSet = token == mysql.SET
				seenStatement = true
				start = false
			}
		}
		mysql.PutScanner(scanner)
	}
	return false
}

// makeEvent parses an event from message bytes. If we got no
// supported event, just return nil. If the second return value
// is true, means that the message has been consumed completely,
// and do not need to send to dst anymore.
func makeEvent(msg []byte, b *msgBuf) (IEvent, bool) {
	payloadLen := mysqlPacketPayloadLength(msg)
	if len(msg) < preRecvLen || msg[3] != 0 || len(msg) != mysqlHeadLen+payloadLen || payloadLen == int(frontend.MaxPayloadSize) {
		return nil, false
	}
	if isCmdQuery(msg) {
		sql := getStatement(msg)
		stmts, err := parsers.Parse(context.Background(), dialect.MYSQL, sql, 0)
		tracksJournal := b != nil && b.journalIncomplete != nil
		if tracksJournal && len(stmts) <= 1 && strings.Contains(sql, ";") &&
			strings.ContainsAny(sql, "\\\"") && containsSetStatement(sql, true) {
			b.journalIncomplete.Store(true)
		}
		if err != nil {
			if !containsSetStatement(sql, false) {
				return nil, false
			}
			if tracksJournal {
				b.journalIncomplete.Store(true)
			}
			if !strings.ContainsAny(sql, "\\\"") {
				return nil, false
			}
			// Recover a SET event when possible. The default parse already
			// failed, so even a successful alternate parse cannot prove replay.
			for _, mode := range journalQuoteModes[1:] {
				stmt, err := mysql.ParseOneWithSQLModeFlags(context.Background(), sql, 0, mode)
				if err != nil {
					continue
				}
				set, ok := stmt.(*tree.SetVar)
				if ok {
					event := makeSetVarEvent(sql, set, mode)
					stmt.Free()
					event.requiresSnapshot = true
					return event, false
				}
				stmt.Free()
			}
			return nil, false
		}
		defer func() {
			for _, stmt := range stmts {
				stmt.Free()
			}
		}()
		// A multi-statement packet is forwarded as one request, so inspect every
		// statement before deciding whether the generation may be cached. Any
		// administrative statement can change the authenticated principal or its
		// grants, even when a later statement fails.
		if len(stmts) > 1 && tracksJournal && containsSetStatement(sql, false) {
			b.journalIncomplete.Store(true)
		}
		for _, stmt := range stmts {
			if frontend.IsAdministrativeStatement(stmt) {
				return makeIdentityChangeEvent(), false
			}
		}
		if len(stmts) != 1 {
			return nil, false
		}
		switch s := stmts[0].(type) {
		case *tree.SetVar:
			// This event should be sent to dst, so return false,
			return makeSetVarEvent(sql, s, 0), false
		case *tree.SetTransaction:
			// Transaction characteristics can change session or next-transaction
			// state without a variable-assignment event.
			if tracksJournal {
				b.journalIncomplete.Store(true)
			}
			return nil, false
		case *tree.UpgradeStatement:
			return makeUpgradeEvent(sql), true
		default:
			return nil, false
		}
	} else if b.connCacheEnabled && isCmdQuit(msg) {
		// The quit event should not be sent to server. It will be
		// handled in the event handler. According to the config,
		// the quit command will be sent to server or not.
		return makeQuitEvent(), true
	}
	return nil, false
}

type identityChangeEvent struct {
	baseEvent
}

func makeIdentityChangeEvent() IEvent {
	e := &identityChangeEvent{
		baseEvent: baseEvent{waitC: make(chan struct{})},
	}
	e.typ = TypeIdentityChange
	return e
}

// setVarEvent is the event that set session variable or set user variable.
// We need to check if the execution of this statement is successful, and
// then keep the variable and its value to clientConn.
type setVarEvent struct {
	baseEvent
	// stmt is the statement that will be sent to server.
	stmt string
	// Only the target's system-assignment filter may replay systemStmt,
	// after it installs the evaluated user variables.
	systemStmt string
	// An ordering barrier ends the current statement deduplication interval.
	orderingBarrier bool
	// The statement cannot be replayed safely without typed session state.
	requiresSnapshot bool
	// GLOBAL assignments are never retained in either replay journal.
	globalAssignment bool
	// A standalone charset SET can repeat without adding a journal entry.
	coalesceConsecutive bool
	// A change of SQL mode controls how subsequent journal entries parse.
	changesSQLMode bool
	literalSQLMode bool
	sqlModeValue   string
}

// makeSetVarEvent creates an event with TypeSetVar type.
func makeSetVarEvent(stmt string, parsed *tree.SetVar, mode mysql.SQLModeFlags) *setVarEvent {
	if slices.ContainsFunc(parsed.Assignments, frontend.IsGlobalSetAssignment) {
		return &setVarEvent{
			baseEvent:        baseEvent{typ: TypeSetVar, waitC: make(chan struct{})},
			requiresSnapshot: true,
			globalAssignment: true,
		}
	}
	literalSystemSet := isLiteralSystemSet(parsed)
	alternateLayout, alternateMeaning := false, false
	if strings.ContainsAny(stmt, "\\\"") {
		for _, alternate := range journalQuoteModes {
			if alternate == mode {
				continue
			}
			// Identical token streams prove the same parse. Any mode that
			// cannot prove equivalence needs typed snapshots, including a
			// mode in which the statement would fail to parse.
			sameLayout, sameMeaning := compareSetTokens(stmt, mode, alternate)
			if sameLayout && !sameMeaning && literalSystemSet && !strings.Contains(stmt, "\\") {
				// The only difference here is a plain double-quoted RHS.
				// SET evaluates a standalone identifier and a string literal
				// as the same text before converting the system variable.
				other, err := mysql.ParseOneWithSQLModeFlags(context.Background(), stmt, 0, alternate)
				if err == nil {
					if alternateSet, ok := other.(*tree.SetVar); ok {
						sameMeaning = sameQuotedSetValues(parsed, alternateSet)
					}
					other.Free()
				}
			}
			alternateLayout = alternateLayout || !sameLayout
			alternateMeaning = alternateMeaning || !sameMeaning
		}
	}
	if !alternateMeaning && !literalSystemSet {
		alternateMeaning = setHasModeSensitiveExpression(stmt, mode)
	}
	e := &setVarEvent{
		baseEvent:        baseEvent{typ: TypeSetVar, waitC: make(chan struct{})},
		stmt:             stmt,
		systemStmt:       systemSetSQL(stmt, parsed.Assignments, mode),
		orderingBarrier:  alternateLayout || !literalSystemSet,
		requiresSnapshot: alternateMeaning || slices.ContainsFunc(parsed.Assignments, frontend.RequiresSetMigrationSnapshot),
		// A different token layout can also hide a sql_mode assignment.
		changesSQLMode: alternateLayout || setsSQLMode(parsed),
	}
	if !e.changesSQLMode && len(parsed.Assignments) == 1 {
		a := parsed.Assignments[0]
		e.coalesceConsecutive = a.SetNames || a.CharsetRequest
	}
	// Only a single, mode-independent literal assignment is idempotent.
	// Expressions, mixed writes and escaped strings can change on replay.
	if e.changesSQLMode && !e.orderingBarrier && len(parsed.Assignments) == 1 && !strings.Contains(stmt, "\\") {
		a := parsed.Assignments[0]
		v, ok := a.Value.(*tree.NumVal)
		e.literalSQLMode = !a.Global && ok && v.ValType == tree.P_char
		if e.literalSQLMode {
			var err error
			e.sqlModeValue, err = frontend.CanonicalSQLMode(v.String())
			e.literalSQLMode = err == nil
		}
	}
	// A different token layout can hide assignments in a string. Keep
	// the complete SQL when the default parse cannot locate their boundaries.
	if mode == 0 && alternateLayout {
		e.systemStmt = stmt
	}
	return e
}

// Token comparison already matched the assignment layout. Verify that an
// identifier introduced by ANSI_QUOTES has the same SET value after folding.
func sameQuotedSetValues(parsed, alternate *tree.SetVar) bool {
	if len(parsed.Assignments) != len(alternate.Assignments) {
		return false
	}
	for i, assignment := range parsed.Assignments {
		if name, ok := alternate.Assignments[i].Value.(*tree.UnresolvedName); ok {
			if literal, ok := assignment.Value.(*tree.NumVal); ok &&
				(name.NumParts != 1 || name.Star || name.ColName() != literal.String()) {
				return false
			}
		}
	}
	return true
}

func setHasModeSensitiveExpression(sql string, mode mysql.SQLModeFlags) bool {
	scanner := mysql.NewScannerWithSQLMode(dialect.MYSQL, sql, mode)
	defer mysql.PutScanner(scanner)
	for {
		token, value := scanner.Scan()
		switch token {
		case mysql.LEX_ERROR, mysql.NOT, mysql.REAL, mysql.PIPE_CONCAT:
			// HIGH_NOT_PRECEDENCE and REAL_AS_FLOAT change expression meaning.
			return true
		case mysql.OR:
			// The scanner returns no word for the || spelling.
			if value == "" {
				return true
			}
		case 0, mysql.EofChar():
			return false
		case mysql.AT_ID, mysql.AT_AT_ID, mysql.STRING, mysql.QUOTE_ID:
		default:
			// IGNORE_SPACE can change how an unquoted name is parsed.
			if mysql.IsSQLModeSensitiveFunctionName(value) &&
				(scanner.CommentFlag || scanner.Pos >= len(sql) || sql[scanner.Pos] != '(') {
				return true
			}
		}
	}
}

func isLiteralSystemSet(set *tree.SetVar) bool {
	for _, a := range set.Assignments {
		if a.SetNames || a.CharsetRequest {
			// SET NAMES without an explicit collation can read session or
			// server defaults. Keep those reads in journal order.
			_, literalCharset := a.Value.(*tree.NumVal)
			_, literalCollation := a.Reserved.(*tree.NumVal)
			if !literalCharset || (a.SetNames && !literalCollation) {
				return false
			}
			continue
		}
		if !a.System {
			return false
		}
		switch v := a.Value.(type) {
		case *tree.NumVal, *tree.DefaultVal:
			continue
		case *tree.UnaryExpr:
			if _, ok := v.Expr.(*tree.NumVal); ok && (v.Op == tree.UNARY_PLUS || v.Op == tree.UNARY_MINUS) {
				continue
			}
		case *tree.UnresolvedName:
			// The parser represents bare OFF as a name. The CN reads it as text.
			if v.NumParts == 1 && !v.Star && strings.EqualFold(v.ColName(), "off") {
				continue
			}
		}
		return false
	}
	return true
}

// Layout equivalence is enough for journal ordering and deduplication.
// Legacy migration also needs identical token types and decoded values.
func compareSetTokens(sql string, parsedMode, alternateMode mysql.SQLModeFlags) (sameLayout, sameMeaning bool) {
	parsed := mysql.NewScannerWithSQLMode(dialect.MYSQL, sql, parsedMode)
	defer mysql.PutScanner(parsed)
	alternate := mysql.NewScannerWithSQLMode(dialect.MYSQL, sql, alternateMode)
	defer mysql.PutScanner(alternate)
	var prevToken int
	sameMeaning = true
	for {
		token, value := parsed.Scan()
		otherToken, otherValue := alternate.Scan()
		if parsed.Pos != alternate.Pos {
			return false, false
		}
		if token != otherToken {
			sameMeaning = false
			// The CN treats a standalone RHS name as text in SET.
			// Only plain double-quoted tokens in that position can match
			// across ANSI_QUOTES modes.
			quotePair := token == mysql.STRING && otherToken == mysql.QUOTE_ID ||
				token == mysql.QUOTE_ID && otherToken == mysql.STRING
			if !quotePair || (prevToken != '=' && prevToken != mysql.ASSIGNMENT) || value != otherValue || strings.ContainsAny(value, "\"\\") {
				return false, false
			}
			raw := strings.TrimLeft(sql[parsed.PrePos:parsed.Pos], " \t\r\n")
			if len(raw) != len(value)+2 || raw[0] != '"' || raw[len(raw)-1] != '"' {
				return false, false
			}
		} else if value != otherValue {
			if token != mysql.STRING {
				return false, false
			}
			sameMeaning = false
		}
		switch token {
		case mysql.LEX_ERROR:
			return false, false
		case 0, mysql.EofChar():
			return true, sameMeaning
		}
		prevToken = token
	}
}

func setsSQLMode(set *tree.SetVar) bool {
	for _, a := range set.Assignments {
		if a.System && strings.EqualFold(a.Name, "sql_mode") {
			return true
		}
	}
	return false
}

// The proxy doesn't know the session's SQL mode. Keep literal bytes intact
// so the destination parses them after replaying preceding sql_mode changes.
func systemSetSQL(sql string, assignments []*tree.VarAssignmentExpr, mode mysql.SQLModeFlags) string {
	systems := 0
	for _, a := range assignments {
		if a.System || a.SetNames {
			systems++
		}
	}
	if systems == 0 {
		return ""
	}
	if systems == len(assignments) {
		return sql
	}

	// Only mixed SETs need slicing. Match top-level commas to the parsed
	// assignments, ignoring commas inside strings, comments and arguments.
	// If a boundary crosses an executable comment, leave the entire statement
	// to the destination's migrationSystemSet, which also filters user writes.
	s := mysql.NewScannerWithSQLMode(dialect.MYSQL, sql, mode)
	defer mysql.PutScanner(s)
	if token, _ := s.Scan(); token != mysql.SET || s.CommentFlag {
		return sql
	}
	parts := make([]string, 0, systems)
	start, depth, i := s.Pos, 0, 0
	for {
		token, _ := s.Scan()
		switch token {
		case mysql.LEX_ERROR:
			return sql
		case '(', '[', '{':
			depth++
		case ')', ']', '}':
			depth--
		case ',', 0, mysql.EofChar():
			if token == ',' && depth != 0 {
				continue
			}
			if s.CommentFlag || i >= len(assignments) {
				return sql
			}
			end := len(sql)
			if token == ',' {
				end = s.Pos - 1
			}
			if a := assignments[i]; a.System || a.SetNames {
				// Keep trailing newlines that terminate line comments.
				parts = append(parts, strings.TrimLeft(sql[start:end], " \t\r\n"))
			}
			i++
			if token != ',' {
				if i != len(assignments) {
					return sql
				}
				return "set " + strings.Join(parts, ", ")
			}
			start = s.Pos
		}
	}
}

type quitEvent struct {
	baseEvent
}

// makeQuitEvent creates an event with TypeExit type.
func makeQuitEvent() IEvent {
	e := &quitEvent{
		baseEvent: baseEvent{
			waitC: make(chan struct{}),
		},
	}
	e.typ = TypeQuit
	return e
}

type upgradeEvent struct {
	baseEvent
	stmt string
}

func makeUpgradeEvent(stmt string) IEvent {
	e := &upgradeEvent{
		baseEvent: baseEvent{
			waitC: make(chan struct{}),
		},
		stmt: stmt,
	}
	e.typ = TypeUpgrade
	return e
}
