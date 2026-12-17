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
	"context"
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
	case TypeKill:
		return "Kill"
	case TypeSetVar:
		return "SetVar"
	case TypeQuit:
		return "Quit"
	case TypeUpgrade:
		return "Upgrade"
	}
	return "Unknown"
}

const (
	// TypeKill indicates the kill query statement.
	TypeKill eventType = 1
	// TypeSetVar indicates the set variable statement.
	TypeSetVar eventType = 2
	// TypeQuit indicates the exit cmd.
	TypeQuit eventType = 3
	// TypeUpgrade indicates the "upgrade account all" statement.
	TypeUpgrade eventType = 4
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

// sendReq sends an event to event channel.
func sendReq(e IEvent, c chan<- IEvent) {
	c <- e
}

// sendResp receives an event response from the channel.
func sendResp(r []byte, c chan<- []byte) {
	c <- r
}

// makeEvent parses an event from message bytes. If we got no
// supported event, just return nil. If the second return value
// is true, means that the message has been consumed completely,
// and do not need to send to dst anymore.
func makeEvent(msg []byte, b *msgBuf) (IEvent, bool) {
	if len(msg) < preRecvLen {
		return nil, false
	}
	if isCmdQuery(msg) {
		sql := getStatement(msg)
		stmts, err := parsers.Parse(context.Background(), dialect.MYSQL, sql, 0)
		if err != nil {
			// The CN can use a different SQL mode. A parse failure here
			// cannot rule out a partially executed multi-statement SET.
			lower := strings.ToLower(sql)
			if strings.Contains(sql, ";") || strings.Contains(lower, "execute") || strings.Contains(lower, "call") {
				return unsupportedSetEvent(), false
			}
			return nil, false
		}
		defer func() {
			for _, st := range stmts {
				st.Free()
			}
		}()
		// Indirect execution can change session state without a visible SET.
		// A later DEALLOCATE can erase the only trace of the prepared SQL.
		for _, stmt := range stmts {
			switch stmt.(type) {
			case *tree.Execute, *tree.CallStmt:
				return unsupportedSetEvent(), false
			}
		}
		if len(stmts) != 1 {
			// Replay only the final constant access mode, never the other
			// commands in the packet. Track all SETs through their final
			// response, even when there is no session assignment to replay.
			var replay string
			var hasSet, unsupported bool
			for _, stmt := range stmts {
				if sql := sessionAccessModeSQL(stmt); sql != "" {
					replay, hasSet = sql, true
					continue
				}
				switch st := stmt.(type) {
				case *tree.SetVar:
					hasSet = true
					for _, a := range st.Assignments {
						if a.System && !a.Global && !a.SetsNextTransactionReadOnly() {
							unsupported = true
						}
					}
				case *tree.SetTransaction:
					hasSet = true
				}
			}
			if hasSet {
				e := makeSetVarEvent(replay)
				e.statements = len(stmts)
				e.unsupported = unsupported
				return e, false
			}
			return nil, false
		}
		if sql := sessionAccessModeSQL(stmts[0]); sql != "" {
			return makeSetVarEvent(sql), false
		}
		switch s := stmts[0].(type) {
		case *tree.Kill:
			return makeKillEvent(sql, s.ConnectionId), true
		case *tree.SetVar:
			for _, a := range s.Assignments {
				if a.SetsNextTransactionReadOnly() {
					if len(s.Assignments) == 1 {
						return makeSetVarEvent(""), false
					}
					return unsupportedSetEvent(), false
				}
			}
			if !frontend.CanReplayMigrationSet(s) {
				return unsupportedSetEvent(), false
			}
			e := makeSetVarEvent(sql)
			e.orderingBarrier = !isLiteralSet(s) ||
				(strings.ContainsAny(sql, `\"`) && setHasAlternateTokens(sql))
			return e, false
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

// A replayable expression can read state produced by any earlier SET.
func isLiteralSet(set *tree.SetVar) bool {
	for _, a := range set.Assignments {
		if a.Global || (a.System && strings.EqualFold(a.Name, "sql_mode")) {
			return false
		}
		if a.SetNames {
			switch a.Reserved.(type) {
			case *tree.NumVal, *tree.StrVal:
			default:
				return false
			}
		}
		switch v := a.Value.(type) {
		case *tree.NumVal, *tree.StrVal:
			continue
		case *tree.UnaryExpr:
			if _, ok := v.Expr.(*tree.NumVal); ok && (v.Op == tree.UNARY_PLUS || v.Op == tree.UNARY_MINUS) {
				continue
			}
		case *tree.UnresolvedName:
			if v.NumParts == 1 && !v.Star && strings.EqualFold(v.ColName(), "off") {
				continue
			}
		}
		return false
	}
	return true
}

// We parse the journal with the default SQL mode. Verify that quoting
// cannot hide an assignment or variable read before coalescing its SQL.
func setHasAlternateTokens(sql string) bool {
	const (
		ansi      = mysql.SQLModeFlags(mysql.SQLModeANSIQuotes)
		noEscapes = mysql.SQLModeFlags(mysql.SQLModeNoBackslashEscapes)
	)
	for _, mode := range [...]mysql.SQLModeFlags{ansi, noEscapes, ansi | noEscapes} {
		if !sameSetTokens(sql, 0, mode) {
			return true
		}
	}
	return false
}

func sameSetTokens(sql string, parsedMode, alternateMode mysql.SQLModeFlags) bool {
	parsed := mysql.NewScannerWithSQLMode(dialect.MYSQL, sql, parsedMode)
	defer mysql.PutScanner(parsed)
	alternate := mysql.NewScannerWithSQLMode(dialect.MYSQL, sql, alternateMode)
	defer mysql.PutScanner(alternate)
	var prevToken int
	for {
		token, value := parsed.Scan()
		otherToken, otherValue := alternate.Scan()
		if parsed.Pos != alternate.Pos {
			return false
		}
		if token != otherToken {
			// The CN treats a standalone RHS name as text in SET.
			// Only plain double-quoted tokens in that position can match
			// across ANSI_QUOTES modes.
			quotePair := token == mysql.STRING && otherToken == mysql.QUOTE_ID ||
				token == mysql.QUOTE_ID && otherToken == mysql.STRING
			if !quotePair || (prevToken != '=' && prevToken != mysql.ASSIGNMENT) || value != otherValue || strings.ContainsAny(value, "\"\\") {
				return false
			}
			raw := strings.TrimLeft(sql[parsed.PrePos:parsed.Pos], " \t\r\n")
			if len(raw) != len(value)+2 || raw[0] != '"' || raw[len(raw)-1] != '"' {
				return false
			}
		} else if token != mysql.STRING && value != otherValue {
			return false
		}
		switch token {
		case mysql.LEX_ERROR:
			return false
		case 0, mysql.EofChar():
			return true
		}
		prevToken = token
	}
}

// Normalize both spellings to the SetVar accepted by older CNs. Do not
// promote a next-transaction setting to a session default or replay user SQL.
func sessionAccessModeSQL(stmt tree.Statement) string {
	const prefix = "set session transaction_read_only="
	switch st := stmt.(type) {
	case *tree.SetTransaction:
		if st.Session {
			for _, c := range st.CharacterList {
				switch c.Access {
				case tree.ACCESS_MODE_READ_ONLY:
					return prefix + "1"
				case tree.ACCESS_MODE_READ_WRITE:
					return prefix + "0"
				}
			}
		}
	case *tree.SetVar:
		if len(st.Assignments) == 1 {
			a := st.Assignments[0]
			if a.System && !a.Global && !a.SetsNextTransactionReadOnly() && (strings.EqualFold(a.Name, "transaction_read_only") || strings.EqualFold(a.Name, "tx_read_only")) {
				if n, ok := a.Value.(*tree.NumVal); ok && (n.String() == "1" || n.String() == "0") {
					return prefix + n.String()
				}
			}
		}
	}
	return ""
}

// killEvent is the event that "kill query" or "kill connection" statement is captured.
// We need to send this statement to a specified CN server which has
// the connection ID on it.
type killEvent struct {
	baseEvent
	// stmt is the statement that will be sent to server.
	stmt string
	// The ID of connection that needs to be killed.
	connID uint32
}

// makeKillEvent creates a event with TypeKill type.
func makeKillEvent(stmt string, connID uint64) IEvent {
	e := &killEvent{
		stmt:   stmt,
		connID: uint32(connID),
	}
	e.typ = TypeKill
	return e
}

// notify implements the IEvent interface.
func (e *killEvent) notify() {}

// wait implements the IEvent interface.
func (e *killEvent) wait() {}

// setVarEvent is the event that set session variable or set user variable.
// We need to check if the execution of this statement is successful, and
// then keep the variable and its value to clientConn.
type setVarEvent struct {
	baseEvent
	stmt            string
	statements      int
	unsupported     bool
	orderingBarrier bool
}

// makeSetVarEvent creates an event with TypeSetVar type.
func makeSetVarEvent(stmt string) *setVarEvent {
	e := &setVarEvent{
		baseEvent: baseEvent{
			waitC: make(chan struct{}),
		},
		stmt:       stmt,
		statements: 1,
	}
	e.typ = TypeSetVar
	return e
}

func unsupportedSetEvent() *setVarEvent {
	e := makeSetVarEvent("")
	e.unsupported = true
	return e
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
