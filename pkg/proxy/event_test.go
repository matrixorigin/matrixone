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
	"fmt"
	"io"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/lni/goutils/leaktest"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func TestEventTypeDesc(t *testing.T) {
	e1 := TypeSetVar
	assert.Equal(t, "SetVar", e1.String())
	e1 = TypeQuit
	assert.Equal(t, "Quit", e1.String())
	e1 = TypeUpgrade
	assert.Equal(t, "Upgrade", e1.String())
	e1 = TypeIdentityChange
	assert.Equal(t, "IdentityChange", e1.String())
}

func TestMakeEvent(t *testing.T) {
	e, r := makeEvent(nil, nil)
	require.Nil(t, e)
	require.False(t, r)

	t.Run("only a complete initial packet can be an event", func(t *testing.T) {
		query := makeSimplePacket("set autocommit=0")
		for _, fragment := range [][]byte{query[:len(query)-1], append(query, ' ')} {
			event, consumed := makeEvent(fragment, nil)
			require.Nil(t, event)
			require.False(t, consumed)
		}
		query[3] = 1
		event, consumed := makeEvent(query, nil)
		require.Nil(t, event)
		require.False(t, consumed)
	})

	t.Run("kill query", func(t *testing.T) {
		e, r = makeEvent(makeSimplePacket("kill quer8y 12"), nil)
		require.Nil(t, e)
		require.False(t, r)

		e, r = makeEvent(makeSimplePacket("kill query 123"), nil)
		require.Nil(t, e)
		require.False(t, r)

		e, r = makeEvent(makeSimplePacket("kiLL Query 12"), nil)
		require.Nil(t, e)
		require.False(t, r)

		e, r = makeEvent(makeSimplePacket("set "), nil)
		require.Nil(t, e)
		require.False(t, r)
	})

	t.Run("set var", func(t *testing.T) {
		stmtsValid := []string{
			"set session a=1",
			"set session a='1'",
			"set local a=1",
			"set local a='1'",
			"set @@session.a=1",
			"set @@session.a='1'",
			"set @@local.a=1",
			"set @@local.a='1'",
			"set @@a=1",
			"set @@a='1'",
			"set a=1",
			"set a='1'",
			// user variables.
			"set @a=1",
			"set @a='1'",
			// session variables.
			"set session a:=1",
			"set session a:='1'",
			"set local a:=1",
			"set local a:='1'",
			"set @@session.a:=1",
			"set @@session.a:='1'",
			"set @@local.a:=1",
			"set @@local.a:='1'",
			"set @@a:=1",
			"set @@a:='1'",
			"set a:=1",
			"set a:='1'",
			// user variables.
			"set @a:=1",
			"set @a:='1'",
		}
		stmtsInvalid := []string{
			"set '1'",
			"set _'1'",
			"set _a'1'",
			"set @a@:='1'",
			"set @a:='1",
		}
		for _, stmt := range stmtsValid {
			e, r = makeEvent(makeSimplePacket(stmt), nil)
			require.NotNil(t, e)
			require.False(t, r)
		}
		for _, stmt := range stmtsInvalid {
			e, r = makeEvent(makeSimplePacket(stmt), nil)
			require.Nil(t, e)
			require.False(t, r)
		}

		mixed := "set @seed = rand(), @@session.time_zone = @seed"
		e, r = makeEvent(makeSimplePacket(mixed), nil)
		require.NotNil(t, e)
		require.False(t, r)
		setEvent := e.(*setVarEvent)
		require.Equal(t, mixed, setEvent.stmt)
		require.Equal(t, "set @@session.time_zone = @seed", setEvent.systemStmt)

		e, r = makeEvent(makeSimplePacket("set names 'utf8mb4' collate 'utf8mb4_bin'"), nil)
		require.NotNil(t, e)
		require.False(t, r)
		require.Equal(t, "set names 'utf8mb4' collate 'utf8mb4_bin'", e.(*setVarEvent).systemStmt)

		e, r = makeEvent(makeSimplePacket("set @@transaction_isolation = 'READ-COMMITTED'"), nil)
		require.NotNil(t, e)
		require.False(t, r)
		require.Equal(t, "set @@transaction_isolation = 'READ-COMMITTED'", e.(*setVarEvent).systemStmt)

		mixed = "set @skip=concat('x,y', 'z'), time_zone='+01:00' # keep newline\n, optimizer_hints='a''b'"
		e, r = makeEvent(makeSimplePacket(mixed), nil)
		require.False(t, r)
		require.IsType(t, &setVarEvent{}, e)
		require.Equal(t, "set time_zone='+01:00' # keep newline\n, optimizer_hints='a''b'", e.(*setVarEvent).systemStmt)

		userOnly := "set @ts0 = (select updated_at from src limit 1)"
		e, r = makeEvent(makeSimplePacket(userOnly), nil)
		require.NotNil(t, e)
		require.False(t, r)
		require.Empty(t, e.(*setVarEvent).systemStmt)
	})

	t.Run("upgrade", func(t *testing.T) {
		stmt := "upgrade account all"
		e, r = makeEvent(makeSimplePacket(stmt), nil)
		require.NotNil(t, e)
		require.True(t, r)
	})

	t.Run("set role", func(t *testing.T) {
		e, r = makeEvent(makeSimplePacket("set role analyst"), nil)
		require.IsType(t, &identityChangeEvent{}, e)
		require.False(t, r)
	})

	t.Run("multi statement identity change", func(t *testing.T) {
		for _, sql := range []string{
			"set role analyst; select 1",
			"select 1; set role analyst",
			"set role analyst; select invalid",
		} {
			e, r = makeEvent(makeSimplePacket(sql), nil)
			require.IsType(t, &identityChangeEvent{}, e, sql)
			require.False(t, r, sql)
		}
	})
}

func TestSetJournalAmbiguousQuotes(t *testing.T) {
	const sql = `SET @dir='C:\', sql_select_limit=7, @color='#fff'`
	cc := &clientConn{tun: &tunnel{}}
	trackSetForTest(t, cc, sql)
	cc.tun.trackServerResponse(makeOKPacket(8))
	require.True(t, cc.tun.journalIncomplete.Load())
	// The default parser sees only @dir. Keep the original SQL intact
	// while fencing its ambiguous journal from migration replay.
	require.Equal(t, []string{sql}, cc.migration.setVarStmts)
	require.Equal(t, []string{sql}, cc.migration.systemSetVarStmts)
}

func TestSetJournalCombinedQuoteModes(t *testing.T) {
	const sql = `SET @d='C:\', SESSION "transaction_read_only"=DEFAULT, @c='#fff'`
	stmt, err := mysql.ParseOne(t.Context(), sql, 0)
	require.NoError(t, err)
	defer stmt.Free()
	require.Len(t, stmt.(*tree.SetVar).Assignments, 1)

	_, err = mysql.ParseOneWithSQLModeFlags(t.Context(), sql, 0, journalNoEscapes)
	require.Error(t, err)
	combined, err := mysql.ParseOneWithSQLModeFlags(t.Context(), sql, 0, journalANSIQuotes|journalNoEscapes)
	require.NoError(t, err)
	defer combined.Free()
	assignments := combined.(*tree.SetVar).Assignments
	require.Len(t, assignments, 3)
	require.Equal(t, "transaction_read_only", assignments[1].Name)
	require.True(t, frontend.RequiresTransactionReadOnlySnapshot(assignments[1]))

	event, consumed := makeEvent(makeSimplePacket(sql), nil)
	require.False(t, consumed)
	require.IsType(t, &setVarEvent{}, event)
	require.True(t, event.(*setVarEvent).requiresSystemSnapshot)

	// Equal token boundaries can still carry different decoded values.
	event, consumed = makeEvent(makeSimplePacket(`SET optimizer_hints='a\qb'`), nil)
	require.False(t, consumed)
	require.IsType(t, &setVarEvent{}, event)
	require.True(t, event.(*setVarEvent).requiresSystemSnapshot)
}

func TestSetJournalModeSensitiveValues(t *testing.T) {
	for _, sql := range []string{
		`SET optimizer_hints="MiXeD"`,
		"SET @flag=NOT 1=2",
		"SET @value='a'||'b'",
		"SET @value=cast(1 as real)",
	} {
		t.Run(sql, func(t *testing.T) {
			event, consumed := makeEvent(makeSimplePacket(sql), nil)
			require.False(t, consumed)
			require.IsType(t, &setVarEvent{}, event)
			require.True(t, event.(*setVarEvent).requiresSystemSnapshot)
		})
	}
}

func TestQueryJournalAlternateQuoteModes(t *testing.T) {
	for _, tc := range []struct {
		sql        string
		incomplete bool
	}{
		{`SELECT 'a\'; SET @x=2; -- '`, true},
		{`SELECT "a\"; SET @x=2; -- "`, true},
		{`SELECT 'a\'; SET @x=; -- '`, true},
		{"SELECT 'hello'", false},
		{"SELECT 'a;b'", false},
		{`SELECT "a;b"`, false},
		{`SELECT 'a\'; UPDATE t SET x=2; -- '`, false},
		{"UPDATE t SET a=1", false},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			stmt, err := mysql.ParseOne(t.Context(), tc.sql, 0)
			require.NoError(t, err)
			defer stmt.Free()
			if tc.incomplete {
				require.IsType(t, &tree.Select{}, stmt)
			}

			var incomplete atomic.Bool
			event, consumed := makeEvent(makeSimplePacket(tc.sql), &msgBuf{journalIncomplete: &incomplete})
			require.Nil(t, event)
			require.False(t, consumed)
			require.Equal(t, tc.incomplete, incomplete.Load())
		})
	}
}

func TestSetJournalOrderingBarrierClassification(t *testing.T) {
	for _, tc := range []struct {
		sql             string
		orderingBarrier bool
	}{
		{"SET @a=1", true},
		{"SET time_zone=CONCAT(@hours, ':00')", true},
		{"SET @@session.time_zone=@zone", true},
		{"SET interactive_timeout=@@session.wait_timeout", true},
		{"SET wait_timeout=100, @@session.interactive_timeout=@@session.wait_timeout", true},
		{"SET wait_timeout=100+100", true},
		{"SET wait_timeout=ABS(200)", true},
		{"SET wait_timeout=(SELECT 200)", true},
		{"SET optimizer_hints=some_name", true},
		{"SET NAMES utf8mb4", true},
		{"SET NAMES utf8mb4 COLLATE DEFAULT", true},
		{"SET NAMES DEFAULT", true},
		{"SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci", false},
		{"SET CHARSET utf8mb4", false},
		{"SET CHARACTER SET utf8mb4", false},
		{`SET optimizer_hints='C:\', time_zone=@zone, optimizer_hints='#fff'`, true},
		{`SET optimizer_hints='C:\', wait_timeout=@@session.interactive_timeout, optimizer_hints='#fff'`, true},
		{`SET optimizer_hints="C:\", wait_timeout=@@session.interactive_timeout, optimizer_hints="#fff"`, true},
		{`SET optimizer_hints='C:\', @@session.wait_timeout=100+100, optimizer_hints='#fff'`, true},
		{"SET autocommit=ON", false},
		{"SET autocommit=off", false},
		{"SET autocommit=true", false},
		{"SET autocommit=FALSE", false},
		{"SET wait_timeout=DEFAULT", false},
		{"SET wait_timeout=+200, @@session.interactive_timeout=-1", false},
		{"SET @@session.time_zone='+00:00'", false},
		{"SET time_zone='+00:00', wait_timeout=200", false},
		{"SET optimizer_hints='@value' /* @comment */", false},
		{`SET @@session.optimizer_hints='a\qb @@session.wait_timeout'`, false},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			event, consumed := makeEvent(makeSimplePacket(tc.sql), nil)
			require.False(t, consumed)
			require.IsType(t, &setVarEvent{}, event)
			require.Equal(t, tc.orderingBarrier, event.(*setVarEvent).orderingBarrier)
		})
	}
}

func TestSetJournalCharsetConsecutiveClassification(t *testing.T) {
	for _, tc := range []struct {
		sql      string
		coalesce bool
	}{
		{"SET NAMES utf8mb4", true},
		{"SET NAMES DEFAULT", true},
		{"SET CHARSET utf8mb4", true},
		{"SET CHARACTER SET DEFAULT", true},
		{"SET NAMES DEFAULT, time_zone='+00:00'", false},
		{`SET NAMES "utf8mb4"`, false},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			event, consumed := makeEvent(makeSimplePacket(tc.sql), nil)
			require.False(t, consumed)
			require.IsType(t, &setVarEvent{}, event)
			require.Equal(t, tc.coalesce, event.(*setVarEvent).coalesceConsecutive)
		})
	}
}

func TestSetJournalAlternateDoubleQuoteTokens(t *testing.T) {
	for _, tc := range []struct {
		sql              string
		ansiMatches      bool
		noEscapesMatches bool
	}{
		{`SET time_zone="+00:00"`, true, true},
		{`SET time_zone = /* zone */ "+00:00"`, true, true},
		{`SET a = "b"`, true, true},
		{`SET time_zone="a""b"`, false, true},
		{`SET time_zone:="+00:00"`, true, true},
		{`SET time_zone:="a""b"`, false, true},
		{`SET NAMES "utf8mb4"`, false, true},
		{`SET NAMES utf8mb4 COLLATE "utf8mb4_general_ci"`, false, true},
		{`SET optimizer_hints="@x, b=@@wait_timeout"`, true, true},
		{`SET optimizer_hints="a\qb"`, false, true},
		{`SET time_zone="a\", @x=1"`, false, false},
		{`SET time_zone="a\", b=@@wait_timeout"`, false, false},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			ansiLayout, ansiMeaning := compareSetTokens(tc.sql, 0, journalANSIQuotes)
			reverseLayout, reverseMeaning := compareSetTokens(tc.sql, journalANSIQuotes, 0)
			noEscapesLayout, _ := compareSetTokens(tc.sql, 0, journalNoEscapes)
			require.Equal(t, tc.ansiMatches, ansiLayout)
			require.False(t, ansiMeaning)
			require.Equal(t, ansiLayout, reverseLayout)
			require.Equal(t, ansiMeaning, reverseMeaning)
			require.Equal(t, tc.noEscapesMatches, noEscapesLayout)
			event, consumed := makeEvent(makeSimplePacket(tc.sql), nil)
			require.False(t, consumed)
			require.IsType(t, &setVarEvent{}, event)
			set := event.(*setVarEvent)
			barrier := !tc.ansiMatches || !tc.noEscapesMatches
			require.Equal(t, barrier, set.orderingBarrier)
			require.Equal(t, barrier, set.changesSQLMode)
			require.Equal(t, barrier, set.requiresSystemSnapshot)
		})
	}
}

func TestSetJournalCanonicalSQLMode(t *testing.T) {
	const both = "ANSI_QUOTES,NO_BACKSLASH_ESCAPES"
	for _, tc := range []struct {
		mode, canonical string
		valid           bool
	}{
		{both, both, true},
		{"NO_BACKSLASH_ESCAPES,ansi_quotes", both, true},
		{"NO_BACKSLASH_ESCAPES , ansi_quotes ", "", false},
		{" NO_BACKSLASH_ESCAPES,ansi_quotes", "", false},
		{"no_backslash_escapes ,ANSI_QUOTES,ansi_quotes ", both, true},
		{"ANSI_QUOTES,ANSI_QUOTES", "ANSI_QUOTES", true},
		{"", "", true},
	} {
		t.Run(fmt.Sprintf("%q", tc.mode), func(t *testing.T) {
			canonical, err := frontend.CanonicalSQLMode(tc.mode)
			if tc.valid {
				require.NoError(t, err)
				require.Equal(t, tc.canonical, canonical)
			} else {
				require.Error(t, err)
			}
			sql := fmt.Sprintf("SET SESSION sql_mode='%s'", tc.mode)
			event, consumed := makeEvent(makeSimplePacket(sql), nil)
			require.False(t, consumed)
			require.IsType(t, &setVarEvent{}, event)
			set := event.(*setVarEvent)
			require.Equal(t, tc.valid, set.literalSQLMode)
			require.Equal(t, tc.canonical, set.sqlModeValue)
			require.Equal(t, sql, set.stmt)
			require.Equal(t, sql, set.systemStmt)
		})
	}
}

func TestSetJournalSQLModeOrder(t *testing.T) {
	const (
		hints  = `SET optimizer_hints='a,b'`
		mode   = "SET sql_mode='NO_BACKSLASH_ESCAPES'"
		scoped = "SET @@session.SQL_MODE='NO_BACKSLASH_ESCAPES'"
		hidden = `SET @dir='C:\', sql_mode=DEFAULT, @color='#fff'`
	)
	for _, tc := range []struct{ sql, system string }{
		{mode, mode},
		{scoped, scoped},
		{"SET @skip=1, SESSION sql_mode='NO_BACKSLASH_ESCAPES'", "set SESSION sql_mode='NO_BACKSLASH_ESCAPES'"},
		{hidden, hidden},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			cc := &clientConn{tun: &tunnel{}}
			want := make([]string, 0, 4)
			want = append(want, tc.sql, hints, tc.sql)
			for _, sql := range want {
				trackSetForTest(t, cc, sql)
				cc.tun.trackServerResponse(makeOKPacket(8))
			}
			if tc.sql == mode || tc.sql == scoped {
				require.Equal(t, want[:2], cc.migration.setVarStmts)
				require.Equal(t, want[:2], cc.migration.systemSetVarStmts)
				return
			}
			require.Equal(t, want, cc.migration.setVarStmts)
			require.Equal(t, []string{tc.system, hints, tc.system}, cc.migration.systemSetVarStmts)
			// Repeating the same literal in the new mode can only replace
			// its most recent occurrence in that mode.
			for range 2 {
				trackSetForTest(t, cc, hints)
				cc.tun.trackServerResponse(makeOKPacket(8))
			}
			require.Equal(t, append(want, hints), cc.migration.setVarStmts)
			require.Equal(t, []string{tc.system, hints, tc.system, hints}, cc.migration.systemSetVarStmts)
		})
	}
}

func TestSystemSetJournalPreservesLiterals(t *testing.T) {
	const noEscapes = "NO_BACKSLASH_ESCAPES"
	for _, tc := range []struct{ sql, variable, want, mode string }{
		{"set time_zone = '+01:00'", "time_zone", "+01:00", ""},
		{"set @skip=1, optimizer_hints = 'a''b, ; \"q\"'", "optimizer_hints", "a'b, ; \"q\"", ""},
		{"set @skip=1, optimizer_hints = 'a\\\\b\\nend'", "optimizer_hints", "a\\b\nend", ""},
		{"set optimizer_hints = ''", "optimizer_hints", "", ""},
		{`SET optimizer_hints='a\qb'`, "optimizer_hints", `a\qb`, noEscapes},
		{`set @skip=concat('x', 'y'), optimizer_hints='a\q,b''c', @other=2`, "optimizer_hints", `a\q,b'c`, noEscapes},
		{`set optimizer_hints='tail\'`, "optimizer_hints", `tail\`, noEscapes},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			cc := &clientConn{tun: &tunnel{}}
			trackSetForTest(t, cc, tc.sql)
			cc.tun.trackServerResponse(makeOKPacket(8))
			require.Equal(t, []string{tc.sql}, cc.migration.setVarStmts)
			require.Len(t, cc.migration.systemSetVarStmts, 1)
			replayed, err := mysql.ParseOneWithSQLMode(t.Context(), cc.migration.systemSetVarStmts[0], 1, tc.mode)
			require.NoError(t, err)
			defer replayed.Free()
			assignments := replayed.(*tree.SetVar).Assignments
			require.Len(t, assignments, 1)
			require.Equal(t, tc.variable, assignments[0].Name)
			require.IsType(t, &tree.NumVal{}, assignments[0].Value)
			require.Equal(t, tc.want, assignments[0].Value.(*tree.NumVal).String())
		})
	}
}

func runEventTest(t *testing.T,
	testFn func(connID uint32, client net.Conn, errC chan error),
	checkFn func(res chan []byte, cn *CNServer, errC chan error, cc ClientConn),
) {
	defer leaktest.AfterTest(t)()

	tp := newTestProxyHandler(t)
	defer tp.closeFn()

	temp := os.TempDir()
	addr1 := fmt.Sprintf("%s/%d.sock", temp, time.Now().Nanosecond())
	require.NoError(t, os.RemoveAll(addr1))
	cn1 := testMakeCNServer("uuid1", addr1, 10, "", labelInfo{})
	frontend.InitServerLevelVars(cn1.uuid)
	frontend.SetSessionAlloc(cn1.uuid, frontend.NewSessionAllocator(newTestPu()))
	stopFn1 := startTestCNServer(t, tp.ctx, addr1, nil, withService(cn1.uuid))
	defer func() {
		require.NoError(t, stopFn1())
	}()

	addr2 := fmt.Sprintf("%s/%d.sock", temp, time.Now().Nanosecond())
	require.NoError(t, os.RemoveAll(addr2))
	cn2 := testMakeCNServer("uuid2", addr2, 20, "", labelInfo{})
	frontend.InitServerLevelVars(cn2.uuid)
	frontend.SetSessionAlloc(cn2.uuid, frontend.NewSessionAllocator(newTestPu()))
	stopFn2 := startTestCNServer(t, tp.ctx, addr2, nil, withService(cn2.uuid))
	defer func() {
		require.NoError(t, stopFn2())
	}()

	tu1 := newTunnel(tp.ctx, tp.logger, nil)
	defer func() {
		_, sc := tu1.getConns()
		sc.Close()
		_ = tu1.Close()
	}()
	tu2 := newTunnel(tp.ctx, tp.logger, nil)
	defer func() {
		_, sc := tu2.getConns()
		sc.Close()
		_ = tu2.Close()
	}()

	// Client2 will send "kill query 10", which will route to the server which
	// has connection ID 10. In this case, the connection is server1.
	clientProxy1, _ := net.Pipe()
	serverProxy1, _ := net.Pipe()

	cc1 := newMockClientConn(clientProxy1, "t1", clientInfo{}, tp.ru, tu1)
	require.NotNil(t, cc1)
	sc1 := newMockServerConn(serverProxy1)
	require.NotNil(t, sc1)

	clientProxy2, client2 := net.Pipe()
	serverProxy2, _ := net.Pipe()

	cc2 := newMockClientConn(clientProxy2, "t1", clientInfo{}, tp.ru, tu2)
	require.NotNil(t, cc2)
	sc2 := newMockServerConn(serverProxy2)
	require.NotNil(t, sc2)

	res := make(chan []byte)
	st := stopper.NewStopper("test-event", stopper.WithLogger(tp.logger.RawLogger()))
	defer st.Stop()
	err := st.RunNamedTask("test-event-handler", func(ctx context.Context) {
		for {
			select {
			case e, ok := <-tu2.reqC:
				if !ok {
					return
				}
				err := cc2.HandleEvent(ctx, e, tu2.respC)
				require.NoError(t, err)
			case r := <-tu2.respC:
				if len(r) > 0 {
					res <- r
				}
			case <-ctx.Done():
				return
			}
		}
	})
	require.NoError(t, err)

	// tunnel1 is on cn1, connection ID is 10.
	ssc1, ret, err := tp.ru.Connect(cn1, testPacket, tu1)
	require.NoError(t, err)
	defer ssc1.Close()
	// get connection id from result.
	connID := uint32(ret[6])
	require.Equal(t, cn1.connID, connID)

	// tunnel2 is on cn2, connection ID is 20.
	ssc2, _, err := tp.ru.Connect(cn2, testPacket, tu2)
	require.NoError(t, err)
	defer ssc2.Close()

	err = tu1.run(cc1, sc1)
	require.NoError(t, err)
	require.Nil(t, tu1.ctx.Err())

	func() {
		tu1.mu.Lock()
		defer tu1.mu.Unlock()
		require.True(t, tu1.mu.started)
	}()

	err = tu2.run(cc2, sc2)
	require.NoError(t, err)
	require.Nil(t, tu2.ctx.Err())

	func() {
		tu2.mu.Lock()
		defer tu2.mu.Unlock()
		require.True(t, tu2.mu.started)
	}()

	tu1.mu.Lock()
	csp1 := tu1.mu.csp
	scp1 := tu1.mu.scp
	tu1.mu.Unlock()

	tu2.mu.Lock()
	csp2 := tu2.mu.csp
	scp2 := tu2.mu.scp
	tu2.mu.Unlock()

	barrierStart1, barrierEnd1 := make(chan struct{}), make(chan struct{})
	barrierStart2, barrierEnd2 := make(chan struct{}), make(chan struct{})
	csp1.testHelper.beforeSend = func() {
		<-barrierStart1
		<-barrierEnd1
	}
	csp2.testHelper.beforeSend = func() {
		<-barrierStart2
		<-barrierEnd2
	}

	csp1.mu.Lock()
	require.True(t, csp1.mu.started)
	csp1.mu.Unlock()

	scp1.mu.Lock()
	require.True(t, scp1.mu.started)
	scp1.mu.Unlock()

	csp2.mu.Lock()
	require.True(t, csp2.mu.started)
	csp2.mu.Unlock()

	scp2.mu.Lock()
	require.True(t, scp2.mu.started)
	scp2.mu.Unlock()

	errC := make(chan error, 1)
	testFn(connID, client2, errC)

	barrierStart2 <- struct{}{}
	barrierEnd2 <- struct{}{}

	checkFn(res, cn1, errC, cc2)
}

func TestKillUsesAuthenticatedTunnel(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	rt := runtime.DefaultRuntime()
	tun := newTunnel(ctx, rt.Logger(), newCounterSet())
	clientProxy, clientSide := net.Pipe()
	backendProxy, backendSide := net.Pipe()
	defer clientSide.Close()
	defer backendSide.Close()
	defer tun.Close()
	cc := newMockClientConn(clientProxy, "current-identity", clientInfo{}, nil, tun)
	sc := newMockServerConn(backendProxy)
	require.NoError(t, tun.run(cc, sc))
	request := makeSimplePacket("kill query 123 /* keep original bytes */")
	writeDone := make(chan error, 1)
	go func() { _, err := clientSide.Write(request); writeDone <- err }()
	require.NoError(t, backendSide.SetReadDeadline(time.Now().Add(5*time.Second)))
	got := make([]byte, len(request))
	_, err := io.ReadFull(backendSide, got)
	require.NoError(t, err)
	require.NoError(t, <-writeDone)
	require.Equal(t, request, got)
	require.True(t, tun.hasInFlightClientRequest())
	response := makeOKPacket(8)
	go func() { _, err := backendSide.Write(response); writeDone <- err }()
	require.NoError(t, clientSide.SetReadDeadline(time.Now().Add(5*time.Second)))
	got = make([]byte, len(response))
	_, err = io.ReadFull(clientSide, got)
	require.NoError(t, err)
	require.NoError(t, <-writeDone)
	require.Equal(t, response, got)
	// A following command and its response remain synchronized on the same socket.
	request = makeSimplePacket("select 1")
	go func() { _, err := clientSide.Write(request); writeDone <- err }()
	got = make([]byte, len(request))
	_, err = io.ReadFull(backendSide, got)
	require.NoError(t, err)
	require.NoError(t, <-writeDone)
	require.Equal(t, request, got)
}

func TestSetVarEvent(t *testing.T) {
	runEventTest(t,
		func(connID uint32, client net.Conn, errC chan error) {
			if _, err := client.Write(makeSimplePacket("set session cn_label='account=acc1'")); err != nil {
				errC <- err
				return
			}
		},
		func(res chan []byte, cn *CNServer, errC chan error, cc ClientConn) {
			// wait for result
			<-res
			require.Equal(t, 1, len(cc.(*mockClientConn).redoStmts))

			select {
			case err := <-errC:
				t.Fatalf("require no error, but got %v", err)
			default:
			}
		},
	)

}

func TestQuitEvent(t *testing.T) {
	defer leaktest.AfterTest(t)()

	temp := os.TempDir()
	tp := newTestProxyHandler(t)
	defer tp.closeFn()

	addr1 := fmt.Sprintf("%s/%d.sock", temp, time.Now().Nanosecond())
	require.NoError(t, os.RemoveAll(addr1))
	cn1 := testMakeCNServer("uuid1", addr1, 10, "", labelInfo{})
	stopFn1 := startTestCNServer(t, tp.ctx, addr1, nil)
	defer func() {
		require.NoError(t, stopFn1())
	}()

	addr2 := fmt.Sprintf("%s/%d.sock", temp, time.Now().Nanosecond())
	require.NoError(t, os.RemoveAll(addr2))
	cn2 := testMakeCNServer("uuid2", addr2, 20, "", labelInfo{})
	stopFn2 := startTestCNServer(t, tp.ctx, addr2, nil)
	defer func() {
		require.NoError(t, stopFn2())
	}()

	tu1 := newTunnel(tp.ctx, tp.logger, nil, withConnCacheEnabled(true))
	defer func() {
		_, sc := tu1.getConns()
		sc.Close()
		_ = tu1.Close()
	}()
	tu2 := newTunnel(tp.ctx, tp.logger, nil, withConnCacheEnabled(true))
	defer func() {
		_, sc := tu2.getConns()
		sc.Close()
		_ = tu2.Close()
	}()

	// Client2 will send "kill query 10", which will route to the server which
	// has connection ID 10. In this case, the connection is server1.
	clientProxy1, _ := net.Pipe()
	serverProxy1, _ := net.Pipe()

	cc1 := newMockClientConn(clientProxy1, "t1", clientInfo{}, tp.ru, tu1)
	require.NotNil(t, cc1)
	sc1 := newMockServerConn(serverProxy1)
	require.NotNil(t, sc1)

	clientProxy2, client2 := net.Pipe()
	serverProxy2, _ := net.Pipe()

	cc2 := newMockClientConn(clientProxy2, "t1", clientInfo{}, tp.ru, tu2)
	require.NotNil(t, cc2)
	sc2 := newMockServerConn(serverProxy2)
	require.NotNil(t, sc2)

	eventHandled := make(chan error, 1)
	st := stopper.NewStopper("test-event", stopper.WithLogger(tp.logger.RawLogger()))
	defer st.Stop()
	err := st.RunNamedTask("test-event-handler", func(ctx context.Context) {
		for {
			select {
			case e, ok := <-tu2.reqC:
				if !ok {
					return
				}
				eventHandled <- cc2.HandleEvent(ctx, e, tu2.respC)
			case <-ctx.Done():
				return
			}
		}
	})
	require.NoError(t, err)

	// tunnel1 is on cn1, connection ID is 10.
	ssc1, _, err := tp.ru.Connect(cn1, testPacket, tu1)
	require.NoError(t, err)
	defer ssc1.Close()

	// tunnel2 is on cn2, connection ID is 20.
	ssc2, _, err := tp.ru.Connect(cn2, testPacket, tu2)
	require.NoError(t, err)
	defer ssc2.Close()

	err = tu1.run(cc1, sc1)
	require.NoError(t, err)
	require.Nil(t, tu1.ctx.Err())

	func() {
		tu1.mu.Lock()
		defer tu1.mu.Unlock()
		require.True(t, tu1.mu.started)
	}()

	err = tu2.run(cc2, sc2)
	require.NoError(t, err)
	require.Nil(t, tu2.ctx.Err())

	func() {
		tu2.mu.Lock()
		defer tu2.mu.Unlock()
		require.True(t, tu2.mu.started)
	}()

	tu1.mu.Lock()
	csp1 := tu1.mu.csp
	scp1 := tu1.mu.scp
	tu1.mu.Unlock()

	tu2.mu.Lock()
	csp2 := tu2.mu.csp
	scp2 := tu2.mu.scp
	tu2.mu.Unlock()

	barrierStart1, barrierEnd1 := make(chan struct{}), make(chan struct{})
	barrierStart2, barrierEnd2 := make(chan struct{}), make(chan struct{})
	csp1.testHelper.beforeSend = func() {
		<-barrierStart1
		<-barrierEnd1
	}
	csp2.testHelper.beforeSend = func() {
		<-barrierStart2
		<-barrierEnd2
	}

	csp1.mu.Lock()
	require.True(t, csp1.mu.started)
	csp1.mu.Unlock()

	scp1.mu.Lock()
	require.True(t, scp1.mu.started)
	scp1.mu.Unlock()

	csp2.mu.Lock()
	require.True(t, csp2.mu.started)
	csp2.mu.Unlock()

	scp2.mu.Lock()
	require.True(t, scp2.mu.started)
	scp2.mu.Unlock()

	// Client2 writes some MySQL packets.
	// sendEventCh := make(chan struct{}, 1)
	errChan := make(chan error, 1)
	// <-sendEventCh
	if _, err := client2.Write(makeQuitPacket()); err != nil {
		errChan <- err
		return
	}

	// sendEventCh <- struct{}{}
	barrierStart2 <- struct{}{}
	barrierEnd2 <- struct{}{}

	// A terminal QUIT can close reqC as soon as the packet is forwarded. Wait
	// for HandleEvent itself rather than for the mock-only response to be
	// forwarded by this loop after reqC closes.
	select {
	case err = <-eventHandled:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("quit event was not handled")
	}

	select {
	case err = <-errChan:
		t.Fatalf("require no error, but got %v", err)
	default:
	}
}

func TestSetJournalRepeatedLiteralSQLMode(t *testing.T) {
	cc := &clientConn{tun: &tunnel{}}
	const mode = "SET SESSION sql_mode='NO_BACKSLASH_ESCAPES'"
	record := func(sql string) {
		t.Helper()
		trackSetForTest(t, cc, sql)
		cc.tun.trackServerResponse(makeOKPacket(8))
	}
	for range 1000 {
		record(mode)
	}
	require.Equal(t, []string{mode}, cc.migration.setVarStmts)
	require.Equal(t, []string{mode}, cc.migration.systemSetVarStmts)
	want := []string{mode, `SET optimizer_hints='a\qb'`, "SET sql_mode=''", mode}
	for _, sql := range want[1:] {
		record(sql)
	}
	require.Equal(t, want, cc.migration.setVarStmts)
	require.Equal(t, want, cc.migration.systemSetVarStmts)
}

func TestSetJournalPoolInit(t *testing.T) {
	cc := &clientConn{tun: &tunnel{}}
	cc.tun.cc = cc
	record := func(sql string) {
		t.Helper()
		trackSetForTest(t, cc, sql)
		cc.tun.trackServerResponse(makeOKPacket(8))
	}
	const mode = "SET SESSION sql_mode='NO_BACKSLASH_ESCAPES'"
	const zone = "SET time_zone='+00:00'"
	for range 50 {
		record(mode)
		record(zone)
	}
	record("SET sql_mode = 'no_backslash_escapes'")
	require.Equal(t, []string{mode, zone}, cc.migration.setVarStmts)
	require.Equal(t, cc.migration.setVarStmts, cc.migration.systemSetVarStmts)
	require.Equal(t, 2*(len(mode)+len(zone)), cc.migration.journalBytes)
	require.False(t, cc.tun.journalIncomplete.Load())
	record("SET sql_mode=DEFAULT")
	record(mode)
	require.Len(t, cc.migration.setVarStmts, 4)
	cc.tun.trackClientRequest(makePayloadPacket(0, byte(frontend.COM_RESET_CONNECTION)))
	cc.tun.trackServerResponse(makeOKPacket(8))
	record(mode)
	require.Equal(t, []string{mode}, cc.migration.setVarStmts)
}

func TestSetJournalModeBoundary(t *testing.T) {
	cc := &clientConn{tun: &tunnel{}}
	want := []string{"SET sql_mode=''", `SET @a='a\nb'`, "SET sql_mode='NO_BACKSLASH_ESCAPES'", `SET @b='a\nb'`}
	for _, sql := range want {
		trackSetForTest(t, cc, sql)
		cc.tun.trackServerResponse(makeOKPacket(8))
	}
	require.Equal(t, want, cc.migration.setVarStmts)
	require.Equal(t, []string{want[0], want[2]}, cc.migration.systemSetVarStmts)
}
