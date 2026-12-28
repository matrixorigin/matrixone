// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package frontend

import (
	"context"
	"encoding/binary"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
)

// This exercises the wire packet loop, not just ParseExecuteData: an execute
// error must be written to the client and leave the same connection usable.
func TestMySQLWireMalformedExecuteKeepsPreparedTypesAndConnection(t *testing.T) {
	previousServerVars, ok := serverVarsMap.Load("")
	require.True(t, ok)
	serverVarsMap.Store("", &ServerLevelVariables{})
	parameters := &config.FrontendParameters{}
	parameters.SetDefaultValues()
	parameters.SkipCheckUser = true
	parameters.KillRountinesInterval = 0
	setPu("", config.NewParameterUnit(parameters, nil, nil, nil))
	setSessionAlloc("", NewLeakCheckAllocator())
	rm, err := NewRoutineManager(context.Background(), "")
	require.NoError(t, err)
	setRtMgr("", rm)

	clientConn, serverConn := net.Pipe()
	serverDone := make(chan struct{})
	t.Cleanup(func() {
		_ = clientConn.Close()
		_ = serverConn.Close()
		select {
		case <-serverDone:
		case <-time.After(10 * time.Second):
			t.Fatal("MySQL wire server did not stop after the pipe closed")
		}
		rm.mu.RLock()
		remainingClients := len(rm.clients)
		remainingIDs := len(rm.routinesByConnID)
		rm.mu.RUnlock()
		rm.cancelCtx()
		serverVarsMap.Store("", previousServerVars)
		require.Zero(t, remainingClients, "connection cleanup must remove the client")
		require.Zero(t, remainingIDs, "connection cleanup must remove the connection ID")
	})
	go func() {
		defer close(serverDone)
		startInnerServer(serverConn)
	}()
	require.NoError(t, clientConn.SetDeadline(time.Now().Add(30*time.Second)))
	_, handshake := readWirePacket(t, clientConn)
	versionEnd := 1
	for versionEnd < len(handshake) && handshake[versionEnd] != 0 {
		versionEnd++
	}
	require.Greater(t, len(handshake), versionEnd+4)
	connectionID := binary.LittleEndian.Uint32(handshake[versionEnd+1:])
	writeWirePacket(t, clientConn, 1, wireHandshakeResponse("dump"))
	_, response := readWirePacket(t, clientConn)
	require.NotEmpty(t, response)
	require.Equal(t, byte(defines.OKHeader), response[0])
	routine := rm.getRoutineByConnID(connectionID)
	require.NotNil(t, routine)
	ses := routine.getSession()
	// Execute the prepared SET through the normal frontend path without a
	// catalog or a running TN service.
	storage := &disttae.Engine{}
	getPu("").StorageEngine = storage
	ses.GetProc().Base.SessionInfo.StorageEngine = storage
	op := newTestTxnOp()
	op.meta = txn.TxnMeta{ID: []byte{1, 2, 3, 4}, Status: txn.TxnStatus_Active}
	ses.txnHandler.Close()
	ses.txnHandler = InitTxnHandler(ses.GetService(), storage, context.Background(), op)

	installStmt := func(id uint32, sql string) *PrepareStmt {
		t.Helper()
		ctx := context.Background()
		name := getPrepareStmtName(id)
		parsed, err := mysql.Parse(ctx, sql, 1)
		require.NoError(t, err)
		prepared, err := buildPlan(ctx, nil, plan.NewEmptyCompilerContext(testutil.NewPlanProcess(t)),
			tree.NewPrepareString(tree.Identifier(name), sql))
		require.NoError(t, err)
		stmt := &PrepareStmt{
			Name:                name,
			Sql:                 sql,
			PreparePlan:         prepared,
			PrepareStmt:         parsed[0],
			getFromSendLongData: make(map[int]struct{}),
		}
		require.NoError(t, ses.SetPrepareStmt(ctx, name, stmt))
		return stmt
	}
	zero := installStmt(1, "select 1")
	stmt := installStmt(2, "set @binary_value = ?")

	execute := func(id uint32, body []byte) []byte {
		t.Helper()
		payload := make([]byte, 5+len(body))
		payload[0] = byte(COM_STMT_EXECUTE)
		binary.LittleEndian.PutUint32(payload[1:], id)
		copy(payload[5:], body)
		writeWirePacket(t, clientConn, 0, payload)
		_, response := readWirePacket(t, clientConn)
		require.NotEmpty(t, response)
		return response
	}
	bind := func(flag byte, typ defines.MysqlType, value ...byte) []byte {
		body := []byte{0, 1, 0, 0, 0, 0, flag}
		if flag != 0 {
			body = append(body, byte(typ), 0)
		}
		return append(body, value...)
	}
	assertError := func(response []byte) {
		t.Helper()
		require.Equal(t, byte(defines.ErrHeader), response[0], "response: %x", response)
	}
	assertValue := func(want int64) {
		t.Helper()
		// The OK packet is emitted inside doComQuery, before ExecRequest's
		// parameter-vector cleanup. PING waits for that request to finish.
		writeWirePacket(t, clientConn, 0, []byte{byte(COM_PING)})
		_, pong := readWirePacket(t, clientConn)
		require.NotEmpty(t, pong)
		require.Equal(t, byte(defines.OKHeader), pong[0])
		variable, err := ses.GetUserDefinedVar("binary_value")
		require.NoError(t, err)
		require.EqualValues(t, want, variable.Value)
		require.Zero(t, stmt.params.Length(), "execute must drop its parameter values")
		require.NotSame(t, stmt.params, ses.GetProc().GetPrepareParams(), "and detach them")
	}

	// Zero-parameter execute still needs all five fixed bytes after the ID.
	for n := 0; n < 5; n++ {
		assertError(execute(1, make([]byte, n)))
		require.Empty(t, zero.ParamTypes)
	}
	// A complete first bind publishes its type; subsequent malformed binds
	// must return errors without replacing it.
	require.Equal(t, byte(defines.OKHeader), execute(2, bind(2, defines.MYSQL_TYPE_TINY, 9))[0])
	assertValue(9)
	require.Equal(t, []byte{byte(defines.MYSQL_TYPE_TINY), 0}, stmt.ParamTypes)
	longData := make([]byte, 1+4+2+3)
	longData[0] = byte(COM_STMT_SEND_LONG_DATA)
	binary.LittleEndian.PutUint32(longData[1:], 2)
	copy(longData[7:], "bad")
	writeWirePacket(t, clientConn, 0, longData)
	assertError(execute(2, []byte{0, 1, 0, 0, 0, 0, 2}))
	require.Equal(t, []byte{byte(defines.MYSQL_TYPE_TINY), 0}, stmt.ParamTypes)
	requireNoBinaryParamValues(t, stmt)
	require.Empty(t, stmt.getFromSendLongData)
	assertValue(9)
	assertError(execute(2, bind(255, defines.MYSQL_TYPE_SHORT, 0x34)))
	require.Equal(t, []byte{byte(defines.MYSQL_TYPE_TINY), 0}, stmt.ParamTypes)
	requireNoBinaryParamValues(t, stmt)
	assertValue(9)
	require.Equal(t, byte(defines.OKHeader), execute(2, bind(0, 0, 7))[0])
	assertValue(7)
	require.Equal(t, []byte{byte(defines.MYSQL_TYPE_TINY), 0}, stmt.ParamTypes)
	require.Equal(t, byte(defines.OKHeader), execute(2, bind(255, defines.MYSQL_TYPE_SHORT, 0x34, 0x12))[0])
	assertValue(0x1234)
	require.Equal(t, []byte{byte(defines.MYSQL_TYPE_SHORT), 0}, stmt.ParamTypes)
	require.Equal(t, byte(defines.OKHeader), execute(2, bind(0, 0, 0x78, 0x56))[0])
	assertValue(0x5678)

	closeAndPing := func(id uint32) {
		t.Helper()
		closePayload := make([]byte, 5)
		closePayload[0] = byte(COM_STMT_CLOSE)
		binary.LittleEndian.PutUint32(closePayload[1:], id)
		writeWirePacket(t, clientConn, 0, closePayload)
		writeWirePacket(t, clientConn, 0, []byte{byte(COM_PING)})
		sequence, pong := readWirePacket(t, clientConn)
		require.Equal(t, byte(1), sequence)
		require.NotEmpty(t, pong)
		require.Equal(t, byte(defines.OKHeader), pong[0])
	}
	closeAndPing(0) // An unknown handle must not leave an ERR before PING.
	closeAndPing(2)
	closeAndPing(2) // A repeated close is also response-free.
	_, err = ses.GetPrepareStmt(context.Background(), stmt.Name)
	require.Error(t, err)
}

func TestParseExecuteDataRequiresCompleteFixedHeader(t *testing.T) {
	for _, offset := range []int{0, 4} {
		for bodyLen := 0; bodyLen < 5; bodyLen++ {
			proto, proc, stmt := newBinaryPrepareProtocolTestCase(t, "select 1")
			data := make([]byte, offset+bodyLen)
			stmt.cursorRequested = true
			require.Error(t, proto.ParseExecuteData(context.Background(), proc, stmt, data, offset),
				"offset %d, fixed body length %d", offset, bodyLen)
			require.True(t, stmt.cursorRequested, "a short packet must not change cursor state")
			stmt.Close()
		}

		proto, proc, stmt := newBinaryPrepareProtocolTestCase(t, "select 1")
		data := make([]byte, offset+5)
		require.NoError(t, proto.ParseExecuteData(context.Background(), proc, stmt, data, offset))
		stmt.Close()
	}

	proto, proc, stmt := newBinaryPrepareProtocolTestCase(t, "select 1")
	defer stmt.Close()
	require.Error(t, proto.ParseExecuteData(context.Background(), proc, stmt, nil, -1))
	require.Error(t, proto.ParseExecuteData(context.Background(), proc, stmt, nil, 1))
}

func TestParseExecuteDataNonzeroNewTypesAndMalformedRecovery(t *testing.T) {
	ctx := context.Background()
	proto, proc, stmt := newBinaryPrepareProtocolTestCase(t, "select ?")
	defer stmt.Close()
	packet := func(flag byte, typ defines.MysqlType, values ...byte) []byte {
		data := []byte{0, 1, 0, 0, 0, 0, flag}
		if flag != 0 {
			data = append(data, byte(typ), 0)
		}
		return append(data, values...)
	}

	require.NoError(t, proto.ParseExecuteData(ctx, proc, stmt,
		packet(1, defines.MYSQL_TYPE_TINY, 10), 0))
	require.Equal(t, "10", stmt.params.GetStringAt(0))
	require.Equal(t, []byte{byte(defines.MYSQL_TYPE_TINY), 0}, stmt.ParamTypes)

	// MySQL interprets every nonzero bind flag as "new types", including 2
	// and 255. A following zero flag must reuse the most recent type.
	require.NoError(t, proto.ParseExecuteData(ctx, proc, stmt,
		packet(2, defines.MYSQL_TYPE_SHORT, 0x34, 0x12), 0))
	require.Equal(t, "4660", stmt.params.GetStringAt(0))
	require.Equal(t, []byte{byte(defines.MYSQL_TYPE_SHORT), 0}, stmt.ParamTypes)
	require.NoError(t, proto.ParseExecuteData(ctx, proc, stmt,
		packet(0, 0, 42, 0), 0))
	require.Equal(t, "42", stmt.params.GetStringAt(0))
	require.NoError(t, proto.ParseExecuteData(ctx, proc, stmt,
		packet(255, defines.MYSQL_TYPE_TINY, 7), 0))
	require.Equal(t, "7", stmt.params.GetStringAt(0))
	require.Equal(t, []byte{byte(defines.MYSQL_TYPE_TINY), 0}, stmt.ParamTypes)

	// Neither a missing type array nor a complete type array followed by a
	// truncated value may replace the last successfully bound type.
	require.Error(t, proto.ParseExecuteData(ctx, proc, stmt,
		[]byte{0, 1, 0, 0, 0, 0, 2}, 0))
	require.Equal(t, []byte{byte(defines.MYSQL_TYPE_TINY), 0}, stmt.ParamTypes)
	require.Error(t, proto.ParseExecuteData(ctx, proc, stmt,
		packet(2, defines.MYSQL_TYPE_SHORT, 0x34), 0))
	require.Equal(t, []byte{byte(defines.MYSQL_TYPE_TINY), 0}, stmt.ParamTypes)
	require.NoError(t, proto.ParseExecuteData(ctx, proc, stmt,
		packet(0, 0, 9), 0))
	require.Equal(t, "9", stmt.params.GetStringAt(0))
}

func TestParseExecuteDataNonzeroNewTypesWithNullParam(t *testing.T) {
	proto, proc, stmt := newBinaryPrepareProtocolTestCase(t, "select ?")
	defer stmt.Close()
	data := []byte{0, 1, 0, 0, 0, 1, 2, byte(defines.MYSQL_TYPE_TINY), 0}
	require.NoError(t, proto.ParseExecuteData(context.Background(), proc, stmt, data, 0))
	require.Equal(t, []byte{byte(defines.MYSQL_TYPE_TINY), 0}, stmt.ParamTypes)
	require.True(t, stmt.params.GetNulls().Contains(0))
}

// A string parameter is rewritten into the statement's existing parameter
// storage: after the first execution its area grows only for a longer value.
func TestParseExecuteDataReusesStringParamStorage(t *testing.T) {
	ctx := context.Background()
	proto, proc, stmt := newBinaryPrepareProtocolTestCase(t, "select ?")
	defer stmt.Close()
	packet := func(value string) []byte {
		data := []byte{0, 1, 0, 0, 0, 0, 1, byte(defines.MYSQL_TYPE_VAR_STRING), 0}
		data = append(data, byte(len(value)))
		return append(data, value...)
	}
	long := func(c byte, n int) string { return strings.Repeat(string(c), n) }

	require.NoError(t, proto.ParseExecuteData(ctx, proc, stmt, packet(long('a', 40)), 0))
	require.Equal(t, long('a', 40), stmt.params.GetStringAt(0))
	area := len(stmt.params.GetArea())
	allocs := proc.Mp().Stats().NumAlloc.Load()
	for _, c := range []byte("bcdef") {
		require.NoError(t, proto.ParseExecuteData(ctx, proc, stmt, packet(long(c, 40)), 0))
		require.Equal(t, long(c, 40), stmt.params.GetStringAt(0))
		require.Equal(t, area, len(stmt.params.GetArea()), "the area is reused, not appended to")
	}
	require.Equal(t, allocs, proc.Mp().Stats().NumAlloc.Load(), "re-executing must not allocate")

	// A longer value grows the storage once; shorter ones reuse it.
	require.NoError(t, proto.ParseExecuteData(ctx, proc, stmt, packet(long('x', 100)), 0))
	require.Equal(t, long('x', 100), stmt.params.GetStringAt(0))
	allocs = proc.Mp().Stats().NumAlloc.Load()
	for _, n := range []int{100, 40, 3, 100} {
		require.NoError(t, proto.ParseExecuteData(ctx, proc, stmt, packet(long('y', n)), 0))
		require.Equal(t, long('y', n), stmt.params.GetStringAt(0))
	}
	require.Equal(t, allocs, proc.Mp().Stats().NumAlloc.Load())

	// NULL after a value, then a value again.
	require.NoError(t, proto.ParseExecuteData(ctx, proc, stmt,
		[]byte{0, 1, 0, 0, 0, 1, 0}, 0))
	require.True(t, stmt.params.GetNulls().Contains(0))
	require.NoError(t, proto.ParseExecuteData(ctx, proc, stmt, packet("z"), 0))
	require.False(t, stmt.params.GetNulls().Contains(0))
	require.Equal(t, "z", stmt.params.GetStringAt(0))
}

func TestParseExecuteDataUUIDParam(t *testing.T) {
	const canonicalUUID = "00112233-4455-6677-8899-aabbccddeeff"
	ctx := context.Background()
	cachedStringPacket := func(value string) []byte {
		packet := make([]byte, 0, 8+len(value))
		packet = append(packet, 0, 1, 0, 0, 0, 0, 0, byte(len(value)))
		return append(packet, value...)
	}
	uuidTypes := []byte{byte(defines.MYSQL_TYPE_UUID), 0}

	t.Run("fresh value and adjacent parameters", func(t *testing.T) {
		proto, proc, stmt := newBinaryPrepareProtocolTestCase(t, "select ?, ?, ?")
		defer stmt.Close()
		packet := buildStringExecutePacketForParams(proto,
			[]defines.MysqlType{
				defines.MYSQL_TYPE_VAR_STRING,
				defines.MYSQL_TYPE_UUID,
				defines.MYSQL_TYPE_VAR_STRING,
			},
			[]string{"left", canonicalUUID, "right"})
		require.NoError(t, proto.ParseExecuteData(ctx, proc, stmt, packet, 0))
		require.Equal(t, []byte{
			byte(defines.MYSQL_TYPE_VAR_STRING), 0,
			byte(defines.MYSQL_TYPE_UUID), 0,
			byte(defines.MYSQL_TYPE_VAR_STRING), 0,
		}, stmt.ParamTypes)
		for i, want := range []string{"left", canonicalUUID, "right"} {
			require.Equal(t, want, stmt.params.GetStringAt(i))
		}
	})

	t.Run("null then cached uuid and var string reuse", func(t *testing.T) {
		proto, proc, stmt := newBinaryPrepareProtocolTestCase(t, "select ?")
		defer stmt.Close()

		require.NoError(t, proto.ParseExecuteData(ctx, proc, stmt,
			buildNullExecutePacket(defines.MYSQL_TYPE_UUID), 0))
		require.True(t, stmt.params.GetNulls().Contains(0))
		require.Equal(t, uuidTypes, stmt.ParamTypes)

		// No new type vector: the cached UUID type must decode this value.
		require.NoError(t, proto.ParseExecuteData(ctx, proc, stmt,
			cachedStringPacket(canonicalUUID), 0))
		require.False(t, stmt.params.GetNulls().Contains(0))
		require.Equal(t, canonicalUUID, stmt.params.GetStringAt(0))
		require.Equal(t, uuidTypes, stmt.ParamTypes)

		require.NoError(t, proto.ParseExecuteData(ctx, proc, stmt,
			buildStringExecutePacket(proto, defines.MYSQL_TYPE_VAR_STRING, "fresh text"), 0))
		require.Equal(t, "fresh text", stmt.params.GetStringAt(0))
		require.Equal(t, []byte{byte(defines.MYSQL_TYPE_VAR_STRING), 0}, stmt.ParamTypes)
		require.NoError(t, proto.ParseExecuteData(ctx, proc, stmt,
			cachedStringPacket("cached text"), 0))
		require.Equal(t, "cached text", stmt.params.GetStringAt(0))
		require.Equal(t, []byte{byte(defines.MYSQL_TYPE_VAR_STRING), 0}, stmt.ParamTypes)
	})

	t.Run("invalid uuid is preserved for downstream validation", func(t *testing.T) {
		proto, proc, stmt := newBinaryPrepareProtocolTestCase(t, "select cast(? as uuid)")
		defer stmt.Close()
		require.NoError(t, proto.ParseExecuteData(ctx, proc, stmt,
			buildStringExecutePacket(proto, defines.MYSQL_TYPE_UUID, "not-a-uuid"), 0))
		require.Equal(t, "not-a-uuid", stmt.params.GetStringAt(0))
		require.Equal(t, uuidTypes, stmt.ParamTypes)
	})
}

func TestParseExecuteDataUUIDDecodeErrorsPreserveCachedTypes(t *testing.T) {
	const canonicalUUID = "00112233-4455-6677-8899-aabbccddeeff"
	ctx := context.Background()
	varStringTypes := []byte{byte(defines.MYSQL_TYPE_VAR_STRING), 0}

	for _, test := range []struct {
		name    string
		encoded []byte
	}{
		{
			name:    "truncated payload",
			encoded: append([]byte{byte(len(canonicalUUID))}, canonicalUUID[:len(canonicalUUID)-1]...),
		},
		{
			name:    "truncated length",
			encoded: []byte{0xfc, 0x24},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			proto, proc, stmt := newBinaryPrepareProtocolTestCase(t, "select ?")
			defer stmt.Close()
			require.NoError(t, proto.ParseExecuteData(ctx, proc, stmt,
				buildStringExecutePacket(proto, defines.MYSQL_TYPE_VAR_STRING, "before"), 0))

			packet := append([]byte{0, 1, 0, 0, 0, 0, 1, byte(defines.MYSQL_TYPE_UUID), 0}, test.encoded...)
			err := proto.ParseExecuteData(ctx, proc, stmt, packet, 0)
			require.ErrorContains(t, err, "mysql protocol error, malformed packet")
			require.Equal(t, varStringTypes, stmt.ParamTypes)

			// The last successful type remains usable after a malformed UUID value.
			require.NoError(t, proto.ParseExecuteData(ctx, proc, stmt,
				[]byte{0, 1, 0, 0, 0, 0, 0, 5, 'a', 'f', 't', 'e', 'r'}, 0))
			require.Equal(t, "after", stmt.params.GetStringAt(0))
			require.Equal(t, varStringTypes, stmt.ParamTypes)
		})
	}

	t.Run("unsupported type remains rejected", func(t *testing.T) {
		proto, proc, stmt := newBinaryPrepareProtocolTestCase(t, "select ?")
		defer stmt.Close()
		require.NoError(t, proto.ParseExecuteData(ctx, proc, stmt,
			buildStringExecutePacket(proto, defines.MYSQL_TYPE_VAR_STRING, "before"), 0))
		err := proto.ParseExecuteData(ctx, proc, stmt,
			[]byte{0, 1, 0, 0, 0, 0, 1, byte(defines.MYSQL_TYPE_INVALID), 0}, 0)
		require.ErrorContains(t, err, "unsupport parameter type")
		require.Equal(t, varStringTypes, stmt.ParamTypes)
		require.NoError(t, proto.ParseExecuteData(ctx, proc, stmt,
			[]byte{0, 1, 0, 0, 0, 0, 0, 5, 'a', 'f', 't', 'e', 'r'}, 0))
		require.Equal(t, "after", stmt.params.GetStringAt(0))
	})
}

// requireNoBinaryParamValues checks that a command left no parameter values
// behind; the statement may keep the emptied storage for its next execution.
func requireNoBinaryParamValues(t *testing.T, stmt *PrepareStmt) {
	t.Helper()
	if stmt.params != nil {
		require.Zero(t, stmt.params.Length())
		require.Empty(t, stmt.params.GetArea())
	}
}

// Every COM_STMT_EXECUTE ends with clearBinaryParamState. The next execute of
// the statement must still find, and reuse, its parameter storage.
func TestExecuteParamStorageSurvivesCommandCleanup(t *testing.T) {
	ctx := context.Background()
	proto, proc, stmt := newBinaryPrepareProtocolTestCase(t, "select ?")
	defer stmt.Close()
	packet := func(value string) []byte {
		data := []byte{0, 1, 0, 0, 0, 0, 1, byte(defines.MYSQL_TYPE_VAR_STRING), 0}
		data = append(data, byte(len(value)))
		return append(data, value...)
	}
	execute := func(value string) {
		require.NoError(t, proto.ParseExecuteData(ctx, proc, stmt, packet(value), 0))
		proc.SetPrepareParams(stmt.params)
		require.Equal(t, value, stmt.params.GetStringAt(0))
		stmt.clearBinaryParamState(proc)
		require.Nil(t, proc.GetPrepareParams(), "no process reads the storage after the command")
		require.Zero(t, stmt.params.Length(), "the command's values are gone")
	}

	execute(strings.Repeat("a", 40))
	// A NULL after a value reads as NULL with no leftover value.
	require.NoError(t, proto.ParseExecuteData(ctx, proc, stmt, []byte{0, 1, 0, 0, 0, 1, 0}, 0))
	require.True(t, stmt.params.GetNulls().Contains(0))
	require.Empty(t, stmt.params.GetStringAt(0))
	stmt.clearBinaryParamState(proc)
	execute(strings.Repeat("a", 40))
	params := stmt.params
	allocs := proc.Mp().Stats().NumAlloc.Load()
	for _, c := range "bcdef" {
		execute(strings.Repeat(string(c), 40))
		require.Same(t, params, stmt.params)
	}
	require.Equal(t, allocs, proc.Mp().Stats().NumAlloc.Load(), "re-executing must not allocate")

	stmt.Close()
	require.Nil(t, stmt.params, "Close frees the storage")
	require.Zero(t, proc.Mp().CurrNB())
}
