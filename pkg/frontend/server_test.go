// Copyright 2024 Matrix Origin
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

package frontend

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/queryservice"
)

type closeErrorListener struct {
	net.Listener
	err error
}

type testMOServerBaseService struct {
	MockBaseService
	id              string
	sessionMgrPanic error
}

func (s *testMOServerBaseService) ID() string {
	return s.id
}

func (s *testMOServerBaseService) SessionMgr() *queryservice.SessionManager {
	if s.sessionMgrPanic != nil {
		panic(s.sessionMgrPanic)
	}
	return nil
}

func (l closeErrorListener) Close() error {
	_ = l.Listener.Close()
	return l.err
}

func TestMOServerStopCompletesCleanupAfterListenerCloseError(t *testing.T) {
	service := t.Name()
	InitServerLevelVars(service)
	listenerErr := errors.New("listener close failed")
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
	pu.SV.SetDefaultValues()
	setPu(service, pu)
	setSessionAlloc(service, NewLeakCheckAllocator())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rm, err := NewRoutineManager(ctx, service)
	require.NoError(t, err)

	serverConn, clientConn := net.Pipe()
	defer clientConn.Close()

	rs, err := NewIOSession(serverConn, pu, service)
	require.NoError(t, err)
	rm.setRoutine(rs, 1, &Routine{})

	mo := &MOServer{
		rm:        rm,
		running:   true,
		listeners: []net.Listener{closeErrorListener{Listener: listener, err: listenerErr}},
	}

	err = mo.Stop()
	require.ErrorIs(t, err, listenerErr)
	require.False(t, mo.IsRunning())
	if err := clientConn.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		return
	}
	_, err = clientConn.Read(make([]byte, 1))
	require.Error(t, err)
}

func TestMOServerStopBeforeStartReleasesListener(t *testing.T) {
	pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
	pu.SV.SetDefaultValues()
	pu.SV.UnixSocketAddress = ""

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	mo := NewMOServer(ctx, "127.0.0.1:0", pu, nil, &testMOServerBaseService{id: t.Name()})
	addr := mo.listeners[0].Addr().String()

	require.NoError(t, mo.Stop())
	require.NoError(t, mo.Stop())

	rebound, err := net.Listen("tcp", addr)
	require.NoError(t, err)
	require.NoError(t, rebound.Close())
}

func TestMOServerEmptyUnixAddressUsesTCPOnly(t *testing.T) {
	pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
	pu.SV.SetDefaultValues()
	pu.SV.UnixSocketAddress = ""
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	mo := NewMOServer(ctx, "127.0.0.1:0", pu, nil, &testMOServerBaseService{id: t.Name()})
	t.Cleanup(func() { require.NoError(t, mo.Stop()) })
	require.Len(t, mo.listeners, 1)
	require.Equal(t, "tcp", mo.listeners[0].Addr().Network())
	addr := mo.listeners[0].Addr().String()
	require.NoError(t, mo.Stop())
	rebound, err := net.Listen("tcp", addr)
	require.NoError(t, err)
	require.NoError(t, rebound.Close())
}

func TestMOServerConstructorFailureReleasesResources(t *testing.T) {
	for _, network := range []string{"session-manager", "tcp", "unix"} {
		t.Run(network, func(t *testing.T) {
			address := "127.0.0.1:0"
			var occupied net.Listener
			if network != "session-manager" {
				var err error
				occupied, err = net.Listen("tcp", address)
				require.NoError(t, err)
				t.Cleanup(func() { _ = occupied.Close() })
				address = occupied.Addr().String()
			}
			pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
			pu.SV.SetDefaultValues()
			pu.SV.KillRountinesInterval = 1
			pu.SV.UnixSocketAddress = ""
			if network == "unix" {
				require.NoError(t, occupied.Close())
				// Filesystem preflight succeeds; only the Unix bind must fail.
				pu.SV.UnixSocketAddress = filepath.Join(t.TempDir(), strings.Repeat("s", 160))
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel() // Also retires old-code workers in the negative control.
			service := &testMOServerBaseService{id: t.Name()}
			if network == "session-manager" {
				service.sessionMgrPanic = errors.New("injected session manager panic")
			}
			var failure any
			func() {
				defer func() { failure = recover() }()
				NewMOServer(ctx, address, pu, nil, service)
			}()
			require.NotNil(t, failure)
			if network == "session-manager" {
				require.Same(t, service.sessionMgrPanic, failure, "cleanup must preserve the original panic")
			} else {
				require.Contains(t, fmt.Sprint(failure), "listen "+network)
			}
			if network == "unix" {
				require.Contains(t, fmt.Sprint(failure), pu.SV.UnixSocketAddress)
			}
			require.NoError(t, ctx.Err(), "constructor cleanup must not cancel its caller")
			manager := getRtMgr(service.id)
			require.NotNil(t, manager)
			if !assert.ErrorIs(t, manager.ctx.Err(), context.Canceled) {
				cancel() // Release old-code workers before checking the listener.
			}
			joined := make(chan struct{})
			go func() { manager.workerWG.Wait(); close(joined) }()
			select {
			case <-joined:
			case <-time.After(5 * time.Second):
				t.Fatal("frontend constructor left its routine manager worker running")
			}
			if network == "unix" {
				rebound, err := net.Listen("tcp", address)
				require.NoError(t, err, "Unix bind failure must release the earlier TCP listener")
				require.NoError(t, rebound.Close())
			}
		})
	}
}

func TestMOServerStopJoinsConnectionCleanup(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	mo := &MOServer{rm: &RoutineManager{ctx: ctx, cancel: cancel}, running: true}
	serverConn, clientConn := net.Pipe()
	t.Cleanup(func() { _ = clientConn.Close() })
	require.True(t, mo.admitConnection(serverConn), "accepted before session registration")
	release := make(chan struct{})
	defer close(release)
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		defer mo.releaseConnection(serverConn)
		<-release // deferred routine cleanup may still use transaction state
	}()
	stopped := make(chan error, 2)
	go func() { stopped <- mo.Stop() }()
	go func() { stopped <- mo.Stop() }()
	<-ctx.Done() // Stop has sealed connection admission.
	late, peer := net.Pipe()
	defer late.Close()
	defer peer.Close()
	require.False(t, mo.admitConnection(late))
	_, err := clientConn.Read(make([]byte, 1))
	require.Error(t, err, "Stop interrupts pre-registration socket I/O")
	select {
	case <-stopped:
		t.Fatal("Stop returned before connection cleanup")
	default:
	}
	// Release explicitly, while retaining cleanup if an assertion failed.
	release <- struct{}{}
	<-finished
	require.NoError(t, <-stopped)
	require.NoError(t, <-stopped)
	require.NoError(t, mo.Stop())
	require.Empty(t, mo.connections)
}

type blockedSessionAllocator struct {
	entered chan struct{}
	release chan struct{}
}

func (a *blockedSessionAllocator) Alloc(int) ([]byte, error) {
	close(a.entered)
	<-a.release
	return nil, errors.New("injected session allocation failure")
}

func (*blockedSessionAllocator) Free([]byte) {}

func TestMOServerStopJoinsAcceptedSessionInitialization(t *testing.T) {
	service := t.Name()
	InitServerLevelVars(service)
	allocator := &blockedSessionAllocator{entered: make(chan struct{}), release: make(chan struct{})}
	setSessionAlloc(service, allocator)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
	mo := &MOServer{service: service, pu: pu, running: true,
		rm: &RoutineManager{ctx: ctx, cancel: cancel}, listeners: []net.Listener{listener}}
	var release sync.Once
	unblock := func() { release.Do(func() { close(allocator.release) }) }
	t.Cleanup(func() { unblock(); require.NoError(t, mo.Stop()) })
	mo.wg.Add(1)
	go mo.startAccept(ctx, listener)
	conn, err := net.Dial("tcp", listener.Addr().String())
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	<-allocator.entered // real accept -> handleConn -> NewIOSession, before rm.Created
	stopped := make(chan error, 1)
	go func() { stopped <- mo.Stop() }()
	<-ctx.Done()
	_, err = conn.Read(make([]byte, 1))
	require.Error(t, err, "Stop must find even an unregistered connection")
	select {
	case <-stopped:
		t.Fatal("Stop returned while session initialization still owned the connection")
	default:
	}
	unblock()
	require.NoError(t, <-stopped)
	require.Empty(t, mo.connections)
}

func Test_handshake(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	//before anything using the configuration
	pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
	_, err := toml.DecodeFile("test/system_vars_config.toml", pu.SV)
	require.NoError(t, err)
	pu.SV.SkipCheckUser = true
	pu.SV.KillRountinesInterval = 0
	setSessionAlloc("", NewLeakCheckAllocator())
	setPu("", pu)

	rm, _ := NewRoutineManager(ctx, "")
	setRtMgr("", rm)
	sv := MOServer{
		rm: rm,
	}

	tConn := &testConn{
		mod:  testConnModReadBuffer,
		rbuf: makePacket([]byte{0, 0}, 1),
	}

	ioses, err := NewIOSession(tConn, pu, "")
	if err != nil {
		panic(err)
	}
	proto := NewMysqlClientProtocol("", 0, ioses, 1024, pu.SV)

	ses := NewSession(ctx, "", proto, nil)
	proto.ses = ses

	rt := &Routine{}
	rt.protocol.Store(&holder[MysqlRrWr]{value: proto})
	rt.ses = ses

	rm.setRoutine(ioses, 0, rt)

	err = sv.handshake(ioses)
	assert.Error(t, err)

	////SSL handshake
	data := gIO.AppendUint32(nil, DefaultCapability|CLIENT_SSL) //capability
	data = gIO.AppendUint32(data, MaxPayloadSize)               //payload size
	data = gIO.AppendUint8(data, 45)                            // utf8mb4_general_ci protocol ID
	data = append(data, make([]byte, 23)...)
	tConn.rbuf = makePacket(data, 1)
	err = sv.handshake(ioses)
	assert.Error(t, err)

	////no SSL handshake
	data = gIO.AppendUint32(nil, DefaultCapability) //capability
	data = gIO.AppendUint32(data, MaxPayloadSize)   //payload size
	data = gIO.AppendUint8(data, 45)                // utf8mb4_general_ci protocol ID
	data = append(data, make([]byte, 23)...)
	data = append(data, []byte("abc")...) //user name
	data = append(data, 0)

	lenencBuffer := make([]byte, 9)
	l := proto.writeIntLenEnc(lenencBuffer, 0, 3)
	data = append(data, lenencBuffer[:l]...) //password length
	data = append(data, []byte("111")...)    //password

	data = append(data, []byte("db")...) //db name
	data = append(data, 0)

	data = append(data, []byte(AuthNativePassword)...) //plugin
	data = append(data, 0)

	l = proto.writeIntLenEnc(lenencBuffer, 0, 0)
	data = append(data, lenencBuffer[:l]...) //connect attrs

	tConn.rbuf = makePacket(data, 1)
	err = sv.handshake(ioses)
	assert.NoError(t, err)
}

// TestMOServerRejectsUnsupportedBinaryPrepare exercises the Go MySQL
// driver's binary prepared-statement protocol against the server connection
// loop, beyond the request-level executor test.
func TestMOServerRejectsUnsupportedBinaryPrepare(t *testing.T) {
	clientConn, serverConn := net.Pipe()
	t.Cleanup(func() { _ = clientConn.Close() })
	t.Cleanup(func() { _ = serverConn.Close() })
	registerConn(clientConn)
	stubEmptyRewriteRuleCache(t)

	pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
	_, err := toml.DecodeFile("test/system_vars_config.toml", pu.SV)
	require.NoError(t, err)
	pu.SV.SetDefaultValues()
	pu.SV.SkipCheckUser = true
	pu.SV.KillRountinesInterval = 0
	setSessionAlloc("", NewLeakCheckAllocator())
	setPu("", pu)

	ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
	setAicm("", &defines.AutoIncrCacheManager{})
	rm, err := NewRoutineManager(ctx, "")
	require.NoError(t, err)
	rm.setSessionMgr(queryservice.NewSessionManager())
	setRtMgr("", rm)

	serverFinished := make(chan struct{})
	mo := createInnerServer()
	go func() {
		defer close(serverFinished)
		mo.handleConn(ctx, serverConn)
	}()

	dsn := "dump:111@custom(127.0.0.1:6001)/?readTimeout=30s&timeout=30s&writeTimeout=30s"
	db, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	t.Cleanup(func() { _ = db.Close() })
	require.NoError(t, db.Ping(), "handshake and command roundtrip must succeed")

	for _, query := range []string{"flush privileges", "show warnings", "show errors"} {
		prepared, err := db.Prepare(query)
		require.Nil(t, prepared)
		var wireErr *mysql.MySQLError
		require.ErrorAs(t, err, &wireErr, query)
		require.Equal(t, uint16(1295), wireErr.Number, query)
		require.Equal(t, "HY000", string(wireErr.SQLState[:]), query)
	}
	require.NoError(t, db.Ping(), "the same protocol connection must remain usable after the error")
	require.NoError(t, db.Close())

	select {
	case <-serverFinished:
	case <-time.After(10 * time.Second):
		t.Fatal("handleConn did not return after the client closed")
	}
}

func TestMOServerHandleRequestReturnsPeerEOF(t *testing.T) {
	service := t.Name()
	InitServerLevelVars(service)
	t.Cleanup(func() { serverVarsMap.Delete(service) })
	allocator := NewLeakCheckAllocator()
	setSessionAlloc(service, allocator)
	pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
	pu.SV.SetDefaultValues()
	serverConn, peer := net.Pipe()
	t.Cleanup(func() { _ = serverConn.Close(); _ = peer.Close() })
	conn, err := NewIOSession(serverConn, pu, service)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	// net.Pipe rejects setting a new deadline after its peer closes. Arm the
	// bounded read now and prevent ReadFromConn from resetting that deadline.
	conn.timeout = 0
	require.NoError(t, serverConn.SetReadDeadline(time.Now().Add(time.Second)))
	require.NoError(t, peer.Close())
	server := &MOServer{running: true}
	require.Equal(t, io.EOF, server.handleRequest(conn))
	require.NoError(t, conn.Close())
	require.True(t, allocator.CheckBalance())
}

// TestMOServerTerminatesConnectionOnClientQuit proves the COM_QUIT contract
// at the connection owner: the MySQL wire protocol makes the client send
// COM_QUIT and wait for the server (not the client) to close the connection.
// The server read loop must terminate on the quit sentinel so that the
// physical connection closes and routine/session cleanup runs, instead of
// parking on the socket for a next command from a finished client (#30978).
func TestMOServerTerminatesConnectionOnClientQuit(t *testing.T) {
	clientConn, serverConn := net.Pipe()
	t.Cleanup(func() { _ = clientConn.Close() })
	t.Cleanup(func() { _ = serverConn.Close() })
	registerConn(clientConn)

	pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
	_, err := toml.DecodeFile("test/system_vars_config.toml", pu.SV)
	require.NoError(t, err)
	pu.SV.SkipCheckUser = true
	pu.SV.KillRountinesInterval = 0
	setSessionAlloc("", NewLeakCheckAllocator())
	setPu("", pu)

	ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
	setAicm("", &defines.AutoIncrCacheManager{})
	rm, err := NewRoutineManager(ctx, "")
	require.NoError(t, err)
	rm.setSessionMgr(queryservice.NewSessionManager())
	setRtMgr("", rm)

	serverFinished := make(chan struct{})
	mo := createInnerServer()
	go func() {
		defer close(serverFinished)
		mo.handleConn(ctx, serverConn)
	}()

	// One deterministic client over this in-memory pipe: the generic harness
	// connector retries a failed dial over the same pipe, and a dial retry
	// would interleave two protocol traces through the single connection the
	// test observes. The ping is the full command roundtrip control.
	dsn := "dump:111@custom(127.0.0.1:6001)/?readTimeout=30s&timeout=30s&writeTimeout=30s"
	db, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	require.NoError(t, db.Ping(), "single dial, handshake and ping must succeed")

	waitForClientCount := func(expected int) {
		require.Eventually(t, func() bool {
			return rm.clientCount() == expected
		}, 10*time.Second, 10*time.Millisecond)
	}
	waitForSessionCount := func(expected int) {
		require.Eventually(t, func() bool {
			return len(rm.sessionManager.GetAllSessions()) == expected
		}, 10*time.Second, 10*time.Millisecond)
	}

	// The client exists, its logical session is registered, and the server
	// read loop is parked waiting for the next command. The authenticated
	// ping that got db open above already proved a full command roundtrip
	// through this loop, so the terminal observation below cannot be blamed
	// on a broken connection.
	waitForClientCount(1)
	waitForSessionCount(1)

	// A real client has its reader parked long before it can observe the
	// server's close, and net.Pipe reports io.ErrClosedPipe from
	// SetReadDeadline once the peer's close has been propagated, so the read
	// deadline must be armed before COM_QUIT is sent to keep the observation
	// independent of read-loop completion timing.
	require.NoError(t, clientConn.SetReadDeadline(time.Now().Add(10*time.Second)))

	// COM_QUIT exactly as a client sends it: 1-byte payload [0x01] with
	// sequence id 0 and nothing else. The client keeps its side open, as
	// mysql2 does while waiting for the server's close.
	_, err = clientConn.Write([]byte{0x01, 0x00, 0x00, 0x00, 0x01})
	require.NoError(t, err)

	// The server must terminate the connection itself, within a bound.
	_, readErr := clientConn.Read(make([]byte, 16))
	require.Error(t, readErr)
	require.ErrorIs(t, readErr, io.EOF,
		"the server must close the physical connection after COM_QUIT")

	// Terminal connection ownership: the routine and the logical session are
	// released only through the close path, and the read loop has exited.
	waitForClientCount(0)
	waitForSessionCount(0)
	select {
	case <-serverFinished:
	case <-time.After(10 * time.Second):
		t.Fatal("handleConn did not return after the client quit")
	}
}
