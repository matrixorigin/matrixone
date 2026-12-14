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
	"bufio"
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fagongzi/goetty/v2"
	"github.com/lni/goutils/leaktest"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/proxy"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
)

var testSlat = []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 0}
var testPacket = &frontend.Packet{
	Length:     1,
	SequenceID: 0,
	Payload:    []byte{1},
}

func testMakeCNServer(
	uuid string, addr string, connID uint32, hash LabelHash, reqLabel labelInfo,
) *CNServer {
	if strings.Contains(addr, "sock") {
		addr = "unix://" + addr
	}
	return &CNServer{
		connID:   connID,
		addr:     addr,
		uuid:     uuid,
		salt:     testSlat,
		hash:     hash,
		reqLabel: reqLabel,
	}
}

type mockServerConn struct {
	conn       net.Conn
	createTime time.Time
	returnErr  error
	cn         *CNServer
}

var _ ServerConn = (*mockServerConn)(nil)

func newMockServerConn(conn net.Conn) *mockServerConn {
	m := &mockServerConn{
		conn:       conn,
		createTime: time.Now(),
	}
	return m
}

func (s *mockServerConn) setReturnErr(e error) {
	s.returnErr = e
}

func (s *mockServerConn) setCN(cn *CNServer) {
	s.cn = cn
}

func (s *mockServerConn) ConnID() uint32    { return 0 }
func (s *mockServerConn) RawConn() net.Conn { return s.conn }
func (s *mockServerConn) HandleHandshake(_ *frontend.Packet, _ time.Duration) (*frontend.Packet, error) {
	return nil, nil
}
func (s *mockServerConn) ExecStmt(stmt internalStmt, resp chan<- []byte) (bool, error) {
	if resp != nil {
		sendResp(makeOKPacket(8), resp)
	}
	if s.returnErr != nil {
		return false, s.returnErr
	}
	return true, nil
}
func (s *mockServerConn) checkout(context.Context, uint32) ([]byte, error) {
	if s.returnErr != nil {
		return nil, s.returnErr
	}
	return makeOKPacket(8)[frontend.PacketHeaderLength:], nil
}

func (s *mockServerConn) GetCNServer() *CNServer   { return s.cn }
func (s *mockServerConn) SetConnResponse(_ []byte) {}
func (s *mockServerConn) GetConnResponse() []byte  { return nil }
func (s *mockServerConn) CreateTime() time.Time    { return s.createTime }
func (s *mockServerConn) Quit() error {
	if s.returnErr != nil {
		return s.returnErr
	}
	return s.Close()
}
func (s *mockServerConn) Close() error {
	if s.conn != nil {
		_ = s.conn.Close()
	}
	return nil
}

var baseConnID atomic.Uint32

type tlsConfig struct {
	enabled  bool
	caFile   string
	certFile string
	keyFile  string
}

type testCNServer struct {
	sync.Mutex
	ctx      context.Context
	scheme   string
	addr     string
	listener net.Listener
	started  bool
	quit     chan interface{}

	globalVars map[string]string
	tlsCfg     tlsConfig
	tlsConfig  *tls.Config

	beforeHandle func()
	handle       func(*testHandler)
	service      string
}

type testHandler struct {
	mysqlProto  *frontend.MysqlProtocolImpl
	connID      uint32
	conn        goetty.IOSession
	sessionVars map[string]string
	labels      map[string]string
	server      *testCNServer
	status      uint16
}

func (h *testHandler) close() {
	if h.mysqlProto != nil {
		tcpConn := h.mysqlProto.GetTcpConnection()
		if tcpConn != nil {
			_ = tcpConn.Close()
		}
		h.mysqlProto.Close()
	}
	if h.conn != nil {
		_ = h.conn.Close()
	}
}

type option func(s *testCNServer)

func withBeforeHandle(f func()) option {
	return func(s *testCNServer) {
		s.beforeHandle = f
	}
}

func withHandle(f func(*testHandler)) option {
	return func(s *testCNServer) {
		s.handle = f
	}
}

func withService(name string) option {
	return func(s *testCNServer) {
		s.service = name
	}
}

func startTestCNServer(t *testing.T, ctx context.Context, addr string, cfg *tlsConfig, opts ...option) func() error {
	b := &testCNServer{
		ctx:        ctx,
		scheme:     "tcp",
		addr:       addr,
		quit:       make(chan interface{}),
		globalVars: make(map[string]string),
	}
	for _, opt := range opts {
		opt(b)
	}
	if cfg != nil {
		b.tlsCfg = *cfg
	}
	if strings.Contains(addr, "sock") {
		b.scheme = "unix"
	}
	go func() {
		err := b.Start()
		require.NoError(t, err)
	}()
	require.True(t, b.waitCNServerReady())
	return func() error {
		return b.Stop()
	}
}

func (s *testCNServer) waitCNServerReady() bool {
	ctx, cancel := context.WithTimeout(s.ctx, time.Second*3)
	defer cancel()
	tick := time.NewTicker(time.Millisecond * 100)
	for {
		select {
		case <-ctx.Done():
			return false
		case <-tick.C:
			s.Lock()
			started := s.started
			s.Unlock()
			conn, err := net.Dial(s.scheme, s.addr)
			if err == nil && started {
				_ = conn.Close()
				return true
			}
			if conn != nil {
				_ = conn.Close()
			}
		}
	}
}

func (s *testCNServer) Start() error {
	var err error
	if s.tlsCfg.enabled {
		s.tlsConfig, err = frontend.ConstructTLSConfig(
			context.TODO(),
			s.tlsCfg.caFile,
			s.tlsCfg.certFile,
			s.tlsCfg.keyFile,
		)
		if err != nil {
			return err
		}
	}
	s.listener, err = net.Listen(s.scheme, s.addr)
	if err != nil {
		return err
	}
	s.Lock()
	s.started = true
	s.Unlock()

	for {
		select {
		case <-s.ctx.Done():
			return nil
		default:
			conn, err := s.listener.Accept()
			if conn == nil {
				continue
			}
			if err != nil {
				select {
				case <-s.quit:
					return nil
				default:
					return err
				}
			} else {
				fp := config.FrontendParameters{
					EnableTls: s.tlsCfg.enabled,
				}
				fp.SetDefaultValues()
				cid := baseConnID.Add(1)
				c := goetty.NewIOSession(goetty.WithSessionCodec(frontend.NewSqlCodec()),
					goetty.WithSessionConn(uint64(cid), conn))
				pu := config.NewParameterUnit(&fp, nil, nil, nil)
				frontend.SetSessionAlloc("", frontend.NewSessionAllocator(pu))
				ios, err := frontend.NewIOSession(c.RawConn(), pu, s.service)
				if err != nil {
					return err
				}
				h := &testHandler{
					connID: cid,
					conn:   c,
					mysqlProto: frontend.NewMysqlClientProtocol(
						"",
						cid, ios, 0, &fp),
					sessionVars: make(map[string]string),
					labels:      make(map[string]string),
					server:      s,
				}
				if s.beforeHandle != nil {
					s.beforeHandle()
				}
				go func(h *testHandler) {
					if s.handle != nil {
						s.handle(h)
						return
					}
					testHandle(h)
				}(h)
			}
		}
	}
}

func testHandle(h *testHandler) {
	defer h.close()
	// read extra info from proxy.
	extraInfo := proxy.ExtraInfo{}
	reader := bufio.NewReader(h.conn.RawConn())
	if err := extraInfo.Decode(reader); err == nil {
		h.connID = extraInfo.ConnectionID
		h.mysqlProto.SetU32(frontend.CONNID, h.connID)
	}
	// server writes init handshake.
	_ = h.mysqlProto.WritePacket(h.mysqlProto.MakeHandshakePayload())
	// server reads auth information from client.
	_, _ = h.conn.Read(goetty.ReadOptions{})
	// server writes ok packet.
	_ = h.mysqlProto.WritePacket(h.mysqlProto.MakeOKPayload(0, uint64(h.connID), 0, 0, ""))
	for {
		msg, err := h.conn.Read(goetty.ReadOptions{})
		if err != nil {
			break
		}
		packet, ok := msg.(*frontend.Packet)
		if !ok {
			return
		}
		if packet.Length > 1 && packet.Payload[0] == 3 {
			if strings.HasPrefix(string(packet.Payload[1:]), "set session") {
				h.handleSetVar(packet)
			} else if string(packet.Payload[1:]) == "show session variables" {
				h.handleShowVar()
			} else if string(packet.Payload[1:]) == "show global variables" {
				h.handleShowGlobalVar()
			} else if string(packet.Payload[1:]) == "begin" {
				h.handleStartTxn()
			} else if string(packet.Payload[1:]) == "commit" || string(packet.Payload[1:]) == "rollback" {
				h.handleStopTxn()
			} else if strings.HasPrefix(string(packet.Payload[1:]), "kill connection") {
				h.handleKillConn()
			} else if strings.Contains(string(packet.Payload[1:]), "processlist") {
				h.handleShowProcesslist()
			} else {
				h.handleCommon()
			}
		} else {
			h.handleCommon()
		}
	}
}

func (h *testHandler) handleCommon() {
	h.mysqlProto.SetSequenceID(1)
	// set last insert id as connection id to do test more easily.
	_ = h.mysqlProto.WritePacket(h.mysqlProto.MakeOKPayload(0, uint64(h.connID), h.status, 0, ""))
}

func (h *testHandler) handleSetVar(packet *frontend.Packet) {
	words := strings.Split(string(packet.Payload[1:]), " ")
	v := strings.Split(words[2], "=")
	h.sessionVars[v[0]] = strings.Trim(v[1], "'")
	h.mysqlProto.SetSequenceID(1)
	_ = h.mysqlProto.WritePacket(h.mysqlProto.MakeOKPayload(0, uint64(h.connID), h.status, 0, ""))
}

func (h *testHandler) handleKillConn() {
	h.server.globalVars["killed"] = "yes"
	h.mysqlProto.SetSequenceID(1)
	_ = h.mysqlProto.WritePacket(h.mysqlProto.MakeOKPayload(0, uint64(h.connID), h.status, 0, ""))
}

func (h *testHandler) handleShowVar() {
	h.mysqlProto.SetSequenceID(1)
	err := h.mysqlProto.SendColumnCountPacket(2)
	if err != nil {
		_ = h.mysqlProto.WritePacket(h.mysqlProto.MakeErrPayload(0, "", err.Error()))
		return
	}
	cols := []*plan.ColDef{
		{Typ: plan.Type{Id: int32(types.T_char)}, Name: "Variable_name"},
		{Typ: plan.Type{Id: int32(types.T_char)}, Name: "Value"},
	}
	columns := make([]interface{}, len(cols))
	res := &frontend.MysqlResultSet{}
	for i, col := range cols {
		c := new(frontend.MysqlColumn)
		c.SetName(col.Name)
		c.SetOrgName(col.Name)
		c.SetTable(col.Typ.Table)
		c.SetOrgTable(col.Typ.Table)
		c.SetAutoIncr(col.Typ.AutoIncr)
		c.SetSchema("")
		c.SetDecimal(col.Typ.Scale)
		columns[i] = c
		res.AddColumn(c)
	}
	for _, c := range columns {
		if _, err := h.mysqlProto.SendColumnDefinitionPacket(context.TODO(), c.(frontend.Column), 3); err != nil {
			_ = h.mysqlProto.WritePacket(h.mysqlProto.MakeErrPayload(0, "", err.Error()))
			return
		}
	}
	_ = h.mysqlProto.WritePacket(h.mysqlProto.MakeEOFPayload(0, h.status))
	for k, v := range h.sessionVars {
		row := make([]interface{}, 2)
		row[0] = k
		row[1] = v
		res.AddRow(row)
	}
	ses := &frontend.Session{}
	h.mysqlProto.SetSession(ses)
	if err := h.mysqlProto.SendResultSetTextBatchRow(res, res.GetRowCount()); err != nil {
		_ = h.mysqlProto.WritePacket(h.mysqlProto.MakeErrPayload(0, "", err.Error()))
		return
	}
	_ = h.mysqlProto.WritePacket(h.mysqlProto.MakeEOFPayload(0, h.status))
}

func (h *testHandler) handleShowGlobalVar() {
	h.mysqlProto.SetSequenceID(1)
	err := h.mysqlProto.SendColumnCountPacket(2)
	if err != nil {
		_ = h.mysqlProto.WritePacket(h.mysqlProto.MakeErrPayload(0, "", err.Error()))
		return
	}
	cols := []*plan.ColDef{
		{Typ: plan.Type{Id: int32(types.T_char)}, Name: "Variable_name"},
		{Typ: plan.Type{Id: int32(types.T_char)}, Name: "Value"},
	}
	columns := make([]interface{}, len(cols))
	res := &frontend.MysqlResultSet{}
	for i, col := range cols {
		c := new(frontend.MysqlColumn)
		c.SetName(col.Name)
		c.SetOrgName(col.Name)
		c.SetTable(col.Typ.Table)
		c.SetOrgTable(col.Typ.Table)
		c.SetAutoIncr(col.Typ.AutoIncr)
		c.SetSchema("")
		c.SetDecimal(col.Typ.Scale)
		columns[i] = c
		res.AddColumn(c)
	}
	for _, c := range columns {
		if _, err := h.mysqlProto.SendColumnDefinitionPacket(context.TODO(), c.(frontend.Column), 3); err != nil {
			_ = h.mysqlProto.WritePacket(h.mysqlProto.MakeErrPayload(0, "", err.Error()))
			return
		}
	}
	_ = h.mysqlProto.WritePacket(h.mysqlProto.MakeEOFPayload(0, h.status))
	for k, v := range h.server.globalVars {
		row := make([]interface{}, 2)
		row[0] = k
		row[1] = v
		res.AddRow(row)
	}
	ses := &frontend.Session{}
	h.mysqlProto.SetSession(ses)
	if err := h.mysqlProto.SendResultSetTextBatchRow(res, res.GetRowCount()); err != nil {
		_ = h.mysqlProto.WritePacket(h.mysqlProto.MakeErrPayload(0, "", err.Error()))
		return
	}
	_ = h.mysqlProto.WritePacket(h.mysqlProto.MakeEOFPayload(0, h.status))
}

func (h *testHandler) handleStartTxn() {
	h.status |= frontend.SERVER_STATUS_IN_TRANS
	h.handleCommon()
}

func (h *testHandler) handleStopTxn() {
	h.status &= ^frontend.SERVER_STATUS_IN_TRANS
	h.handleCommon()
}

func (h *testHandler) handleShowProcesslist() {
	h.mysqlProto.SetSequenceID(1)
	err := h.mysqlProto.SendColumnCountPacket(2)
	if err != nil {
		_ = h.mysqlProto.WritePacket(h.mysqlProto.MakeErrPayload(0, "", err.Error()))
		return
	}
	cols := []*plan.ColDef{
		{Typ: plan.Type{Id: int32(types.T_varchar)}, Name: "node_id"},
		{Typ: plan.Type{Id: int32(types.T_varchar)}, Name: "host"},
	}
	columns := make([]interface{}, len(cols))
	res := &frontend.MysqlResultSet{}
	for i, col := range cols {
		c := new(frontend.MysqlColumn)
		c.SetName(col.Name)
		c.SetOrgName(col.Name)
		c.SetTable(col.Typ.Table)
		c.SetOrgTable(col.Typ.Table)
		c.SetAutoIncr(col.Typ.AutoIncr)
		c.SetSchema("")
		c.SetDecimal(col.Typ.Scale)
		columns[i] = c
		res.AddColumn(c)
	}
	for _, c := range columns {
		if _, err := h.mysqlProto.SendColumnDefinitionPacket(context.TODO(), c.(frontend.Column), 3); err != nil {
			_ = h.mysqlProto.WritePacket(h.mysqlProto.MakeErrPayload(0, "", err.Error()))
			return
		}
	}
	_ = h.mysqlProto.WritePacket(h.mysqlProto.MakeEOFPayload(0, h.status))
	row := make([]interface{}, 2)
	row[0] = "node1"
	row[1] = "host1"
	res.AddRow(row)
	ses := &frontend.Session{}
	h.mysqlProto.SetSession(ses)
	if err := h.mysqlProto.SendResultSetTextBatchRow(res, res.GetRowCount()); err != nil {
		_ = h.mysqlProto.WritePacket(h.mysqlProto.MakeErrPayload(0, "", err.Error()))
		return
	}
	_ = h.mysqlProto.WritePacket(h.mysqlProto.MakeEOFPayload(0, h.status))
}

func (s *testCNServer) Stop() error {
	close(s.quit)
	_ = s.listener.Close()
	return nil
}

func TestServerConn_Create(t *testing.T) {
	defer leaktest.AfterTest(t)

	temp := os.TempDir()
	addr := fmt.Sprintf("%s/%d.sock", temp, time.Now().Nanosecond())
	require.NoError(t, os.RemoveAll(addr))
	cn1 := testMakeCNServer("cn11", addr, 0, "", labelInfo{})
	cn1.reqLabel = newLabelInfo("t1", map[string]string{
		"k1": "v1",
		"k2": "v2",
	})
	// server not started.
	sc, err := newServerConn(cn1, nil, 0)
	require.Error(t, err)
	require.Nil(t, sc)

	// start server.
	tp := newTestProxyHandler(t)
	defer tp.closeFn()
	stopFn := startTestCNServer(t, tp.ctx, addr, nil)
	defer func() {
		require.NoError(t, stopFn())
	}()

	sc, err = newServerConn(cn1, nil, 0)
	require.NoError(t, err)
	require.NotNil(t, sc)
	sc.Close()
}

func TestServerConn_Connect(t *testing.T) {
	defer leaktest.AfterTest(t)
	temp := os.TempDir()
	addr := fmt.Sprintf("%s/%d.sock", temp, time.Now().Nanosecond())
	require.NoError(t, os.RemoveAll(addr))
	cn1 := testMakeCNServer("cn11", addr, 42, "", labelInfo{})
	cn1.reqLabel = newLabelInfo("t1", map[string]string{
		"k1": "v1",
		"k2": "v2",
	})
	tp := newTestProxyHandler(t)
	defer tp.closeFn()
	stopFn := startTestCNServer(t, tp.ctx, addr, nil)
	defer func() {
		require.NoError(t, stopFn())
	}()

	sc, err := newServerConn(cn1, tp.re, 0)
	require.NoError(t, err)
	require.NotNil(t, sc)
	defer sc.Close()
	_, err = sc.HandleHandshake(&frontend.Packet{Payload: []byte{1}}, time.Second*3)
	require.NoError(t, err)
	require.Equal(t, uint32(42), sc.ConnID())
	err = sc.Close()
	require.NoError(t, err)
}

func TestServerConn_HandleHandshakeClearsReadDeadline(t *testing.T) {
	defer leaktest.AfterTest(t)

	temp := os.TempDir()
	addr := fmt.Sprintf("%s/%d.sock", temp, time.Now().Nanosecond())
	require.NoError(t, os.RemoveAll(addr))
	cn := testMakeCNServer("cn-deadline", addr, 0, "", labelInfo{})
	tp := newTestProxyHandler(t)
	defer tp.closeFn()
	stopFn := startTestCNServer(t, tp.ctx, addr, nil)
	defer func() { require.NoError(t, stopFn()) }()

	impl, err := newServerConn(cn, tp.re, 0)
	require.NoError(t, err)
	defer impl.Close()

	// Replace the transport in both serverConn and its frontend protocol so
	// the test can observe the deadline left by the handshake reads.
	tracked := &readDeadlineTrackingConn{Conn: impl.conn}
	impl.conn = tracked
	impl.mysqlProto.UseConn(tracked)

	_, err = impl.HandleHandshake(&frontend.Packet{Payload: []byte{1}}, 3*time.Second)
	require.NoError(t, err)
	require.True(t, tracked.readDeadline().IsZero(),
		"the frontend handshake deadline must not survive into the tunnel")
}

func TestRouter_BackendHandshakeConnectionID(t *testing.T) {
	const authTimeout = 3 * time.Second
	type observation struct {
		id    uint32
		login []byte
		err   error
	}
	startBackend := func(t *testing.T, name string, mismatch bool) (string, <-chan observation) {
		t.Helper()
		dir, err := os.MkdirTemp(os.TempDir(), "mo-id-")
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, os.RemoveAll(dir)) })
		addr := dir + "/" + name + ".sock"
		observed := make(chan observation, 1)
		ctx := t.Context()
		stop := startTestCNServer(t, ctx, addr, nil, withHandle(func(h *testHandler) {
			defer h.close()
			reader := bufio.NewReader(h.conn.RawConn())
			var extra proxy.ExtraInfo
			if err := extra.Decode(reader); err != nil {
				// The fixture readiness probe sends no preface.
				return
			}
			result := observation{id: extra.ConnectionID}
			defer func() {
				select {
				case observed <- result:
				case <-ctx.Done():
				}
			}()
			greetingID := extra.ConnectionID
			if mismatch {
				greetingID++
			}
			h.mysqlProto.SetU32(frontend.CONNID, greetingID)
			greeting := h.mysqlProto.MakeHandshakePayload()
			if result.err = h.mysqlProto.WritePacket(greeting); result.err != nil {
				return
			}
			if mismatch {
				// A single byte distinguishes authentication forwarding from
				// the EOF sent by the Proxy when it rejects the greeting.
				var login [1]byte
				n, err := reader.Read(login[:])
				result.login, result.err = login[:n], err
				return
			}
			packet, err := h.conn.Read(goetty.ReadOptions{})
			if err != nil {
				result.err = err
				return
			}
			result.login = append([]byte(nil), packet.(*frontend.Packet).Payload...)
			result.err = h.mysqlProto.WritePacket(h.mysqlProto.MakeOKPayload(0, 0, 0, 0, ""))
		}))
		t.Cleanup(func() { require.NoError(t, stop()) })
		return "unix://" + addr, observed
	}
	waitBackend := func(t *testing.T, observed <-chan observation) observation {
		t.Helper()
		select {
		case result := <-observed:
			return result
		case <-time.After(authTimeout):
			t.Fatal("backend did not observe the handshake outcome")
			return observation{}
		}
	}

	t.Run("zero ID mismatch preserves old registration", func(t *testing.T) {
		core, logs := observer.New(zapcore.WarnLevel)
		manager := newConnManager()
		re := &rebalancer{connManager: manager, diagnosticLogger: logutil.NewRateLimitedLogger(zap.New(core))}
		r := newRouter(nil, re, manager, false, withAuthTimeout(authTimeout),
			withCNHealthCheckFailThreshold(1)).(*router)
		tun := newTunnel(t.Context(), runtime.DefaultRuntime().Logger(), nil)
		oldCN := &CNServer{uuid: "old"}
		old := &serverConn{cnServer: oldCN}
		old.register(manager, tun)
		t.Cleanup(func() { require.NoError(t, old.Close()) })

		addr, observed := startBackend(t, "bad", true)
		bad := &CNServer{uuid: oldCN.uuid, addr: addr, salt: testSlat}
		require.Same(t, bad, manager.selectOne(bad.hash, []*CNServer{bad}))
		require.Equal(t, 2, manager.count())
		sc, response, err := r.ConnectRouteSelected(bad, testPacket, tun)
		if sc != nil {
			t.Cleanup(func() { _ = sc.Close() })
		}
		require.Nil(t, sc)
		require.Nil(t, response)
		require.ErrorContains(t, err, "connection ID mismatch: expected 0, received 1")
		require.True(t, isRetryableErr(err))
		require.False(t, isTimeoutErr(err))
		result := waitBackend(t, observed)
		require.Zero(t, result.id)
		require.Empty(t, result.login)
		require.ErrorIs(t, result.err, io.EOF)
		require.Zero(t, r.health.unhealthyCount())
		entries := logs.FilterMessage("backend handshake failed").All()
		require.Len(t, entries, 1)
		require.Equal(t, "read-initial-handshake", entries[0].ContextMap()["stage"])
		require.Equal(t, result.id, entries[0].ContextMap()["connection_id"])
		require.Equal(t, err.Error(), entries[0].ContextMap()["error"])
		require.Equal(t, 1, manager.count())
		require.True(t, manager.getCNTunnels(oldCN.hash)[oldCN.uuid].exists(tun))
		require.Equal(t, []*tunnel{tun}, manager.getTunnelsByCNID(oldCN.uuid))
		current, err := manager.GetCNServerByConnID(0)
		require.NoError(t, err)
		require.Same(t, oldCN, current)

		addr, observed = startBackend(t, "good", false)
		good := &CNServer{uuid: "good", addr: addr, salt: testSlat}
		sc, response, err = r.Connect(good, testPacket, tun)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, sc.Close()) })
		require.True(t, isOKPacket(response))
		require.Zero(t, sc.ConnID())
		result = waitBackend(t, observed)
		require.Zero(t, result.id)
		require.Equal(t, testPacket.Payload, result.login)
		require.NoError(t, result.err)
		require.NoError(t, old.Close())
		current, err = manager.GetCNServerByConnID(0)
		require.NoError(t, err)
		require.Same(t, good, current)
		require.Equal(t, 1, manager.count())
	})

	t.Run("migration with a Unix address alias keeps the source indexed", func(t *testing.T) {
		tp := newTestProxyHandler(t)
		t.Cleanup(tp.closeFn)
		core, logs := observer.New(zapcore.WarnLevel)
		tp.re.diagnosticLogger = logutil.NewRateLimitedLogger(zap.New(core))
		addr, observed := startBackend(t, "same", true)
		const uuid = "same-cn"
		labels := map[string]metadata.LabelList{tenantLabelKey: {Labels: []string{"t1"}}}
		tp.hc.updateCN(uuid, addr, labels)
		tp.mc.ForceRefresh(true)

		manager := tp.re.connManager
		r := newRouter(tp.mc, tp.re, manager, false, withAuthTimeout(authTimeout)).(*router)
		tun := newTunnel(t.Context(), tp.logger, nil)
		t.Cleanup(func() { require.NoError(t, tun.Close()) })
		// A connected Unix socket reports its path without the advertised scheme.
		prevAddr := strings.TrimPrefix(addr, "unix://")
		source := &CNServer{uuid: uuid, addr: prevAddr, connID: 42}
		manager.connect(source, tun)
		t.Cleanup(func() { manager.disconnect(source, tun) })
		candidate, err := r.RouteForTransfer(t.Context(), "", clientInfo{
			labelInfo: labelInfo{Tenant: "t1"},
		}, func(address string) bool { return address == prevAddr })
		require.NoError(t, err)
		require.Equal(t, source.uuid, candidate.uuid)
		require.Equal(t, addr, candidate.addr)
		candidate.connID, candidate.salt = source.connID, testSlat
		sc, response, err := r.Connect(candidate, testPacket, tun)
		if sc != nil {
			t.Cleanup(func() { require.NoError(t, sc.Close()) })
		}
		require.ErrorContains(t, err, "connection ID mismatch: expected 42, received 43")
		require.Nil(t, sc)
		require.Nil(t, response)
		result := waitBackend(t, observed)
		require.Equal(t, source.connID, result.id)
		require.Empty(t, result.login)
		require.ErrorIs(t, result.err, io.EOF)
		entries := logs.FilterMessage("backend handshake failed").All()
		require.Len(t, entries, 1)
		require.Equal(t, result.id, entries[0].ContextMap()["connection_id"])

		current, err := manager.GetCNServerByConnID(source.connID)
		require.NoError(t, err)
		require.Same(t, source, current)
		require.Equal(t, 1, manager.count())
		require.True(t, manager.getCNTunnels(source.hash)[uuid].exists(tun))
		require.Equal(t, []*tunnel{tun}, manager.getTunnelsByCNID(uuid))
	})

	t.Run("first login retries on another CN", func(t *testing.T) {
		tp := newTestProxyHandler(t)
		t.Cleanup(tp.closeFn)
		badAddr, badObserved := startBackend(t, "bad", true)
		goodAddr, goodObserved := startBackend(t, "good", false)
		labels := map[string]metadata.LabelList{tenantLabelKey: {Labels: []string{"t1"}}}
		tp.hc.updateCN("a-bad", badAddr, labels)
		tp.hc.updateCN("z-good", goodAddr, labels)
		tp.mc.ForceRefresh(true)
		r := newRouter(tp.mc, tp.re, tp.re.connManager, false, withAuthTimeout(authTimeout),
			withCNHealthCheckFailThreshold(1)).(*router)
		cc, cleanup := createNewClientConn(t)
		t.Cleanup(cleanup)
		client := cc.(*clientConn)
		client.router = r
		client.clientInfo.labelInfo = labelInfo{Tenant: "t1"}
		client.handshakePack = testPacket
		client.tun = newTunnel(t.Context(), tp.logger, nil)
		local, remote := net.Pipe()
		t.Cleanup(func() { _ = local.Close() })
		t.Cleanup(func() { _ = remote.Close() })
		writer := &writeCountingConn{Conn: local}
		client.mysqlProto.UseConn(writer)
		// Give the good CN an existing session so the first selection does
		// not depend on the order of equally loaded candidates.
		baselineCN := &CNServer{connID: 1, uuid: "z-good", hash: client.clientInfo.hash}
		baselineTunnel := newTunnel(t.Context(), tp.logger, nil)
		tp.re.connManager.connect(baselineCN, baselineTunnel)
		t.Cleanup(func() { tp.re.connManager.disconnect(baselineCN, baselineTunnel) })

		sc, err := client.connectToBackend("")
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, sc.Close()) })
		require.Equal(t, "z-good", sc.GetCNServer().uuid)
		require.Equal(t, client.ConnID(), sc.ConnID())
		require.Equal(t, 1, writer.writeCount)
		bad := waitBackend(t, badObserved)
		require.Equal(t, client.ConnID(), bad.id)
		require.Empty(t, bad.login)
		require.ErrorIs(t, bad.err, io.EOF)
		good := waitBackend(t, goodObserved)
		require.Equal(t, client.ConnID(), good.id)
		require.Equal(t, testPacket.Payload, good.login)
		require.NoError(t, good.err)
		require.Zero(t, r.health.unhealthyCount())
		require.Equal(t, 2, tp.re.connManager.count())
	})
}

func TestCNServerConnectClosesSessionOnInvalidSalt(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()

	accepted := make(chan net.Conn, 1)
	acceptErr := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			acceptErr <- err
			return
		}
		accepted <- conn
	}()

	cn := &CNServer{
		addr: listener.Addr().String(),
		salt: []byte("invalid"),
	}
	session, err := cn.Connect(nil, time.Second)
	require.Nil(t, session)
	require.ErrorContains(t, err, "salt is empty")

	var backend net.Conn
	select {
	case backend = <-accepted:
	case err := <-acceptErr:
		require.NoError(t, err)
	case <-time.After(time.Second):
		require.FailNow(t, "backend did not accept proxy connection")
	}
	defer backend.Close()
	require.NoError(t, backend.SetReadDeadline(time.Now().Add(time.Second)))
	n, readErr := backend.Read(make([]byte, 1))
	require.Zero(t, n)
	require.ErrorIs(t, readErr, io.EOF)
}

func TestServerConnExecStmtContextInterruptsSessionTimeout(t *testing.T) {
	local, remote := net.Pipe()
	defer remote.Close()
	frontend.InitServerLevelVars("test")
	fp := config.FrontendParameters{}
	fp.SetDefaultValues()
	pu := config.NewParameterUnit(&fp, nil, nil, nil)
	allocator := frontend.NewLeakCheckAllocator()
	ios, err := frontend.NewIOSessionWithOptions(
		local,
		pu,
		"test",
		frontend.WithIOSessionBufferSize(proxyIOSessionBufferSize),
		frontend.WithIOSessionAllocator(allocator),
	)
	require.NoError(t, err)
	sc := &serverConn{
		conn:       local,
		mysqlProto: frontend.NewMysqlClientProtocol("test", 1, ios, 0, &fp),
	}
	defer func() {
		require.NoError(t, sc.Close())
		require.True(t, allocator.CheckBalance())
	}()

	deadline, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	ctx, cancel := context.WithCancelCause(deadline)
	defer cancel(nil)
	requestRead := make(chan error, 1)
	go func() {
		defer cancel(context.DeadlineExceeded)
		header := make([]byte, frontend.PacketHeaderLength)
		if _, err := io.ReadFull(remote, header); err != nil {
			requestRead <- err
			return
		}
		length := int(uint32(header[0]) | uint32(header[1])<<8 | uint32(header[2])<<16)
		_, err := io.ReadFull(remote, make([]byte, length))
		requestRead <- err
	}()

	_, err = sc.ExecStmtContext(ctx, internalStmt{cmdType: cmdQuery, s: "set transferred=1"}, nil)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NoError(t, <-requestRead)
	require.NoError(t, deadline.Err(), "request receipt must trigger cancellation")
}

func TestServerConnRejectsOversizedBackendPacket(t *testing.T) {
	local, remote := net.Pipe()
	defer remote.Close()
	frontend.InitServerLevelVars("test")
	fp := config.FrontendParameters{}
	fp.SetDefaultValues()
	pu := config.NewParameterUnit(&fp, nil, nil, nil)
	allocator := frontend.NewLeakCheckAllocator()
	ios, err := frontend.NewIOSessionWithOptions(
		local,
		pu,
		"test",
		frontend.WithIOSessionBufferSize(proxyIOSessionBufferSize),
		frontend.WithIOSessionAllowedPacketSize(proxyBackendPacketLimit),
		frontend.WithIOSessionAllocator(allocator),
	)
	require.NoError(t, err)
	sc := &serverConn{
		conn:       local,
		mysqlProto: frontend.NewMysqlClientProtocol("test", 1, ios, 0, &fp),
	}
	defer func() {
		require.NoError(t, sc.Close())
		require.True(t, allocator.CheckBalance())
	}()

	peerDone := make(chan error, 1)
	go func() {
		header := []byte{
			byte((proxyBackendPacketLimit + 1) & 0xff),
			byte(((proxyBackendPacketLimit + 1) >> 8) & 0xff),
			byte(((proxyBackendPacketLimit + 1) >> 16) & 0xff),
			0,
		}
		packetPrefix := append(header, make([]byte, proxyIOSessionBufferSize-len(header))...)
		if _, err := remote.Write(packetPrefix); err != nil {
			peerDone <- err
			return
		}
		peerDone <- nil
	}()

	_, err = sc.readPacket()
	require.Error(t, err)
	require.NoError(t, <-peerDone)
}

func TestInterruptConnectionOnDoneOwnershipHandoff(t *testing.T) {
	t.Run("cancellation closes phase-owned transport", func(t *testing.T) {
		local, remote := net.Pipe()
		defer remote.Close()
		ctx, cancel := context.WithCancel(context.Background())
		join := interruptConnectionOnDone(ctx, local)
		cancel()
		join()
		_, err := remote.Write([]byte{1})
		require.Error(t, err)
	})

	t.Run("successful handoff stops late cancellation", func(t *testing.T) {
		local, remote := net.Pipe()
		defer local.Close()
		defer remote.Close()
		ctx, cancel := context.WithCancel(context.Background())
		join := interruptConnectionOnDone(ctx, local)
		join()
		cancel()

		writeDone := make(chan error, 1)
		go func() {
			_, err := remote.Write([]byte{1})
			writeDone <- err
		}()
		require.NoError(t, local.SetReadDeadline(time.Now().Add(time.Second)))
		buf := make([]byte, 1)
		_, err := io.ReadFull(local, buf)
		require.NoError(t, err)
		require.Equal(t, byte(1), buf[0])
		require.NoError(t, <-writeDone)
	})
}

func TestServerConn_HandleHandshakeEarlyReadFailureIsNotTimeout(t *testing.T) {
	defer leaktest.AfterTest(t)
	temp := os.TempDir()
	addr := fmt.Sprintf("%s/%d.sock", temp, time.Now().Nanosecond())
	require.NoError(t, os.RemoveAll(addr))
	cn1 := testMakeCNServer("cn11", addr, 0, "", labelInfo{})
	tp := newTestProxyHandler(t)
	defer tp.closeFn()
	backendAccepted := make(chan struct{})
	allowBackendClose := make(chan struct{})
	backendClosed := make(chan struct{})
	stopFn := startTestCNServer(t, tp.ctx, addr, nil, withHandle(func(h *testHandler) {
		// startTestCNServer probes readiness without sending ExtraInfo. The
		// connection opened by newServerConn does send it, so decode the wire
		// protocol instead of relying on handler goroutine scheduling order.
		rawConn := h.conn.RawConn()
		if err := rawConn.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
			h.close()
			return
		}
		reader := bufio.NewReader(rawConn)
		extraInfo := proxy.ExtraInfo{}
		if err := extraInfo.Decode(reader); err != nil {
			h.close()
			return
		}
		if err := rawConn.SetReadDeadline(time.Time{}); err != nil {
			h.close()
			return
		}

		close(backendAccepted)
		select {
		case <-allowBackendClose:
		case <-tp.ctx.Done():
		}
		h.close()
		close(backendClosed)
	}))
	var releaseBackendOnce sync.Once
	releaseBackend := func() {
		releaseBackendOnce.Do(func() {
			close(allowBackendClose)
		})
	}
	defer func() {
		releaseBackend()
		require.NoError(t, stopFn())
	}()
	waitSignal := func(c <-chan struct{}, message string) {
		t.Helper()
		select {
		case <-c:
		case <-time.After(5 * time.Second):
			require.FailNow(t, message)
		}
	}

	sc, err := newServerConn(cn1, tp.re, 0)
	require.NoError(t, err)
	require.NotNil(t, sc)
	defer sc.Close()

	// Close only after newServerConn has sent ExtraInfo successfully, then make
	// HandleHandshake observe the intended pre-handshake backend failure.
	waitSignal(backendAccepted, "timed out waiting for test CN connection")
	releaseBackend()
	waitSignal(backendClosed, "timed out closing test CN connection")
	_, err = sc.HandleHandshake(&frontend.Packet{Payload: []byte{1}}, time.Second)
	require.Error(t, err)
	require.False(t, isTimeoutErr(err), "early backend close must not be reclassified as timeout/busy")
}

func TestServerConn_HandleHandshakeTimeoutStopsWorker(t *testing.T) {
	local, remote := net.Pipe()
	defer remote.Close()
	frontend.InitServerLevelVars("test")
	require.NoError(t, remote.SetWriteDeadline(time.Now().Add(time.Second)))
	fp := config.FrontendParameters{}
	fp.SetDefaultValues()
	pu := config.NewParameterUnit(&fp, nil, nil, nil)
	allocator := frontend.NewLeakCheckAllocator()
	ios, err := frontend.NewIOSessionWithOptions(
		local,
		pu,
		"test",
		frontend.WithIOSessionBufferSize(proxyIOSessionBufferSize),
		frontend.WithIOSessionAllowedPacketSize(proxyBackendPacketLimit),
		frontend.WithIOSessionAllocator(allocator),
	)
	require.NoError(t, err)
	sc := &serverConn{
		cnServer: &CNServer{addr: "pipe"},
		conn:     local,
		connID:   1,
		mysqlProto: frontend.NewMysqlClientProtocol(
			"test", 1, ios, 0, &fp,
		),
	}
	defer func() {
		require.NoError(t, sc.Close())
		require.True(t, allocator.CheckBalance())
	}()

	_, err = sc.HandleHandshake(
		&frontend.Packet{Payload: []byte("auth")},
		20*time.Millisecond,
	)
	require.Error(t, err)
	require.True(t, isTimeoutErr(err))

	// HandleHandshake may return only after its worker has stopped. Closing the
	// transport is the termination edge that makes that guarantee observable.
	_, err = remote.Write([]byte{1})
	require.Error(t, err)
}

func TestServerConn_HandleHandshakeReadyResultAndCancelLogsTimeoutOnce(t *testing.T) {
	core, logs := observer.New(zapcore.DebugLevel)
	local, remote := net.Pipe()
	defer remote.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	resultC := make(chan backendHandshakeResult, 1)
	resultC <- backendHandshakeResult{err: net.ErrClosed}
	var tracker backendHandshakeTracker
	tracker.enter(backendHandshakeStageReadAuthResponse)
	sc := &serverConn{
		cnServer:         &CNServer{addr: "cn-a:6001"},
		conn:             local,
		connID:           42,
		diagnosticLogger: logutil.NewRateLimitedLogger(zap.New(core)),
	}

	before := testutil.ToFloat64(
		v2.ProxyBackendHandshakeEventCounter.WithLabelValues(
			backendDiagnosticHandshakeCanceled,
			backendHandshakeStageReadAuthResponse.String(),
		),
	)
	_, err := sc.awaitBackendHandshake(
		ctx,
		local,
		resultC,
		func() {},
		&tracker,
		time.Second,
	)
	require.Error(t, err)
	require.True(t, isTimeoutErr(err))
	require.Len(t, logs.FilterMessage("backend handshake canceled").All(), 1)
	fields := logs.FilterMessage("backend handshake canceled").All()[0].ContextMap()
	require.Equal(t, "cn-a:6001", fields["cn"])
	require.Equal(t, backendHandshakeStageReadAuthResponse.String(), fields["stage"])
	require.Contains(t, fields, "stage_duration")
	require.Equal(t, before+1, testutil.ToFloat64(
		v2.ProxyBackendHandshakeEventCounter.WithLabelValues(
			backendDiagnosticHandshakeCanceled,
			backendHandshakeStageReadAuthResponse.String(),
		),
	))
}

func TestServerConn_BackendHandshakeDiagnosticsAreRateLimited(t *testing.T) {
	core, logs := observer.New(zapcore.DebugLevel)
	logger := logutil.NewRateLimitedLogger(zap.New(core))
	var tracker backendHandshakeTracker
	tracker.enter(backendHandshakeStageReadInitial)
	sc := &serverConn{
		cnServer:         &CNServer{addr: "cn-b:6001"},
		connID:           7,
		diagnosticLogger: logger,
	}
	counter := v2.ProxyBackendHandshakeEventCounter.WithLabelValues(
		backendDiagnosticHandshakeFailure,
		backendHandshakeStageReadInitial.String(),
	)
	before := testutil.ToFloat64(counter)

	for range 100 {
		sc.logBackendHandshakeEvent(
			backendDiagnosticHandshakeFailure,
			"backend handshake failed",
			&tracker,
			false,
			zap.Error(io.EOF),
		)
	}

	entries := logs.FilterMessage("backend handshake failed").All()
	require.Len(t, entries, 4)
	require.Equal(t, int64(100), entries[3].ContextMap()["occurrence"])
	require.Equal(t, int64(96), entries[3].ContextMap()["suppressed"])
	require.Equal(t, before+100, testutil.ToFloat64(counter))
}

func TestCNServer_ExtraInfoSlowDiagnosticsAreRateLimited(t *testing.T) {
	core, logs := observer.New(zapcore.DebugLevel)
	logger := logutil.NewRateLimitedLogger(zap.New(core))
	cn := &CNServer{addr: "cn-c:6001"}
	counter := v2.ProxyBackendHandshakeEventCounter.WithLabelValues(
		backendDiagnosticExtraInfoSlow,
		backendDiagnosticExtraInfoStage,
	)
	before := testutil.ToFloat64(counter)

	for range 100 {
		cn.logExtraInfoWriteEvent(
			logger,
			backendDiagnosticExtraInfoSlow,
			"slow proxy extra info write",
			nil,
			zap.Duration("duration", slowBackendExtraInfoWriteThreshold),
		)
	}

	entries := logs.FilterMessage("slow proxy extra info write").All()
	require.Len(t, entries, 4)
	require.Equal(t, int64(100), entries[3].ContextMap()["occurrence"])
	require.Equal(t, int64(96), entries[3].ContextMap()["suppressed"])
	require.Equal(t, before+100, testutil.ToFloat64(counter))
}

func TestBackendHandshakeTrackerSuccessPathAllocations(t *testing.T) {
	var tracker backendHandshakeTracker
	allocations := testing.AllocsPerRun(1000, func() {
		tracker.enter(backendHandshakeStageReadInitial)
		tracker.enter(backendHandshakeStageWriteAuth)
		tracker.enter(backendHandshakeStageReadAuthResponse)
	})
	require.Zero(t, allocations)
}

func BenchmarkBackendHandshakeTrackerSuccessPath(b *testing.B) {
	var tracker backendHandshakeTracker
	b.ReportAllocs()
	for range b.N {
		tracker.enter(backendHandshakeStageReadInitial)
		tracker.enter(backendHandshakeStageWriteAuth)
		tracker.enter(backendHandshakeStageReadAuthResponse)
	}
}

func TestFakeCNServer(t *testing.T) {
	defer leaktest.AfterTest(t)

	tp := newTestProxyHandler(t)
	defer tp.closeFn()

	temp := os.TempDir()
	addr := fmt.Sprintf("%s/%d.sock", temp, time.Now().Nanosecond())
	require.NoError(t, os.RemoveAll(addr))
	stopFn := startTestCNServer(t, tp.ctx, addr, nil)
	defer func() {
		require.NoError(t, stopFn())
	}()

	li := labelInfo{}
	cn1 := testMakeCNServer("cn11", addr, 0, "", labelInfo{})
	cn1.reqLabel = newLabelInfo("t1", map[string]string{
		"k1": "v1",
		"k2": "v2",
	})

	cleanup := testStartClient(t, tp, clientInfo{labelInfo: li}, cn1)
	defer cleanup()
}

func TestServerConn_ExecStmt(t *testing.T) {
	defer leaktest.AfterTest(t)

	temp := os.TempDir()
	addr := fmt.Sprintf("%s/%d.sock", temp, time.Now().Nanosecond())
	require.NoError(t, os.RemoveAll(addr))
	cn1 := testMakeCNServer("cn11", addr, 42, "", labelInfo{})
	cn1.reqLabel = newLabelInfo("t1", map[string]string{
		"k1": "v1",
		"k2": "v2",
	})
	tp := newTestProxyHandler(t)
	defer tp.closeFn()
	stopFn := startTestCNServer(t, tp.ctx, addr, nil)
	defer func() {
		require.NoError(t, stopFn())
	}()

	sc, err := newServerConn(cn1, tp.re, 0)
	require.NoError(t, err)
	require.NotNil(t, sc)
	defer sc.Close()
	_, err = sc.HandleHandshake(&frontend.Packet{Payload: []byte{1}}, time.Second*3)
	require.NoError(t, err)
	require.Equal(t, uint32(42), sc.ConnID())
	resp := make(chan []byte, 10)
	_, err = sc.ExecStmt(internalStmt{cmdType: cmdQuery, s: "kill query"}, resp)
	require.NoError(t, err)
	res := <-resp
	ok := isOKPacket(res)
	require.True(t, ok)
}

func TestParseBackendConnID(t *testing.T) {
	t.Run("too short error", func(t *testing.T) {
		p := &frontend.Packet{
			Payload: []byte{10},
		}
		_, err := parseBackendConnID(p)
		require.Error(t, err)
	})

	t.Run("no string", func(t *testing.T) {
		p := &frontend.Packet{
			Length:  8,
			Payload: []byte{10},
		}
		p.Payload = append(p.Payload, []byte("v1")...)
		_, err := parseBackendConnID(p)
		require.Error(t, err)
	})

	t.Run("no conn id", func(t *testing.T) {
		p := &frontend.Packet{
			Length:  5,
			Payload: []byte{10},
		}
		p.Payload = append(p.Payload, []byte("v1")...)
		p.Payload = append(p.Payload, []byte{0}...)
		p.Payload = append(p.Payload, []byte{2, 0, 0, 0}...)
		_, err := parseBackendConnID(p)
		require.Error(t, err)
	})

	t.Run("no error", func(t *testing.T) {
		p := &frontend.Packet{
			Length:  8,
			Payload: []byte{10},
		}
		p.Payload = append(p.Payload, []byte("v1")...)
		p.Payload = append(p.Payload, []byte{0}...)
		p.Payload = append(p.Payload, []byte{2, 0, 0, 0}...)
		id, err := parseBackendConnID(p)
		require.NoError(t, err)
		require.Equal(t, uint32(2), id)
	})
}

func TestCachedServerConnRebindsManagerAcrossReuseGenerations(t *testing.T) {
	manager := newConnManager()
	newTestTunnel := func() *tunnel {
		tun := newTunnel(context.Background(), runtime.DefaultRuntime().Logger(), nil)
		t.Cleanup(func() { require.NoError(t, tun.Close()) })
		return tun
	}
	newTracked := func(id uint32, origin *tunnel) (*serverConn, *CNServer) {
		cn := testMakeCNServer(
			fmt.Sprintf("cn-%d", id),
			fmt.Sprintf("backend-%d", id),
			id,
			LabelHash(fmt.Sprintf("tenant-%d", id)),
			labelInfo{},
		)
		sc := &serverConn{
			cnServer: cn,
			connID:   id,
		}
		sc.register(manager, origin)
		return sc, cn
	}
	contains := func(cn *CNServer, tun *tunnel) bool {
		manager.Lock()
		defer manager.Unlock()
		_, registered := manager.cnTunnels[cn.uuid][tun]
		return registered
	}

	origin1 := newTestTunnel()
	active1 := newTestTunnel()
	sc1, cn1 := newTracked(1, origin1)
	require.True(t, sc1.rebindTunnel(active1))
	require.False(t, contains(cn1, origin1))
	require.True(t, contains(cn1, active1))

	// Replenish the cache while the first reused backend stays active, then pop
	// that replacement too. Manager ownership must remain active-current plus
	// cached-origin; prior origins must not accumulate with every reuse cycle.
	origin2 := newTestTunnel()
	active2 := newTestTunnel()
	sc2, cn2 := newTracked(2, origin2)
	require.True(t, contains(cn1, active1))
	require.True(t, contains(cn2, origin2))
	require.True(t, sc2.rebindTunnel(active2))
	require.False(t, contains(cn2, origin2))
	require.True(t, contains(cn2, active2))

	origin3 := newTestTunnel()
	sc3, cn3 := newTracked(3, origin3)
	require.Equal(t, 3, manager.count())
	require.True(t, contains(cn1, active1))
	require.True(t, contains(cn2, active2))
	require.True(t, contains(cn3, origin3))
	require.False(t, contains(cn1, origin1))
	require.False(t, contains(cn2, origin2))

	require.NoError(t, sc1.Close())
	require.False(t, sc1.rebindTunnel(origin1),
		"a terminal backend generation must not be rebound")
	require.False(t, contains(cn1, active1))
	require.NoError(t, sc2.Close())
	require.NoError(t, sc3.Close())

	for i := uint32(0); i < 32; i++ {
		origin := newTestTunnel()
		next := newTestTunnel()
		sc, cn := newTracked(100+i, origin)
		start := make(chan struct{})
		closeErr := make(chan error, 1)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			_ = sc.rebindTunnel(next)
		}()
		go func() {
			defer wg.Done()
			<-start
			closeErr <- sc.Close()
		}()
		close(start)
		wg.Wait()
		require.NoError(t, <-closeErr)
		require.False(t, contains(cn, origin))
		require.False(t, contains(cn, next),
			"Close must remove whichever tunnel generation won publication")
	}
	require.Zero(t, manager.count())
}
