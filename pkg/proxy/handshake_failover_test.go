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

package proxy

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fagongzi/goetty/v2"
	"github.com/lni/goutils/leaktest"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/plugin"
	"github.com/matrixorigin/matrixone/pkg/pb/proxy"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/queryservice/client"
)

func makeMySQL41ErrPacket(seq byte, code uint16, sqlState, msg string) []byte {
	payload := make([]byte, 0, 9+len(msg))
	payload = append(payload, 0xFF)
	payload = binary.LittleEndian.AppendUint16(payload, code)
	if len(sqlState) == 5 {
		payload = append(payload, '#')
		payload = append(payload, sqlState...)
	}
	payload = append(payload, msg...)
	return frameMySQLPacket(seq, payload)
}

func frameMySQLPacket(seq byte, payload []byte) []byte {
	l := len(payload)
	pkt := make([]byte, 4+l)
	pkt[0] = byte(l)
	pkt[1] = byte(l >> 8)
	pkt[2] = byte(l >> 16)
	pkt[3] = seq
	copy(pkt[4:], payload)
	return pkt
}

func readRawMySQLPacket(r io.Reader) (seq byte, payload []byte, err error) {
	var hdr [4]byte
	if _, err = io.ReadFull(r, hdr[:]); err != nil {
		return 0, nil, err
	}
	length := int(hdr[0]) | int(hdr[1])<<8 | int(hdr[2])<<16
	seq = hdr[3]
	payload = make([]byte, length)
	if _, err = io.ReadFull(r, payload); err != nil {
		return seq, nil, err
	}
	return seq, payload, nil
}

func buildClientHandshakeResponse41(user string, useSSL bool) []byte {
	caps := uint32(frontend.CLIENT_PROTOCOL_41 | frontend.CLIENT_SECURE_CONNECTION)
	if useSSL {
		caps |= frontend.CLIENT_SSL
	}
	var payload []byte
	payload = binary.LittleEndian.AppendUint32(payload, caps)
	payload = binary.LittleEndian.AppendUint32(payload, 1<<24) // max packet size
	payload = append(payload, byte(frontend.Utf8mb4CollationID))
	payload = append(payload, make([]byte, 23)...)
	payload = append(payload, user...)
	payload = append(payload, 0)
	// 20-byte dummy auth response
	payload = append(payload, 20)
	payload = append(payload, make([]byte, 20)...)
	return payload
}

func buildClientSSLRequest() []byte {
	caps := uint32(frontend.CLIENT_PROTOCOL_41 | frontend.CLIENT_SECURE_CONNECTION | frontend.CLIENT_SSL)
	var payload []byte
	payload = binary.LittleEndian.AppendUint32(payload, caps)
	payload = binary.LittleEndian.AppendUint32(payload, 1<<24)
	payload = append(payload, byte(frontend.Utf8mb4CollationID))
	payload = append(payload, make([]byte, 23)...)
	return payload
}

func TestClassifyBackendHandshake(t *testing.T) {
	tests := []struct {
		name           string
		packet         []byte
		wantClass      backendHandshakeClass
		wantErrCode    uint16
		wantSQLState   string
		wantMessage    string
		wantAuthSwitch bool
	}{
		{
			name:      "valid OK makeOKPacket(8)",
			packet:    makeOKPacket(8),
			wantClass: backendHandshakeAccepted,
		},
		{
			name:      "valid minimal 7-byte OK",
			packet:    frameMySQLPacket(2, []byte{0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00}),
			wantClass: backendHandshakeAccepted,
		},
		{
			name:      "short OK payload rejected as protocol error",
			packet:    makeOKPacket(5),
			wantClass: backendHandshakeProtocolError,
		},
		{
			name:         "transient 20500 ErrRPCTimeout",
			packet:       makeMySQL41ErrPacket(2, moerr.ErrRPCTimeout, "HY000", "rpc timeout"),
			wantClass:    backendHandshakeUnavailable,
			wantErrCode:  moerr.ErrRPCTimeout,
			wantSQLState: "HY000",
			wantMessage:  "rpc timeout",
		},
		{
			name:         "transient 20501 ErrClientClosed",
			packet:       makeMySQL41ErrPacket(2, moerr.ErrClientClosed, "HY000", "rpc client closed"),
			wantClass:    backendHandshakeUnavailable,
			wantErrCode:  moerr.ErrClientClosed,
			wantSQLState: "HY000",
			wantMessage:  "rpc client closed",
		},
		{
			name:         "transient 20502 ErrBackendClosed",
			packet:       makeMySQL41ErrPacket(2, moerr.ErrBackendClosed, "HY000", "backend closed"),
			wantClass:    backendHandshakeUnavailable,
			wantErrCode:  moerr.ErrBackendClosed,
			wantSQLState: "HY000",
			wantMessage:  "backend closed",
		},
		{
			name:         "transient 20503 ErrStreamClosed",
			packet:       makeMySQL41ErrPacket(2, moerr.ErrStreamClosed, "HY000", "rpc stream closed"),
			wantClass:    backendHandshakeUnavailable,
			wantErrCode:  moerr.ErrStreamClosed,
			wantSQLState: "HY000",
			wantMessage:  "rpc stream closed",
		},
		{
			name:         "transient 20504 ErrNoAvailableBackend",
			packet:       makeMySQL41ErrPacket(2, moerr.ErrNoAvailableBackend, "HY000", "no available backend"),
			wantClass:    backendHandshakeUnavailable,
			wantErrCode:  moerr.ErrNoAvailableBackend,
			wantSQLState: "HY000",
			wantMessage:  "no available backend",
		},
		{
			name:         "transient 20505 ErrBackendCannotConnect",
			packet:       makeMySQL41ErrPacket(2, moerr.ErrBackendCannotConnect, "HY000", "cannot connect"),
			wantClass:    backendHandshakeUnavailable,
			wantErrCode:  moerr.ErrBackendCannotConnect,
			wantSQLState: "HY000",
			wantMessage:  "cannot connect",
		},
		{
			name:         "transient 20506 ErrServiceUnavailable",
			packet:       makeMySQL41ErrPacket(2, moerr.ErrServiceUnavailable, "HY000", "service unavailable"),
			wantClass:    backendHandshakeUnavailable,
			wantErrCode:  moerr.ErrServiceUnavailable,
			wantSQLState: "HY000",
			wantMessage:  "service unavailable",
		},
		{
			name:         "transient 20507 ErrConnectionReset",
			packet:       makeMySQL41ErrPacket(2, moerr.ErrConnectionReset, "HY000", "connection reset"),
			wantClass:    backendHandshakeUnavailable,
			wantErrCode:  moerr.ErrConnectionReset,
			wantSQLState: "HY000",
			wantMessage:  "connection reset",
		},
		{
			name:         "1045 access denied is rejected",
			packet:       makeMySQL41ErrPacket(2, moerr.ER_ACCESS_DENIED_ERROR, "28000", "Access denied"),
			wantClass:    backendHandshakeRejected,
			wantErrCode:  moerr.ER_ACCESS_DENIED_ERROR,
			wantSQLState: "28000",
			wantMessage:  "Access denied",
		},
		{
			name:         "1049 unknown db is rejected",
			packet:       makeMySQL41ErrPacket(2, moerr.ER_BAD_DB_ERROR, "42000", "Unknown database foo"),
			wantClass:    backendHandshakeRejected,
			wantErrCode:  moerr.ER_BAD_DB_ERROR,
			wantSQLState: "42000",
			wantMessage:  "Unknown database foo",
		},
		{
			name:         "1815 internal error is NOT retried",
			packet:       makeMySQL41ErrPacket(2, moerr.ER_INTERNAL_ERROR, "HY000", "internal"),
			wantClass:    backendHandshakeRejected,
			wantErrCode:  moerr.ER_INTERNAL_ERROR,
			wantSQLState: "HY000",
			wantMessage:  "internal",
		},
		{
			name:         "20508 outside whitelist is NOT retried",
			packet:       makeMySQL41ErrPacket(2, moerr.ErrAllCNServersBusy, "HY000", "busy"),
			wantClass:    backendHandshakeRejected,
			wantErrCode:  moerr.ErrAllCNServersBusy,
			wantSQLState: "HY000",
			wantMessage:  "busy",
		},
		{
			name:         "unknown code zero is not retryable",
			packet:       makeMySQL41ErrPacket(2, 0, "HY000", ""),
			wantClass:    backendHandshakeRejected,
			wantSQLState: "HY000",
		},
		{
			name:      "4.1 ERR without SQLSTATE marker",
			packet:    makeMySQL41ErrPacket(2, moerr.ErrStreamClosed, "", "HY000 message"),
			wantClass: backendHandshakeProtocolError,
		},
		{
			name:      "4.1 ERR with invalid SQLSTATE",
			packet:    makeMySQL41ErrPacket(2, moerr.ErrStreamClosed, "HY0!0", ""),
			wantClass: backendHandshakeProtocolError,
		},
		{
			name:      "empty packet",
			packet:    nil,
			wantClass: backendHandshakeProtocolError,
		},
		{
			name:      "too short (<5 bytes)",
			packet:    []byte{0x01, 0x00, 0x00, 0x02},
			wantClass: backendHandshakeProtocolError,
		},
		{
			name:      "truncated payload vs declared length",
			packet:    []byte{0x10, 0x00, 0x00, 0x02, 0xFF, 0x15, 0x04},
			wantClass: backendHandshakeProtocolError,
		},
		{
			name:      "short ERR payload (<3 bytes)",
			packet:    frameMySQLPacket(2, []byte{0xFF, 0x15}),
			wantClass: backendHandshakeProtocolError,
		},
		{
			name:           "AuthSwitchRequest 0xFE",
			packet:         frameMySQLPacket(2, []byte{0xFE, 'm', 'y', 's', 'q', 'l', 0}),
			wantClass:      backendHandshakeProtocolError,
			wantAuthSwitch: true,
		},
		{
			name:      "unknown packet marker",
			packet:    frameMySQLPacket(2, []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07}),
			wantClass: backendHandshakeProtocolError,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := classifyBackendHandshake(tc.packet)
			require.Equal(t, tc.wantClass, got.class)
			require.Equal(t, tc.wantErrCode, got.errCode)
			require.Equal(t, tc.wantSQLState, got.sqlState)
			require.Equal(t, tc.wantMessage, got.message)
			require.Equal(t, tc.wantAuthSwitch, got.authSwitch)
			if tc.wantClass == backendHandshakeUnavailable || tc.wantClass == backendHandshakeRejected {
				require.Equal(t, tc.packet[4:], got.payload)
			}
		})
	}

	t.Run("MySQL 3.20 ERR has no SQLSTATE field", func(t *testing.T) {
		for _, msg := range []string{"", "#HY000 legacy message"} {
			packet := makeMySQL41ErrPacket(2, moerr.ErrStreamClosed, "", msg)
			info := classifyBackendHandshakeWithCap(packet, 0)
			require.Equal(t, backendHandshakeUnavailable, info.class)
			require.Empty(t, info.sqlState)
			require.Equal(t, msg, info.message)
			require.Equal(t, packet[4:], info.payload)
		}
	})

	t.Run("MySQL 3.20 OK layouts match negotiated capabilities", func(t *testing.T) {
		// MySQL 3.20 without CLIENT_PROTOCOL_41 or CLIENT_TRANSACTIONS: min 3 bytes.
		require.Equal(t, backendHandshakeAccepted, classifyBackendHandshakeWithCap(makeOKPacket(4), 0).class)
		require.Equal(t, backendHandshakeAccepted, classifyBackendHandshakeWithCap(makeOKPacket(3), 0).class)
		require.Equal(t, backendHandshakeProtocolError, classifyBackendHandshakeWithCap(makeOKPacket(2), 0).class)

		// MySQL 3.20 with CLIENT_TRANSACTIONS: min 5 bytes.
		require.Equal(t, backendHandshakeAccepted, classifyBackendHandshakeWithCap(makeOKPacket(6), frontend.CLIENT_TRANSACTIONS).class)
		require.Equal(t, backendHandshakeAccepted, classifyBackendHandshakeWithCap(makeOKPacket(5), frontend.CLIENT_TRANSACTIONS).class)
		require.Equal(t, backendHandshakeProtocolError, classifyBackendHandshakeWithCap(makeOKPacket(4), frontend.CLIENT_TRANSACTIONS).class)

		// handshakePacketCapability extracts low 16 bits for both 3.20 and 4.1 packets.
		pack320 := &frontend.Packet{Payload: []byte{0x00, 0x00, 0xFF, 0xFF, 0xFF}}
		require.Equal(t, uint32(0), handshakePacketCapability(pack320))
		pack41 := &frontend.Packet{Payload: buildClientHandshakeResponse41("t1:u", false)}
		require.NotZero(t, handshakePacketCapability(pack41)&frontend.CLIENT_PROTOCOL_41)
		require.Equal(t, uint32(frontend.CLIENT_PROTOCOL_41), handshakePacketCapability(nil))
	})
}

type observedBackendLogin struct {
	connID  uint32
	salt    []byte
	payload []byte
}

type fakeHandshakeCN struct {
	addr     string
	mu       sync.Mutex
	respond  func() []byte // returns full framed MySQL packet (including 4-byte header) or raw bytes
	observed []observedBackendLogin
	calls    atomic.Int32
}

func startFakeHandshakeCN(t *testing.T, name string, respond func() []byte) *fakeHandshakeCN {
	t.Helper()
	dir, err := os.MkdirTemp(os.TempDir(), "mo-hs-")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(dir)) })
	addr := filepath.Join(dir, name+".sock")
	cn := &fakeHandshakeCN{
		addr:    "unix://" + addr,
		respond: respond,
	}
	stop := startTestCNServer(t, t.Context(), addr, nil, withHandle(func(h *testHandler) {
		reader := bufio.NewReader(h.conn.RawConn())
		var extra proxy.ExtraInfo
		if err := extra.Decode(reader); err != nil {
			// Ignore fixture readiness probes that send no preface.
			return
		}
		h.mysqlProto.SetU32(frontend.CONNID, extra.ConnectionID)
		greeting, err := h.mysqlProto.MakeHandshakePayload()
		if err != nil {
			return
		}
		if err := h.mysqlProto.WritePacket(greeting); err != nil {
			return
		}
		pkt, err := h.conn.Read(goetty.ReadOptions{})
		if err != nil {
			return
		}
		loginPkt, ok := pkt.(*frontend.Packet)
		if !ok {
			return
		}
		cn.calls.Add(1)
		cn.mu.Lock()
		cn.observed = append(cn.observed, observedBackendLogin{
			connID:  extra.ConnectionID,
			salt:    append([]byte(nil), extra.Salt...),
			payload: append([]byte(nil), loginPkt.Payload...),
		})
		fn := cn.respond
		cn.mu.Unlock()
		respBytes := fn()
		if len(respBytes) > 0 {
			_, _ = h.conn.RawConn().Write(respBytes)
		}
		// Keep socket open briefly until client closes if OK, or close immediately on ERR.
		if len(respBytes) >= 5 && respBytes[4] == 0x00 {
			buf := make([]byte, 16)
			_, _ = h.conn.RawConn().Read(buf)
		}
	}))
	t.Cleanup(func() { require.NoError(t, stop()) })
	return cn
}

func (c *fakeHandshakeCN) setRespond(fn func() []byte) {
	c.mu.Lock()
	c.respond = fn
	c.mu.Unlock()
}

func (c *fakeHandshakeCN) logins() []observedBackendLogin {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]observedBackendLogin, len(c.observed))
	copy(out, c.observed)
	return out
}

func startHandshakeTestProxy(
	t *testing.T,
	hc *mockHAKeeperClient,
	clock *fakeClock,
	failThreshold int,
	tlsCfg *tlsConfig,
	plugins ...Plugin,
) (*Server, string) {
	t.Helper()
	dir, err := os.MkdirTemp(os.TempDir(), "mo-px-")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(dir)) })
	listenPath := filepath.Join(dir, "proxy.sock")
	cfg := Config{
		ListenAddress:     "unix://" + listenPath,
		RebalanceDisabled: true,
	}
	if tlsCfg != nil {
		cfg.TLSEnabled = true
		cfg.TLSCAFile = tlsCfg.caFile
		cfg.TLSCertFile = tlsCfg.certFile
		cfg.TLSKeyFile = tlsCfg.keyFile
	}
	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime("", rt)
	frontend.InitServerLevelVars("")
	frontend.SetSessionAlloc("", frontend.NewSessionAllocator(newTestPu()))

	s, err := NewServer(t.Context(), cfg, WithRuntime(rt), WithHAKeeperClient(hc))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })

	// Inject deterministic clock and fail threshold on the real router health checker.
	ru := s.handler.router.(*router)
	ru.health = newCNHealthChecker(
		withCNHealthClock(clock.Now),
		withCNHealthFailThreshold(failThreshold),
		withCNHealthCooldown(5*time.Second, 30*time.Second),
		withCNHealthProbeWindow(30*time.Second),
	)
	if len(plugins) != 0 {
		s.handler.router = newPluginRouter("", ru, plugins[0])
	}
	s.handler.moCluster.ForceRefresh(true)
	require.NoError(t, s.Start())
	return s, listenPath
}

type wireHandshakeOutcome struct {
	seq     byte
	payload []byte
	eofNext bool
}

func runRawWireHandshake(t *testing.T, sockPath, user string, useTLS bool) wireHandshakeOutcome {
	t.Helper()
	conn, err := net.Dial("unix", sockPath)
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	require.NoError(t, conn.SetDeadline(time.Now().Add(5*time.Second)))

	var rw net.Conn = conn
	// 1. Read proxy initial greeting (seq=0).
	seq, greeting, err := readRawMySQLPacket(rw)
	require.NoError(t, err)
	require.Equal(t, byte(0), seq)
	require.NotEmpty(t, greeting)

	if useTLS {
		// 2a. Send SSLRequest (seq=1) and upgrade to TLS.
		sslReq := frameMySQLPacket(1, buildClientSSLRequest())
		_, err = rw.Write(sslReq)
		require.NoError(t, err)
		tlsConn := tls.Client(conn, &tls.Config{InsecureSkipVerify: true})
		require.NoError(t, tlsConn.Handshake())
		rw = tlsConn
		// 2b. Send login packet inside TLS (seq=2).
		login := frameMySQLPacket(2, buildClientHandshakeResponse41(user, true))
		_, err = rw.Write(login)
		require.NoError(t, err)
	} else {
		// 2. Send plaintext login packet (seq=1).
		login := frameMySQLPacket(1, buildClientHandshakeResponse41(user, false))
		_, err = rw.Write(login)
		require.NoError(t, err)
	}

	// 3. Read terminal handshake response packet (OK or ERR).
	respSeq, respPayload, err := readRawMySQLPacket(rw)
	require.NoError(t, err)

	eofNext := false
	if len(respPayload) > 0 && respPayload[0] == 0xFF {
		// On ERR, the proxy must close the connection cleanly without emitting a
		// second ERR packet.
		var extra [1]byte
		n, readErr := rw.Read(extra[:])
		require.Equal(t, 0, n, "proxy must never emit a second packet after terminal ERR")
		require.ErrorIs(t, readErr, io.EOF)
		eofNext = true
	}
	return wireHandshakeOutcome{
		seq:     respSeq,
		payload: respPayload,
		eofNext: eofNext,
	}
}

func registerTestCN(hc *mockHAKeeperClient, uuid, addr string) {
	frontend.InitServerLevelVars(uuid)
	frontend.SetSessionAlloc(uuid, frontend.NewSessionAllocator(newTestPu()))
	hc.updateCN(uuid, addr, map[string]metadata.LabelList{
		tenantLabelKey: {Labels: []string{"t1"}},
	})
}

type cancelOnLoginOKConn struct {
	*mockNetConn
	output bytes.Buffer
	cancel func()
}

func (c *cancelOnLoginOKConn) Write(p []byte) (int, error) {
	n, err := c.output.Write(p)
	// Cancel synchronously after recording the OK, before backend handoff.
	if len(p) >= 5 && p[3] == 2 && p[4] == 0 {
		c.cancel()
	}
	return n, err
}

func TestHandlerCancellationAfterLoginOK(t *testing.T) {
	for _, tc := range []struct {
		name   string
		cause  error
		cached bool
	}{
		{"fresh", context.Canceled, false},
		{"cached", context.Canceled, true},
		{"admission cause", errProxyConnectionLimit, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			conn := &cancelOnLoginOKConn{
				mockNetConn: newMockNetConn("127.0.0.1", 30001, "127.0.0.1", 30010, nil),
				cancel:      func() { cancel(tc.cause) },
			}
			session := goetty.NewIOSession(goetty.WithSessionConn(1, conn),
				goetty.WithSessionCodec(WithProxyProtocolCodec(frontend.NewSqlCodec())))
			defer session.Close()
			_, err := session.(goetty.BufferedIOSession).InBuf().Write(makeClientHandshakeResp())
			require.NoError(t, err)

			backend := &shortHandshakeServerConn{mockServerConn: newMockServerConn(nil)}
			h := &handler{
				ctx:               ctx,
				logger:            runtime.DefaultRuntime().Logger(),
				counterSet:        newCounterSet(),
				connectionLimiter: newConnectionLimiter(1, 1),
				router:            &shortHandshakeRouter{response: makeOKPacket(8), sc: backend},
			}
			if tc.cached {
				backend.connResponse = makeOKPacket(8)[4:]
				h.connCache = &mockConnCache{popFn: func(cacheKey, uint32, []byte, []byte) ServerConn {
					return backend
				}}
			}
			err = h.handle(session)
			require.ErrorIs(t, context.Cause(ctx), tc.cause)
			require.Equal(t, tc.cached, backend.rebound != nil)
			require.Zero(t, h.connectionLimiter.total)
			require.Equal(t, 1, backend.closeCount)
			seq, _, readErr := readRawMySQLPacket(&conn.output)
			require.NoError(t, readErr)
			require.Zero(t, seq)
			seq, payload, readErr := readRawMySQLPacket(&conn.output)
			require.NoError(t, readErr)
			require.Equal(t, byte(2), seq)
			require.Equal(t, makeOKPacket(8)[4:], payload)
			require.Zero(t, conn.output.Len(), "no ERR after terminal OK")
			if isProxyAdmissionError(tc.cause) {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tc.cause)
				require.True(t, isClientNotified(err))
			}
		})
	}
}

func TestHandlerHandshakeFailoverAndSingleTerminalResponse(t *testing.T) {
	t.Run("failover from 20503 to healthy CN preserves plaintext seq=2 and identical login payload", func(t *testing.T) {
		t.Cleanup(leaktest.AfterTest(t))
		clock := newFakeClock()
		hc := &mockHAKeeperClient{}

		cnA := startFakeHandshakeCN(t, "cna", func() []byte {
			return makeMySQL41ErrPacket(2, moerr.ErrStreamClosed, "HY000", "rpc stream closed")
		})
		cnB := startFakeHandshakeCN(t, "cnb", func() []byte {
			return makeOKPacket(8)
		})
		registerTestCN(hc, "cn-a", cnA.addr)
		registerTestCN(hc, "cn-b", cnB.addr)

		srv, sock := startHandshakeTestProxy(t, hc, clock, 1, nil)
		ru := srv.handler.router.(*router)
		// Force cn-a to be selected first by giving cn-b a higher fake tunnel count
		// or running until cn-a is observed first. With 0 tunnels, pre-seed a
		// placeholder on cn-b so selectOne picks cn-a deterministically.
		info := clientInfo{labelInfo: labelInfo{Tenant: "t1"}}
		hash, err := info.getHash()
		require.NoError(t, err)
		dummyTun := newTunnel(t.Context(), srv.handler.logger, nil)
		ru.rebalancer.connManager.connect(&CNServer{uuid: "cn-b", addr: cnB.addr, hash: hash}, dummyTun)
		defer ru.rebalancer.connManager.disconnect(&CNServer{uuid: "cn-b", addr: cnB.addr, hash: hash}, dummyTun)

		out := runRawWireHandshake(t, sock, "t1:user1", false)
		require.Equal(t, byte(2), out.seq, "plaintext OK must carry seq=2")
		require.Equal(t, byte(0x00), out.payload[0], "client must receive single OK after failover")

		loginsA := cnA.logins()
		loginsB := cnB.logins()
		require.Len(t, loginsA, 1, "cn-a must be attempted once")
		require.Len(t, loginsB, 1, "cn-b must receive failover retry")
		require.Equal(t, loginsA[0].connID, loginsB[0].connID, "failover must preserve connID")
		require.Equal(t, loginsA[0].salt, loginsB[0].salt, "failover must preserve salt")
		require.Equal(t, loginsA[0].payload, loginsB[0].payload, "failover must replay identical login payload")
		require.Equal(t, 1, ru.health.unhealthyCount(), "cn-a must be tripped after 20503")
		require.Equal(t, int64(0), srv.counterSet.authFailed.Load())
		require.Equal(t, int64(0), srv.counterSet.serverUnavailable.Load())
	})

	t.Run("failover from 20503 to healthy CN preserves TLS seq=3", func(t *testing.T) {
		t.Cleanup(leaktest.AfterTest(t))
		clock := newFakeClock()
		hc := &mockHAKeeperClient{}

		certDir, err := os.MkdirTemp(os.TempDir(), "mo-tls-")
		require.NoError(t, err)
		defer func() { _ = os.RemoveAll(certDir) }()
		tlsCfg, err := certGen(certDir)
		require.NoError(t, err)

		cnA := startFakeHandshakeCN(t, "tls-cna", func() []byte {
			return makeMySQL41ErrPacket(2, moerr.ErrServiceUnavailable, "HY000", "service unavailable: barrier timeout")
		})
		cnB := startFakeHandshakeCN(t, "tls-cnb", func() []byte {
			return makeOKPacket(8)
		})
		registerTestCN(hc, "cn-a", cnA.addr)
		registerTestCN(hc, "cn-b", cnB.addr)

		srv, sock := startHandshakeTestProxy(t, hc, clock, 1, tlsCfg)
		ru := srv.handler.router.(*router)
		info := clientInfo{labelInfo: labelInfo{Tenant: "t1"}}
		hash, err := info.getHash()
		require.NoError(t, err)
		dummyTun := newTunnel(t.Context(), srv.handler.logger, nil)
		ru.rebalancer.connManager.connect(&CNServer{uuid: "cn-b", addr: cnB.addr, hash: hash}, dummyTun)
		defer ru.rebalancer.connManager.disconnect(&CNServer{uuid: "cn-b", addr: cnB.addr, hash: hash}, dummyTun)

		out := runRawWireHandshake(t, sock, "t1:user1", true)
		require.Equal(t, byte(3), out.seq, "TLS OK must carry seq=3")
		require.Equal(t, byte(0x00), out.payload[0])
		require.EqualValues(t, 1, cnA.calls.Load())
		require.EqualValues(t, 1, cnB.calls.Load())

		// Also verify TLS ERR preserves seq=3 with single ERR + EOF when all CNs return 20503.
		cnB.setRespond(func() []byte {
			return makeMySQL41ErrPacket(2, moerr.ErrStreamClosed, "HY000", "rpc stream closed")
		})
		clock.advance(5 * time.Second)
		errOut := runRawWireHandshake(t, sock, "t1:user1", true)
		require.Equal(t, byte(3), errOut.seq, "TLS ERR must carry seq=3")
		require.Equal(t, byte(0xFF), errOut.payload[0])
		require.Equal(t, moerr.ErrStreamClosed, binary.LittleEndian.Uint16(errOut.payload[1:3]))
		require.True(t, errOut.eofNext)
	})

	for _, tc := range []struct {
		name           string
		errCode        uint16
		sqlState       string
		msg            string
		wantAuthFailed int64
	}{
		{
			name:           "1045 access denied does not retry and emits single ERR then EOF",
			errCode:        moerr.ER_ACCESS_DENIED_ERROR,
			sqlState:       "28000",
			msg:            "Access denied for user t1:user1",
			wantAuthFailed: 1,
		},
		{
			name:           "1049 bad db does not retry and emits single ERR then EOF",
			errCode:        moerr.ER_BAD_DB_ERROR,
			sqlState:       "42000",
			msg:            "Unknown database missing_db",
			wantAuthFailed: 0,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Cleanup(leaktest.AfterTest(t))
			clock := newFakeClock()
			hc := &mockHAKeeperClient{}

			cnA := startFakeHandshakeCN(t, "rej-a", func() []byte {
				return makeMySQL41ErrPacket(2, tc.errCode, tc.sqlState, tc.msg)
			})
			cnB := startFakeHandshakeCN(t, "rej-b", func() []byte {
				return makeOKPacket(8)
			})
			registerTestCN(hc, "cn-a", cnA.addr)
			registerTestCN(hc, "cn-b", cnB.addr)

			srv, sock := startHandshakeTestProxy(t, hc, clock, 2, nil)
			ru := srv.handler.router.(*router)
			info := clientInfo{labelInfo: labelInfo{Tenant: "t1"}}
			hash, err := info.getHash()
			require.NoError(t, err)
			dummyTun := newTunnel(t.Context(), srv.handler.logger, nil)
			ru.rebalancer.connManager.connect(&CNServer{uuid: "cn-b", addr: cnB.addr, hash: hash}, dummyTun)
			defer ru.rebalancer.connManager.disconnect(&CNServer{uuid: "cn-b", addr: cnB.addr, hash: hash}, dummyTun)

			// Seed 1 sub-threshold failure on cn-a to verify 1045/1049 is health-neutral
			// and does NOT call reportSuccess to clear consecutiveFailures.
			ru.health.fail("cn-a")
			require.Equal(t, 1, ru.health.breakers["cn-a"].consecutiveFailures)

			out := runRawWireHandshake(t, sock, "t1:user1", false)
			require.Equal(t, byte(2), out.seq)
			require.Equal(t, byte(0xFF), out.payload[0])
			require.Equal(t, tc.errCode, binary.LittleEndian.Uint16(out.payload[1:3]))
			require.True(t, out.eofNext, "client must see immediate EOF after single ERR packet")
			require.EqualValues(t, 1, cnA.calls.Load())
			require.EqualValues(t, 0, cnB.calls.Load(), "rejected handshake must never retry another CN")
			require.Equal(t, 1, ru.health.breakers["cn-a"].consecutiveFailures,
				"rejected handshake must not clear prior failure count")
			require.Equal(t, 0, ru.health.unhealthyCount(),
				"rejected handshake must not trip breaker")
			require.Eventually(t, func() bool {
				return srv.counterSet.connTotal.Load() == 0
			}, 5*time.Second, 10*time.Millisecond)
			require.Equal(t, tc.wantAuthFailed, srv.counterSet.authFailed.Load())
			require.Equal(t, int64(0), srv.counterSet.serverUnavailable.Load())
		})
	}

	t.Run("all CNs returning 20503 emits single 20503 ERR then EOF and counts serverUnavailable", func(t *testing.T) {
		t.Cleanup(leaktest.AfterTest(t))
		clock := newFakeClock()
		hc := &mockHAKeeperClient{}

		cnA := startFakeHandshakeCN(t, "unavail-a", func() []byte {
			return makeMySQL41ErrPacket(2, moerr.ErrStreamClosed, "HY000", "rpc stream closed")
		})
		cnB := startFakeHandshakeCN(t, "unavail-b", func() []byte {
			return makeMySQL41ErrPacket(2, moerr.ErrStreamClosed, "HY000", "rpc stream closed")
		})
		registerTestCN(hc, "cn-a", cnA.addr)
		registerTestCN(hc, "cn-b", cnB.addr)

		srv, sock := startHandshakeTestProxy(t, hc, clock, 1, nil)

		out := runRawWireHandshake(t, sock, "t1:user1", false)
		require.Equal(t, byte(2), out.seq)
		require.Equal(t, byte(0xFF), out.payload[0])
		require.Equal(t, moerr.ErrStreamClosed, binary.LittleEndian.Uint16(out.payload[1:3]))
		require.True(t, out.eofNext, "must emit exactly one 20503 ERR packet and no second Auth failed ERR")
		require.EqualValues(t, 1, cnA.calls.Load())
		require.EqualValues(t, 1, cnB.calls.Load())
		require.Eventually(t, func() bool {
			return srv.counterSet.connTotal.Load() == 0
		}, 5*time.Second, 10*time.Millisecond)
		require.Equal(t, int64(1), srv.counterSet.serverUnavailable.Load())
		require.Equal(t, int64(0), srv.counterSet.authFailed.Load(),
			"transient 20503 must not be classified as Auth failed")
	})

	t.Run("half-open probe 1045 releases slot without wedging and 20503 retrips", func(t *testing.T) {
		t.Cleanup(leaktest.AfterTest(t))
		clock := newFakeClock()
		hc := &mockHAKeeperClient{}

		cnA := startFakeHandshakeCN(t, "probe-a", func() []byte {
			return makeMySQL41ErrPacket(2, moerr.ErrStreamClosed, "HY000", "rpc stream closed")
		})
		cnB := startFakeHandshakeCN(t, "probe-b", func() []byte {
			return makeOKPacket(8)
		})
		registerTestCN(hc, "cn-a", cnA.addr)
		registerTestCN(hc, "cn-b", cnB.addr)

		srv, sock := startHandshakeTestProxy(t, hc, clock, 1, nil)
		ru := srv.handler.router.(*router)
		info := clientInfo{labelInfo: labelInfo{Tenant: "t1"}}
		hash, err := info.getHash()
		require.NoError(t, err)
		dummyTun := newTunnel(t.Context(), srv.handler.logger, nil)
		ru.rebalancer.connManager.connect(&CNServer{uuid: "cn-b", addr: cnB.addr, hash: hash}, dummyTun)
		defer ru.rebalancer.connManager.disconnect(&CNServer{uuid: "cn-b", addr: cnB.addr, hash: hash}, dummyTun)

		// 1. Trip cn-a via 20503; login fails over to cn-b.
		out := runRawWireHandshake(t, sock, "t1:user1", false)
		require.Equal(t, byte(0x00), out.payload[0])
		require.Equal(t, 1, ru.health.unhealthyCount())
		origOpenUntil := ru.health.breakers["cn-a"].openUntil
		require.Equal(t, 1, ru.health.breakers["cn-a"].consecutiveFailures)

		// 2. Advance past base cooldown (5s): cn-a returns 1045 on half-open probe.
		clock.advance(5 * time.Second)
		cnA.setRespond(func() []byte {
			return makeMySQL41ErrPacket(2, moerr.ER_ACCESS_DENIED_ERROR, "28000", "Access denied")
		})
		out = runRawWireHandshake(t, sock, "t1:user1", false)
		require.Equal(t, byte(0xFF), out.payload[0])
		require.Equal(t, moerr.ER_ACCESS_DENIED_ERROR, binary.LittleEndian.Uint16(out.payload[1:3]))
		require.True(t, out.eofNext)
		require.EqualValues(t, 2, cnA.calls.Load())
		require.EqualValues(t, 1, cnB.calls.Load(), "1045 on probe must not fail over to cn-b")
		require.False(t, ru.health.breakers["cn-a"].probeInFlight, "1045 must release half-open probe slot")
		require.Equal(t, 1, ru.health.breakers["cn-a"].consecutiveFailures, "1045 must not mutate failure count")
		require.Equal(t, origOpenUntil, ru.health.breakers["cn-a"].openUntil, "1045 must not mutate cooldown")

		// 3. Immediately (without advancing clock), next login probes cn-a again;
		// cn-a returns 20503 -> re-trips with doubled cooldown (10s) and fails over to cn-b.
		cnA.setRespond(func() []byte {
			return makeMySQL41ErrPacket(2, moerr.ErrStreamClosed, "HY000", "rpc stream closed")
		})
		out = runRawWireHandshake(t, sock, "t1:user1", false)
		require.Equal(t, byte(0x00), out.payload[0])
		require.EqualValues(t, 3, cnA.calls.Load())
		require.EqualValues(t, 2, cnB.calls.Load())
		require.Equal(t, 2, ru.health.breakers["cn-a"].consecutiveFailures)
		require.Equal(t, clock.Now().Add(10*time.Second), ru.health.breakers["cn-a"].openUntil)

		// 4. Advance past doubled cooldown (10s): cn-a returns OK -> breaker closes!
		clock.advance(10 * time.Second)
		cnA.setRespond(func() []byte {
			return makeOKPacket(8)
		})
		out = runRawWireHandshake(t, sock, "t1:user1", false)
		require.Equal(t, byte(0x00), out.payload[0])
		require.EqualValues(t, 4, cnA.calls.Load())
		require.Equal(t, 0, ru.health.unhealthyCount(), "OK on half-open probe must close breaker")
	})

	for _, tc := range []struct {
		name string
		resp func() []byte
	}{
		{
			name: "AuthSwitchRequest 0xFE",
			resp: func() []byte {
				return frameMySQLPacket(2, []byte{0xFE, 'm', 'y', 's', 'q', 'l', '_', 'n', 'a', 't', 'i', 'v', 'e', 0})
			},
		},
		{
			name: "20503 without SQLSTATE",
			resp: func() []byte {
				return makeMySQL41ErrPacket(2, moerr.ErrStreamClosed, "", "")
			},
		},
		{
			name: "20503 with truncated SQLSTATE",
			resp: func() []byte {
				return makeMySQL41ErrPacket(2, moerr.ErrStreamClosed, "", "#HY00")
			},
		},
		{
			name: "short OK packet",
			resp: func() []byte {
				return makeOKPacket(5)
			},
		},
	} {
		t.Run("protocol error "+tc.name+" does not replay or mark healthy", func(t *testing.T) {
			t.Cleanup(leaktest.AfterTest(t))
			clock := newFakeClock()
			hc := &mockHAKeeperClient{}

			cnA := startFakeHandshakeCN(t, "proto-a", tc.resp)
			cnB := startFakeHandshakeCN(t, "proto-b", func() []byte {
				return makeOKPacket(8)
			})
			registerTestCN(hc, "cn-a", cnA.addr)
			registerTestCN(hc, "cn-b", cnB.addr)

			srv, sock := startHandshakeTestProxy(t, hc, clock, 1, nil)
			ru := srv.handler.router.(*router)
			// Trip cn-a and advance past cooldown so cn-a is probed.
			ru.health.fail("cn-a")
			clock.advance(5 * time.Second)

			out := runRawWireHandshake(t, sock, "t1:user1", false)
			require.Equal(t, byte(2), out.seq)
			require.Equal(t, byte(0xFF), out.payload[0])
			require.EqualValues(t, moerr.ER_INTERNAL_ERROR, binary.LittleEndian.Uint16(out.payload[1:3]))
			require.Equal(t, "#HY000", string(out.payload[3:9]))
			require.Contains(t, string(out.payload[9:]), "the response from cn server is not correct")
			require.True(t, out.eofNext, "protocol error must emit single ERR then EOF")
			require.EqualValues(t, 1, cnA.calls.Load())
			require.EqualValues(t, 0, cnB.calls.Load(), "protocol error / AuthSwitchRequest must never replay")
			require.Equal(t, 1, ru.health.unhealthyCount(), "protocol error must never mark CN healthy")
			require.Equal(t, 1, ru.health.breakers["cn-a"].consecutiveFailures, "protocol error must not retrip breaker")
			require.False(t, ru.health.breakers["cn-a"].probeInFlight, "protocol error must release probe slot")
		})
	}

	t.Run("sendPacketToClient with nil sc and closed conn does not panic", func(t *testing.T) {
		cc, cleanup := createNewClientConn(t)
		defer cleanup()
		client := cc.(*clientConn)
		local, remote := net.Pipe()
		require.NoError(t, remote.Close())
		require.NoError(t, local.Close())
		client.mysqlProto.UseConn(local)

		var err error
		require.NotPanics(t, func() {
			err = client.sendPacketToClient(makeMySQL41ErrPacket(2, moerr.ErrStreamClosed, "HY000", "rpc stream closed")[4:], nil)
		})
		require.Error(t, err)
		require.True(t, isClientNotified(err))
	})
}

type recordingMigrationQueryClient struct {
	client.QueryClient
	calls atomic.Int32
	addrs []string
	mu    sync.Mutex
}

func (c *recordingMigrationQueryClient) NewRequest(method query.CmdMethod) *query.Request {
	return &query.Request{CmdMethod: method}
}

func (c *recordingMigrationQueryClient) SendMessage(_ context.Context, addr string, _ *query.Request) (*query.Response, error) {
	c.calls.Add(1)
	c.mu.Lock()
	c.addrs = append(c.addrs, addr)
	c.mu.Unlock()
	return &query.Response{
		MigrateConnFromResponse: &query.MigrateConnFromResponse{
			Principal:                     &query.MigrateSessionPrincipal{},
			PreparedStmtCursorsChecked:    true,
			LastInsertIDExported:          true,
			TempTableStateExported:        true,
			UserLevelLockReleaseSupported: true,
		},
		MigrateConnToResponse: &query.MigrateConnToResponse{
			Success:           true,
			PrincipalVerified: true,
		},
	}, nil
}

func (c *recordingMigrationQueryClient) Release(*query.Response) {}

type sequenceTransferRouter struct {
	mu      sync.Mutex
	targets []*CNServer
	results map[string]struct {
		sc   ServerConn
		resp []byte
		err  error
	}
}

func (r *sequenceTransferRouter) Route(_ context.Context, _ string, _ clientInfo, filter func(string) bool) (*CNServer, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, cn := range r.targets {
		if filter != nil && filter(cn.addr) {
			continue
		}
		copyCN := *cn
		return &copyCN, nil
	}
	return nil, noCNServerErr
}

func (r *sequenceTransferRouter) RouteForTransfer(ctx context.Context, sid string, c clientInfo, _ transferSource, filter func(string) bool) (*CNServer, error) {
	return r.Route(ctx, sid, c, filter)
}

func (r *sequenceTransferRouter) SelectByConnID(uint32) (*CNServer, error) { return nil, nil }
func (r *sequenceTransferRouter) AllServers(string) ([]*CNServer, error)   { return nil, nil }

func (r *sequenceTransferRouter) Connect(cn *CNServer, _ *frontend.Packet, _ *tunnel) (ServerConn, []byte, error) {
	res := r.results[cn.addr]
	return res.sc, res.resp, res.err
}

type staticQueryCluster struct {
	testCluster
	services []metadata.CNService
}

func (c *staticQueryCluster) GetCNService(_ clusterservice.Selector, apply func(metadata.CNService) bool) {
	for _, svc := range c.services {
		if !apply(svc) {
			return
		}
	}
}

type staticRemoteAddr string

func (a staticRemoteAddr) Network() string { return "tcp" }
func (a staticRemoteAddr) String() string  { return string(a) }

type stubRemoteAddrConn struct {
	net.Conn
	addr net.Addr
}

func (c *stubRemoteAddrConn) RemoteAddr() net.Addr            { return c.addr }
func (c *stubRemoteAddrConn) SetReadDeadline(time.Time) error { return nil }
func (c *stubRemoteAddrConn) Close() error                    { return nil }

func TestMigrationHandshakeErrorsDoNotMigrateAndPreserveSource(t *testing.T) {
	t.Run("truncated ERR from alternate router stops login and transfer", func(t *testing.T) {
		for _, source := range []string{"", "src:6001"} {
			cc, cleanup := createNewClientConn(t)
			defer cleanup()
			client := cc.(*clientConn)
			qc := &recordingMigrationQueryClient{}
			client.queryClient = qc
			dst := &shortHandshakeServerConn{mockServerConn: newMockServerConn(nil)}
			client.router = &sequenceTransferRouter{
				targets: []*CNServer{{uuid: "cn-dst", addr: "dst:6001"}},
				results: map[string]struct {
					sc   ServerConn
					resp []byte
					err  error
				}{
					"dst:6001": {sc: dst, resp: makeMySQL41ErrPacket(2, moerr.ErrStreamClosed, "", "#HY")},
				},
			}
			got, err := client.connectToBackend(source)
			require.ErrorContains(t, err, "response from cn server is not correct")
			require.Nil(t, got)
			require.Equal(t, 1, dst.closeCount)
			require.Zero(t, qc.calls.Load())
		}
	})

	t.Run("destination returning 1045 aborts without calling migrate RPC", func(t *testing.T) {
		cc, cleanup := createNewClientConn(t)
		defer cleanup()
		client := cc.(*clientConn)
		qc := &recordingMigrationQueryClient{}
		client.queryClient = qc
		client.moCluster = &staticQueryCluster{
			services: []metadata.CNService{
				{ServiceID: "cn-src", SQLAddress: "src:6001", QueryAddress: "src:6002"},
				{ServiceID: "cn-dst", SQLAddress: "dst:6001", QueryAddress: "dst:6002"},
			},
		}
		dstSC := &shortHandshakeServerConn{mockServerConn: newMockServerConn(nil)}
		client.router = &sequenceTransferRouter{
			targets: []*CNServer{{uuid: "cn-dst", addr: "dst:6001"}},
			results: map[string]struct {
				sc   ServerConn
				resp []byte
				err  error
			}{
				"dst:6001": {
					sc:   dstSC,
					resp: makeMySQL41ErrPacket(2, moerr.ER_ACCESS_DENIED_ERROR, "28000", "Access denied"),
				},
			},
		}

		got, err := client.connectToBackend("src:6001")
		require.Error(t, err)
		require.Nil(t, got)
		require.Equal(t, 1, dstSC.closeCount, "failed destination server conn must be closed")
		require.Zero(t, qc.calls.Load(), "migrateConnContext must never run on non-OK handshake")
	})

	t.Run("destination returning 20503 retries healthy destination and migrates once", func(t *testing.T) {
		cc, cleanup := createNewClientConn(t)
		defer cleanup()
		client := cc.(*clientConn)
		qc := &recordingMigrationQueryClient{}
		client.queryClient = qc
		client.moCluster = &staticQueryCluster{
			services: []metadata.CNService{
				{ServiceID: "cn-src", SQLAddress: "src:6001", QueryAddress: "src:6002"},
				{ServiceID: "cn-bad", SQLAddress: "bad:6001", QueryAddress: "bad:6002"},
				{ServiceID: "cn-ok", SQLAddress: "ok:6001", QueryAddress: "ok:6002"},
			},
		}
		badSC := &shortHandshakeServerConn{mockServerConn: newMockServerConn(nil)}
		okSC := &shortHandshakeServerConn{mockServerConn: newMockServerConn(&stubRemoteAddrConn{addr: staticRemoteAddr("ok:6001")})}
		okSC.setCN(&CNServer{uuid: "cn-ok", addr: "ok:6001"})
		client.router = &sequenceTransferRouter{
			targets: []*CNServer{
				{uuid: "cn-bad", addr: "bad:6001"},
				{uuid: "cn-ok", addr: "ok:6001"},
			},
			results: map[string]struct {
				sc   ServerConn
				resp []byte
				err  error
			}{
				"bad:6001": {
					sc:   badSC,
					resp: makeMySQL41ErrPacket(2, moerr.ErrStreamClosed, "HY000", "rpc stream closed"),
				},
				"ok:6001": {
					sc:   okSC,
					resp: makeOKPacket(8),
				},
			},
		}

		got, err := client.connectToBackend("src:6001")
		require.NoError(t, err)
		require.Same(t, okSC, got)
		require.Equal(t, 1, badSC.closeCount)
		require.Equal(t, 0, okSC.closeCount)
		// MigrateConnFrom (src) + MigrateConnTo verify (ok) + MigrateConnTo apply (ok) = 3 RPCs, never targeting bad.
		require.EqualValues(t, 3, qc.calls.Load())
		require.Equal(t, []string{"src:6002", "ok:6002", "ok:6002"}, qc.addrs)
	})
}

type failingRouteAfterFirstRouter struct {
	mu       sync.Mutex
	calls    int
	firstCN  *CNServer
	firstErr error
	nextErr  error
}

func (r *failingRouteAfterFirstRouter) Route(_ context.Context, _ string, _ clientInfo, _ func(string) bool) (*CNServer, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls++
	if r.calls == 1 {
		copyCN := *r.firstCN
		return &copyCN, nil
	}
	return nil, r.nextErr
}

func (r *failingRouteAfterFirstRouter) SelectByConnID(uint32) (*CNServer, error) { return nil, nil }
func (r *failingRouteAfterFirstRouter) AllServers(string) ([]*CNServer, error)   { return nil, nil }
func (r *failingRouteAfterFirstRouter) Connect(_ *CNServer, _ *frontend.Packet, _ *tunnel) (ServerConn, []byte, error) {
	return nil, nil, r.firstErr
}

func TestPluginRejectionTerminalPacket(t *testing.T) {
	for _, tc := range []struct {
		name              string
		transientAttempts int32
	}{{"direct", 0}, {"after failover", 1}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Cleanup(leaktest.AfterTest(t))
			hc := &mockHAKeeperClient{}
			cn := startFakeHandshakeCN(t, "transient", func() []byte {
				return makeMySQL41ErrPacket(2, moerr.ErrStreamClosed, "HY000", "rpc stream closed")
			})
			registerTestCN(hc, "cn-a", cn.addr)
			const message = "IP not in whitelist"
			var calls atomic.Int32
			p := &mockPlugin{mockRecommendCNFn: func(context.Context, clientInfo) (*plugin.Recommendation, error) {
				if calls.Add(1) <= tc.transientAttempts {
					return &plugin.Recommendation{Action: plugin.Bypass}, nil
				}
				return &plugin.Recommendation{Action: plugin.Reject, Message: message}, nil
			}}
			_, sock := startHandshakeTestProxy(t, hc, newFakeClock(), 2, nil, p)
			out := runRawWireHandshake(t, sock, "t1:user1", false)
			require.EqualValues(t, tc.transientAttempts, cn.calls.Load())
			require.Equal(t, tc.transientAttempts+1, calls.Load())
			require.Equal(t, byte(2), out.seq)
			require.True(t, out.eofNext)
			require.Equal(t, byte(0xff), out.payload[0])
			require.EqualValues(t, moerr.ER_INTERNAL_ERROR, binary.LittleEndian.Uint16(out.payload[1:3]))
			require.Equal(t, "#HY000", string(out.payload[3:9]))
			require.Contains(t, string(out.payload[9:]), message)
		})
	}
}

func TestConnectToBackendMixedFailoverOutcomes(t *testing.T) {
	t.Run("20503 followed by plugin.Reject does not swallow rejection", func(t *testing.T) {
		cc, cleanup := createNewClientConn(t)
		defer cleanup()
		client := cc.(*clientConn)
		local, remote := net.Pipe()
		t.Cleanup(func() {
			_ = local.Close()
			_ = remote.Close()
		})
		client.mysqlProto.UseConn(local)

		unavailableInfo := classifyBackendHandshake(makeMySQL41ErrPacket(2, moerr.ErrStreamClosed, "HY000", "rpc stream closed"))
		rejectErr := withCode(moerr.NewInfoNoCtx("tenant blocked by plugin"), codeAuthFailed)
		client.router = &failingRouteAfterFirstRouter{
			firstCN:  &CNServer{uuid: "cn-a", addr: "a:6001"},
			firstErr: newBackendUnavailableConnectErr(&CNServer{uuid: "cn-a", addr: "a:6001"}, unavailableInfo),
			nextErr:  rejectErr,
		}

		got, err := client.connectToBackendContext(t.Context(), transferSource{})
		require.Nil(t, got)
		require.ErrorIs(t, err, rejectErr)
		require.Equal(t, codeAuthFailed, getErrorCode(err))
		require.False(t, isClientNotified(err), "plugin rejection must remain unhandled so handler emits it once")
	})

	t.Run("20503 on CN-A followed by allCNServersBusyErr emits CN-A 20503 once", func(t *testing.T) {
		cc, cleanup := createNewClientConn(t)
		defer cleanup()
		client := cc.(*clientConn)
		local, remote := net.Pipe()
		t.Cleanup(func() {
			_ = local.Close()
			_ = remote.Close()
		})
		client.mysqlProto.UseConn(local)

		unavailableInfo := classifyBackendHandshake(makeMySQL41ErrPacket(2, moerr.ErrStreamClosed, "HY000", "rpc stream closed"))
		client.router = &failingRouteAfterFirstRouter{
			firstCN:  &CNServer{uuid: "cn-a", addr: "a:6001"},
			firstErr: newBackendUnavailableConnectErr(&CNServer{uuid: "cn-a", addr: "a:6001"}, unavailableInfo),
			nextErr:  allCNServersBusyErr,
		}

		readDone := make(chan []byte, 1)
		go func() {
			_, payload, err := readRawMySQLPacket(remote)
			if err == nil {
				readDone <- payload
			} else {
				readDone <- nil
			}
		}()

		got, err := client.connectToBackendContext(t.Context(), transferSource{})
		require.Nil(t, got)
		require.Error(t, err)
		require.True(t, isClientNotified(err))
		require.Equal(t, codeServerUnavailable, getErrorCode(err))
		payload := <-readDone
		require.NotEmpty(t, payload)
		require.Equal(t, byte(0xFF), payload[0])
		require.Equal(t, moerr.ErrStreamClosed, binary.LittleEndian.Uint16(payload[1:3]))
	})
}

func TestHalfOpenProbeReleaseOnEarlyCancelAndParentCancel(t *testing.T) {
	t.Run("early cancel or closed handshakePack releases reserved half-open probe", func(t *testing.T) {
		t.Cleanup(leaktest.AfterTest(t))
		clock := newFakeClock()
		hc := &mockHAKeeperClient{}
		registerTestCN(hc, "cn-a", "127.0.0.1:6001")

		srv, _ := startHandshakeTestProxy(t, hc, clock, 1, nil)
		ru := srv.handler.router.(*router)

		// Trip cn-a and advance past cooldown so next Route admits a half-open probe.
		ru.health.fail("cn-a")
		clock.advance(5 * time.Second)

		cc, cleanup := createNewClientConn(t)
		defer cleanup()
		client := cc.(*clientConn)
		client.clientInfo.Tenant = "t1"
		client.router = ru
		// Close handshakePack so connectWithHandshakePack fails BEFORE router.connect runs.
		require.NoError(t, client.Close())

		got, err := client.connectToBackendContext(t.Context(), transferSource{})
		require.Nil(t, got)
		require.Error(t, err)
		require.False(t, ru.health.breakers["cn-a"].probeInFlight,
			"early failure before router.connect must release the half-open probe slot")

		// Immediately verify another probe can be admitted without advancing clock.
		probe, allBusy := ru.health.pick([]*CNServer{{uuid: "cn-a", addr: "127.0.0.1:6001"}})
		require.False(t, allBusy)
		require.Len(t, probe, 1)
		ru.health.releaseProbe(probe[0])

		// Also verify pluginRouter delegates releaseRouteProbe to the underlying router.
		pr := newPluginRouter("", ru, &mockPlugin{mockRecommendCNFn: func(context.Context, clientInfo) (*plugin.Recommendation, error) {
			return &plugin.Recommendation{Action: plugin.Bypass}, nil
		}})
		cc2, cleanup2 := createNewClientConn(t)
		defer cleanup2()
		client2 := cc2.(*clientConn)
		client2.clientInfo.Tenant = "t1"
		client2.router = pr
		require.NoError(t, client2.Close())
		got, err = client2.connectToBackendContext(t.Context(), transferSource{})
		require.Nil(t, got)
		require.Error(t, err)
		require.False(t, ru.health.breakers["cn-a"].probeInFlight,
			"pluginRouter must also release half-open probe on early failure")
	})

	t.Run("parent context cancel during handshake releases probe without tripping CN", func(t *testing.T) {
		t.Cleanup(leaktest.AfterTest(t))
		clock := newFakeClock()
		hc := &mockHAKeeperClient{}

		entered := make(chan struct{})
		release := make(chan struct{})
		var enteredOnce sync.Once
		cnA := startFakeHandshakeCN(t, "cancel-a", func() []byte {
			enteredOnce.Do(func() { close(entered) })
			<-release
			return makeOKPacket(8)
		})
		t.Cleanup(func() { close(release) })
		registerTestCN(hc, "cn-a", cnA.addr)

		srv, _ := startHandshakeTestProxy(t, hc, clock, 1, nil)
		ru := srv.handler.router.(*router)

		// Trip cn-a once, then advance past cooldown so we test half-open probe cancel.
		ru.health.fail("cn-a")
		origFailures := ru.health.breakers["cn-a"].consecutiveFailures
		origOpenUntil := ru.health.breakers["cn-a"].openUntil
		clock.advance(5 * time.Second)

		cn, err := ru.Route(t.Context(), "", clientInfo{labelInfo: labelInfo{Tenant: "t1"}}, nil)
		require.NoError(t, err)
		require.True(t, ru.health.breakers["cn-a"].probeInFlight)
		cn.salt = testSlat
		cn.connID = 77

		reqCtx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() {
			_, _, connectErr := ru.ConnectRouteSelectedContext(
				reqCtx,
				cn,
				&frontend.Packet{SequenceID: 1, Payload: buildClientHandshakeResponse41("t1:user1", false)},
				newTunnel(t.Context(), srv.handler.logger, nil),
			)
			done <- connectErr
		}()

		<-entered
		cancel()
		require.Error(t, <-done)
		require.False(t, ru.health.breakers["cn-a"].probeInFlight,
			"parent cancel during handshake must release probe slot")
		require.Equal(t, origFailures, ru.health.breakers["cn-a"].consecutiveFailures,
			"parent cancel must not increment failure count")
		require.Equal(t, origOpenUntil, ru.health.breakers["cn-a"].openUntil,
			"parent cancel must not extend cooldown")
	})
}

func TestRouteForTransferRespectsHealthBreakerWithoutConsumingProbe(t *testing.T) {
	t.Cleanup(leaktest.AfterTest(t))
	clock := newFakeClock()
	hc := &mockHAKeeperClient{}
	registerTestCN(hc, "cn-src", "10.0.0.1:6001")
	registerTestCN(hc, "cn-bad", "10.0.0.2:6001")
	registerTestCN(hc, "cn-good", "10.0.0.3:6001")

	srv, _ := startHandshakeTestProxy(t, hc, clock, 1, nil)
	ru := srv.handler.router.(*router)

	ci := clientInfo{labelInfo: labelInfo{Tenant: "t1"}}
	hash, err := ci.getHash()
	require.NoError(t, err)
	ci.hash = hash

	// Give cn-good an active tunnel so selectOne would normally pick cn-bad (0 tunnels).
	dummyTun := newTunnel(t.Context(), srv.handler.logger, nil)
	ru.rebalancer.connManager.connect(&CNServer{uuid: "cn-good", addr: "10.0.0.3:6001", hash: hash}, dummyTun)
	defer ru.rebalancer.connManager.disconnect(&CNServer{uuid: "cn-good", addr: "10.0.0.3:6001", hash: hash}, dummyTun)

	// Trip cn-bad: RouteForTransfer must skip cn-bad and select cn-good.
	ru.health.fail("cn-bad")
	src := transferSource{
		addr: "10.0.0.1:6001",
		cn:   &CNServer{uuid: "cn-src", addr: "10.0.0.1:6001"},
		typ:  transferByRebalance,
	}
	dst, err := ru.RouteForTransfer(t.Context(), "", ci, src, nil)
	require.NoError(t, err)
	require.Equal(t, "cn-good", dst.uuid)
	require.False(t, ru.health.breakers["cn-bad"].probeInFlight)

	// Even after cn-bad's cooldown expires, RouteForTransfer must NOT consume a
	// half-open probe slot (uses canRouteWithoutProbe).
	clock.advance(5 * time.Second)
	dst, err = ru.RouteForTransfer(t.Context(), "", ci, src, nil)
	require.NoError(t, err)
	require.Equal(t, "cn-good", dst.uuid)
	require.False(t, ru.health.breakers["cn-bad"].probeInFlight)

	// When all non-source candidates are tripped, RouteForTransfer returns allCNServersBusyErr.
	ru.health.fail("cn-good")
	dst, err = ru.RouteForTransfer(t.Context(), "", ci, src, nil)
	require.Nil(t, dst)
	require.ErrorIs(t, err, allCNServersBusyErr)
	require.False(t, ru.health.breakers["cn-bad"].probeInFlight)
	require.False(t, ru.health.breakers["cn-good"].probeInFlight)
}

func TestConnAndExecAndUpgradeForwardBackendHandshakeErr(t *testing.T) {
	cases := []struct {
		name      string
		err       error
		wantCode  uint16
		wantState string
		wantMsg   string
	}{
		{
			name: "rejected 1045",
			err: newBackendRejectedErr(
				&CNServer{uuid: "cn-a", addr: "a:6001"},
				classifyBackendHandshake(makeMySQL41ErrPacket(2, moerr.ER_ACCESS_DENIED_ERROR, "28000", "Access denied for user root")),
			),
			wantCode:  moerr.ER_ACCESS_DENIED_ERROR,
			wantState: "28000",
			wantMsg:   "Access denied for user root",
		},
		{
			name: "unavailable 20503 mentioning suspended",
			err: newBackendUnavailableConnectErr(
				&CNServer{uuid: "cn-a", addr: "a:6001"},
				classifyBackendHandshake(makeMySQL41ErrPacket(2, moerr.ErrStreamClosed, "HY000", "rpc stream suspended during reconnect")),
			),
			wantCode:  moerr.ErrStreamClosed,
			wantState: "HY000",
			wantMsg:   "rpc stream suspended during reconnect",
		},
	}

	for _, tc := range cases {
		t.Run("connAndExec/"+tc.name, func(t *testing.T) {
			cc, cleanup := createNewClientConn(t)
			defer cleanup()
			client := cc.(*clientConn)
			client.router = &failingRouteAfterFirstRouter{
				firstCN:  &CNServer{uuid: "cn-a", addr: "a:6001"},
				firstErr: tc.err,
			}

			resp := make(chan []byte, 1)
			err := client.connAndExec(t.Context(), &CNServer{uuid: "cn-a", addr: "a:6001"}, "kill query 1", resp, protocolMemoryCritical)
			require.Error(t, err)
			raw := <-resp
			require.Equal(t, byte(1), raw[3], "event response must carry seq=1")
			parsed := classifyBackendHandshake(raw)
			require.Equal(t, tc.wantCode, parsed.errCode)
			require.Equal(t, tc.wantState, parsed.sqlState)
			require.Equal(t, tc.wantMsg, parsed.message)
		})

		t.Run("handleUpgradeEvent/"+tc.name, func(t *testing.T) {
			cc, cleanup := createNewClientConn(t)
			defer cleanup()
			client := cc.(*clientConn)
			client.clientInfo.Tenant = "sys"
			client.router = &staticAllServersErrorRouter{
				servers: []*CNServer{{uuid: "cn-a", addr: "a:6001"}},
				err:     tc.err,
			}

			resp := make(chan []byte, 1)
			ev := &upgradeEvent{stmt: "upgrade account all"}
			ev.baseEvent = baseEvent{typ: TypeUpgrade, waitC: make(chan struct{}, 1)}
			err := client.handleUpgradeEvent(t.Context(), ev, resp)
			require.Error(t, err)
			raw := <-resp
			require.Equal(t, byte(1), raw[3], "upgrade response must carry seq=1")
			parsed := classifyBackendHandshake(raw)
			require.Equal(t, tc.wantCode, parsed.errCode)
			require.Equal(t, tc.wantState, parsed.sqlState)
			require.Equal(t, tc.wantMsg, parsed.message)
		})
	}
}

type staticAllServersErrorRouter struct {
	servers []*CNServer
	err     error
}

func (r *staticAllServersErrorRouter) Route(_ context.Context, _ string, _ clientInfo, _ func(string) bool) (*CNServer, error) {
	return nil, noCNServerErr
}
func (r *staticAllServersErrorRouter) SelectByConnID(uint32) (*CNServer, error) { return nil, nil }
func (r *staticAllServersErrorRouter) AllServers(string) ([]*CNServer, error)   { return r.servers, nil }
func (r *staticAllServersErrorRouter) Connect(_ *CNServer, _ *frontend.Packet, _ *tunnel) (ServerConn, []byte, error) {
	return nil, nil, r.err
}
