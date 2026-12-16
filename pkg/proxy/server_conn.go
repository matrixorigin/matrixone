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
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	pb "github.com/matrixorigin/matrixone/pkg/pb/proxy"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
)

// serverBaseConnID is the base connection ID for server.
var serverBaseConnID uint32 = 1000

var eventProxyBackendDialFailed = logutil.Event{
	Name:    "proxy.backend.dial-failed",
	Message: "failed to connect to backend CN",
}

// ServerConn is the connection to the backend server.
type ServerConn interface {
	// ConnID returns connection ID of the backend CN server.
	ConnID() uint32
	// RawConn return the raw connection.
	RawConn() net.Conn
	// HandleHandshake handles the handshake communication with CN server.
	// handshakeResp is a auth packet received from client.
	HandleHandshake(handshakeResp *frontend.Packet, timeout time.Duration) (*frontend.Packet, error)
	// ExecStmt executes a simple statement, it sends a query to backend server.
	// After it finished, server connection should be closed immediately because
	// it is a temp connection.
	// The first return value indicates that if the execution result is OK.
	// NB: the stmt can only be simple stmt, which returns OK or Err only.
	ExecStmt(stmt internalStmt, resp chan<- []byte) (bool, error)
	// GetCNServer returns the cn server instance of the server connection.
	GetCNServer() *CNServer
	// SetConnResponse stores the connection-ID OK payload from cache checkout.
	SetConnResponse(r []byte)
	// GetConnResponse returns that payload for framing as the client's login OK.
	GetConnResponse() []byte
	// CreateTime return the creation time of the server connection.
	CreateTime() time.Time
	// Quit sends quit command to cn server and disconnect from connection manager
	// and close the TCP connection.
	Quit() error
	// Close disconnect with connection manager.
	Close() error
}

// serverConn is the connection between proxy and CN server.
type serverConn struct {
	// cnServer is the backend CN server.
	cnServer *CNServer
	// conn is the raw TCP connection between proxy and server.
	conn net.Conn
	// connID is the proxy connection ID, which is not useful in most case.
	connID uint32
	// mysqlProto is used to build handshake info.
	mysqlProto *frontend.MysqlProtocolImpl
	// manager is set when the router registers this backend, before publishing it.
	manager *connManager
	// tunnelOwner linearizes terminal Close with cache-generation rebinding.
	// The backend may outlive its originating tunnel while cached, but it must
	// have exactly one manager/tunnel owner at every instant.
	tunnelOwner struct {
		sync.Mutex
		tun    *tunnel
		closed bool
	}
	// capability is the negotiated backend mask, fixed at authentication.
	capability uint32
	// checkoutMu keeps Close from freeing IOSession buffers during checkout.
	checkoutMu sync.Mutex
	// connResp is the OK payload validated during the current cache checkout.
	connResp []byte
	// createTime is the creation time of this connection.
	createTime time.Time
	// closeOnce only close the connection once.
	closeOnce sync.Once
	// diagnosticLogger is shared by all connections owned by one proxy so
	// failures for the same CN and stage are aggregated.
	diagnosticLogger *logutil.RateLimitedLogger
	// handshakeTracker is embedded so a handshake does not allocate diagnostic
	// state in addition to its existing worker and result channel.
	handshakeTracker backendHandshakeTracker
}

var _ ServerConn = (*serverConn)(nil)

type contextStmtExecutor interface {
	ExecStmtContext(
		ctx context.Context,
		stmt internalStmt,
		resp chan<- []byte,
	) (bool, error)
}

func execStmtWithContext(
	ctx context.Context,
	sc ServerConn,
	stmt internalStmt,
	resp chan<- []byte,
) (bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if cause := operationContextCause(ctx); cause != nil {
		return false, cause
	}
	if contextual, ok := sc.(contextStmtExecutor); ok {
		return contextual.ExecStmtContext(ctx, stmt, resp)
	}
	return sc.ExecStmt(stmt, resp)
}

const (
	// Proxy only needs a small retained buffer for normal MySQL packets.
	// Larger packets use frontend.Conn's dynamic path and are released after use.
	proxyIOSessionBufferSize = 16 * 1024
	// A backend connection is used only for authentication and bounded Proxy
	// control statements before the raw tunnel owns it. It must not accept the
	// general 16 MiB MySQL payload maximum: doing so lets one CN response create
	// an unaccounted, connection-lifetime buffer in the Proxy.
	proxyBackendPacketLimit = 64 * 1024
	// A successful authentication response is retained for connection-cache
	// reuse. Normal OK packets are tiny; cap this distinct lifetime class so a
	// CN cannot turn the transient packet allowance into steady memory.
	proxyBackendAuthResponseLimit     = 1024
	proxyBackendRetainedResponseLimit = proxyBackendAuthResponseLimit + frontend.PacketHeaderLength
	// CN waits 200ms for the ExtraInfo preface before falling back to a direct
	// MySQL handshake. Surface writes that consume a meaningful part of that
	// budget without logging every successful backend connection.
	slowBackendExtraInfoWriteThreshold = 100 * time.Millisecond
)

type backendHandshakeStage uint32

const (
	backendHandshakeStageReadInitial backendHandshakeStage = iota + 1
	backendHandshakeStageWriteAuth
	backendHandshakeStageReadAuthResponse
)

const backendHandshakeTimestampMask = uint64(1<<56 - 1)

type backendHandshakeTracker struct {
	// The high byte stores the stage and the low 56 bits store Unix
	// microseconds. One atomic value gives diagnostics a consistent snapshot
	// without allocating a state object for each successful stage transition.
	state atomic.Uint64
}

func (t *backendHandshakeTracker) enter(stage backendHandshakeStage) {
	startedAt := uint64(time.Now().UnixMicro()) & backendHandshakeTimestampMask
	t.state.Store(uint64(stage)<<56 | startedAt)
}

func (t *backendHandshakeTracker) snapshot() (backendHandshakeStage, time.Duration) {
	state := t.state.Load()
	stage := backendHandshakeStage(state >> 56)
	startedAt := state & backendHandshakeTimestampMask
	if stage == 0 || startedAt == 0 {
		return stage, 0
	}
	now := uint64(time.Now().UnixMicro()) & backendHandshakeTimestampMask
	if now < startedAt {
		return stage, 0
	}
	return stage, time.Duration(now-startedAt) * time.Microsecond
}

func (s backendHandshakeStage) String() string {
	switch s {
	case backendHandshakeStageReadInitial:
		return "read-initial-handshake"
	case backendHandshakeStageWriteAuth:
		return "write-auth-request"
	case backendHandshakeStageReadAuthResponse:
		return "read-auth-response"
	default:
		return "unknown"
	}
}

type backendHandshakeResult struct {
	resp *frontend.Packet
	err  error
}

const (
	backendDiagnosticHandshakeTimeout  = "handshake-timeout"
	backendDiagnosticHandshakeCanceled = "handshake-canceled"
	backendDiagnosticHandshakeFailure  = "handshake-failure"
	backendDiagnosticExtraInfoFailure  = "extra-info-write-failure"
	backendDiagnosticExtraInfoSlow     = "extra-info-write-slow"
	backendDiagnosticExtraInfoStage    = "write-extra-info"
)

// newServerConn creates a connection to CN server.
func newServerConn(
	cn *CNServer,
	r *rebalancer,
	timeout time.Duration,
	allocators ...frontend.Allocator,
) (*serverConn, error) {
	return newServerConnContext(
		context.Background(), cn, r, timeout, allocators...,
	)
}

func newServerConnContext(
	ctx context.Context,
	cn *CNServer,
	r *rebalancer,
	timeout time.Duration,
	allocators ...frontend.Allocator,
) (*serverConn, error) {
	var logger *zap.Logger
	var diagnosticLogger *logutil.RateLimitedLogger
	if r != nil && r.logger != nil {
		logger = r.logger.RawLogger()
	}
	if r != nil {
		diagnosticLogger = r.diagnosticLogger
	}
	if diagnosticLogger == nil {
		diagnosticLogger = logutil.NewRateLimitedLogger(logutil.Adjust(logger))
	}
	c, err := cn.connectContext(ctx, diagnosticLogger, timeout)
	if err != nil {
		return nil, err
	}
	owned := true
	defer func() {
		if owned {
			_ = c.Close()
		}
	}()
	s := &serverConn{
		cnServer:         cn,
		conn:             c,
		connID:           nextServerConnID(),
		createTime:       time.Now(),
		diagnosticLogger: diagnosticLogger,
	}
	fp := config.FrontendParameters{}
	fp.SetDefaultValues()
	pu := config.NewParameterUnit(&fp, nil, nil, nil)
	frontend.InitServerLevelVars(cn.uuid)
	var allocator frontend.Allocator
	if len(allocators) > 0 {
		allocator = allocators[0]
	}
	if allocator == nil {
		allocator = frontend.NewSessionAllocator(pu)
	}
	ios, err := frontend.NewIOSessionWithOptions(
		c,
		pu,
		cn.uuid,
		frontend.WithIOSessionBufferSize(proxyIOSessionBufferSize),
		frontend.WithIOSessionAllowedPacketSize(proxyBackendPacketLimit),
		frontend.WithIOSessionAllocator(allocator),
	)
	if err != nil {
		return nil, err
	}
	s.mysqlProto = frontend.NewMysqlClientProtocol(cn.uuid, s.connID, ios, 0, &fp)
	owned = false
	return s, nil
}

// register records manager ownership after the handshake and before publication.
func (s *serverConn) register(manager *connManager, tun *tunnel) {
	manager.connect(s.cnServer, tun)
	s.manager = manager
	s.tunnelOwner.tun = tun
}

// wrappedConn wraps the connection to disconnect from connection manager.
type wrappedConn struct {
	net.Conn
	sync.Once
	closeFn func()
}

// Close closes the wrapped connection, which calls closeFn to disconnect
// from the connection manager.
func (w *wrappedConn) Close() error {
	if w != nil && w.closeFn != nil {
		w.Once.Do(w.closeFn)
	}
	return w.Conn.Close()
}

// ConnID implements the ServerConn interface.
func (s *serverConn) ConnID() uint32 {
	return s.connID
}

// RawConn implements the ServerConn interface.
func (s *serverConn) RawConn() net.Conn {
	if s != nil && s.conn != nil {
		if s.manager != nil {
			return &wrappedConn{
				Conn: s.conn,
				closeFn: func() {
					s.closeTunnelOwnership()
				},
			}
		}
		return s.conn
	}
	return nil
}

// clearServerConnReadDeadline removes the frontend IOSession's phase timeout
// before a backend connection enters the long-lived tunnel. IOSession applies
// SessionTimeout before every protocol read, so a control statement executed
// after the handshake can re-arm the deadline that HandleHandshake cleared.
// Test-only ServerConn implementations may not expose a raw transport; those
// connections do not own a socket deadline and are treated as already clear.
func clearServerConnReadDeadline(sc ServerConn) error {
	if sc == nil {
		return nil
	}
	raw := sc.RawConn()
	if raw == nil {
		return nil
	}
	return raw.SetReadDeadline(time.Time{})
}

type cacheReuseServerConn interface {
	waitCacheReuseReady(context.Context) error
	rebindTunnel(*tunnel) bool
}

var _ cacheReuseServerConn = (*serverConn)(nil)

func waitServerConnCacheReuseReady(ctx context.Context, sc ServerConn) error {
	if reusable, ok := sc.(cacheReuseServerConn); ok {
		return reusable.waitCacheReuseReady(ctx)
	}
	return nil
}

func rebindServerConnTunnel(sc ServerConn, next *tunnel) bool {
	if reusable, ok := sc.(cacheReuseServerConn); ok {
		return reusable.rebindTunnel(next)
	}
	// Test and extension implementations without manager ownership retain their
	// existing behavior. Production serverConn and its memory wrapper implement
	// the complete cache-reuse contract.
	return true
}

func (s *serverConn) waitCacheReuseReady(ctx context.Context) error {
	if s == nil {
		return errPipeClosed
	}
	s.tunnelOwner.Lock()
	if s.tunnelOwner.closed {
		s.tunnelOwner.Unlock()
		return errPipeClosed
	}
	origin := s.tunnelOwner.tun
	s.tunnelOwner.Unlock()
	if err := origin.waitCacheReuseReady(ctx); err != nil {
		return err
	}
	// Close may have won while the caller waited. Do not let a terminal backend
	// enter authentication or become visible to a new tunnel generation.
	s.tunnelOwner.Lock()
	defer s.tunnelOwner.Unlock()
	if s.tunnelOwner.closed || s.tunnelOwner.tun != origin {
		return errPipeClosed
	}
	return nil
}

func (s *serverConn) rebindTunnel(next *tunnel) bool {
	if s == nil {
		return false
	}
	s.tunnelOwner.Lock()
	defer s.tunnelOwner.Unlock()
	if s.tunnelOwner.closed {
		return false
	}
	old := s.tunnelOwner.tun
	if old == next {
		return true
	}
	if s.manager != nil {
		s.manager.rebind(s.cnServer, old, next)
	}
	s.tunnelOwner.tun = next
	return true
}

func (s *serverConn) closeTunnelOwnership() {
	if s == nil {
		return
	}
	s.tunnelOwner.Lock()
	defer s.tunnelOwner.Unlock()
	if s.tunnelOwner.closed {
		return
	}
	s.tunnelOwner.closed = true
	if s.manager != nil {
		s.manager.disconnect(s.cnServer, s.tunnelOwner.tun)
	}
	s.tunnelOwner.tun = nil
}

// HandleHandshake implements the ServerConn interface.
func (s *serverConn) HandleHandshake(
	handshakeResp *frontend.Packet, timeout time.Duration,
) (*frontend.Packet, error) {
	return s.HandleHandshakeContext(context.Background(), handshakeResp, timeout)
}

func (s *serverConn) HandleHandshakeContext(
	parent context.Context,
	handshakeResp *frontend.Packet,
	timeout time.Duration,
) (*frontend.Packet, error) {
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithTimeoutCause(parent, timeout, moerr.CauseHandleHandshake)
	defer cancel()
	if s == nil || s.conn == nil {
		return nil, moerr.NewInternalErrorNoCtx("backend connection is unavailable")
	}
	raw := s.conn
	if raw == nil {
		return nil, moerr.NewInternalErrorNoCtx("backend connection is unavailable")
	}
	if cause := operationContextCause(ctx); cause != nil {
		_ = raw.Close()
		return nil, newTimeoutConnectErr(cause)
	}
	joinInterrupt := interruptConnectionOnDone(ctx, raw)
	defer joinInterrupt()

	tracker := &s.handshakeTracker
	// Buffered so a worker that finishes after the caller has timed out can
	// still publish its result and exit, rather than blocking forever on send.
	resultC := make(chan backendHandshakeResult, 1)
	tracker.enter(backendHandshakeStageReadInitial)
	go func() {
		// Step 1, read initial handshake from CN server.
		if err := s.readInitialHandshake(); err != nil {
			resultC <- backendHandshakeResult{err: err}
			return
		}
		// Step 2, write the handshake response to CN server, which is
		// received from client earlier.
		tracker.enter(backendHandshakeStageWriteAuth)
		resp, err := s.writeHandshakeResp(handshakeResp, tracker)
		resultC <- backendHandshakeResult{resp: resp, err: err}
	}()

	resp, err := s.awaitBackendHandshake(ctx, raw, resultC, joinInterrupt, tracker, timeout)
	if err != nil {
		return nil, err
	}
	// The backend handshake uses the frontend IO session, whose reads apply
	// SessionTimeout as an absolute socket deadline. The connection is handed
	// to the long-lived tunnel after this method returns, so that phase deadline
	// must not survive into normal proxy traffic.
	if err := raw.SetReadDeadline(time.Time{}); err != nil {
		return nil, err
	}
	return resp, nil
}

func (s *serverConn) awaitBackendHandshake(
	ctx context.Context,
	raw net.Conn,
	resultC <-chan backendHandshakeResult,
	joinInterrupt func(),
	tracker *backendHandshakeTracker,
	timeout time.Duration,
) (*frontend.Packet, error) {
	var ret backendHandshakeResult
	select {
	case ret = <-resultC:
	case <-ctx.Done():
		// A caller may release or reuse handshakeResp as soon as this method
		// returns. Close only the transport first, then join the worker before
		// returning; calling s.Close here would free mysqlProto buffers while
		// the worker may still be using them. net.Conn.Close unblocks both the
		// goetty read and frontend write paths.
		_ = raw.Close()
		ret = <-resultC
	}

	// Join cancellation before accepting any result. The context and worker can
	// become ready together; classifying and logging after the select makes the
	// diagnostic independent of which ready branch the runtime selected.
	joinInterrupt()
	if cause := operationContextCause(ctx); cause != nil {
		_ = raw.Close()
		err := newTimeoutConnectErr(errors.Join(ret.err, cause))
		event := backendDiagnosticHandshakeTimeout
		message := "backend handshake timeout"
		if errors.Is(ctx.Err(), context.Canceled) {
			event = backendDiagnosticHandshakeCanceled
			message = "backend handshake canceled"
		}
		s.logBackendHandshakeEvent(
			event,
			message,
			tracker,
			true,
			zap.Duration("timeout", timeout),
			zap.Error(err),
		)
		return nil, err
	}
	if ret.err != nil {
		s.logBackendHandshakeEvent(
			backendDiagnosticHandshakeFailure,
			"backend handshake failed",
			tracker,
			false,
			zap.Error(ret.err),
		)
	}
	return ret.resp, ret.err
}

func (s *serverConn) logBackendHandshakeEvent(
	event string,
	message string,
	tracker *backendHandshakeTracker,
	errorLevel bool,
	extraFields ...zap.Field,
) {
	if s == nil {
		return
	}
	stage, stageDuration := tracker.snapshot()
	stageName := stage.String()
	cn := ""
	connID := s.connID
	if s.cnServer != nil {
		cn = s.cnServer.addr
		// The handshake can fail before the greeting sets s.connID.
		connID = s.cnServer.connID
	}
	fields := []zap.Field{
		zap.String("cn", cn),
		zap.Uint32("connection_id", connID),
		zap.String("stage", stageName),
		zap.Duration("stage_duration", stageDuration),
	}
	if s.conn != nil {
		if local := s.conn.LocalAddr(); local != nil {
			fields = append(fields, zap.String("local", local.String()))
		}
		if remote := s.conn.RemoteAddr(); remote != nil {
			fields = append(fields, zap.String("remote", remote.String()))
		}
	}
	fields = append(fields, extraFields...)
	v2.ProxyBackendHandshakeEventCounter.WithLabelValues(event, stageName).Inc()
	logger := s.diagnosticLogger
	if logger == nil {
		logger = logutil.NewRateLimitedLogger(logutil.GetGlobalLogger())
	}
	key := backendDiagnosticLogKey(cn, event, stageName)
	if errorLevel {
		logger.Error(key, message, fields...)
	} else {
		logger.Warn(key, message, fields...)
	}
}

func backendDiagnosticLogKey(cn string, event string, stage string) string {
	return fmt.Sprintf("%s\x00%s\x00%s", cn, event, stage)
}

func operationContextCause(ctx context.Context) error {
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}

// interruptConnectionOnDone makes cancellation a terminal event for a
// phase-owned transport. Client and backend handshake connections are
// sacrificial until their phase succeeds, so closing is both the strongest I/O
// interrupt and avoids a wrapper or deadline check in the steady tunnel hot
// path. The returned join function prevents a late cancellation callback from
// closing a connection after ownership has been handed off.
func interruptConnectionOnDone(ctx context.Context, conn net.Conn) func() {
	if ctx == nil || conn == nil {
		return func() {}
	}
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		_ = conn.Close()
		close(done)
	})
	var once sync.Once
	return func() {
		once.Do(func() {
			if !stop() {
				<-done
			}
		})
	}
}

// ExecStmt implements the ServerConn interface.
func (s *serverConn) ExecStmt(stmt internalStmt, resp chan<- []byte) (bool, error) {
	req := make([]byte, 1, len(stmt.s)+1)
	req[0] = byte(stmt.cmdType)
	req = append(req, []byte(stmt.s)...)
	if stmt.cmdType == MySQLCmd(frontend.COM_PING) {
		_, err := s.execCacheControl(req, true)
		return err == nil, err
	}
	s.mysqlProto.SetSequenceID(0)
	if err := s.mysqlProto.WritePacket(req); err != nil {
		return false, err
	}
	execOK := true
	for {
		// readPacket makes sure return value is a whole MySQL packet.
		res, err := s.readPacket()
		if err != nil {
			return false, err
		}
		if stmt.captureLoginOK {
			// Both checkout controls return a single protocol-4.1 OK.
			// An active transaction or unread result cannot cross a checkout.
			p := res.Payload
			if res.SequenceID != 1 || len(p) < 7 || p[0] != 0 || p[1] != 0 || p[2] != 0 ||
				binary.LittleEndian.Uint16(p[3:5])&frontend.SERVER_MORE_RESULTS_EXISTS != 0 ||
				(stmt.cmdType != cmdInitDB && binary.LittleEndian.Uint16(p[3:5])&frontend.SERVER_STATUS_IN_TRANS != 0) ||
				s.mysqlProto.GetTcpConnection().HasBufferedReadData() {
				return false, nil
			}
			s.SetConnResponse(append([]byte(nil), p...))
			return true, nil
		}
		bs := packetToBytes(res)
		if resp != nil {
			sendResp(bs, resp)
		}
		if isEOFPacket(bs) || isOKPacket(bs) {
			break
		}
		if isErrPacket(bs) {
			execOK = false
			break
		}
	}
	return execOK, nil
}

func (s *serverConn) ExecStmtContext(
	ctx context.Context,
	stmt internalStmt,
	resp chan<- []byte,
) (bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if s == nil || s.conn == nil {
		return false, moerr.NewInternalErrorNoCtx("backend connection is unavailable")
	}
	raw := s.conn
	if raw == nil {
		return false, moerr.NewInternalErrorNoCtx("backend connection is unavailable")
	}
	if cause := operationContextCause(ctx); cause != nil {
		_ = raw.Close()
		return false, cause
	}
	joinInterrupt := interruptConnectionOnDone(ctx, raw)
	ok, err := s.ExecStmt(stmt, resp)
	joinInterrupt()
	if cause := operationContextCause(ctx); cause != nil {
		_ = raw.Close()
		return false, errors.Join(err, cause)
	}
	return ok, err
}

type cacheCheckoutServerConn interface {
	checkout(context.Context, uint32) ([]byte, error)
}

func checkoutCachedConnection(ctx context.Context, sc ServerConn, connID uint32) ([]byte, error) {
	if reusable, ok := sc.(cacheCheckoutServerConn); ok {
		return reusable.checkout(ctx, connID)
	}
	return nil, nil
}

// cacheProfile distinguishes negotiated protocol shapes from ServerConn
// implementations without capability information.
type cacheProfile struct {
	login      cacheLoginIdentity
	shape      uint32
	negotiated bool
}

type cacheProfileServerConn interface {
	cacheProfile() cacheProfile
	cacheClosed() bool
}

func serverConnCacheProfile(sc ServerConn) cacheProfile {
	if profiled, ok := sc.(cacheProfileServerConn); ok {
		return profiled.cacheProfile()
	}
	return cacheProfile{}
}

func serverConnCacheClosed(sc ServerConn) bool {
	if profiled, ok := sc.(cacheProfileServerConn); ok {
		return profiled.cacheClosed()
	}
	return false
}

func cacheProtocolShape(capability uint32) uint32 {
	if capability&frontend.CLIENT_PROTOCOL_41 != 0 {
		// Protocol 4.1 carries status and warnings regardless of CLIENT_TRANSACTIONS.
		capability &^= frontend.CLIENT_TRANSACTIONS
	}
	return capability & (frontend.CLIENT_PROTOCOL_41 | frontend.CLIENT_TRANSACTIONS |
		frontend.CLIENT_SESSION_TRACK | frontend.CLIENT_DEPRECATE_EOF)
}

func (s *serverConn) cacheProfile() cacheProfile {
	profile := cacheProfile{shape: cacheProtocolShape(s.capability), negotiated: true}
	if s.cnServer != nil {
		profile.login = s.cnServer.login
	}
	return profile
}

func (s *serverConn) cacheClosed() bool {
	s.tunnelOwner.Lock()
	defer s.tunnelOwner.Unlock()
	return s.tunnelOwner.closed
}

// checkout returns the CN's current status using the single SET CONNECTION ID
// exchange after the cache has selected this backend for the client's protocol.
func (s *serverConn) checkout(ctx context.Context, connID uint32) ([]byte, error) {
	s.checkoutMu.Lock()
	defer s.checkoutMu.Unlock()
	s.tunnelOwner.Lock()
	closed := s.tunnelOwner.closed
	s.tunnelOwner.Unlock()
	if closed {
		return nil, net.ErrClosed
	}
	if cause := operationContextCause(ctx); cause != nil {
		return nil, cause
	}
	joinInterrupt := interruptConnectionOnDone(ctx, s.conn)
	defer joinInterrupt()
	request := fmt.Appendf([]byte{byte(cmdQuery)}, setConnectionIDSQL, connID)
	payload, err := s.execCacheControl(request, false)
	joinInterrupt()
	if cause := operationContextCause(ctx); cause != nil {
		return nil, errors.Join(err, cause)
	}
	return payload, err
}

// PING before reset and SET CONNECTION ID on checkout each require one
// complete OK packet. A generic statement can accept EOF or consume extra
// results, which would leave the next connection owner at an unknown boundary.
func (s *serverConn) execCacheControl(request []byte, allowInTransaction bool) ([]byte, error) {
	conn := s.mysqlProto.GetTcpConnection()
	// Writing in IOSession resets the shared buffer. A leftover response
	// from an earlier phase must cause eviction, even before the new query.
	if conn.HasUnreadData() {
		return nil, moerr.NewInternalErrorNoCtx("unread bytes before cache control command")
	}
	s.mysqlProto.SetSequenceID(0)
	if err := s.mysqlProto.WritePacket(request); err != nil {
		return nil, err
	}

	// 4.2-dev emits zero affected rows, insert ID and warnings, and an
	// empty length-encoded message when session tracking is disabled.
	statusSize := 0
	switch {
	case s.capability&frontend.CLIENT_PROTOCOL_41 != 0:
		statusSize = 4
	case s.capability&frontend.CLIENT_TRANSACTIONS != 0:
		statusSize = 2
	}
	size := 3 + statusSize
	if s.capability&frontend.CLIENT_SESSION_TRACK == 0 {
		size++
	}
	payload, err := conn.ReadSinglePacket(1, size)
	if err != nil {
		return nil, err
	}
	if payload[0] != defines.OKHeader || payload[1] != 0 || payload[2] != 0 ||
		(s.capability&frontend.CLIENT_SESSION_TRACK == 0 && payload[size-1] != 0) {
		return nil, moerr.NewInternalErrorNoCtx("invalid cache control OK payload")
	}
	if statusSize != 0 {
		status := binary.LittleEndian.Uint16(payload[3:5])
		if status&frontend.SERVER_MORE_RESULTS_EXISTS != 0 ||
			(!allowInTransaction && status&frontend.SERVER_STATUS_IN_TRANS != 0) {
			return nil, moerr.NewInternalErrorNoCtx("invalid cache control status")
		}
	}
	return payload, nil
}

// GetCNServer implements the ServerConn interface.
func (s *serverConn) GetCNServer() *CNServer {
	return s.cnServer
}

// SetConnResponse implements the ServerConn interface.
func (s *serverConn) SetConnResponse(r []byte) {
	s.connResp = r
}

// GetConnResponse implements the ServerConn interface.
func (s *serverConn) GetConnResponse() []byte {
	return s.connResp
}

// CreateTime implements the ServerConn interface.
func (s *serverConn) CreateTime() time.Time {
	return s.createTime
}

func (s *serverConn) Quit() error {
	defer func() {
		_ = s.Close()
	}()
	_, err := s.ExecStmt(internalStmt{
		cmdType: cmdQuit,
	}, nil)
	if err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	return nil
}

// Close implements the ServerConn interface.
func (s *serverConn) Close() error {
	s.closeOnce.Do(func() {
		s.closeTunnelOwnership()
		if !s.checkoutMu.TryLock() {
			// Interrupt checkout before waiting for its buffer access to finish.
			_ = s.conn.Close()
			s.checkoutMu.Lock()
		}
		defer s.checkoutMu.Unlock()
		if s.mysqlProto != nil {
			tcpConn := s.mysqlProto.GetTcpConnection()
			if tcpConn != nil {
				_ = tcpConn.Close()
			}
			s.mysqlProto.Close()
		} else if s.conn != nil {
			_ = s.conn.Close()
		}
	})
	return nil
}

// readPacket reads packet from CN server, usually used in handshake phase.
func (s *serverConn) readPacket() (*frontend.Packet, error) {
	if s == nil || s.mysqlProto == nil || s.mysqlProto.GetTcpConnection() == nil {
		return nil, moerr.NewInternalErrorNoCtx("backend protocol is unavailable")
	}
	payload, err := s.mysqlProto.GetTcpConnection().Read()
	if err != nil {
		return nil, err
	}
	// frontend.Conn advances the expected sequence after each successful read.
	sequenceID := s.mysqlProto.GetTcpConnection().GetSequenceID() - 1
	return &frontend.Packet{
		Length:     int32(len(payload)),
		SequenceID: int8(sequenceID),
		Payload:    payload,
	}, nil
}

// nextServerConnID increases baseConnID by 1 and returns the result.
func nextServerConnID() uint32 {
	return atomic.AddUint32(&serverBaseConnID, 1)
}

// CNServer represents the backend CN server, including salt, tenant, uuid and address.
// When there is a new client connection, a new CNServer will be created.
type CNServer struct {
	login cacheLoginIdentity
	// connID is the backend CN server's connection ID, which is global unique
	// and is tracked in connManager.
	connID uint32
	// salt is generated in proxy module and will be sent to backend
	// server when build connection.
	salt []byte
	// reqLabel is the client requests, but not the label which CN server really has.
	reqLabel labelInfo
	// cnLabel is the labels that CN server has.
	cnLabel map[string]metadata.LabelList
	// pluginSelected records an admitted plugin.Select decision for this backend.
	pluginSelected bool
	// hash keep the hash in it.
	hash LabelHash
	// uuid of the CN server.
	uuid string
	// addr is the net address of CN server.
	addr string
	// internalConn indicates the connection is from internal network. Default is false,
	internalConn bool
	// clientAddr is the real client address.
	clientAddr string
}

// Connect connects to a backend server and writes the Proxy ExtraInfo preface.
func (s *CNServer) Connect(logger *zap.Logger, timeout time.Duration) (net.Conn, error) {
	return s.ConnectContext(context.Background(), logger, timeout)
}

func (s *CNServer) ConnectContext(
	parent context.Context,
	logger *zap.Logger,
	timeout time.Duration,
) (net.Conn, error) {
	return s.connectContext(
		parent,
		logutil.NewRateLimitedLogger(logutil.Adjust(logger)),
		timeout,
	)
}

func (s *CNServer) connectContext(
	parent context.Context,
	diagnosticLogger *logutil.RateLimitedLogger,
	timeout time.Duration,
) (net.Conn, error) {
	if parent == nil {
		parent = context.Background()
	}
	ctx := parent
	cancel := func() {}
	if timeout > 0 {
		ctx, cancel = context.WithTimeout(parent, timeout)
	}
	defer cancel()

	network, address, err := parseBackendAddress(s.addr)
	if err != nil {
		return nil, newConnectErr(err)
	}
	raw, err := (&net.Dialer{}).DialContext(ctx, network, address)
	if err != nil {
		eventProxyBackendDialFailed.ErrorLazy(func() []zap.Field {
			fields := logutil.StringFingerprintFields("backend-address", s.addr)
			fields = append(fields, zap.Duration("timeout", timeout), zap.Uint32("connection-id", s.connID))
			return append(fields, logutil.ErrorFingerprintFields("error", err)...)
		})
		if ne, ok := err.(net.Error); ok && ne.Timeout() {
			return nil, newTimeoutConnectErr(err)
		}
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			return nil, newTimeoutConnectErr(err)
		}
		return nil, newConnectErr(err)
	}
	owned := true
	defer func() {
		if owned {
			_ = raw.Close()
		}
	}()
	joinInterrupt := interruptConnectionOnDone(ctx, raw)
	defer joinInterrupt()
	if len(s.salt) != 20 {
		return nil, moerr.NewInternalErrorNoCtx("salt is empty")
	}
	info := pb.ExtraInfo{
		Salt:         s.salt,
		InternalConn: s.internalConn,
		ConnectionID: s.connID,
		Label:        s.reqLabel.allLabels(),
		ClientAddr:   s.clientAddr,
	}
	data, err := info.Encode()
	if err != nil {
		return nil, err
	}
	// When build connection with backend server, proxy send its salt, request
	// labels and other information to the backend server.
	writeStartedAt := time.Now()
	if err := writeAll(raw, data); err != nil {
		duration := time.Since(writeStartedAt)
		s.logExtraInfoWriteEvent(
			diagnosticLogger,
			backendDiagnosticExtraInfoFailure,
			"failed to write proxy extra info",
			raw,
			zap.Int("bytes", len(data)),
			zap.Duration("duration", duration),
			zap.Error(err))
		joinInterrupt()
		if cause := operationContextCause(ctx); cause != nil {
			return nil, newTimeoutConnectErr(errors.Join(err, cause))
		}
		return nil, err
	}
	if duration := time.Since(writeStartedAt); duration >= slowBackendExtraInfoWriteThreshold {
		s.logExtraInfoWriteEvent(
			diagnosticLogger,
			backendDiagnosticExtraInfoSlow,
			"slow proxy extra info write",
			raw,
			zap.Int("bytes", len(data)),
			zap.Duration("duration", duration))
	}
	joinInterrupt()
	if cause := operationContextCause(ctx); cause != nil {
		return nil, newTimeoutConnectErr(cause)
	}
	owned = false
	return raw, nil
}

func (s *CNServer) logExtraInfoWriteEvent(
	logger *logutil.RateLimitedLogger,
	event string,
	message string,
	conn net.Conn,
	extraFields ...zap.Field,
) {
	v2.ProxyBackendHandshakeEventCounter.WithLabelValues(
		event,
		backendDiagnosticExtraInfoStage,
	).Inc()
	fields := make([]zap.Field, 0, len(extraFields)+3)
	fields = append(fields, zap.String("cn", s.addr))
	if conn != nil {
		if local := conn.LocalAddr(); local != nil {
			fields = append(fields, zap.String("local", local.String()))
		}
		if remote := conn.RemoteAddr(); remote != nil {
			fields = append(fields, zap.String("remote", remote.String()))
		}
	}
	fields = append(fields, extraFields...)
	if logger == nil {
		logger = logutil.NewRateLimitedLogger(logutil.GetGlobalLogger())
	}
	logger.Warn(
		backendDiagnosticLogKey(s.addr, event, backendDiagnosticExtraInfoStage),
		message,
		fields...,
	)
}

func writeAll(conn net.Conn, data []byte) error {
	for len(data) > 0 {
		n, err := conn.Write(data)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}

func parseBackendAddress(address string) (string, string, error) {
	if !strings.Contains(address, "//") {
		return "tcp4", address, nil
	}
	u, err := url.Parse(address)
	if err != nil {
		return "", "", err
	}
	if strings.EqualFold(u.Scheme, "unix") {
		return u.Scheme, u.Path, nil
	}
	return u.Scheme, u.Host, nil
}
