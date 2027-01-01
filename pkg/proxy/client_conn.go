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
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fagongzi/goetty/v2"
	"github.com/petermattis/goid"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/log"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/matrixorigin/matrixone/pkg/logservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	qclient "github.com/matrixorigin/matrixone/pkg/queryservice/client"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
)

// clientBaseConnID is the base connection ID for client.
var clientBaseConnID uint32 = 1000

// parse parses the account information from whole username.
// The whole username parameter is like: tenant1:user1:role1?key1:value1,key2:value2
func (c *clientInfo) parse(full string) error {
	c.userInput = full
	var labelPart string
	labelDelPos := strings.IndexByte(full, '?')
	userPart := full[:]
	if labelDelPos >= 0 {
		userPart = full[:labelDelPos]
		if len(full) > labelDelPos+1 {
			labelPart = full[labelDelPos+1:]
		}
	}
	tenant, err := frontend.GetTenantInfo(context.Background(), userPart)
	if err != nil {
		return err
	}
	c.labelInfo.Tenant = Tenant(tenant.GetTenant())
	c.username = tenant.GetUser()
	c.role = tenant.GetDefaultRole()

	// For label part.
	if len(labelPart) > 0 {
		labels, err := frontend.ParseLabel(strings.TrimSpace(labelPart))
		if err != nil {
			return err
		}
		c.labelInfo.Labels = labels
	}
	return nil
}

// ClientConn is the connection to the client.
type ClientConn interface {
	// ConnID returns the connection ID.
	ConnID() uint32
	// GetSalt returns the salt value of this connection.
	GetSalt() []byte
	// GetHandshakePack returns the handshake response packet
	// which is received from client.
	GetHandshakePack() *frontend.Packet
	// RawConn return the raw connection.
	RawConn() net.Conn
	// GetTenant returns the tenant which this connection belongs to.
	GetTenant() Tenant
	// SendErrToClient sends access error to MySQL client.
	SendErrToClient(err error)
	// BuildConnWithServer selects a CN server and connects to it, then
	// returns the connection. If sendToClient is true, means that the
	// packet received from CN server should be sent to client because
	// it is the first time to build connection and login. And if it is
	// false, means that the packet received from CN server should NOT
	// be sent to client because we are transferring CN server connection,
	// and it is not the first time to build connection and login has been
	// finished already.
	// source is zero at first login. During migration it identifies the
	// previous backend and the reason for leaving it.
	// ctx bounds the complete connection phase: transient-memory admission,
	// routing, dial, backend authentication, and migration replay.
	BuildConnWithServer(ctx context.Context, source transferSource) (ServerConn, error)
	// HandleEvent handles event that comes from tunnel data flow.
	HandleEvent(ctx context.Context, e IEvent, resp chan<- []byte) error
	// KillCurrentBackendConn kills the backend connection that is currently
	// serving this client connection. It is used when the client side has
	// already disconnected, but the backend statement may still be blocked.
	KillCurrentBackendConn(sc ServerConn) error
	// Close closes the client connection.
	Close() error
}

type migration struct {
	setVarStmtMap       map[string]struct{}
	setVarStmts         []string
	systemSetVarStmtMap map[string]struct{}
	systemSetVarStmts   []string
}

type clientConnOption func(*clientConn)

// absoluteReadDeadlineConn prevents a relative timeout set by goetty from
// extending the client-handshake lifecycle deadline. It remains usable after
// TLS upgrade; disable makes subsequent deadline updates transparent.
type absoluteReadDeadlineConn struct {
	net.Conn
	deadline time.Time
	enabled  atomic.Bool
}

func newAbsoluteReadDeadlineConn(conn net.Conn, deadline time.Time) *absoluteReadDeadlineConn {
	c := &absoluteReadDeadlineConn{
		Conn:     conn,
		deadline: deadline,
	}
	c.enabled.Store(true)
	return c
}

func (c *absoluteReadDeadlineConn) SetReadDeadline(deadline time.Time) error {
	if c.enabled.Load() && (deadline.IsZero() || deadline.After(c.deadline)) {
		deadline = c.deadline
	}
	return c.Conn.SetReadDeadline(deadline)
}

func (c *absoluteReadDeadlineConn) disable() {
	c.enabled.Store(false)
}

func withClientConnAllocator(allocator frontend.Allocator) clientConnOption {
	return func(c *clientConn) {
		c.sessionAllocator = allocator
	}
}

func withClientConnAdmission(lease *connectionLease) clientConnOption {
	return func(c *clientConn) {
		c.admission = lease
	}
}

func withClientConnProtocolMemoryLimiter(limiter *protocolMemoryLimiter) clientConnOption {
	return func(c *clientConn) {
		c.protocolMemoryLimiter = limiter
	}
}

// clientConn is the connection between proxy and client.
type clientConn struct {
	ctx context.Context
	sid string
	log *log.MOLogger
	// counterSet counts the events in proxy.
	counterSet *counterSet
	// conn is the raw TCP connection between proxy and client.
	conn goetty.IOSession
	// mysqlProto is mainly used to build handshake.
	mysqlProto *frontend.MysqlProtocolImpl
	// handshakePack is a cached info, used in connection migration.
	// When connection is transferred, we use it to rebuild handshake.
	handshakePack *frontend.Packet
	// handshakePayloadAllocation keeps the exact slice returned by Allocator.
	// Packet.Payload may be a shorter view because Allocator only guarantees
	// len >= requested size; cleanup must return the original allocation.
	handshakePayloadAllocation []byte
	// handshakePackRelease releases the retained login payload exactly once.
	// The payload is allocated from sessionAllocator and remains immutable after
	// the unauthenticated handshake transfers ownership to clientConn.
	handshakePackRelease sync.Once
	// handshakePackMu transfers read ownership to every backend handshake.
	// Close takes the write side before returning the retained allocation, so a
	// concurrent migration cannot observe memory that has already been reused.
	handshakePackMu     sync.RWMutex
	handshakePackClosed bool
	// connID records the connection ID.
	connID uint32
	// clientInfo is the information of the client.
	clientInfo clientInfo
	// proxyHeaderReceived prevents repeated PROXY headers from resetting the
	// handshake read path or growing its recursion depth.
	proxyHeaderReceived bool
	// mysqlPacketReceived closes the PROXY framing phase permanently. A PROXY
	// header is valid only at the start of the transport; in particular, it must
	// not be accepted from the decrypted stream after an SSLRequest.
	mysqlPacketReceived bool
	// haKeeperClient is the client of HAKeeper.
	haKeeperClient logservice.ClusterHAKeeperClient
	// moCluster is the CN server cache, which used to filter CN servers
	// by CN labels.
	moCluster clusterservice.MOCluster
	// Router is used to select and connect to a best CN server.
	router Router
	// tun is the tunnel which this client connection belongs to.
	tun *tunnel
	// tlsConfig is the config of TLS.
	tlsConfig *tls.Config
	// tlsConnectTimeout is the TLS connect timeout value.
	tlsConnectTimeout time.Duration
	// clientHandshakeTimeout bounds only the unauthenticated login read. Its
	// deadline is cleared before the connection enters the tunnel data path.
	clientHandshakeTimeout time.Duration
	// clientHandshakePacketLimit also bounds bytes read ahead after the login;
	// those bytes move from goetty into the shared allocator at phase handoff.
	clientHandshakePacketLimit int
	// ipNetList is the list of ip net, which is parsed from CIDRs.
	ipNetList []*net.IPNet
	// queryClient is used to send query request to CN servers.
	queryClient qclient.QueryClient
	// testHelper is used for testing.
	testHelper struct {
		connectToBackend        func() (ServerConn, error)
		connectToBackendContext func(context.Context) (ServerConn, error)
	}
	migration migration
	// sc is the server connection bond with the client conn.
	sc ServerConn
	// connCache is the cache of the connections.
	connCache ConnCache
	// sessionAllocator is shared across the Proxy instead of creating one
	// ManagedAllocator for every client connection.
	sessionAllocator frontend.Allocator
	// admission owns this connection's global and, after login parsing,
	// per-tenant capacity. The handler releases it on every exit path.
	admission *connectionLease
	// protocolMemoryLimiter admits short-lived overlap that is not part of one
	// connection's steady client/backend/login reservation.
	protocolMemoryLimiter *protocolMemoryLimiter
	// quit tracks quit/cleanup status. It is shared by quit event path and
	// EOF/connection-end fallback path.
	quit struct {
		once   sync.Once
		err    error
		cached bool
	}
}

// internalStmt is used internally in proxy, which indicates the stmt
// need to execute.
type internalStmt struct {
	cmdType        MySQLCmd
	s              string
	singleResponse bool // only an OK or ERR packet is valid
}

var _ ClientConn = (*clientConn)(nil)

// newClientConn creates a new client connection.
func newClientConn(
	ctx context.Context,
	cfg *Config,
	logger *log.MOLogger,
	cs *counterSet,
	conn goetty.IOSession,
	haKeeperClient logservice.ClusterHAKeeperClient,
	mc clusterservice.MOCluster,
	router Router,
	tun *tunnel,
	ipNetList []*net.IPNet,
	qc qclient.QueryClient,
	connCache ConnCache,
	options ...clientConnOption,
) (ClientConn, error) {
	var originIP net.IP
	var port int
	host, portStr, err := net.SplitHostPort(conn.RemoteAddress())
	if err == nil {
		originIP = net.ParseIP(host)
		port, _ = strconv.Atoi(portStr)
	}
	c := &clientConn{
		ctx:            ctx,
		sid:            cfg.UUID,
		counterSet:     cs,
		conn:           conn,
		haKeeperClient: haKeeperClient,
		moCluster:      mc,
		router:         router,
		tun:            tun,
		clientInfo: clientInfo{
			originIP:   originIP,
			originPort: uint16(port),
		},
		ipNetList: ipNetList,
		// set the connection timeout value.
		tlsConnectTimeout:      cfg.TLSConnectTimeout.Duration,
		clientHandshakeTimeout: cfg.ClientHandshakeTimeout.Duration,
		queryClient:            qc,
		connCache:              connCache,
	}
	if c.clientHandshakeTimeout == 0 {
		c.clientHandshakeTimeout = defaultClientHandshakeTimeout
	}
	for _, option := range options {
		if option != nil {
			option(c)
		}
	}
	c.connID, err = c.genConnID()
	if err != nil {
		return nil, err
	}
	c.log = logger.With(zap.Uint32("ConnID", c.connID))
	fp := config.FrontendParameters{
		EnableTls: cfg.TLSEnabled,
	}
	fp.SetDefaultValues()
	pu := config.NewParameterUnit(&fp, nil, nil, nil)
	frontend.InitServerLevelVars(cfg.UUID)
	allocator := c.sessionAllocator
	if allocator == nil {
		allocator = frontend.NewSessionAllocator(pu)
	}
	c.sessionAllocator = allocator
	handshakePacketLimit := cfg.ClientHandshakePacketLimit
	if handshakePacketLimit == 0 {
		handshakePacketLimit = defaultClientHandshakePacketLimit
	}
	c.clientHandshakePacketLimit = int(handshakePacketLimit)
	ios, err := frontend.NewIOSessionWithOptions(
		c.RawConn(),
		pu,
		cfg.UUID,
		frontend.WithIOSessionBufferSize(proxyIOSessionBufferSize),
		frontend.WithIOSessionAllowedPacketSize(int(handshakePacketLimit)),
		frontend.WithIOSessionAllocator(allocator),
	)
	if err != nil {
		return nil, err
	}
	owned := true
	defer func() {
		if owned {
			_ = ios.Close()
		}
	}()
	c.mysqlProto = frontend.NewMysqlClientProtocol(cfg.UUID, c.connID, ios, 0, &fp)
	if cfg.TLSEnabled {
		tlsConfig, err := frontend.ConstructTLSConfig(
			ctx, cfg.TLSCAFile, cfg.TLSCertFile, cfg.TLSKeyFile)
		if err != nil {
			return nil, err
		}
		c.tlsConfig = tlsConfig
	}
	c.migration.setVarStmtMap = make(map[string]struct{})
	c.migration.systemSetVarStmtMap = make(map[string]struct{})
	owned = false
	return c, nil
}

// ConnID implements the ClientConn interface.
func (c *clientConn) ConnID() uint32 {
	return c.connID
}

// GetSalt implements the ClientConn interface.
func (c *clientConn) GetSalt() []byte {
	return c.mysqlProto.GetSalt()
}

// GetHandshakePack implements the ClientConn interface.
func (c *clientConn) GetHandshakePack() *frontend.Packet {
	c.handshakePackMu.RLock()
	defer c.handshakePackMu.RUnlock()
	if c.handshakePack == nil {
		return nil
	}
	pack := *c.handshakePack
	pack.Payload = append([]byte(nil), c.handshakePack.Payload...)
	return &pack
}

// GetCapability returns the negotiated MySQL client capabilities.
func (c *clientConn) GetCapability() uint32 {
	return c.mysqlProto.GetCapability()
}

func (c *clientConn) cacheReuseIdentity() cacheReuseIdentity {
	if c == nil {
		return cacheReuseIdentity{}
	}
	identity := cacheReuseIdentity{
		tenant:   c.clientInfo.Tenant,
		username: c.clientInfo.username,
		role:     c.clientInfo.role,
		originIP: c.clientInfo.originIP.String(),
	}
	if c.mysqlProto != nil {
		identity.capability = c.mysqlProto.GetCapability()
		identity.collationID = c.mysqlProto.GetCollationID()
	}
	return identity
}

// RawConn implements the ClientConn interface.
func (c *clientConn) RawConn() net.Conn {
	if c != nil {
		return c.conn.RawConn()
	}
	return nil
}

// GetTenant implements the ClientConn interface.
func (c *clientConn) GetTenant() Tenant {
	if c != nil {
		return c.clientInfo.Tenant
	}
	return EmptyTenant
}

func rewriteProxyError(err error) (uint16, string, string) {
	errorCode, sqlState, msg := frontend.RewriteError(err, "")
	if errors.Is(err, errProxyConnectionLimit) {
		definition := moerr.MysqlErrorMsgRefer[moerr.ER_CON_COUNT_ERROR]
		errorCode = definition.ErrorCode
		sqlState = definition.SqlStates[0]
		msg = definition.ErrorMsgOrFormat
	} else if errors.Is(err, frontend.ErrPacketTooLarge) {
		definition := moerr.MysqlErrorMsgRefer[moerr.ER_SERVER_NET_PACKET_TOO_LARGE]
		errorCode = definition.ErrorCode
		sqlState = definition.SqlStates[0]
		msg = definition.ErrorMsgOrFormat
	} else if isCacheAuthRejected(err) {
		definition := moerr.MysqlErrorMsgRefer[moerr.ER_ACCESS_DENIED_ERROR]
		errorCode = definition.ErrorCode
		sqlState = definition.SqlStates[0]
	}
	return errorCode, sqlState, msg
}

func isProxyAdmissionError(err error) bool {
	return errors.Is(err, errProxyConnectionLimit) ||
		errors.Is(err, frontend.ErrPacketTooLarge)
}

// bindAuthenticatedTenant converts the connection's untrusted login claim
// into authoritative tenant admission only after a backend (or the connection
// cache authenticator) has accepted the credentials. Binding during login
// parsing would let an unauthenticated client reserve another tenant's quota.
func (c *clientConn) bindAuthenticatedTenant() error {
	if c.admission == nil || c.admission.bindTenant(c.clientInfo.Tenant) {
		return nil
	}
	return errProxyConnectionLimit
}

// SendErrToClient implements the ClientConn interface.
func (c *clientConn) SendErrToClient(err error) {
	// Admission errors and ordinary failures share the same terminal write.
	if isClientNotified(err) {
		return
	}
	errorCode, sqlState, msg := rewriteProxyError(err)
	p := c.mysqlProto.MakeErrPayload(errorCode, sqlState, msg)
	if err := c.mysqlProto.WritePacket(p); err != nil {
		c.log.Error("failed to send access error to client", zap.Error(err))
	}
}

// BuildConnWithServer implements the ClientConn interface.
func (c *clientConn) BuildConnWithServer(ctx context.Context, source transferSource) (ServerConn, error) {
	prevAddr := source.addr
	if ctx == nil {
		ctx = c.ctx
		if ctx == nil {
			ctx = context.Background()
		}
	}
	if prevAddr != "" {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, defaultTransferTimeout)
		defer cancel()
	}
	var transientLease *protocolMemoryLease
	if prevAddr == "" {
		// Step 1, proxy write initial handshake to client.
		if err := c.writeInitialHandshake(); err != nil {
			if errors.Is(err, io.EOF) {
				return nil, err
			}
			c.log.Error("failed to write Handshake packet", zap.Error(err))
			return nil, err
		}
		// Step 2, client send handshake response, which is auth request,
		// to proxy.
		var err error
		transientLease, err = c.handleHandshakeResp(ctx)
		if err != nil {
			// This connection may come from heartbeat of LB, and receive EOF error
			// from it. Just return error and do not log it.
			if errors.Is(err, io.EOF) {
				return nil, err
			}
			if isProxyAdmissionError(err) {
				c.log.Debug("client handshake rejected", zap.Error(err))
			} else {
				c.log.Error("failed to handle Handshake response", zap.Error(err))
			}
			return nil, err
		}
		// goetty implements read timeouts with a net.Conn deadline, which
		// otherwise survives the handshake and would abort a legitimate long
		// query later in the raw tunnel.
		if err := c.RawConn().SetReadDeadline(time.Time{}); err != nil {
			transientLease.release()
			return nil, err
		}
	} else {
		var err error
		transientLease, err = c.acquireBackendProtocolMemory(ctx, defaultTransferTimeout)
		if err != nil {
			return nil, err
		}
	}
	leaseOwned := transientLease != nil
	defer func() {
		if leaseOwned {
			transientLease.release()
		}
	}()
	// Step 3, proxy connects to a CN server to build connection.
	conn, err := c.connectToBackendContext(ctx, source)
	if err != nil {
		if isTransferRefusal(err) {
			return nil, err
		}
		if isProxyAdmissionError(err) || operationContextCause(ctx) != nil {
			c.log.Debug("backend connection phase ended", zap.Error(err))
		} else {
			c.log.Error("failed to connect to backend", zap.Error(err))
		}
		return nil, err
	}
	if cause := operationContextCause(ctx); cause != nil {
		_ = conn.Close()
		// Both fresh and cached logins have already sent OK. Transfers do
		// not write a login response to the client.
		if prevAddr == "" {
			return nil, markClientNotified(cause)
		}
		return nil, cause
	}
	if prevAddr != "" && transientLease != nil {
		conn = &protocolMemoryServerConn{
			ServerConn: conn,
			lease:      transientLease,
		}
		leaseOwned = false
	}
	// bind the server connection to the client connection.
	c.sc = conn

	return conn, nil
}

// HandleEvent implements the ClientConn interface.
func (c *clientConn) HandleEvent(ctx context.Context, e IEvent, resp chan<- []byte) error {
	switch ev := e.(type) {
	case *setVarEvent:
		return c.handleSetVar(ev)
	case *identityChangeEvent:
		if c.tun != nil {
			c.tun.markCacheIdentityChanged()
		}
		ev.notify()
		return nil
	case *quitEvent:
		if c.tun != nil {
			c.tun.markExpectedCacheQuit()
		}
		// The c2s pipe is blocked on this event, so seal that generation and
		// finish reset/cache publication before releasing it. Once notified,
		// the pipe terminates instead of reading another client command.
		defer ev.notify()
		return c.handleQuitCommand(ctx)
	case *upgradeEvent:
		return c.handleUpgradeEvent(ctx, ev, resp)
	default:
	}
	return nil
}

func backendHandshakeErrPayload(err error) []byte {
	var rejected *backendHandshakeRejectedErr
	if errors.As(err, &rejected) && len(rejected.info.payload) > 0 {
		return rejected.info.payload
	}
	var ce *connectErr
	if errors.As(err, &ce) && ce.backendErr != nil && len(ce.backendErr.payload) > 0 {
		return ce.backendErr.payload
	}
	return nil
}

func isCandidateExhaustionRouteErr(err error) bool {
	return errors.Is(err, noCNServerErr) ||
		errors.Is(err, allCNServersBusyErr) ||
		errors.Is(err, ErrNoAvailableCNServers) ||
		moerr.IsMoErrCode(err, moerr.ErrAllCNServersBusy) ||
		moerr.IsMoErrCode(err, moerr.ErrNoAvailableBackend)
}

func (c *clientConn) sendErr(ctx context.Context, err error, resp chan<- []byte) {
	if resp == nil {
		return
	}
	if payload := backendHandshakeErrPayload(err); len(payload) > 0 {
		sendRespContext(ctx, packetToBytes(&frontend.Packet{SequenceID: 1, Payload: payload}), resp)
		return
	}
	errCode, sqlState, errMsg := frontend.RewriteError(err, "")
	payload := c.mysqlProto.MakeErrPayload(
		errCode, sqlState, errMsg)
	r := &frontend.Packet{
		Length:     0,
		SequenceID: 1,
		Payload:    payload,
	}
	sendRespContext(ctx, packetToBytes(r), resp)
}

func (c *clientConn) connAndExec(
	ctx context.Context,
	cn *CNServer,
	stmt string,
	resp chan<- []byte,
	lane protocolMemoryLane,
) error {
	if ctx == nil {
		ctx = c.ctx
		if ctx == nil {
			ctx = context.Background()
		}
	}
	var lease *protocolMemoryLease
	var err error
	if lane == protocolMemoryBackground {
		lease, err = c.acquireBackgroundBackendProtocolMemory(ctx, defaultTransferTimeout)
	} else {
		lease, err = c.acquireBackendProtocolMemory(ctx, defaultTransferTimeout)
	}
	if err != nil {
		if resp != nil {
			c.sendErr(ctx, err, resp)
		}
		return err
	}
	defer lease.release()

	sc, r, err := c.connectWithHandshakePack(func(pack *frontend.Packet) (ServerConn, []byte, error) {
		return connectRouterWithContext(ctx, c.router, cn, pack, nil, false)
	})
	if err != nil {
		c.log.Error("failed to connect to backend server", zap.Error(err))
		if resp != nil {
			c.sendErr(ctx, err, resp)
		}
		return err
	}
	defer func() { _ = sc.Close() }()

	if !isOKPacket(r) {
		c.log.Error("failed to connect to cn to handle event",
			zap.String("query", stmt), zap.String("error", string(r)))
		if resp != nil {
			sendRespContext(ctx, r, resp)
		}
		return moerr.NewInternalErrorNoCtx("access error")
	}

	ok, err := execStmtWithContext(ctx, sc, internalStmt{cmdType: cmdQuery, s: stmt}, resp)
	if err != nil {
		c.log.Error("failed to send query to server",
			zap.String("query", stmt), zap.Error(err))
		return err
	}
	if !ok {
		return moerr.NewInternalErrorNoCtx("exec error")
	}
	return nil
}

func (c *clientConn) acquireProtocolMemory(
	ctx context.Context,
	timeout time.Duration,
	bytes uint64,
) (*protocolMemoryLease, error) {
	if c.protocolMemoryLimiter == nil {
		return nil, nil
	}
	if ctx == nil {
		ctx = c.ctx
		if ctx == nil {
			ctx = context.Background()
		}
	}
	deadline := time.Now().Add(timeout)
	return acquireProtocolMemoryBefore(ctx, c.protocolMemoryLimiter, bytes, deadline)
}

func (c *clientConn) acquireBackendProtocolMemory(
	ctx context.Context,
	timeout time.Duration,
) (*protocolMemoryLease, error) {
	if c.protocolMemoryLimiter == nil {
		return nil, nil
	}
	return c.acquireProtocolMemory(ctx, timeout, c.protocolMemoryLimiter.budget.backendBytes)
}

func (c *clientConn) acquireBackgroundBackendProtocolMemory(
	ctx context.Context,
	timeout time.Duration,
) (*protocolMemoryLease, error) {
	if c.protocolMemoryLimiter == nil {
		return nil, nil
	}
	if ctx == nil {
		ctx = c.ctx
		if ctx == nil {
			ctx = context.Background()
		}
	}
	deadline := time.Now().Add(timeout)
	return acquireBackgroundProtocolMemoryBefore(
		ctx,
		c.protocolMemoryLimiter,
		c.protocolMemoryLimiter.budget.backendBytes,
		deadline,
	)
}

// KillCurrentBackendConn implements the ClientConn interface.
func (c *clientConn) KillCurrentBackendConn(sc ServerConn) error {
	if sc == nil || sc.GetCNServer() == nil {
		return nil
	}
	cn := sc.GetCNServer()
	if c.queryClient == nil || c.moCluster == nil {
		return moerr.NewInternalErrorNoCtx("missing query service for disconnect cleanup")
	}
	addr := getQueryAddress(c.moCluster, cn.addr)
	if addr == "" {
		return moerr.NewInternalErrorNoCtx("missing backend query address for disconnect cleanup")
	}
	parent := c.ctx
	if parent == nil {
		parent = context.Background()
	}
	// Client cancellation triggers this cleanup; it must not cancel the RPC
	// before the captured backend has been notified. The deadline is finite.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), defaultTransferTimeout)
	defer cancel()
	req := c.queryClient.NewRequest(query.CmdMethod_DisconnectSession)
	req.DisconnectSessionRequest = &query.DisconnectSessionRequest{ConnID: c.ConnID()}
	rsp, err := c.queryClient.SendMessage(ctx, addr, req)
	if rsp != nil {
		defer c.queryClient.Release(rsp)
	}
	if err != nil {
		return err
	}
	if rsp == nil || rsp.DisconnectSessionResponse == nil {
		return moerr.NewInternalError(ctx, "missing disconnect session response")
	}
	return nil
}

// handleSetVar handles the set variable event.
func (c *clientConn) handleSetVar(e *setVarEvent) error {
	defer e.notify()
	if c.migration.setVarStmtMap == nil {
		c.migration.setVarStmtMap = make(map[string]struct{})
	}
	if c.migration.systemSetVarStmtMap == nil {
		c.migration.systemSetVarStmtMap = make(map[string]struct{})
	}
	recordSetVarStmt(&c.migration.setVarStmts, c.migration.setVarStmtMap, e.stmt)
	if e.systemStmt != "" {
		recordSetVarStmt(&c.migration.systemSetVarStmts, c.migration.systemSetVarStmtMap, e.systemStmt)
	}
	return nil
}

func recordSetVarStmt(stmts *[]string, stmtMap map[string]struct{}, stmt string) {
	if _, ok := stmtMap[stmt]; ok {
		for i := 0; i < len(*stmts); i++ {
			if (*stmts)[i] == stmt {
				*stmts = append((*stmts)[:i], (*stmts)[i+1:]...)
				break
			}
		}
	} else {
		stmtMap[stmt] = struct{}{}
	}
	*stmts = append(*stmts, stmt)
}

// handleQuitCommand handles an intercepted COM_QUIT while c2s is synchronously
// blocked waiting for the event notification. Sealing is sufficient here: the
// pipe cannot touch the backend again before it is notified, and it terminates
// immediately afterwards.
func (c *clientConn) handleQuitCommand(ctx context.Context) error {
	c.quit.once.Do(func() {
		csp, scp := c.tun.getPipes()
		discardBackend := func() {
			if c.sc == nil {
				return
			}
			// This backend is no longer reusable. Close the transport directly:
			// sending COM_QUIT and waiting for EOF here can hang forever on an
			// unhealthy CN and retain the handler, admission slot and cache barrier.
			if err := c.sc.Close(); err != nil {
				c.log.Error("failed to close cn server connection", zap.Error(err))
			}
		}
		abort := func(cause error) {
			discardBackend()
			c.quit.err = cause
		}
		// Bound pipe shutdown to avoid hanging the close path if either
		// direction cannot reach a terminal state.
		pauseCtx := ctx
		if pauseCtx == nil {
			pauseCtx = context.Background()
		}
		pauseCtx, cancel := context.WithTimeout(pauseCtx, defaultTransferTimeout)
		defer cancel()
		if csp != nil {
			if err := csp.seal(); err != nil {
				abort(err)
				return
			}
		}
		if scp != nil {
			if err := scp.pause(pauseCtx); err != nil {
				abort(err)
				return
			}
		}
		// COM_QUIT is cacheable only at a clean request/response boundary. A
		// completed COM_STMT_CLOSE has no backend response, so fence it with a
		// same-socket PING before resetting and publishing this generation.
		if c.tun.hasFenceableClosedStatementState() {
			if c.sc == nil {
				discardBackend()
				return
			}
			ok, err := execStmtWithContext(pauseCtx, c.sc, internalStmt{cmdType: cmdPing}, nil)
			if err != nil || !ok {
				if c.counterSet != nil {
					c.counterSet.connCacheQuitFenceFailure.Add(1)
				}
				discardBackend()
				return
			}
			c.tun.completeClosedStatementFence()
			if c.counterSet != nil {
				c.counterSet.connCacheQuitFenceSuccess.Add(1)
			}
		}
		// PING only fences completed CLOSE commands. Recheck all state before
		// handing the backend to ResetSession and the next tunnel generation.
		if c.tun.hasCacheIdentityChanged() || c.tun.hasUnsafeClientState() {
			if c.tun.hasCacheIdentityChanged() && c.counterSet != nil {
				c.counterSet.connCacheIdentityChangedDiscard.Add(1)
			}
			discardBackend()
			return
		}
		// c2s is terminal and s2c is paused, so no pipe from the originating
		// generation can issue a command or consume a reset response after Push.
		cached := false
		if identityCache, ok := c.connCache.(identityConnCache); ok {
			cached = identityCache.PushWithIdentity(
				c.clientInfo.hash, c.sc, c.cacheReuseIdentity())
		} else {
			cached = c.connCache.Push(c.clientInfo.hash, c.sc)
		}
		if !cached {
			discardBackend()
		} else {
			if c.counterSet != nil {
				c.counterSet.connCacheQuitPublished.Add(1)
			}
			c.quit.cached = true
		}
	})
	return c.quit.err
}

func (c *clientConn) isConnCached() bool {
	if c == nil {
		return false
	}
	return c.quit.cached
}

func (c *clientConn) handleUpgradeEvent(
	ctx context.Context,
	e *upgradeEvent,
	resp chan<- []byte,
) error {
	defer e.notify()

	if !c.clientInfo.isSuperTenant() {
		err := moerr.NewInternalErrorNoCtx("do not have privilege to execute the statement")
		c.log.Error("failed to exec upgrade event", zap.Error(err))
		c.sendErr(ctx, err, resp)
		return err
	}

	servers, err := c.router.AllServers(c.sid)
	if err != nil {
		c.log.Error("failed to select CN server", zap.Error(err))
		c.sendErr(ctx, err, resp)
		return err
	}

	for _, cn := range servers {
		// Before connect to backend server, update the salt.
		cn.salt = c.mysqlProto.GetSalt()

		// And also update the connection ID.
		cid, err := c.genConnID()
		if err != nil {
			c.log.Error("failed to generate conn ID for upgrade query", zap.Error(err))
			c.sendErr(ctx, err, resp)
			return err
		}
		cn.connID = cid

		// In the loop, do not pass the resp, because it only receives response once.
		// It everything is ok, send ok response at last out of the loop.
		if err := c.connAndExec(ctx, cn, e.stmt, nil, protocolMemoryBackground); err != nil {
			c.log.Error("failed to execute upgrade query", zap.Error(err))
			c.sendErr(ctx, err, resp)
			return err
		}
	}
	if resp != nil {
		sendRespContext(ctx, makeOKPacket(8), resp)
	}
	return nil
}

// Close implements the ClientConn interface.
func (c *clientConn) Close() error {
	if c.mysqlProto != nil {
		tcpConn := c.mysqlProto.GetTcpConnection()
		if tcpConn != nil {
			if err := tcpConn.Close(); err != nil && !logutil.IsExpectedConnectionCloseError(err) {
				c.log.Error("failed to close tcp connection", zap.String("phase", "cleanup"), zap.Error(err))
			}
		}
		c.mysqlProto.Close()
	}
	c.handshakePackRelease.Do(func() {
		c.handshakePackMu.Lock()
		defer c.handshakePackMu.Unlock()
		c.handshakePackClosed = true
		if c.handshakePayloadAllocation == nil || c.sessionAllocator == nil {
			c.handshakePack = nil
			return
		}
		c.sessionAllocator.Free(c.handshakePayloadAllocation)
		c.handshakePayloadAllocation = nil
		c.handshakePack = nil
	})
	return nil
}

// connectWithHandshakePack holds a read lease for the complete synchronous
// Connect call. ServerConn.HandleHandshake guarantees that its worker has
// stopped before Connect returns, including on timeout, so releasing this
// lease is also the terminal point for every payload reader.
func (c *clientConn) connectWithHandshakePack(
	connect func(*frontend.Packet) (ServerConn, []byte, error),
) (ServerConn, []byte, error) {
	c.handshakePackMu.RLock()
	defer c.handshakePackMu.RUnlock()
	if c.handshakePackClosed {
		return nil, nil, moerr.NewInternalErrorNoCtx("client handshake packet is unavailable")
	}
	return connect(c.handshakePack)
}

func (c *clientConn) connectToBackendContext(
	ctx context.Context,
	source transferSource,
) (ServerConn, error) {
	prevAdd := source.addr
	if ctx == nil {
		ctx = context.Background()
	}
	// Testing path.
	if c.testHelper.connectToBackendContext != nil {
		return c.testHelper.connectToBackendContext(ctx)
	}
	if c.testHelper.connectToBackend != nil {
		return c.testHelper.connectToBackend()
	}

	if c.router == nil {
		v2.ProxyConnectCommonFailCounter.Inc()
		return nil, moerr.NewInternalErrorNoCtx("no router available")
	}

	if resolver, ok := c.router.(computeGroupResolver); ok && prevAdd == "" {
		if err := resolver.resolveComputeGroup(ctx, &c.clientInfo); err != nil {
			v2.ProxyConnectRouteFailCounter.Inc()
			if cause := operationContextCause(ctx); cause != nil {
				return nil, cause
			}
			c.log.Error("route failed", zap.Error(err))
			return nil, err
		}
	}

	var sc ServerConn
	var cachePopErr error
	// If connCache is enabled, try to get connection from the cache.
	// NB: Cache reuse is only valid for first login. During connection
	// migration (prevAdd != ""), we must build a fresh backend connection and
	// migrate session state from the previous CN.
	if c.connCache != nil && prevAdd == "" {
		// Cache authentication is performed by CN against the current catalog;
		// carry the exact handshake principal and requested database alongside the
		// immutable cache identity.
		c.clientInfo.userInput = c.mysqlProto.GetUserName()
		c.clientInfo.database = c.mysqlProto.GetDatabaseName()
		// Plugin routing decisions may depend on Username / OriginIP and other
		// per-login context not captured by the connCache key. Never reuse a
		// cached backend session in front of a plugin router.
		if _, pluginMode := c.router.(*pluginRouter); pluginMode {
			goto skipConnCache
		}
		// Cache reauthentication drops connection attributes. Forward the full
		// handshake so CN can reject lossy sequence exports by mysqldump.
		if c.mysqlProto.GetConnectAttrs()["program_name"] == "mysqldump" {
			goto skipConnCache
		}
		if contextual, ok := c.connCache.(identityContextConnCacheWithError); ok {
			cacheCtx, cancel := context.WithTimeout(ctx, defaultTransferTimeout)
			sc, cachePopErr = contextual.PopContextWithIdentityError(
				cacheCtx,
				c.clientInfo.hash,
				c.connID,
				c.mysqlProto.GetSalt(),
				c.mysqlProto.GetAuthResponse(),
				c.clientInfo,
				c.cacheReuseIdentity(),
			)
			cancel()
		} else if contextual, ok := c.connCache.(identityContextConnCache); ok {
			cacheCtx, cancel := context.WithTimeout(ctx, defaultTransferTimeout)
			sc = contextual.PopContextWithIdentity(
				cacheCtx,
				c.clientInfo.hash,
				c.connID,
				c.mysqlProto.GetSalt(),
				c.mysqlProto.GetAuthResponse(),
				c.clientInfo,
				c.cacheReuseIdentity(),
			)
			cancel()
		} else if contextual, ok := c.connCache.(contextConnCache); ok {
			cacheCtx, cancel := context.WithTimeout(ctx, defaultTransferTimeout)
			sc = contextual.PopContext(
				cacheCtx,
				c.clientInfo.hash,
				c.connID,
				c.mysqlProto.GetSalt(),
				c.mysqlProto.GetAuthResponse(),
				c.clientInfo,
			)
			cancel()
		} else if identityCache, ok := c.connCache.(identityConnCache); ok {
			sc = identityCache.PopWithIdentity(
				c.clientInfo.hash,
				c.connID,
				c.mysqlProto.GetSalt(),
				c.mysqlProto.GetAuthResponse(),
				c.clientInfo,
				c.cacheReuseIdentity(),
			)
		} else {
			sc = c.connCache.Pop(
				c.clientInfo.hash,
				c.connID,
				c.mysqlProto.GetSalt(),
				c.mysqlProto.GetAuthResponse(),
				c.clientInfo,
			)
		}
		if cachePopErr != nil {
			return nil, cachePopErr
		}
		if sc != nil && !serverConnCacheReauthenticated(sc) {
			// Legacy or standalone caches that did not reauthenticate through CN
			// only reset the backend; restore the requested database here.
			if db := c.mysqlProto.GetDatabaseName(); db != "" {
				ok, err := execStmtWithContext(ctx, sc, internalStmt{
					cmdType: cmdQuery,
					s:       "use " + sqlquote.Ident(db),
				}, nil)
				if err != nil || !ok {
					_ = sc.Close()
					sc = nil
					if cause := operationContextCause(ctx); cause != nil {
						return nil, cause
					}
				}
				if sc != nil {
					// USE is the final control read before this cached backend is
					// handed to the long-lived tunnel. Clear its phase deadline so
					// normal tunnel traffic is not terminated by the restore timeout.
					if err := clearServerConnReadDeadline(sc); err != nil {
						_ = sc.Close()
						sc = nil
						if cause := operationContextCause(ctx); cause != nil {
							return nil, cause
						}
					}
				}
			}
		}
		if sc != nil {
			// Pop transfers the physical backend, but serverConn and connManager
			// still name its terminal originating tunnel. Move both owners to this
			// generation before any client-visible success or tunnel allocation.
			if !rebindServerConnTunnel(sc, c.tun) {
				_ = sc.Close()
				return nil, errPipeClosed
			}
			if err := c.bindAuthenticatedTenant(); err != nil {
				_ = sc.Close()
				return nil, err
			}
			if err := c.sendPacketToClient(sc.GetConnResponse(), sc); err != nil {
				return nil, err
			}
			v2.ProxyConnectSuccessCounter.Inc()
			return sc, nil
		}
	}
skipConnCache:

	var greetingRetry greetingRetry
	badCNServers := make(map[string]struct{})
	// timeoutCNServers tracks CN servers that failed due to timeout.
	// This helps distinguish between "CN is busy" vs "CN is down".
	timeoutCNServers := make(map[string]struct{})
	if prevAdd != "" {
		badCNServers[prevAdd] = struct{}{}
	}
	filterFn := func(str string) bool {
		if _, ok := badCNServers[str]; ok {
			return true
		}
		return false
	}

	var err error
	var cn *CNServer
	var r []byte
	var lastUnavailableErr *backendHandshakeInfo
	var lastUnavailableCN string
	for {
		if err := operationContextCause(ctx); err != nil {
			return nil, err
		}
		// Select the best CN server from backend.
		//
		// NB: The selected CNServer must have label hash in it.
		if prevAdd == "" {
			cn, err = c.router.Route(ctx, c.sid, c.clientInfo, filterFn)
		} else if tr, ok := c.router.(transferRouter); ok {
			cn, err = tr.RouteForTransfer(ctx, c.sid, c.clientInfo, source, filterFn)
		} else {
			cn, err = c.router.Route(ctx, c.sid, c.clientInfo, filterFn)
		}
		if err != nil {
			if isTransferRefusal(err) {
				return nil, err
			}
			if prevAdd == "" && err == noCNServerErr && greetingRetry.reopen(badCNServers) {
				// Re-enter normal routing, including the context and health checks.
				continue
			}
			v2.ProxyConnectRouteFailCounter.Inc()
			if cause := operationContextCause(ctx); cause != nil {
				return nil, cause
			}
			if prevAdd == "" && lastUnavailableErr != nil && isCandidateExhaustionRouteErr(err) {
				c.log.Error("all candidate CN servers returned transient handshake error",
					zap.String("last_cn_uuid", lastUnavailableCN),
					zap.Uint16("mysql_err_code", lastUnavailableErr.errCode),
					zap.String("sql_state", lastUnavailableErr.sqlState),
					zap.String("mysql_err_msg", lastUnavailableErr.message),
					zap.Error(err))
				if writeErr := c.sendPacketToClient(lastUnavailableErr.payload, nil); writeErr != nil {
					return nil, writeErr
				}
				return nil, markClientNotified(withCode(lastUnavailableErr.asError(), codeServerUnavailable))
			}
			// Check if all failed CN servers were due to timeout.
			// If so, return a more specific error message.
			if len(timeoutCNServers) > 0 && len(timeoutCNServers) == len(badCNServers) {
				c.log.Error("all CN servers are busy (timeout)",
					zap.Int("timeout_count", len(timeoutCNServers)),
					zap.Any("timeout_servers", timeoutCNServers))
				return nil, allCNServersBusyErr
			}
			c.log.Error("route failed", zap.Error(err))
			return nil, err
		}
		// We have to set connection ID after cn is returned.
		cn.loadUser = c.clientInfo.username
		cn.connID = c.connID

		// Set the salt value of cn server.
		cn.salt = c.mysqlProto.GetSalt()

		// Update the internal connection.
		cn.internalConn = containIP(c.ipNetList, c.clientInfo.originIP)
		cn.clientAddr = fmt.Sprintf("%s:%d", c.clientInfo.originIP.String(), c.clientInfo.originPort)

		// After select a CN server, we try to connect to it. If connect
		// fails, and it is a retryable error, we reselect another CN server.
		// Route-selected new-session connects should feed timeout/overload
		// feedback into the CN health breaker; internal/admin connects use
		// plain Router.Connect and intentionally do not.
		capFlags := uint32(frontend.CLIENT_PROTOCOL_41)
		if prevAdd == "" {
			sc, r, err = c.connectWithHandshakePack(
				func(pack *frontend.Packet) (ServerConn, []byte, error) {
					capFlags = handshakePacketCapability(pack)
					return connectRouterWithContext(ctx, c.router, cn, pack, c.tun, true)
				},
			)
		} else {
			// Session transfer / migration must not feed success/failure back
			// into the global CN breaker. It is control-plane traffic, not a
			// Route-selected new-session connect.
			sc, r, err = c.connectWithHandshakePack(
				func(pack *frontend.Packet) (ServerConn, []byte, error) {
					capFlags = handshakePacketCapability(pack)
					return connectRouterWithContext(ctx, c.router, cn, pack, c.tun, false)
				},
			)
		}
		if err != nil {
			if cn.reservation != nil {
				cn.reservation.cancelSelection(cn)
			}
			// Release any half-open probe reserved by Route if connect returned
			// early (e.g. context canceled before router.connect or closed
			// handshakePack). releaseProbe is idempotent when router.connect
			// already reported success/failure/release.
			if prevAdd == "" {
				releaseRouterProbe(c.router, cn)
			}
			if cause := operationContextCause(ctx); cause != nil {
				return nil, cause
			}
			if isRetryableErr(err) {
				var ce *connectErr
				if errors.As(err, &ce) && ce.backendErr != nil {
					infoCopy := *ce.backendErr
					lastUnavailableErr = &infoCopy
					lastUnavailableCN = cn.uuid
				}
				v2.ProxyConnectRetryCounter.Inc()
				greetingRetry.record(cn.addr, err)
				badCNServers[cn.addr] = struct{}{}
				// Track if this failure was due to timeout.
				if isTimeoutErr(err) {
					timeoutCNServers[cn.addr] = struct{}{}
				}
				c.log.Warn("failed to connect to CN server, will retry",
					zap.String("current server uuid", cn.uuid),
					zap.String("current server address", cn.addr),
					zap.Bool("timeout", isTimeoutErr(err)),
					zap.Any("bad backend servers", badCNServers),
					zap.String("client->proxy",
						fmt.Sprintf("%s -> %s", c.RawConn().RemoteAddr(),
							c.RawConn().LocalAddr())),
					zap.Error(err),
				)
				continue
			}
			var rejected *backendHandshakeRejectedErr
			if errors.As(err, &rejected) {
				c.log.Error("backend handshake rejected",
					zap.String("cn_uuid", cn.uuid),
					zap.String("cn_addr", cn.addr),
					zap.Uint16("mysql_err_code", rejected.info.errCode),
					zap.String("sql_state", rejected.info.sqlState),
					zap.String("mysql_err_msg", rejected.info.message),
				)
				return c.finishRejectedBackendHandshake(prevAdd, rejected.info)
			}
			v2.ProxyConnectCommonFailCounter.Inc()
			c.log.Error("failed to connect to CN server, cannot retry",
				zap.String("cn_uuid", cn.uuid),
				zap.String("cn_addr", cn.addr),
				zap.Error(err))
			return nil, err
		}

		info := classifyBackendHandshakeWithCap(r, capFlags)
		switch info.class {
		case backendHandshakeAccepted:
			if prevAdd == "" {
				// The tenant name parsed from the login packet is only a claim until
				// the backend accepts the credentials. Bind its quota after that
				// authentication boundary, but before exposing the OK packet to the
				// client. Global admission already bounds this pre-auth work.
				if err := c.bindAuthenticatedTenant(); err != nil {
					if sc != nil {
						_ = sc.Close()
					}
					return nil, err
				}
				if err := c.sendPacketToClient(r[4:], sc); err != nil {
					return nil, err
				}
			} else {
				if err := c.migrateConnContext(ctx, prevAdd, sc); err != nil {
					if sc != nil {
						closeErr := sc.Close()
						if closeErr != nil {
							c.log.Error("failed to close server connection", zap.Error(closeErr))
						}
					}
					if cause := operationContextCause(ctx); cause != nil {
						return nil, cause
					}
					c.log.Error("failed to migrate connection to cn, will retry",
						zap.Uint32("conn ID", c.connID),
						zap.String("current uuid", cn.uuid),
						zap.String("current addr", cn.addr),
						zap.Any("bad backend servers", badCNServers),
						zap.Int64("goId", goid.Get()),
						zap.Error(err),
					)
					badCNServers[cn.addr] = struct{}{}
					continue
				}
			}
			v2.ProxyConnectSuccessCounter.Inc()
			return sc, nil

		case backendHandshakeUnavailable:
			if sc != nil {
				if closeErr := sc.Close(); closeErr != nil {
					c.log.Error("failed to close server connection", zap.Error(closeErr))
				}
			}
			if cn.reservation != nil {
				cn.reservation.cancelSelection(cn)
			}
			if prevAdd == "" {
				releaseRouterProbe(c.router, cn)
			}
			infoCopy := info
			lastUnavailableErr = &infoCopy
			lastUnavailableCN = cn.uuid
			v2.ProxyConnectRetryCounter.Inc()
			greetingRetry.record(cn.addr, nil)
			badCNServers[cn.addr] = struct{}{}
			c.log.Warn("backend CN returned transient handshake error, will retry",
				zap.String("cn_uuid", cn.uuid),
				zap.String("cn_addr", cn.addr),
				zap.Uint16("mysql_err_code", info.errCode),
				zap.String("sql_state", info.sqlState),
				zap.String("mysql_err_msg", info.message),
			)
			continue

		case backendHandshakeRejected:
			if sc != nil {
				if closeErr := sc.Close(); closeErr != nil {
					c.log.Error("failed to close server connection", zap.Error(closeErr))
				}
			}
			if cn.reservation != nil {
				cn.reservation.cancelSelection(cn)
			}
			if prevAdd == "" {
				releaseRouterProbe(c.router, cn)
			}
			c.log.Error("backend handshake rejected",
				zap.String("cn_uuid", cn.uuid),
				zap.String("cn_addr", cn.addr),
				zap.Uint16("mysql_err_code", info.errCode),
				zap.String("sql_state", info.sqlState),
				zap.String("mysql_err_msg", info.message),
			)
			return c.finishRejectedBackendHandshake(prevAdd, info)

		default:
			c.log.Error("the response from cn server is not correct",
				zap.String("cn_uuid", cn.uuid),
				zap.String("cn_addr", cn.addr),
				zap.Int("length", len(r)),
				zap.Bool("auth_switch", info.authSwitch))
			if sc != nil {
				closeErr := sc.Close()
				if closeErr != nil {
					c.log.Error("failed to close server connection", zap.Error(closeErr))
				}
			}
			if cn.reservation != nil {
				cn.reservation.cancelSelection(cn)
			}
			if prevAdd == "" {
				releaseRouterProbe(c.router, cn)
			}
			v2.ProxyConnectCommonFailCounter.Inc()
			return nil, moerr.NewInternalErrorNoCtx("the response from cn server is not correct")
		}
	}
}

func (c *clientConn) finishRejectedBackendHandshake(
	prevAdd string,
	info backendHandshakeInfo,
) (ServerConn, error) {
	err := info.asError()
	if info.errCode == moerr.ER_ACCESS_DENIED_ERROR {
		err = withCode(err, codeAuthFailed)
	}
	if prevAdd != "" {
		v2.ProxyConnectCommonFailCounter.Inc()
		return nil, err
	}
	if writeErr := c.sendPacketToClient(info.payload, nil); writeErr != nil {
		return nil, writeErr
	}
	v2.ProxyConnectCommonFailCounter.Inc()
	return nil, markClientNotified(err)
}

func (c *clientConn) sendPacketToClient(r []byte, sc ServerConn) error {
	// r is the packet received from CN server, send r to client.
	if err := c.mysqlProto.WritePacket(r); err != nil {
		c.log.Error("failed to write packet to client", zap.Error(err))
		v2.ProxyConnectCommonFailCounter.Inc()
		if sc != nil {
			closeErr := sc.Close()
			if closeErr != nil {
				c.log.Error("failed to close server connection", zap.Error(closeErr))
			}
		}
		return markClientNotified(err)
	}
	return nil
}

// readPacket reads MySQL packets from clients. It is mainly used in
// handshake phase.
func (c *clientConn) readPacket() (*frontend.Packet, error) {
	return c.readPacketBefore(time.Now().Add(c.clientHandshakeTimeout))
}

func (c *clientConn) readPacketBefore(deadline time.Time) (*frontend.Packet, error) {
	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return nil, context.DeadlineExceeded
		}
		msg, err := c.conn.Read(goetty.ReadOptions{Timeout: remaining})
		if err != nil {
			var packetErr *mysqlPacketDecodeError
			if errors.As(err, &packetErr) {
				c.mysqlProto.SetSequenceID(packetErr.sequenceID + 1)
			}
			return nil, err
		}
		if proxyAddr, ok := msg.(*ProxyAddr); ok {
			if c.mysqlPacketReceived {
				return nil, moerr.NewInvalidInputNoCtx("PROXY protocol header after MySQL packet")
			}
			if c.proxyHeaderReceived {
				return nil, moerr.NewInvalidInputNoCtx("duplicate PROXY protocol header")
			}
			c.proxyHeaderReceived = true
			if proxyAddr.SourceAddress != nil {
				c.clientInfo.originIP = proxyAddr.SourceAddress
				c.clientInfo.originPort = proxyAddr.SourcePort
			}
			continue
		}
		packet, ok := msg.(*frontend.Packet)
		if !ok {
			return nil, moerr.NewInternalError(c.ctx, "message is not a Packet")
		}
		c.mysqlPacketReceived = true
		return packet, nil
	}
}

// nextClientConnID increases baseConnID by 1 and returns the result.
func nextClientConnID() uint32 {
	return atomic.AddUint32(&clientBaseConnID, 1)
}

// genConnID is used to generate globally unique connection ID.
func (c *clientConn) genConnID() (uint32, error) {
	if c.haKeeperClient == nil {
		return nextClientConnID(), nil
	}
	ctx, cancel := context.WithTimeoutCause(c.ctx, time.Second*3, moerr.CauseGenConnID)
	defer cancel()
	// Use the same key with frontend module to make sure the connection ID
	// is unique globally.
	connID, err := c.haKeeperClient.AllocateIDByKey(ctx, frontend.ConnIDAllocKey)
	if err != nil {
		return 0, moerr.AttachCause(ctx, err)
	}
	// Convert uint64 to uint32 to adapt MySQL protocol.
	return uint32(connID), nil
}
