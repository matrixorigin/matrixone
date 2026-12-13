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
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/petermattis/goid"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/log"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/matrixorigin/matrixone/pkg/util/errutil"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
)

const (
	// The default transfer timeout is 10s.
	defaultTransferTimeout = time.Second * 10

	connClientName = "client"
	connServerName = "server"

	pipeClientToServer = "c2s"
	pipeServerToClient = "s2c"

	minSequenceID = 0
	maxSequenceID = 255
)

var (
	// errPipeClosed indicates that the pipe has been closed.
	errPipeClosed = moerr.NewInternalErrorNoCtx("pipe has been closed")
)

type tunnelOption func(*tunnel)

func withRebalancer(r *rebalancer) tunnelOption {
	return func(t *tunnel) {
		t.rebalancer = r
	}
}

func withRebalancePolicy(policy RebalancePolicy) tunnelOption {
	return func(t *tunnel) {
		t.rebalancePolicy = policy
	}
}

func withRealConn() tunnelOption {
	return func(t *tunnel) {
		t.realConn = true
	}
}

func withConnCacheEnabled(v bool) tunnelOption {
	return func(t *tunnel) {
		t.connCacheEnabled = v
	}
}

// withCacheReuseBarrier prevents a cached backend from being reused until the
// originating handler has finished all of its tunnel cleanup. Closing the
// tunnel is only the terminal linearization point; pipe and handler defers may
// still hold references to that generation afterwards.
func withCacheReuseBarrier() tunnelOption {
	return func(t *tunnel) {
		t.cacheReuseReady = make(chan struct{})
	}
}

type transferType uint8

const (
	noTransferIntent transferType = iota
	transferByRebalance
	transferByEvacuation
	transferByScaling
)

// tunnel is used to forward client message to CN server.
type tunnel struct {
	ctx       context.Context
	ctxCancel context.CancelFunc
	logger    *log.MOLogger
	// errC is a channel indicates the tunnel error.
	errC chan error
	// cc is the client connection which this tunnel holds.
	cc ClientConn
	// reqC is the event request channel. Events may be happened in tunnel data flow,
	// and need to be handled in client connection.
	reqC chan IEvent
	// respC is the event response channel.
	respC chan []byte
	// closeOnce controls the close function to close tunnel only once.
	closeOnce sync.Once
	// cacheReuseReady is closed by the owning handler after all work from this
	// tunnel generation has stopped. A cached backend must not execute commands
	// for its next client before this barrier, or stale pipes can access the
	// reused transport concurrently.
	cacheReuseReady     chan struct{}
	cacheReuseReadyOnce sync.Once
	// counterSet counts the events in proxy.
	counterSet *counterSet
	// the global rebalancer.
	rebalancer *rebalancer
	// transferProactive means that the connection transfer is more proactive.
	rebalancePolicy RebalancePolicy
	// connCacheEnabled indicates if the connection cache is enabled.
	connCacheEnabled bool
	// realConn indicates the connection in the tunnel is a real network
	// connection but not a net.Pipe. It is used for testing. If it does NOt
	// run in testing, the Close() method does not to be called, as it is
	// closed in goetty module.
	realConn bool

	// transferIntent holds the reason to retry an unsafe transfer at the
	// next safe response boundary. Passive rebalance reserves this for drains.
	transferIntent atomic.Uint32
	// A zero deadline waits for client activity. A nonzero deadline rate
	// limits new attempts after changes that may have no client response.
	migrationRetryAt atomic.Pointer[time.Time]
	// expectedCacheQuit indicates this tunnel already intercepted a client QUIT
	// for connection caching, so the follow-up client EOF should not tear down
	// the backend session that is being cached.
	expectedCacheQuit atomic.Bool
	// expectedClientQuit indicates the client sent COM_QUIT. It covers both
	// the conn-cache path above and the non-cache path where COM_QUIT is
	// forwarded to CN.
	expectedClientQuit atomic.Bool
	// requestBoundary is the authoritative request/response ownership state.
	// It deliberately becomes permanently unsafe for this tunnel generation if
	// a client pipelines commands: the MySQL command protocol is sequential and
	// retaining a queue here would let an unauthenticated peer grow proxy memory.
	requestBoundary struct {
		sync.Mutex
		inFlight                 bool
		ambiguous                bool
		silentPending            bool
		responseUncertain        bool
		command                  frontend.CommandType
		phase                    responsePhase
		legacyResultEOFSeen      bool
		prepareMetadataRemaining uint32
		pendingSet               pendingSet
		replayUnsafe             bool
	}
	clientDeprecatesEOF bool

	mu struct {
		sync.Mutex
		// closed is the terminal generation state. It shares this lock with
		// backend publication so a replacement can never become reachable after
		// Close has selected the resources it owns.
		closed bool
		// started indicates that the tunnel has started.
		started bool
		// inTransfer means a transfer of server connection is in progress.
		inTransfer bool

		// sc is the server connection which this tunnel holds. when the connection transfer,
		// close the old one.
		sc ServerConn
		// clientConn is the connection between client and proxy.
		clientConn *MySQLConn
		// serverConn is the connection between server and proxy.
		serverConn *MySQLConn
		// There are two pipes in a tunnel: client to server and server to client,
		// which controls the data flow.
		// csp is a pipe from client to server.
		csp *pipe
		// scp is a pipe from server to client.
		scp *pipe
	}

	//id of the goroutine that runs tunnel
	goId int64
}

// newTunnel creates a tunnel.
func newTunnel(ctx context.Context, logger *log.MOLogger, cs *counterSet, opts ...tunnelOption) *tunnel {
	ctx, cancel := context.WithCancel(ctx)
	t := &tunnel{
		ctx:       ctx,
		ctxCancel: cancel,
		logger:    logger,
		errC:      make(chan error, 1),
		// We need to handle events synchronously, so this channel has no buffer.
		reqC: make(chan IEvent),
		// response channel should have buffer, because it is handled in the same
		// for-select with reqC.
		respC: make(chan []byte, 10),
		// set the counter set.
		counterSet: cs,
		goId:       goid.Get(),
	}
	for _, opt := range opts {
		opt(t)
	}
	return t
}

// run starts the tunnel, make the data between client and server flow in it.
func (t *tunnel) run(cc ClientConn, sc ServerConn) error {
	if provider, ok := cc.(interface{ GetCapability() uint32 }); ok {
		t.clientDeprecatesEOF = provider.GetCapability()&frontend.CLIENT_DEPRECATE_EOF != 0
	}
	digThrough := func() error {
		t.mu.Lock()
		defer t.mu.Unlock()

		if t.ctx.Err() != nil {
			return t.ctx.Err()
		}
		t.cc = cc
		t.mu.sc = sc
		t.logger = t.logger.With(zap.Uint32("conn ID", cc.ConnID()), zap.Int64("tunnel goId", t.goId))
		t.mu.clientConn = newMySQLConn(
			connClientName,
			cc.RawConn(),
			0,
			t.reqC,
			t.respC,
			t.connCacheEnabled,
			cc.ConnID(),
		)
		t.mu.serverConn = newMySQLConn(
			connServerName,
			sc.RawConn(),
			0,
			t.reqC,
			t.respC,
			t.connCacheEnabled,
			sc.ConnID(),
		)

		// Create the pipes from client to server and server to client.
		t.mu.csp = t.newPipe(pipeClientToServer, t.mu.clientConn, t.mu.serverConn)
		t.mu.scp = t.newPipe(pipeServerToClient, t.mu.serverConn, t.mu.clientConn)

		return nil
	}

	if err := digThrough(); err != nil {
		return moerr.NewInternalErrorNoCtxf("set up tunnel failed: %v", err)
	}
	if err := t.kickoff(); err != nil {
		return moerr.NewInternalErrorNoCtxf("kickoff pipe failed: %v", err)
	}

	func() {
		t.mu.Lock()
		defer t.mu.Unlock()
		t.mu.started = true
	}()

	return nil
}

// getPipes returns the pipes.
func (t *tunnel) getPipes() (*pipe, *pipe) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.mu.csp, t.mu.scp
}

// getConns returns the client connection and server connection.
func (t *tunnel) getConns() (*MySQLConn, *MySQLConn) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.mu.clientConn, t.mu.serverConn
}

// getServerConn returns the ServerConn in the tunnel.
func (t *tunnel) getServerConn() ServerConn {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.mu.sc
}

func (t *tunnel) markExpectedCacheQuit() {
	if t != nil {
		t.expectedCacheQuit.Store(true)
		t.markExpectedClientQuit()
	}
}

func (t *tunnel) hasExpectedCacheQuit() bool {
	return t != nil && t.expectedCacheQuit.Load()
}

func (t *tunnel) markExpectedClientQuit() {
	if t != nil {
		t.expectedClientQuit.Store(true)
	}
}

func (t *tunnel) hasExpectedClientQuit() bool {
	return t != nil && t.expectedClientQuit.Load()
}

func (t *tunnel) waitCacheReuseReady(ctx context.Context) error {
	if t == nil || t.cacheReuseReady == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-t.cacheReuseReady:
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

func (t *tunnel) markCacheReuseReady() {
	if t == nil || t.cacheReuseReady == nil {
		return
	}
	t.cacheReuseReadyOnce.Do(func() {
		close(t.cacheReuseReady)
	})
}

// A silent command does not claim a response slot. Its optional errors
// must still be drained before returning the backend to the pool.
func (t *tunnel) canReuseBackend() bool {
	if t == nil {
		return true
	}
	s := &t.requestBoundary
	s.Lock()
	defer s.Unlock()
	return !s.inFlight && !s.ambiguous && !s.silentPending && !s.responseUncertain
}

func (t *tunnel) trackSilentCommand() {
	s := &t.requestBoundary
	s.Lock()
	defer s.Unlock()
	if s.inFlight {
		s.ambiguous = true
		s.pendingSet = pendingSet{}
	}
	s.silentPending = true
}

// The sequential protocol needs only one pending SET per tunnel. A failed
// packet may have applied a prefix, so its journal is unsafe for the
// remainder of this client session, even after later commands succeed.
type pendingSet struct {
	journal   *migration
	stmt      string
	remaining int
}

type responsePhase uint8

const (
	responsePhaseFirst responsePhase = iota
	responsePhaseResult
	responsePhaseLocalInfile
	responsePhasePrepareMetadata
)

func commandHasNoResponse(cmd frontend.CommandType) bool {
	// A successful COM_STMT_CLOSE is silent. Its optional ERR cannot be
	// reliably distinguished from an ERR for the next command.
	return cmd == frontend.COM_QUIT ||
		cmd == frontend.COM_STMT_SEND_LONG_DATA ||
		cmd == frontend.COM_STMT_CLOSE
}

// trackClientRequest reports whether this command claimed the request slot.
func (t *tunnel) trackClientRequest(msg []byte) bool {
	msg = firstMySQLPacketPrefix(msg)
	if t == nil || len(msg) < preRecvLen || msg[3] != 0 {
		return false
	}
	cmd := frontend.CommandType(msg[4])
	if cmd != frontend.COM_QUIT && commandHasNoResponse(cmd) {
		t.trackSilentCommand()
	}
	if commandHasNoResponse(cmd) {
		return false
	}

	t.requestBoundary.Lock()
	defer t.requestBoundary.Unlock()
	if t.requestBoundary.inFlight {
		// MySQL commands are sequential. Once a peer pipelines two commands we
		// keep this generation non-cacheable instead of retaining an unbounded
		// command queue or guessing which response belongs to which request.
		t.requestBoundary.pendingSet = pendingSet{}
		t.requestBoundary.ambiguous = true
		return false
	}
	t.requestBoundary.inFlight = true
	t.requestBoundary.command = cmd
	if cmd == frontend.COM_STMT_EXECUTE {
		// Binary execution has no SQL for the session journal to inspect.
		t.requestBoundary.replayUnsafe = true
	}
	t.requestBoundary.phase = responsePhaseFirst
	t.requestBoundary.legacyResultEOFSeen = false
	t.requestBoundary.prepareMetadataRemaining = 0
	return true
}

// discardConsumedRequest releases a slot reserved for a command handled by
// Proxy itself. A pipelined generation remains unsafe for transfer and reuse.
func (t *tunnel) discardConsumedRequest() {
	t.requestBoundary.Lock()
	defer t.requestBoundary.Unlock()
	if !t.requestBoundary.ambiguous {
		t.finishTrackedResponseLocked(0)
	}
}

func (t *tunnel) hasInFlightClientRequest() bool {
	if t == nil {
		return false
	}
	t.requestBoundary.Lock()
	defer t.requestBoundary.Unlock()
	return t.requestBoundary.inFlight || t.requestBoundary.ambiguous
}

func (t *tunnel) finishTrackedResponseLocked(status uint16) {
	s := &t.requestBoundary
	more := status&frontend.SERVER_MORE_RESULTS_EXISTS != 0
	if pending := &s.pendingSet; pending.journal != nil {
		pending.remaining--
		if more != (pending.remaining > 0) {
			// A premature terminal response or extra result doesn't prove
			// which statements the CN executed.
			s.replayUnsafe = true
		}
		if !more || s.replayUnsafe {
			if !s.replayUnsafe && pending.stmt != "" {
				pending.journal.recordSetVar(pending.stmt)
			}
			s.pendingSet = pendingSet{}
		}
	}
	if more {
		t.requestBoundary.phase = responsePhaseFirst
		t.requestBoundary.legacyResultEOFSeen = false
		return
	}
	t.requestBoundary.inFlight = false
	t.requestBoundary.command = 0
	t.requestBoundary.phase = responsePhaseFirst
	t.requestBoundary.legacyResultEOFSeen = false
	t.requestBoundary.prepareMetadataRemaining = 0
}

// trackServerResponse reports whether the packet belongs to a command whose
// reply must leave the pipe's transaction status unchanged.
func (t *tunnel) trackServerResponse(msg []byte) (preserveTxnStatus bool) {
	if t == nil {
		return false
	}
	msg = firstMySQLPacketPrefix(msg)
	if len(msg) < preRecvLen {
		return false
	}
	t.requestBoundary.Lock()
	defer t.requestBoundary.Unlock()
	s := &t.requestBoundary
	if s.silentPending && !s.inFlight {
		// A burst of silent commands can produce several errors. Only
		// a reply to a response-bearing command establishes a boundary.
		return false
	}
	if !s.inFlight || (s.silentPending && isErrPacket(msg)) {
		// A stray response or an ERR that could belong to either command
		// breaks attribution. Finish tracking the wire command as usual,
		// but never confirm another SET or reuse this backend.
		s.responseUncertain = true
		s.replayUnsafe = true
	}
	if isErrPacket(msg) && s.pendingSet.journal != nil {
		s.replayUnsafe = true
		s.pendingSet = pendingSet{}
	}
	s.silentPending = false
	if !s.inFlight || s.ambiguous {
		return false
	}
	if isErrPacket(msg) {
		preserve := s.command == frontend.COM_STATISTICS
		t.finishTrackedResponseLocked(0)
		return preserve
	}
	if s.command == frontend.COM_STATISTICS {
		// Statistics returns one text packet without transaction status flags.
		t.finishTrackedResponseLocked(0)
		return true
	}

	switch s.phase {
	case responsePhasePrepareMetadata:
		if s.prepareMetadataRemaining > 0 {
			s.prepareMetadataRemaining--
		}
		if s.prepareMetadataRemaining == 0 {
			t.finishTrackedResponseLocked(0)
		}
		return false
	case responsePhaseLocalInfile:
		if status, ok := okPacketStatus(msg); ok {
			t.finishTrackedResponseLocked(status)
		}
		return false
	case responsePhaseResult:
		if t.clientDeprecatesEOF {
			if status, ok := eofOKPacketStatus(msg); ok {
				t.finishTrackedResponseLocked(status)
			}
			return false
		}
		status, ok := legacyEOFPacketStatus(msg)
		if !ok {
			return false
		}
		if !s.legacyResultEOFSeen {
			s.legacyResultEOFSeen = true
			return false
		}
		t.finishTrackedResponseLocked(status)
		return false
	}

	if s.command == frontend.COM_STMT_PREPARE && len(msg) > 4 && msg[4] == 0 {
		remaining, ok := prepareMetadataPacketCount(msg, t.clientDeprecatesEOF)
		if !ok {
			return false
		}
		if remaining == 0 {
			t.finishTrackedResponseLocked(0)
		} else {
			s.phase = responsePhasePrepareMetadata
			s.prepareMetadataRemaining = remaining
		}
		return false
	}
	if status, ok := okPacketStatus(msg); ok {
		t.finishTrackedResponseLocked(status)
		return false
	}
	if s.command == frontend.COM_FIELD_LIST || s.command == frontend.COM_STMT_FETCH {
		if status, ok := legacyEOFPacketStatus(msg); ok {
			t.finishTrackedResponseLocked(status)
		} else if status, ok := eofOKPacketStatus(msg); ok {
			t.finishTrackedResponseLocked(status)
		}
		return false
	}
	if isLoadDataLocalInfileRespPacket(msg) {
		s.phase = responsePhaseLocalInfile
		return false
	}
	// All other first packets begin a result set. Its terminal packet depends
	// on CLIENT_DEPRECATE_EOF; row packets cannot release request ownership.
	s.phase = responsePhaseResult
	return false
}

func wrapPipeSendError(name string, err error) error {
	wrapped := errors.Join(
		moerr.NewInternalErrorNoCtxf("send message error: %v", err),
		err,
	)
	if name == pipeServerToClient && isConnEndErr(err) {
		return withCode(wrapped, codeClientDisconnect)
	}
	return wrapped
}

func (t *tunnel) reportPipeError(err error, defaultCode errorCode) {
	code := getErrorCode(err)
	if code == codeNone {
		code = defaultCode
		err = withCode(err, code)
	}
	switch code {
	case codeClientDisconnect:
		v2.ProxyClientDisconnectCounter.Inc()
	case codeServerDisconnect:
		v2.ProxyServerDisconnectCounter.Inc()
	}
	t.setError(err)
}

// setError tries to set the tunnel error if there is no error.
func (t *tunnel) setError(err error) {
	select {
	case t.errC <- err:
		_ = t.Close()
	default:
	}
}

// kickoff starts up the tunnel
func (t *tunnel) kickoff() error {
	csp, scp := t.getPipes()
	go func() {
		if err := csp.kickoff(t.ctx, scp); err != nil {
			t.reportPipeError(err, codeClientDisconnect)
		}
	}()
	go func() {
		if err := scp.kickoff(t.ctx, csp); err != nil {
			t.reportPipeError(err, codeServerDisconnect)
		}
	}()
	if err := csp.waitReady(t.ctx); err != nil {
		return err
	}
	if err := scp.waitReady(t.ctx); err != nil {
		return err
	}
	return nil
}

// replaceServerConn replaces the CN server.
func (t *tunnel) replaceServerConn(newServerConn *MySQLConn, newSC ServerConn, sync bool) error {
	t.mu.Lock()
	if t.mu.closed {
		t.mu.Unlock()
		// newSC owns the raw backend transport, connManager registration and
		// transient protocol-memory lease. The unpublished MySQL wrapper owns
		// only Go-heap buffers and becomes unreachable on return.
		if newSC != nil {
			_ = newSC.Close()
		} else if newServerConn != nil {
			_ = newServerConn.Close()
		}
		return errPipeClosed
	}
	defer t.mu.Unlock()

	oldServerConn := t.mu.serverConn

	// Preserve bufDst before closing the old connection. It targets the client
	// connection, which is unchanged, and may already contain ordered response
	// bytes from the old backend. Moving the writer preserves those bytes and
	// avoids a blocking network flush while t.mu is held; otherwise Close could
	// queue behind the data path it is supposed to terminate.
	var savedBufDst *bufio.Writer
	if oldServerConn != nil && oldServerConn.msgBuf != nil && oldServerConn.msgBuf.bufDst != nil {
		savedBufDst = oldServerConn.msgBuf.bufDst
		oldServerConn.msgBuf.bufDst = nil // detach before close
	}

	// close the old ones.
	_ = oldServerConn.Close()
	_ = t.mu.sc.Close()

	// set the new ones.
	t.mu.serverConn = newServerConn
	t.mu.sc = newSC
	// The writer targets the unchanged client connection, so it is safe to move
	// for both transfer modes. Reusing it avoids a 64 KiB allocation and leaves
	// no detached writer for the GC after every non-sync migration.
	if savedBufDst != nil {
		t.mu.serverConn.msgBuf.bufDst = savedBufDst
	}

	if sync {
		t.mu.csp.dst = t.mu.serverConn
		t.mu.scp.src = t.mu.serverConn
	} else {
		t.mu.csp = t.newPipe(pipeClientToServer, t.mu.clientConn, t.mu.serverConn)
		t.mu.scp = t.newPipe(pipeServerToClient, t.mu.serverConn, t.mu.clientConn)
	}
	// The new backend is now the one steady backend reserved for this client.
	// Release transient overlap only after the old backend has been closed and
	// every tunnel pointer has been switched.
	if leased, ok := newSC.(interface{ promoteProtocolMemory() }); ok {
		leased.promoteProtocolMemory()
	}
	return nil
}

// canStartTransfer checks whether the transfer can be started.
func (t *tunnel) canStartTransfer(sync bool) bool {
	t.mu.Lock()
	defer t.mu.Unlock()

	// The tunnel has not started.
	if t.mu.closed || !t.mu.started {
		return false
	}

	csp, scp := t.mu.csp, t.mu.scp
	csp.mu.Lock()
	scp.mu.Lock()
	defer csp.mu.Unlock()
	defer scp.mu.Unlock()

	// A silent command has no request slot, but its optional ERR may
	// still be on the old socket. In particular CLOSE leaves lastCmdTime
	// unchanged. Keep both pipes on that socket until ordering is known.
	t.requestBoundary.Lock()
	silentPending := t.requestBoundary.silentPending
	t.requestBoundary.Unlock()
	if silentPending {
		return false
	}

	// The last message must be from server to client.
	if scp.mu.lastCmdTime.Before(csp.mu.lastCmdTime) {
		t.logger.Info("reason: client packet is after server packet")
		return false
	}

	if t.hasInFlightClientRequest() {
		t.logger.Info("reason: client requests are in flight")
		return false
	}

	// We are now in a transaction.
	if !scp.safeToTransferLocked() {
		t.logger.Info("reason: txn status is true")
		return false
	}

	if !sync {
		csp.mu.paused = true
		scp.mu.paused = true
	}

	return true
}

func (t *tunnel) hasTransferIntent() bool {
	return t.transferIntent.Load() != uint32(noTransferIntent)
}

// setTransferIntent is called with t.mu held.
func (t *tunnel) setTransferIntent(typ transferType) {
	if typ != noTransferIntent && typ != transferByScaling && t.rebalancePolicy == RebalancePolicyPassive {
		return
	}
	pending := typ != noTransferIntent
	if hadIntent := t.transferIntent.Swap(uint32(typ)) != uint32(noTransferIntent); hadIntent == pending {
		return
	}
	t.logger.Info("set tunnel transfer intent", zap.Bool("value", pending))
	if pending {
		v2.ProxyConnectionsTransferIntentGauge.Inc()
	} else {
		v2.ProxyConnectionsTransferIntentGauge.Dec()
	}
}

func (t *tunnel) observeMigrationClientActivity(command frontend.CommandType) {
	if command != frontend.COM_PING && command != frontend.COM_QUIT {
		if retry := t.migrationRetryAt.Load(); retry != nil && retry.IsZero() {
			t.migrationRetryAt.CompareAndSwap(retry, nil)
		}
	}
}

const migrationRetryInterval = 10 * time.Second

func (t *tunnel) migrationDeferred(now time.Time) bool {
	retry := t.migrationRetryAt.Load()
	return retry != nil && (retry.IsZero() || now.Before(*retry))
}

func (t *tunnel) deferMigration(err error, now time.Time) {
	var retryAt time.Time
	if isRetryableMigrationRefusal(err) {
		retryAt = now.Add(migrationRetryInterval)
	}
	t.migrationRetryAt.Store(&retryAt)
}

func (t *tunnel) claimTransferIntent() transferType {
	t.mu.Lock()
	defer t.mu.Unlock()
	typ := transferType(t.transferIntent.Load())
	if typ == noTransferIntent || t.mu.closed || t.mu.inTransfer || t.migrationDeferred(time.Now()) {
		return noTransferIntent
	}
	t.mu.inTransfer = true
	return typ
}

// finishTransferAttempt releases a reservation made before the pipes were paused.
// An obsolete attempt clears its own intent. A retry retains the highest
// priority pending reason, with scaling ahead of rebalance.
func (t *tunnel) finishTransferAttempt(typ transferType, retry bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	pending := transferType(t.transferIntent.Load())
	if retry && !t.mu.closed && typ > pending {
		t.setTransferIntent(typ)
	} else if !retry && typ == pending {
		t.setTransferIntent(noTransferIntent)
	}
	t.mu.inTransfer = false
}

func (t *tunnel) finishTransfer(start time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.setTransferIntent(noTransferIntent)
	t.mu.inTransfer = false
	resume := func(p *pipe) {
		p.mu.Lock()
		defer p.mu.Unlock()
		p.mu.paused = false
	}
	resume(t.mu.scp)
	resume(t.mu.csp)

	t.logger.Info("transfer end")
	duration := time.Since(start)
	if duration > time.Second {
		t.logger.Info("slow transfer for tunnel",
			zap.Duration("transfer duration", duration),
		)
	}
	v2.ProxyTransferDurationHistogram.Observe(time.Since(start).Seconds())
}

func (t *tunnel) doReplaceConnection(ctx context.Context, sync bool) error {
	newSC, newConn, err := t.getNewServerConn(ctx)
	if err != nil {
		if isMigrationRefusal(err) {
			t.deferMigration(err, time.Now())
			t.counterSet.connMigrationCannotStart.Add(1)
			return err
		}
		t.logger.Error("failed to get a new connection", zap.Error(err))
		return err
	}
	if err := t.replaceServerConn(newConn, newSC, sync); err != nil {
		return err
	}
	t.counterSet.connMigrationSuccess.Add(1)
	t.logger.Info("transfer to a new CN server",
		zap.String("addr", newConn.RemoteAddr().String()))
	return nil
}

// transfer transfers the serverConn of tunnel to a new one.
func (t *tunnel) transfer(ctx context.Context, typ transferType) error {
	if t.cancelObsoleteTransfer(ctx, typ) {
		return nil
	}
	t.counterSet.connMigrationRequested.Add(1)
	// Must check if it is safe to start the transfer.
	if ok := t.canStartTransfer(false); !ok {
		t.logger.Info("cannot start transfer safely")
		t.finishTransferAttempt(typ, true)
		t.counterSet.connMigrationCannotStart.Add(1)
		return moerr.GetOkExpectedNotSafeToStartTransfer()
	}

	start := time.Now()
	defer t.finishTransfer(start)
	t.logger.Info("transfer begin")

	ctx, cancel := context.WithTimeoutCause(ctx, defaultTransferTimeout, moerr.CauseTransfer)
	defer cancel()

	csp, scp := t.getPipes()
	// Pause pipes before the transfer.
	if err := csp.pause(ctx); err != nil {
		v2.ProxyTransferFailCounter.Inc()
		return moerr.AttachCause(ctx, err)
	}
	if err := scp.pause(ctx); err != nil {
		v2.ProxyTransferFailCounter.Inc()
		return moerr.AttachCause(ctx, err)
	}
	replaceErr := t.doReplaceConnection(ctx, false)
	if replaceErr != nil && !isMigrationRefusal(replaceErr) {
		v2.ProxyTransferFailCounter.Inc()
		t.logger.Error("failed to replace connection", zap.Error(moerr.AttachCause(ctx, replaceErr)))
	}
	// Restart pipes even if the error happened in last step.
	if err := t.kickoff(); err != nil {
		t.logger.Error("failed to kickoff tunnel", zap.Error(err))
		_ = t.Close()
	} else if replaceErr == nil {
		v2.ProxyTransferSuccessCounter.Inc()
	}
	return nil
}

func (t *tunnel) transferSync(ctx context.Context) error {
	typ := t.claimTransferIntent()
	if typ == noTransferIntent || t.cancelObsoleteTransfer(ctx, typ) {
		return nil
	}
	// Must check if it is safe to start the transfer.
	if ok := t.canStartTransfer(true); !ok {
		t.finishTransferAttempt(noTransferIntent, false)
		return moerr.GetOkExpectedNotSafeToStartTransfer()
	}
	start := time.Now()
	defer t.finishTransfer(start)
	t.logger.Info("transfer begin")
	ctx, cancel := context.WithTimeoutCause(ctx, defaultTransferTimeout, moerr.CauseTransferSync)
	defer cancel()
	if err := t.doReplaceConnection(ctx, true); err != nil {
		if isMigrationRefusal(err) {
			return nil
		}
		v2.ProxyTransferFailCounter.Inc()
		return moerr.AttachCause(ctx, err)
	}
	v2.ProxyTransferSuccessCounter.Inc()
	return nil
}

func (t *tunnel) cancelObsoleteTransfer(ctx context.Context, typ transferType) bool {
	if typ == transferByRebalance {
		return false
	}
	// The reservation keeps the backend stable until this attempt finishes.
	if t.rebalancer != nil && t.mu.sc != nil {
		if source := t.mu.sc.GetCNServer(); source != nil {
			client := clientInfo{labelInfo: source.reqLabel}
			if cc, ok := t.cc.(*clientConn); ok {
				client.username = cc.clientInfo.username
			}
			if transferStillNeeded(ctx, t.rebalancer.mc, client, source, typ) {
				return false
			}
		}
	}
	t.finishTransferAttempt(typ, false)
	return true
}

// getNewServerConn selects a new CN server and connects to it then
// returns the new connection.
func (t *tunnel) getNewServerConn(ctx context.Context) (ServerConn, *MySQLConn, error) {
	if ctx.Err() != nil {
		return nil, nil, ctx.Err()
	}
	prevAddr := t.mu.serverConn.RemoteAddr().String()
	t.logger.Info("build connection with new server", zap.String("prev addr", prevAddr))
	newConn, err := t.cc.BuildConnWithServer(ctx, prevAddr)
	if err != nil {
		return nil, nil, err
	}
	return newConn, newMySQLConn(
		connServerName,
		newConn.RawConn(),
		0,
		t.reqC,
		t.respC,
		t.connCacheEnabled,
		newConn.ConnID(),
	), nil
}

// Close closes the tunnel.
func (t *tunnel) Close() error {
	t.closeOnce.Do(func() {
		// Select the terminal generation and its cleanup resources before any
		// cancellation can race a replacement into publishing new state.
		t.mu.Lock()
		t.mu.closed = true
		t.setTransferIntent(noTransferIntent)
		cc, sc := t.mu.clientConn, t.mu.serverConn
		serverC := t.mu.sc
		t.mu.Unlock()

		if t.ctxCancel != nil {
			t.ctxCancel()
		}
		// Close the event channels.
		close(t.reqC)
		// close(t.respC)

		// cc.Close() just only close the raw net connection, and it
		// is closed in goetty module, so do NOT need to close it here:
		// cc, sc := t.getConns()
		if cc != nil && !t.realConn {
			_ = cc.Close()
		}
		if !t.connCacheEnabled {
			// close the server connection
			if serverC != nil {
				_ = serverC.Close()
			} else if sc != nil {
				_ = sc.Close()
			}
		}
	})
	return nil
}

// pipe must be created through newPipe.
type pipe struct {
	name   string
	logger *log.MOLogger

	// source connection and destination connection wrapped
	// by a message buffer.
	src *MySQLConn
	dst *MySQLConn

	mu struct {
		sync.Mutex
		// cond is used to control the pause of the pipe.
		cond *sync.Cond
		// closed indicates that the pipe is closed.
		closed bool
		// started indicates that the pipe has started.
		started bool
		// inPreRecv indicates that the pipe in the preRecv phase.
		inPreRecv bool
		// paused indicates that the pipe is paused to do transfer.
		paused bool
		// inTxn indicates that if the session is in a txn. It only
		// matters for server end.
		inTxn bool
		// Track last cmd time and whether we are in a transaction.
		lastCmdTime time.Time
	}

	// tun is the tunnel that the pipe belongs to.
	tun *tunnel

	// Serialize Add with Wait, including reuse at the next response boundary.
	// The server pipe publishes failure before Done without taking this lock.
	transferMu     sync.Mutex
	wg             sync.WaitGroup
	transferFailed bool

	testHelper struct {
		beforeSend func()
	}
	//id of goroutine that runs the pipe
	goId int64
}

// newPipe creates a pipe.
func (t *tunnel) newPipe(name string, src, dst *MySQLConn) *pipe {
	p := &pipe{
		name:   name,
		logger: t.logger.With(zap.String("pipe-direction", name)),
		src:    src,
		dst:    dst,
		tun:    t,
	}
	p.mu.cond = sync.NewCond(&p.mu)
	// Enable write batching for the server-to-client direction.
	// Result sets flow s2c and generate many small write syscalls;
	// bufDst accumulates them and flushes when the read buffer drains.
	if name == pipeServerToClient && src.msgBuf.bufDst == nil {
		src.msgBuf.bufDst = bufio.NewWriterSize(dst.Conn, writeBufLen)
	}
	return p
}

// kickoff starts up the pipe and the data would flow in it.
func (p *pipe) kickoff(ctx context.Context, peer *pipe) (e error) {
	// The server pipe owns at most one transfer barrier. On any early exit
	// seal it before waking the client pipe, including a queued COM_QUIT.
	var transferPending bool
	releaseTransfer := func(failed bool) {
		if transferPending {
			transferPending = false
			peer.transferFailed = failed
			peer.wg.Done()
		}
	}
	start := func() (bool, error) {
		p.mu.Lock()
		defer p.mu.Unlock()
		p.goId = goid.Get()
		if p.logger != nil {
			p.logger = p.logger.With(zap.Int64("pipe goId", p.goId))
		}
		if p.mu.closed {
			return false, errPipeClosed
		}
		if p.mu.started {
			return true, nil
		}
		p.mu.started = true
		p.mu.cond.Broadcast()
		return false, nil
	}
	finish := func() {
		releaseTransfer(true)
		// Best-effort flush of buffered writes before shutting down.
		if p.src != nil && p.src.msgBuf != nil {
			_ = p.src.flushBufDst()
		}
		p.mu.Lock()
		defer p.mu.Unlock()
		if e != nil {
			p.mu.closed = true
		}
		p.mu.started = false
		p.mu.cond.Broadcast()
	}

	var firstCond bool
	var currSeq int16
	var lastSeq int16 = -1
	var rotated bool
	var stopAfterSend bool
	var command frontend.CommandType
	var hasCommand, trackedRequest bool
	prepareNextMessage := func() (terminate bool, err error) {
		stopAfterSend = false
		hasCommand = false
		trackedRequest = false
		if terminate := func() bool {
			p.mu.Lock()
			defer p.mu.Unlock()
			// pipe is paused to begin a connection transfer.
			if p.mu.paused {
				return true
			}
			p.mu.inPreRecv = true
			return false
		}(); terminate {
			return true, nil
		}
		packetSize, re := p.src.preRecv()
		// A fragmented packet may leave only its four-byte header in the buffer.
		// c2s needs the command byte for event detection. s2c needs a bounded
		// prefix containing both length-encoded OK fields and its status flags;
		// otherwise a fragmented terminal response would never release request
		// ownership and every later clean QUIT would unnecessarily miss cache.
		if re == nil && packetSize >= preRecvLen {
			prefixLen := preRecvLen
			if p.name == pipeServerToClient {
				const responseTrackingPrefixLen = mysqlHeadLen + 1 + 9 + 9 + 2
				prefixLen = min(packetSize, responseTrackingPrefixLen)
			}
			re = p.src.receiveAtLeast(prefixLen)
		}
		p.mu.Lock()
		defer p.mu.Unlock()
		p.mu.inPreRecv = false

		var netErr net.Error
		if p.mu.paused && re == nil {
			return true, nil
		} else if p.mu.paused && errors.As(re, &netErr) && netErr.Timeout() {
			// The preRecv is cut off by set the connection deadline to a pastime.
			return true, nil
		} else if re != nil {
			if errors.Is(re, io.EOF) {
				return false, re
			}
			return false, moerr.NewInternalErrorf(errutil.ContextWithNoReport(ctx, true),
				"preRecv message: %s, name %s", re.Error(), p.name)
		}
		tempBuf := p.src.readAvailBuf()
		// set txn status and cmd time within the mutex together.
		// only server->client pipe need to set the txn status.
		if p.name == pipeServerToClient {
			// issue#16042
			if len(tempBuf) > 3 {
				currSeq = int16(tempBuf[3])
			}

			// last sequence id is 255 and current sequence id is 0, the
			// sequence ID is rotated, in which case, we do NOT allow to
			// do the migration.
			if currSeq == minSequenceID && lastSeq == maxSequenceID {
				rotated = true
			}

			// the server starts a new response, reset the rotated.
			if rotated && currSeq != minSequenceID && currSeq < lastSeq {
				rotated = false
			}

			// seqID is mainly used for server side. It records the sequence ID of
			// each packet.
			// In the case of "load data local infile" statement, client sends the
			// first packet, then server sends response, which is "0xFB + filename",
			// after that, client sends content of filename and an empty packet, at
			// last, server sends OK packet. The sequence ID of this OK packet is not
			// 1, and will cause the session cannot be transferred after this stmt
			// finished.
			// So, the solution is: when server sends 0xFB and the sequence ID of
			// next packet is 3 bigger than last one, the next packet MUST be an
			// OK packet, and the transfer is allowed.
			// Related issue: https://github.com/matrixorigin/mo-cloud/issues/4088
			var mustOK bool
			if !firstCond {
				firstCond = isLoadDataLocalInfileRespPacket(tempBuf)
			} else {
				mustOK = currSeq-lastSeq == 3
				firstCond = false
			}

			if !p.tun.trackServerResponse(tempBuf) {
				if inTxn, ok := checkTxnStatus(tempBuf, mustOK); ok {
					p.mu.inTxn = inTxn
				}
			}
			if !p.mu.inTxn && p.tun.hasTransferIntent() && !rotated && !p.tun.hasInFlightClientRequest() {
				peer.transferMu.Lock()
				peer.wg.Add(1)
				peer.transferMu.Unlock()
				transferPending = true
			}
			if len(tempBuf) > 3 {
				lastSeq = int16(tempBuf[3])
			}
			p.mu.lastCmdTime = time.Now()
		} else {
			if len(tempBuf) >= preRecvLen && tempBuf[3] == 0 {
				command, hasCommand = frontend.CommandType(tempBuf[4]), true
				if command == frontend.COM_QUERY && !p.src.canInspectPacket(packetSize-len(tempBuf)) {
					// A streamed tail can contain a SET, including one before
					// a later error. Forward it but keep this session on its CN.
					p.tun.requestBoundary.Lock()
					p.tun.requestBoundary.replayUnsafe = true
					p.tun.requestBoundary.Unlock()
				}
			}
			if isEmptyPacket(tempBuf) {
				p.logger.Warn("there comes an empty packet from client")
			}
			if isCmdQuit(tempBuf) {
				p.tun.markExpectedClientQuit()
				stopAfterSend = true
			}
			if hasCommand && !stopAfterSend {
				trackedRequest = p.tun.trackClientRequest(tempBuf)
			}
			if !isEmptyPacket(tempBuf) && !isDeallocatePacket(tempBuf) {
				p.mu.lastCmdTime = time.Now()
			}
		}
		return false, nil
	}

	started, err := start()
	// If this pipe is started already, return nil directly.
	if started {
		return nil
	}
	if err != nil {
		return err
	}
	defer finish()

	for ctx.Err() == nil {
		if terminate, err := prepareNextMessage(); err != nil || terminate {
			return err
		}
		if p.testHelper.beforeSend != nil {
			p.testHelper.beforeSend()
		}
		if p.name == pipeClientToServer {
			p.transferMu.Lock()
			p.wg.Wait()
			failed := p.transferFailed
			p.transferMu.Unlock()
			if failed {
				// The server pipe reports the original write error.
				return nil
			}
		}
		if err := ctx.Err(); err != nil {
			return err
		}

		consumed, err := p.src.sendTo(p.dst)
		if err != nil {
			return wrapPipeSendError(p.name, err)
		}
		if transferPending {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if err := p.tun.transferSync(ctx); err != nil {
				p.logger.Error("failed to transfer connection", zap.Error(err))
			}
			releaseTransfer(false)
		}
		if consumed && trackedRequest {
			p.tun.discardConsumedRequest()
		}
		if hasCommand {
			// A synchronous transfer can publish a refusal while the
			// command waits above. Reconsider it only once the send succeeds.
			p.tun.observeMigrationClientActivity(command)
		}
		if stopAfterSend {
			// COM_QUIT is terminal even when another complete packet is already
			// buffered. Reporting a client disconnect lets the owning handler run
			// its normal cleanup after cache publication has completed.
			return withCode(io.EOF, codeClientDisconnect)
		}
	}
	return ctx.Err()
}

// waitReady waits the pip starts up.
func (p *pipe) waitReady(ctx context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	for !p.mu.started {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if p.mu.closed {
			return errPipeClosed
		}
		p.mu.cond.Wait()
	}
	return nil
}

// seal makes a pipe generation terminal without waiting for its goroutine.
// This is used by COM_QUIT while c2s is synchronously blocked on its event: the
// caller can publish the reset backend knowing the old pipe cannot restart or
// advance to another packet after notification.
func (p *pipe) seal() error {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.mu.closed = true
	p.mu.paused = true
	if p.mu.inPreRecv && p.src != nil {
		if err := p.src.SetReadDeadline(time.Unix(1, 0)); err != nil {
			return err
		}
	}
	if p.mu.cond != nil {
		p.mu.cond.Broadcast()
	}
	return nil
}

// waitStopped joins a pipe after seal. Unlike pause, a closed pipe is a valid
// terminal state here and can never be restarted by a later generation.
func (p *pipe) waitStopped(ctx context.Context) error {
	if p == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.mu.started {
		return nil
	}
	if p.mu.cond == nil {
		return errPipeClosed
	}
	stopCtxWatcher := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			p.mu.Lock()
			p.mu.cond.Broadcast()
			p.mu.Unlock()
		case <-stopCtxWatcher:
		}
	}()
	defer close(stopCtxWatcher)
	for p.mu.started {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		p.mu.cond.Wait()
	}
	return nil
}

// pause sets paused to true and make the pipe finished, then
// sets paused to false again. When paused, the pipe should stop
// and transfer server connection to a new one then start pipe again.
func (p *pipe) pause(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.mu.closed {
		return errPipeClosed
	}
	defer func() {
		if p.mu.paused {
			p.mu.paused = false
			// Recover the deadline time.
			_ = p.src.SetReadDeadline(time.Time{})
		}
	}()
	// If the context is canceled while waiting on cond.Wait, wake the waiter
	// to re-check ctx.Err and return promptly.
	stopCtxWatcher := make(chan struct{})
	if p.mu.started && p.mu.cond != nil {
		go func() {
			select {
			case <-ctx.Done():
				p.mu.Lock()
				if p.mu.cond != nil {
					p.mu.cond.Broadcast()
				}
				p.mu.Unlock()
			case <-stopCtxWatcher:
			}
		}()
		defer close(stopCtxWatcher)
	}

	for p.mu.started {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		p.mu.paused = true
		// If the net connection is waiting for messages, we force it terminated by
		// set the deadline.
		if p.mu.inPreRecv {
			if err := p.src.SetReadDeadline(time.Unix(1, 0)); err != nil {
				return err
			}
		}
		p.mu.cond.Wait()
	}
	return nil
}

func (p *pipe) safeToTransferLocked() bool {
	return !p.mu.inTxn
}

// txnStatus return if the session is within a transaction.
// first, we consider it as true and check the three conditions:
// 1. SERVER_STATUS_IN_TRANS is not set
// 2. SERVER_QUERY_WAS_SLOW and SERVER_STATUS_NO_GOOD_INDEX_USED is set
func txnStatus(status uint16) bool {
	// assume it is in txn by priority.
	v := true
	if status&frontend.SERVER_QUERY_WAS_SLOW != 0 &&
		status&frontend.SERVER_STATUS_NO_GOOD_INDEX_USED != 0 &&
		status&frontend.SERVER_STATUS_IN_TRANS == 0 {
		v = false
	}
	return v
}

// handleOKPacket handles the OK packet from server to update the txn state.
func handleOKPacket(msg []byte, mustOK bool) bool {
	// if the mustOK is false, then the sequence ID should be 1 for OK packet.
	if !mustOK && msg[3] != 1 {
		return txnStatus(0)
	}
	status, ok := okPacketStatus(msg)
	if !ok {
		return txnStatus(0)
	}
	return txnStatus(status)
}

func okPacketStatus(msg []byte) (uint16, bool) {
	msg = firstMySQLPacketPrefix(msg)
	if !isOKPacket(msg) {
		return 0, false
	}
	var mp *frontend.MysqlProtocolImpl
	pos := 5
	_, pos, ok := mp.ReadIntLenEnc(msg, pos)
	if !ok {
		return 0, false
	}
	_, pos, ok = mp.ReadIntLenEnc(msg, pos)
	if !ok {
		return 0, false
	}
	if len(msg[pos:]) < 2 {
		return 0, false
	}
	return binary.LittleEndian.Uint16(msg[pos:]), true
}

func eofOKPacketStatus(msg []byte) (uint16, bool) {
	msg = firstMySQLPacketPrefix(msg)
	payloadLen := mysqlPacketPayloadLength(msg)
	if len(msg) < 5 || msg[4] != 0xfe || payloadLen < 7 || payloadLen >= 9 {
		return 0, false
	}
	var mp *frontend.MysqlProtocolImpl
	pos := 5
	_, pos, ok := mp.ReadIntLenEnc(msg, pos)
	if !ok {
		return 0, false
	}
	_, pos, ok = mp.ReadIntLenEnc(msg, pos)
	if !ok || len(msg[pos:]) < 2 {
		return 0, false
	}
	return binary.LittleEndian.Uint16(msg[pos:]), true
}

func legacyEOFPacketStatus(msg []byte) (uint16, bool) {
	msg = firstMySQLPacketPrefix(msg)
	if len(msg) < 9 || mysqlPacketPayloadLength(msg) != 5 || msg[4] != 0xfe {
		return 0, false
	}
	return binary.LittleEndian.Uint16(msg[7:9]), true
}

func mysqlPacketPayloadLength(msg []byte) int {
	if len(msg) < mysqlHeadLen {
		return -1
	}
	return int(uint32(msg[0]) | uint32(msg[1])<<8 | uint32(msg[2])<<16)
}

func firstMySQLPacketPrefix(msg []byte) []byte {
	payloadLen := mysqlPacketPayloadLength(msg)
	if payloadLen < 0 {
		return nil
	}
	packetLen := mysqlHeadLen + payloadLen
	if packetLen < len(msg) {
		return msg[:packetLen]
	}
	return msg
}

func prepareMetadataPacketCount(msg []byte, deprecateEOF bool) (uint32, bool) {
	msg = firstMySQLPacketPrefix(msg)
	if len(msg) < 16 || mysqlPacketPayloadLength(msg) < 12 || msg[4] != 0 {
		return 0, false
	}
	columns := uint32(binary.LittleEndian.Uint16(msg[9:11]))
	params := uint32(binary.LittleEndian.Uint16(msg[11:13]))
	remaining := columns + params
	if !deprecateEOF {
		if params > 0 {
			remaining++
		}
		if columns > 0 {
			remaining++
		}
	}
	return remaining, true
}

// handleEOFPacket handles the EOF packet from server to update the txn state.
func handleEOFPacket(msg []byte) bool {
	if len(msg) < 9 {
		return txnStatus(0)
	}
	return txnStatus(binary.LittleEndian.Uint16(msg[7:]))
}

// the first return value is the txn status, and the second return value
// indicates if we can get the txn status from the packet. If it is a ERROR
// packet, the second return value is false.
func checkTxnStatus(msg []byte, mustOK bool) (bool, bool) {
	ok := true
	inTxn := true
	// For the server->client pipe, we get the transaction status from the
	// OK and EOF packet, which is used in connection transfer. If the session
	// is in a transaction, a transfer should not start.
	if isOKPacket(msg) {
		inTxn = handleOKPacket(msg, mustOK)
	} else if isEOFPacket(msg) {
		inTxn = handleEOFPacket(msg)
	} else if isErrPacket(msg) {
		ok = false
	}
	return inTxn, ok
}
