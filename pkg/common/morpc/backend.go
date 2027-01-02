// Copyright 2021 - 2022 Matrix Origin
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

package morpc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fagongzi/goetty/v2"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/moprobe"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/util/errutil"
	"go.uber.org/zap"
)

var (
	stateRunning  = int32(0)
	stateStopping = int32(1)
	stateStopped  = int32(2)

	backendClosed   = moerr.NewBackendClosedNoCtx()
	backendDraining = moerr.NewInvalidStateNoCtx("backend is draining")
	messageSkipped  = moerr.NewInvalidStateNoCtx("request is skipped")

	// Cancellation releases a shared manager worker before goetty's legacy,
	// timeout-bounded Connect necessarily returns. Retain the same process-wide
	// bound for those lower-level attempts so rapid invalidation cannot turn
	// prompt worker cancellation into unbounded dial goroutines.
	goettyContextCreateSlots = make(chan struct{}, backendCreateWorkerCount)
	// Never consume the last regular dial slot for a burst. A canceled
	// legacy dial retains its own slot until Connect actually returns.
	goettyBurstCreateSlots = make(chan struct{}, 1)
)

type burstCreateKey struct{}

// WithBackendLogger set the backend logger
func WithBackendLogger(logger *zap.Logger) BackendOption {
	return func(rb *remoteBackend) {
		rb.logger = logger
	}
}

// WithBackendBufferSize set the buffer size of the wait send chan.
// Default is 1024.
func WithBackendBufferSize(size int) BackendOption {
	return func(rb *remoteBackend) {
		rb.options.bufferSize = size
	}
}

// WithBackendBusyBufferSize if len(writeC) >= size, backend is busy.
// Default is 3/4 buffer size.
func WithBackendBusyBufferSize(size int) BackendOption {
	return func(rb *remoteBackend) {
		rb.options.busySize = size
	}
}

// WithBackendFilter set send filter func. Input ready to send futures, output
// is really need to be send futures.
func WithBackendFilter(filter func(Message, string) bool) BackendOption {
	return func(rb *remoteBackend) {
		rb.options.filter = filter
	}
}

// WithBackendBatchSendSize set the maximum number of messages to be sent together
// at each batch. Default is 8.
func WithBackendBatchSendSize(size int) BackendOption {
	return func(rb *remoteBackend) {
		rb.options.batchSendSize = size
	}
}

// WithBackendConnectTimeout sets the total timeout for connecting to a remote,
// including retry waits. Default 5s.
func WithBackendConnectTimeout(timeout time.Duration) BackendOption {
	return func(rb *remoteBackend) {
		rb.options.connectTimeout = timeout
	}
}

// WithBackendConnectAttemptTimeout sets the timeout for one TCP connect
// attempt. By default, one attempt may consume the complete connect timeout.
func WithBackendConnectAttemptTimeout(timeout time.Duration) BackendOption {
	return func(rb *remoteBackend) {
		rb.options.connectAttemptTimeout = timeout
	}
}

const connectRetryTick = 200 * time.Millisecond

// WithBackendInitialDialTimeout reserves a retry after one backoff tick when
// creating a backend if the budget fits two such attempts. An initial cap
// equal to the per-attempt cap still requests the short first backoff.
// Reconnecting an existing backend is unaffected.
func WithBackendInitialDialTimeout(timeout time.Duration) BackendOption {
	return func(rb *remoteBackend) {
		rb.options.initialDialTimeout = timeout
	}
}

// WithBackendHasPayloadResponse has payload response means read a response that hold
// a slice of data in the read buffer to avoid data copy.
func WithBackendHasPayloadResponse() BackendOption {
	return func(rb *remoteBackend) {
		rb.options.hasPayloadResponse = true
	}
}

// WithBackendStreamBufferSize set buffer size for stream receive message chan
func WithBackendStreamBufferSize(value int) BackendOption {
	return func(rb *remoteBackend) {
		rb.options.streamBufferSize = value
	}
}

// WithBackendGoettyOptions set goetty connection options. e.g. set read/write buffer
// size, adjust net.Conn attribute etc.
func WithBackendGoettyOptions(options ...goetty.Option) BackendOption {
	return func(rb *remoteBackend) {
		rb.options.goettyOptions = options
	}
}

// WithBackendSecurity sets which connections use mutual TLS.
func WithBackendSecurity(security *Security) BackendOption {
	return func(rb *remoteBackend) {
		rb.options.security = security
	}
}

// WithBackendReadTimeout set read timeout for read loop.
func WithBackendReadTimeout(value time.Duration) BackendOption {
	return func(rb *remoteBackend) {
		rb.options.readTimeout = value
	}
}

// WithBackendLivenessProbe observes peer liveness over a transport independent
// from this backend. When unary data traffic stalls, the current data generation
// is drained without discarding pending requests; probe failures remain
// inconclusive because the data connection can still make progress.
func WithBackendLivenessProbe(value func(context.Context, string) error) BackendOption {
	return func(rb *remoteBackend) {
		rb.options.livenessProbe = value
	}
}

// WithBackendMetrics setup backend metrics
func WithBackendMetrics(metrics *metrics) BackendOption {
	return func(rb *remoteBackend) {
		rb.metrics = metrics
	}
}

// WithBackendFreeOrphansResponse setup free orphans response func
func WithBackendFreeOrphansResponse(value func(Message)) BackendOption {
	return func(rb *remoteBackend) {
		rb.options.freeResponse = value
	}
}

// WithBackendRequestRelease transfers request ownership to the backend after a
// successful Send. The callback runs exactly once after the writer no longer
// accesses the request. Configuring this option also allows Future.Get to
// return on request context cancellation before the write completes.
func WithBackendRequestRelease(value func(Message)) BackendOption {
	return WithBackendRequestReleaseFor(nil, value)
}

// WithBackendRequestReleaseFor applies WithBackendRequestRelease to requests
// accepted by match. A nil match accepts every ordinary unary request.
func WithBackendRequestReleaseFor(match func(Message) bool, release func(Message)) BackendOption {
	return func(rb *remoteBackend) {
		rb.options.matchRequestRelease = match
		rb.options.releaseRequest = release
	}
}

// WithDisconnectAfterRead used for testing. Close the connection
// after read N messages.
func WithDisconnectAfterRead(n int) BackendOption {
	return func(rb *remoteBackend) {
		rb.options.disconnectAfterRead = n
	}
}

type remoteBackend struct {
	remote          string
	metrics         *metrics
	logger          *zap.Logger
	logID           uint64      // stable id for log fields, set in adjust(); avoids per-backend zap Logger clone
	logFieldsCache  []zap.Field // cached for logFields(), set once in adjust() to avoid alloc per log call
	rateLimitLogger *logutil.RateLimitedLogger
	codec           Codec
	conn            goetty.IOSession
	plainOptions    []goetty.Option // for a plain connection if the remote has no TLS
	writeC          chan *Future
	waitWriteC      chan struct{}
	stopWriteC      chan struct{}
	stopWriteOnce   sync.Once
	resetConnC      chan error
	stopper         *stopper.Stopper
	readStopper     *stopper.Stopper
	closeOnce       sync.Once
	closeDone       chan struct{}
	ctx             context.Context
	cancel          context.CancelFunc
	cancelOnce      sync.Once
	pingTimer       *time.Timer
	livenessEpoch   time.Time
	fastInitialDial bool // successful attempt only, immutable after creation

	options struct {
		hasPayloadResponse    bool
		goettyOptions         []goetty.Option
		security              *Security
		connectTimeout        time.Duration
		connectAttemptTimeout time.Duration
		initialDialTimeout    time.Duration
		fastExpansionProbe    bool
		connectNow            func() time.Time
		connectWait           func(context.Context, time.Duration) error
		bufferSize            int
		busySize              int
		batchSendSize         int
		streamBufferSize      int
		disconnectAfterRead   int
		filter                func(msg Message, backendAddr string) bool
		readTimeout           time.Duration
		livenessProbe         func(context.Context, string) error
		freeResponse          func(Message)
		matchRequestRelease   func(Message) bool
		releaseRequest        func(Message)
	}

	stateMu struct {
		sync.RWMutex
		state          int32
		readLoopActive bool
		locked         bool
		reuseSignal    *backendReuseSignal
	}

	mu struct {
		sync.RWMutex
		futures       map[uint64]*Future
		activeStreams map[uint64]*stream
	}
	// queueMetricMu orders queue accounting with channel publication. A receiver
	// may run as soon as a send commits, so it takes this lock after receiving;
	// the sender holds it across the send and increment. This prevents transient
	// negative depths and makes shared per-name gauges exact across backends.
	queueMetricMu struct {
		sync.Mutex
		depth int
		busy  bool
	}

	livenessMu struct {
		sync.Mutex
		// pending contains unary user writes not yet matched by a response. Any user
		// read resets pendingSince because it proves that this physical data
		// connection is still making progress, but only the matching response
		// removes a write. This keeps one slow request visible when another
		// concurrent request responds. overflow is sticky for the connection
		// generation, bounding fault-path memory when timed-out requests keep
		// arriving faster than the read timeout can recycle the transport.
		// This tracker serves probe-enabled backends only; probe-less backends
		// answer the same question via pendingRequestReadWindow (see its doc).
		pending      map[uint64]struct{}
		pendingSince int64
		overflow     bool
	}

	atomic struct {
		id             uint64
		lastActiveTime atomic.Value //time.Time
		unavailable    atomic.Bool
		// draining seals new pool admission after data transport inactivity.
		// Existing Futures remain owned by this backend and may still complete.
		draining atomic.Bool
		// lastStreamFlushAt is the livenessTick of the most recent successfully
		// flushed user stream message. Probe-less backends grant stream traffic
		// one complete read window from this stamp so a stream write admitted
		// late in an idle read window is not charged the idle time; it is never
		// reset because an old stamp only ever grants less time.
		lastStreamFlushAt atomic.Int64
	}

	pool struct {
		futures *sync.Pool
	}
}

// NewRemoteBackend create a goetty connection based backend. This backend will start 2
// goroutine, one for read and one for write. If there is a network error in the underlying
// goetty connection, it will automatically retry until the Future times out.
func NewRemoteBackend(
	remote string,
	codec Codec,
	options ...BackendOption) (Backend, error) {
	rb := &remoteBackend{
		stopper:     stopper.NewStopper(fmt.Sprintf("backend-write-%s", remote)),
		readStopper: stopper.NewStopper(fmt.Sprintf("backend-read-%s", remote)),
		remote:      remote,
		codec:       codec,
		resetConnC:  make(chan error, 1),
		stopWriteC:  make(chan struct{}),
		closeDone:   make(chan struct{}),
	}

	for _, opt := range options {
		opt(rb)
	}
	rb.adjust()
	rb.metrics.createCounter.Inc()

	rb.ctx, rb.cancel = context.WithCancel(context.Background())
	rb.pool.futures = &sync.Pool{
		New: func() interface{} {
			return newFuture(rb.releaseFuture)
		},
	}
	rb.waitWriteC = make(chan struct{}, 1)
	rb.writeC = make(chan *Future, rb.options.bufferSize)
	rb.mu.futures = make(map[uint64]*Future, rb.options.bufferSize)
	rb.mu.activeStreams = make(map[uint64]*stream, rb.options.bufferSize)
	if rb.options.hasPayloadResponse {
		rb.options.goettyOptions = append(rb.options.goettyOptions,
			goetty.WithSessionDisableAutoResetInBuffer())
	}
	if secure, plainFallback, err := rb.options.security.clientOption(remote); err != nil {
		rb.logger.Error("connect to remote failed", append(rb.logFields(), zap.Error(err))...)
		return nil, err
	} else if secure != nil {
		if plainFallback {
			rb.plainOptions = rb.options.goettyOptions
		}
		// The slice can be shared with the backends of other addresses.
		rb.options.goettyOptions = append(slices.Clone(rb.options.goettyOptions), secure)
	}
	rb.conn = goetty.NewIOSession(rb.options.goettyOptions...)

	if err := rb.resetConn(initialConnect); err != nil {
		rb.logger.Error(
			"connect to remote failed",
			append(rb.logFields(), zap.Error(err))...,
		)
		return nil, err
	}
	rb.activeReadLoop(false)

	if err := rb.stopper.RunTask(rb.writeLoop); err != nil {
		return nil, err
	}

	rb.active()
	return rb, nil
}

func (rb *remoteBackend) adjust() {
	if rb.options.bufferSize == 0 {
		rb.options.bufferSize = 1024
	}
	if rb.options.busySize == 0 {
		rb.options.busySize = rb.options.bufferSize * 3 / 4
		if rb.options.busySize == 0 {
			rb.options.busySize = 1
		}
	}
	if rb.options.batchSendSize == 0 {
		rb.options.batchSendSize = 8
	}
	if rb.options.connectTimeout == 0 {
		rb.options.connectTimeout = time.Second * 5
	}
	if rb.options.connectAttemptTimeout <= 0 ||
		rb.options.connectAttemptTimeout > rb.options.connectTimeout {
		rb.options.connectAttemptTimeout = rb.options.connectTimeout
	}
	if rb.options.connectNow == nil {
		rb.options.connectNow = time.Now
	}
	if rb.options.connectWait == nil {
		rb.options.connectWait = waitConnectRetry
	}
	if rb.options.streamBufferSize == 0 {
		rb.options.streamBufferSize = 16
	}
	if rb.options.filter == nil {
		rb.options.filter = func(Message, string) bool {
			return true
		}
	}

	// Use shared logger and add remote/logID at log sites to avoid cloning the zap core
	// chain per backend. Each Logger.With() can trigger zapcore.newCounters (Sampler);
	// under sysbench this path reached ~102GB with newCounters alone ~83.4GB. See
	// docs/worklog_morpc_backend_logger_memory.md.
	rb.logger = logutil.Adjust(rb.logger)
	rb.livenessEpoch = time.Now()
	rb.logID = rb.nextID()
	rb.logFieldsCache = []zap.Field{zap.String("remote", rb.remote), zap.Uint64("backend-id", rb.logID)}
	rb.rateLimitLogger = logutil.NewRateLimitedLogger(rb.logger)
	rb.options.goettyOptions = append(rb.options.goettyOptions,
		goetty.WithSessionCodec(rb.codec),
		goetty.WithSessionLogger(rb.logger))
	// Pass our shared logger to goetty so it does not call getDefaultZapLoggerWithLevel(),
	// which uses zap.Config.Build() with Sampling and allocates zapcore.newCounters per
	// session (~hundreds of KB each). Without WithSessionLogger, the path
	// NewRemoteBackend->NewIOSession->adjust->adjustLogger->getDefaultZapLoggerWithLevel
	// ->zap.Config.Build->NewSamplerWithOptions->newCounters caused ~83GB under sysbench.
}

// logFields returns zap fields for this backend; use at log sites instead of a per-backend Logger.With().
// Returns cached slice (set once in adjust()) to avoid allocating per log call.
func (rb *remoteBackend) logFields() []zap.Field {
	return rb.logFieldsCache
}

func (rb *remoteBackend) Send(ctx context.Context, request Message) (*Future, error) {
	if ctx == nil {
		panic("remoteBackend Send nil context")
	}
	return rb.send(ctx, request, false)
}

func (rb *remoteBackend) SendInternal(ctx context.Context, request Message) (*Future, error) {
	if ctx == nil {
		panic("remoteBackend SendInternal nil context")
	}
	return rb.send(ctx, request, true)
}

func (rb *remoteBackend) send(ctx context.Context, request Message, internal bool) (*Future, error) {
	f := rb.getFuture(ctx, request, internal)
	if err := rb.doSend(f); err != nil {
		// Ownership transfers only after doSend enqueues the Future. On this
		// path the caller remains responsible for the request.
		f.clearSendRelease()
		f.messageSent(err)
		f.Close()
		return nil, err
	}
	rb.active()
	return f, nil
}

func (rb *remoteBackend) getFuture(ctx context.Context, request Message, internal bool) *Future {
	request.SetID(rb.nextID())
	f := rb.newFuture()
	f.init(RPCMessage{Ctx: ctx, Message: request, internal: internal})
	if !internal {
		if rb.options.releaseRequest != nil &&
			(rb.options.matchRequestRelease == nil || rb.options.matchRequestRelease(request)) {
			f.setSendRelease(rb.options.releaseRequest)
		}
		f.setResponseRelease(rb.options.freeResponse)
		f.enableRequestMetrics(rb.metrics)
	}
	rb.addFuture(f)
	return f
}

func (rb *remoteBackend) NewStream(unlockAfterClose bool) (Stream, error) {
	rb.stateMu.RLock()
	defer rb.stateMu.RUnlock()

	if rb.stateMu.state != stateRunning {
		return nil, backendClosed
	}
	if rb.atomic.draining.Load() {
		return nil, backendDraining
	}

	rb.mu.Lock()
	defer rb.mu.Unlock()

	st := rb.acquireStream()
	st.init(rb.nextID(), unlockAfterClose)
	rb.mu.activeStreams[st.ID()] = st
	// stateMu is already read-locked here. Keep the activity update in the
	// same state snapshot so Close cannot publish stateStopped between the
	// state check and the timestamp write.
	rb.activeLocked()
	return st, nil
}

func (rb *remoteBackend) doSend(f *Future) error {
	rb.metrics.sendCounter.Inc()

	if err := rb.codec.Valid(f.send.Message); err != nil {
		return err
	}

	for {
		rb.stateMu.RLock()
		if rb.stateMu.state != stateRunning {
			rb.stateMu.RUnlock()
			return backendClosed
		}
		if rb.atomic.draining.Load() {
			rb.stateMu.RUnlock()
			return backendDraining
		}

		// The close method need acquire the write lock, so we cannot block at here.
		// The write loop may reset the backend's network link and may not be able to
		// process writeC for a long time, causing the writeC buffer to reach its limit.
		rb.queueMetricMu.Lock()
		select {
		case rb.writeC <- f:
			rb.changeQueueDepthLocked(1)
			rb.queueMetricMu.Unlock()
			rb.stateMu.RUnlock()
			return nil
		case <-f.send.Ctx.Done():
			rb.queueMetricMu.Unlock()
			rb.stateMu.RUnlock()
			return f.send.Ctx.Err()
		default:
			rb.queueMetricMu.Unlock()
			rb.stateMu.RUnlock()
			rb.waitWrite(f.send.Ctx)
		}
	}
}

func (rb *remoteBackend) Close() {
	// closeCounter is incremented once per backend in doClose() to avoid double-counting when Close() is called multiple times.
	rb.cancelOnce.Do(func() {
		rb.cancel()
	})
	rb.stateMu.Lock()
	if rb.stateMu.state == stateStopped {
		// stateStopped seals admission, but teardown may still be running. Join
		// the owner so every successful Close observes the same physical cleanup
		// completion.
		closeDone := rb.closeDone
		rb.atomic.unavailable.Store(true)
		rb.inactive()
		rb.stateMu.Unlock()
		<-closeDone
		return
	}
	rb.stateMu.state = stateStopped
	// Publish the terminal flag before clearing activity. active() rechecks the
	// flag after its timestamp store, so every interleaving ends at zero without
	// adding a state mutex to the per-message hot path.
	rb.atomic.unavailable.Store(true)
	rb.inactive()
	rb.stopWriteLoop()
	closeDone := rb.closeDone
	rb.stateMu.Unlock()
	defer close(closeDone)

	// Seal every active stream before waiting for transport workers. This makes
	// receiver termination independent of network I/O and prevents a late read
	// callback from publishing after the terminal notification.
	rb.cancelActiveStreams()
	rb.stopper.Stop()
	rb.doClose()
	rb.makeAllWaitingFutureFailed(backendClosed)
	rb.clean()
	rb.inactive()
}

func (rb *remoteBackend) Busy() bool {
	return len(rb.writeC) >= rb.options.busySize
}

func (rb *remoteBackend) LastActiveTime() time.Time {
	return rb.atomic.lastActiveTime.Load().(time.Time)
}

func (rb *remoteBackend) Lock() {
	rb.stateMu.Lock()
	defer rb.stateMu.Unlock()
	if rb.stateMu.locked {
		panic("backend is already locked")
	}
	rb.stateMu.locked = true
}

func (rb *remoteBackend) Unlock() {
	rb.stateMu.Lock()
	defer rb.stateMu.Unlock()
	if !rb.stateMu.locked {
		panic("backend is not locked")
	}
	rb.stateMu.locked = false
	if s := rb.stateMu.reuseSignal; s != nil {
		rb.stateMu.reuseSignal = nil
		s.notify()
	}
}

func (rb *remoteBackend) watchUnlock(s *backendReuseSignal) (alreadyUnlocked bool) {
	rb.stateMu.Lock()
	defer rb.stateMu.Unlock()
	if !rb.stateMu.locked {
		s.notify()
		return true
	}
	rb.stateMu.reuseSignal = s
	return false
}

func (rb *remoteBackend) Locked() bool {
	rb.stateMu.RLock()
	defer rb.stateMu.RUnlock()
	return rb.stateMu.locked
}

// markIdle seals admission only if the backend is still idle. The state lock
// serializes this decision with doSend and NewStream; the future lock covers
// requests registered before they reach doSend. Physical Close runs separately.
func (rb *remoteBackend) markIdle(maxIdle time.Duration) bool {
	rb.stateMu.Lock()
	defer rb.stateMu.Unlock()
	rb.mu.RLock()
	defer rb.mu.RUnlock()

	lastActive := rb.LastActiveTime()
	if rb.stateMu.locked || time.Since(lastActive) <= maxIdle ||
		(rb.atomic.draining.Load() && !lastActive.IsZero()) {
		return false
	}
	if rb.stateMu.state == stateRunning {
		for _, f := range rb.mu.futures {
			if f.isUserUnary() && f.send.Ctx.Err() == nil {
				return false
			}
		}
		rb.stateMu.state = stateStopping
		rb.atomic.unavailable.Store(true)
		rb.inactive()
	}
	return true
}

func (rb *remoteBackend) active() {
	if rb.atomic.unavailable.Load() {
		return
	}
	rb.atomic.lastActiveTime.Store(time.Now())
	// Close may publish unavailable between the first check and the timestamp
	// store. Repair that ordering here; if Close happens after this check, its
	// own inactive store wins instead.
	if rb.atomic.unavailable.Load() {
		rb.inactive()
	}
}

// activeLocked records activity only for the running generation. The caller
// must hold stateMu for reading or writing.
func (rb *remoteBackend) activeLocked() {
	if rb.stateMu.state != stateRunning {
		return
	}
	rb.atomic.lastActiveTime.Store(time.Now())
}

func (rb *remoteBackend) inactive() {
	rb.atomic.lastActiveTime.Store(time.Time{})
}

func (rb *remoteBackend) changeToStopping() {
	rb.stateMu.Lock()
	defer rb.stateMu.Unlock()
	if rb.stateMu.state == stateRunning {
		rb.stateMu.state = stateStopping
		rb.atomic.unavailable.Store(true)
		rb.inactive()
	}
}

func (rb *remoteBackend) writeLoop(ctx context.Context) {
	rb.logger.Debug("write loop started", rb.logFields()...)
	defer func() {
		rb.pingTimer.Stop()
		disconnected := rb.closeConn(false)
		rb.readStopper.Stop()
		// goetty.Close always closes its raw net.Conn before releasing the
		// session buffers, even after Disconnect already closed it. Detach the
		// closed socket only after the read loop has stopped so final session
		// cleanup does not report an expected double-close as an error.
		if disconnected {
			rb.conn.UseConn(nil)
		}
		rb.closeConn(true)
		close(rb.waitWriteC)
		rb.logger.Debug("write loop stopped", rb.logFields()...)
	}()

	defer func() {
		rb.makeAllWritesDoneWithClosed()
		close(rb.writeC)
	}()

	// fatal if panic
	defer func() {
		if err := recover(); err != nil {
			rb.logger.Fatal("write loop failed",
				append(rb.logFields(), zap.Any("err", err))...)
		}
	}()

	rb.pingTimer = time.NewTimer(rb.getPingTimeout())
	messages := make([]*Future, 0, rb.options.batchSendSize)
	stopped := false
	for {
		messages, stopped = rb.fetch(messages, rb.options.batchSendSize)
		if len(messages) > 0 {
			rb.metrics.sendingBatchSizeGauge.Set(float64(len(messages)))
			start := time.Now()

			var writeDeadline time.Time
			written := messages[:0]
			for idx, f := range messages {
				rb.metrics.writeLatencyDurationHistogram.Observe(start.Sub(f.createAt).Seconds())

				id := f.getSendMessageID()
				if stopped {
					f.messageSent(backendClosed)
					continue
				}

				deadline, err := rb.doWrite(id, f)
				if err != nil {
					// Encoding may have written a partial frame (including directly
					// to the socket). Never flush or reuse this connection after it.
					rb.changeToStopping()
					rb.stopWriteLoop()
					rb.cancelActiveStreams()
					for _, pending := range written {
						pending.messageSent(err)
					}
					for _, pending := range messages[idx+1:] {
						pending.messageSent(err)
					}
					rb.makeAllWaitingFutureFailed(err)
					return
				}
				if !deadline.IsZero() {
					writeDeadline = earliestDeadline(writeDeadline, deadline)
					written = append(written, f)
				}
			}

			if len(written) > 0 {
				rb.metrics.outputBytesCounter.Add(float64(rb.conn.OutBuf().Readable()))
				writeTimeout := remainingDeadlineTimeout(writeDeadline, time.Now())
				if err := rb.conn.Flush(writeTimeout); err != nil {
					for _, f := range written {
						id := f.getSendMessageID()
						rb.rateLimitLogger.Error("write-flush",
							"write request failed",
							append(rb.logFields(), zap.Uint64("request-id", id), zap.Error(err))...)
						f.messageSent(err)
					}
					rb.changeToStopping()
					rb.stopWriteLoop()
					rb.cancelActiveStreams()
					rb.makeAllWaitingFutureFailed(err)
					return
				} else {
					// Record only transport-complete writes. A request that merely
					// reached the userspace buffer must not extend the read window
					// when Flush ultimately fails. Every request in the batch became
					// transport-complete at this flush, so one tick serves them all.
					var flushedAt int64
					if rb.options.readTimeout > 0 && rb.options.livenessProbe == nil {
						flushedAt = rb.livenessTick()
					}
					for _, f := range written {
						if flushedAt != 0 {
							if f.isUserUnary() {
								f.writtenAt.Store(flushedAt)
							} else if f.send.stream && !f.send.internal {
								rb.atomic.lastStreamFlushAt.Store(flushedAt)
							}
						}
						f.messageSent(nil)
					}
				}
			}

			rb.metrics.writeDurationHistogram.Observe(time.Since(start).Seconds())
		}
		if stopped {
			return
		}
	}
}

func (rb *remoteBackend) doWrite(id uint64, f *Future) (time.Time, error) {
	if !rb.options.filter(f.send.Message, rb.remote) {
		f.messageSent(messageSkipped)
		return time.Time{}, nil
	}
	// already timeout in future, and future will get a ctx timeout
	if f.send.Timeout() {
		f.messageSent(f.send.Ctx.Err())
		return time.Time{}, nil
	}

	v, err := f.send.GetTimeoutFromContext()
	if err != nil {
		f.messageSent(err)
		return time.Time{}, nil
	}
	deadline := time.Now().Add(v)
	if f.streamOwner != nil &&
		!f.streamOwner.assignSendSequence(&f.send) {
		f.messageSent(backendClosed)
		return time.Time{}, nil
	}

	// For PayloadMessage, the internal Codec will write the Payload directly to the underlying socket
	// instead of copying it to the buffer, so the write deadline of the underlying conn needs to be reset
	// here, otherwise an old deadline will be out causing io/timeout.
	conn := rb.conn.RawConn()
	if _, ok := f.send.Message.(PayloadMessage); ok && conn != nil {
		conn.SetWriteDeadline(deadline)
	}
	if ce := rb.logger.Check(zap.DebugLevel, "write request"); ce != nil {
		ce.Write(append(rb.logFields(), zap.Uint64("request-id", id),
			zap.String("request", f.send.Message.DebugString()))...)
	}
	trackLiveness := !f.send.internal && !f.send.stream &&
		rb.options.livenessProbe != nil
	if trackLiveness {
		// Publish before entering the transport. This removes the fast-response
		// race and also treats a blocked conn.Write as data-path inactivity.
		rb.recordDataWrite(id, rb.livenessTick())
	}
	if err := rb.conn.Write(f.send, goetty.WriteOptions{}); err != nil {
		if trackLiveness {
			rb.rollbackDataWrite(id)
		}
		rb.metrics.observeBackendError(rb.remote, "write", err)
		rb.rateLimitLogger.Error("write-conn",
			"write request failed",
			append(rb.logFields(), zap.Uint64("request-id", id), zap.Error(err))...)
		f.messageSent(err)
		return time.Time{}, err
	}
	return deadline, nil
}

func (rb *remoteBackend) readLoop(ctx context.Context) {
	rb.logger.Debug("read loop started", rb.logFields()...)
	normalExit := false
	defer func() {
		if normalExit {
			rb.logger.Debug("read loop stopped", rb.logFields()...)
		} else {
			rb.logger.Error("read loop stopped", rb.logFields()...)
		}
	}()

	wg := &sync.WaitGroup{}
	var cb func()
	if rb.options.hasPayloadResponse {
		cb = wg.Done
	}

	// fatal if panic
	defer func() {
		if err := recover(); err != nil {
			rb.logger.Fatal("read loop failed",
				append(rb.logFields(), zap.Any("err", err))...)
		}
	}()

	n := 0
	for {
		select {
		case <-ctx.Done():
			normalExit = true
			return
		default:
			msg, err := rb.conn.Read(goetty.ReadOptions{Timeout: rb.options.readTimeout})
			n++
			if err != nil || rb.options.disconnectAfterRead == n {
				if err != nil && rb.keepDataConnectionAfterReadTimeout(ctx, err) {
					continue
				}
				if err == nil {
					err = backendClosed
				}

				// Filter out expected errors that occur during normal connection lifecycle
				if rb.isExpectedReadError(err) {
					normalExit = true
					// Per specification: io.EOF is a normal connection closure signal,
					// do not log it to avoid unnecessary noise
				} else {
					rb.metrics.observeBackendError(rb.remote, "read", err)
					rb.rateLimitLogger.Error("read-loop",
						"read from backend failed",
						append(rb.logFields(), zap.Error(err))...)
				}
				rb.inactiveReadLoop()
				rb.cancelActiveStreams()
				rb.scheduleResetConn(err)
				return
			}
			rb.metrics.receiveCounter.Inc()

			// Only update progress/activity for user traffic; heartbeat
			// (internal) must neither mask a stalled data path nor prevent idle
			// timeout.
			rpcMsg := msg.(RPCMessage)
			if !rpcMsg.InternalMessage() {
				rb.recordDataProgress(
					rpcMsg.Message.GetID(),
					!rpcMsg.stream,
					rb.livenessTick(),
				)
				rb.active()
			}

			if rb.options.hasPayloadResponse {
				wg.Add(1)
			}
			resp := rpcMsg.Message
			rb.metrics.inputBytesCounter.Add(float64(resp.ProtoSize()))
			rb.requestDone(ctx, resp.GetID(), rpcMsg, nil, cb)
			if rb.options.hasPayloadResponse {
				wg.Wait()
			}
		}
	}
}

func (rb *remoteBackend) fetch(messages []*Future, maxFetchCount int) ([]*Future, bool) {
	n := len(messages)
	for i := 0; i < n; i++ {
		messages[i] = nil
	}
	messages = messages[:0]

	doHeartbeat := func() {
		f := rb.getFuture(context.TODO(), &flagOnlyMessage{flag: flagPing}, true)
		// no need wait response, close immediately
		f.Close()
		messages = append(messages, f)
		rb.pingTimer.Reset(rb.getPingTimeout())
	}
	handleHeartbeat := func() {
		select {
		case <-rb.pingTimer.C:
			doHeartbeat()
		default:
		}
	}

	select {
	case <-rb.pingTimer.C:
		doHeartbeat()
	case f := <-rb.writeC:
		rb.changeQueueDepth(-1)
		rb.notifyWaitWrite()
		handleHeartbeat()
		messages = append(messages, f)
	case err := <-rb.resetConnC:
		// If the connect needs to be reset, then all futures in the waiting response state will never
		// get the response and need to be notified of an error immediately.
		rb.makeAllWaitingFutureFailed(err)
		if err := rb.handleResetConn(); err != nil {
			rb.changeToStopping()
			return nil, true
		}
	case <-rb.stopWriteC:
		return rb.fetchN(messages, math.MaxInt), true
	}

	return rb.fetchN(messages, maxFetchCount), false
}

func (rb *remoteBackend) fetchN(messages []*Future, max int) []*Future {
	if len(messages) >= max {
		return messages
	}
	n := max - len(messages)
	for i := 0; i < n; i++ {
		select {
		case f := <-rb.writeC:
			rb.changeQueueDepth(-1)
			messages = append(messages, f)
		default:
			return messages
		}
	}
	return messages
}

func (rb *remoteBackend) makeAllWritesDoneWithClosed() {
	for {
		select {
		case m := <-rb.writeC:
			rb.changeQueueDepth(-1)
			m.messageSent(backendClosed)
		default:
			return
		}
	}
}

func (rb *remoteBackend) makeAllWaitingFutureFailed(err error) {
	type waitingFuture struct {
		id uint64
		f  *Future
	}
	var waitings []waitingFuture
	func() {
		rb.mu.Lock()
		defer rb.mu.Unlock()
		waitings = make([]waitingFuture, 0, len(rb.mu.futures))
		for id, f := range rb.mu.futures {
			if f.waiting.Load() && f.tryRef() {
				waitings = append(waitings, waitingFuture{id: id, f: f})
			}
		}
	}()

	for _, waiting := range waitings {
		rb.metrics.observeBackendError(rb.remote, "wait_response", err)
		waiting.f.error(waiting.id, err, nil)
		waiting.f.unRef()
	}
}

func (rb *remoteBackend) handleResetConn() error {
	if err := rb.resetConn(reconnect); err != nil {
		rb.rateLimitLogger.Error("reset-conn",
			"fail to reset backend connection",
			append(rb.logFields(), zap.Error(err))...)
		rb.inactive()
		return err
	}
	return nil
}

func (rb *remoteBackend) doClose() {
	rb.closeOnce.Do(func() {
		close(rb.resetConnC)
		rb.closeConn(false)
		// TODO: re create when reconnect
		rb.conn = nil
		if rb.metrics != nil {
			rb.metrics.closeCounter.Inc()
		}
	})
}

func (rb *remoteBackend) clean() {
	rb.mu.Lock()
	defer rb.mu.Unlock()

	if n := len(rb.mu.futures); n > 0 {
		clear(rb.mu.futures)
		if rb.metrics != nil {
			rb.metrics.activeRequestsGauge.Sub(float64(n))
		}
	}
}

func (rb *remoteBackend) acquireStream() *stream {
	return newStream(
		rb,
		make(chan Message, rb.options.streamBufferSize),
		rb.newFuture,
		rb.doSend,
		rb.removeActiveStream,
		rb.active)
}

func (rb *remoteBackend) cancelActiveStreams() {
	// Snapshot under rb.mu, then enter each stream without holding rb.mu. Stream
	// Close unregisters through s.mu -> rb.mu, so retaining rb.mu here would
	// reintroduce the inverse lock order that terminal delivery must avoid.
	rb.mu.RLock()
	streams := make([]*stream, 0, len(rb.mu.activeStreams))
	for _, st := range rb.mu.activeStreams {
		streams = append(streams, st)
	}
	rb.mu.RUnlock()

	for _, st := range streams {
		st.terminate()
	}
}

func (rb *remoteBackend) removeActiveStream(s *stream) {
	rb.mu.Lock()
	delete(rb.mu.activeStreams, s.id)
	rb.deleteFutureLocked(s.id)
	channelNotEmpty := len(s.c) > 0
	rb.finishDrainingLocked()
	rb.mu.Unlock()
	if channelNotEmpty {
		panic("BUG: stream channel is not empty")
	}

	if s.unlockAfterClose {
		rb.Unlock()
	}
}

func (rb *remoteBackend) stopWriteLoop() {
	// Wake every admission waiter before termination waits for stream locks.
	// The writer's failure path and Close may both own this notification.
	rb.stopWriteOnce.Do(func() { close(rb.stopWriteC) })
}

func (rb *remoteBackend) requestDone(
	ctx context.Context,
	id uint64,
	msg RPCMessage,
	err error,
	cb func()) {
	start := time.Now()
	defer func() {
		rb.metrics.doneDurationHistogram.Observe(time.Since(start).Seconds())
	}()

	response := msg.Message
	if msg.Cancel != nil {
		defer msg.Cancel()
	}
	if ce := rb.logger.Check(zap.DebugLevel, "read response"); ce != nil {
		debugStr := ""
		if response != nil {
			debugStr = response.DebugString()
		}
		ce.Write(append(rb.logFields(), zap.Uint64("request-id", id),
			zap.String("response", debugStr))...)
	}

	rb.mu.Lock()
	if f, ok := rb.mu.futures[id]; ok {
		rb.deleteFutureLocked(id)
		rb.finishDrainingLocked()
		// Pin the Future before dropping rb.mu. Close plus writer completion
		// may otherwise return it to the pool before terminal delivery starts.
		// tryRef is safe under rb.mu because release callbacks run after f.mu
		// is unlocked and therefore cannot form an f.mu -> rb.mu cycle.
		pinned := f.tryRef()
		rb.mu.Unlock()
		if !pinned {
			if cb != nil {
				cb()
			}
			if !msg.internal && response != nil && rb.options.freeResponse != nil {
				rb.options.freeResponse(response)
			}
			return
		}
		defer f.unRef()
		if err == nil {
			if !f.done(response, cb) &&
				!msg.internal &&
				response != nil &&
				rb.options.freeResponse != nil {
				rb.options.freeResponse(response)
			}
		} else {
			errutil.ReportError(ctx, err)
			f.error(id, err, cb)
		}
	} else if st, ok := rb.mu.activeStreams[id]; ok {
		rb.mu.Unlock()
		if response != nil {
			st.done(ctx, msg, false)
		}
	} else {
		// future has been removed, e.g. it has timed out.
		rb.finishDrainingLocked()
		rb.mu.Unlock()
		if cb != nil {
			cb()
		}

		if !msg.internal &&
			response != nil &&
			rb.options.freeResponse != nil {
			rb.options.freeResponse(response)
		}
	}
}

func (rb *remoteBackend) addFuture(f *Future) {
	rb.mu.Lock()
	defer rb.mu.Unlock()

	f.ref()
	id := f.getSendMessageID()
	if _, exists := rb.mu.futures[id]; exists {
		panic("duplicate MORPC future ID")
	}
	rb.mu.futures[id] = f
	if rb.metrics != nil {
		rb.metrics.activeRequestsGauge.Inc()
	}
}

func (rb *remoteBackend) releaseFuture(f *Future) {
	rb.mu.Lock()
	defer rb.mu.Unlock()

	rb.deleteFutureLocked(f.getSendMessageID())
	rb.finishDrainingLocked()
	f.reset()
	rb.pool.futures.Put(f)
}

func (rb *remoteBackend) deleteFutureLocked(id uint64) bool {
	if _, ok := rb.mu.futures[id]; !ok {
		return false
	}
	delete(rb.mu.futures, id)
	if rb.metrics != nil {
		rb.metrics.activeRequestsGauge.Dec()
	}
	return true
}

func (rb *remoteBackend) changeQueueDepth(delta int) {
	rb.queueMetricMu.Lock()
	defer rb.queueMetricMu.Unlock()
	rb.changeQueueDepthLocked(delta)
}

func (rb *remoteBackend) changeQueueDepthLocked(delta int) {
	previous := rb.queueMetricMu.depth
	current := previous + delta
	if current < 0 {
		panic("negative MORPC backend write queue depth")
	}
	rb.queueMetricMu.depth = current
	if rb.metrics == nil {
		return
	}
	rb.metrics.sendingQueueSizeGauge.Add(float64(delta))
	// Keep the historical metric as an exact compatibility alias. New
	// dashboards use sending_queue_size to avoid duplicate signals.
	if rb.metrics.writeQueueLengthGauge != nil {
		rb.metrics.writeQueueLengthGauge.Add(float64(delta))
	}
	busy := current >= rb.options.busySize
	if busy == rb.queueMetricMu.busy {
		return
	}
	rb.queueMetricMu.busy = busy
	if rb.metrics.busyGauge != nil {
		if busy {
			rb.metrics.busyGauge.Inc()
		} else {
			rb.metrics.busyGauge.Dec()
		}
	}
}

func (rb *remoteBackend) running() bool {
	rb.stateMu.RLock()
	defer rb.stateMu.RUnlock()
	return rb.runningLocked()
}

type connectPhase string

const (
	initialConnect connectPhase = "initial"
	reconnect      connectPhase = "reconnect"
)

func (rb *remoteBackend) resetConn(phase connectPhase) error {
	start := rb.options.connectNow()
	deadline := start.Add(rb.options.connectTimeout)
	defer func() {
		rb.metrics.connectDurationHistogram.Observe(
			rb.options.connectNow().Sub(start).Seconds())
	}()

	wait := time.Second
	var earlyRetry time.Duration
	for attempt := 1; ; attempt++ {
		if !rb.running() {
			return backendClosed
		}
		select {
		case <-rb.ctx.Done():
			return backendClosed
		default:
		}
		rb.logger.Debug("start connect to remote", rb.logFields()...)
		rb.closeConn(false)
		dialStart := rb.options.connectNow()
		remaining := deadline.Sub(dialStart)
		if remaining <= 0 {
			err := moerr.NewRPCTimeoutNoCtx()
			rb.metrics.observeBackendError(rb.remote, "connect", err)
			return err
		}

		rb.metrics.connectCounter.Inc()
		attemptTimeout := min(rb.options.connectAttemptTimeout, remaining)
		retryWait := wait
		if limit := rb.options.initialDialTimeout; phase == initialConnect && attempt == 1 &&
			limit > 0 && limit <= attemptTimeout && limit <= (remaining-connectRetryTick)/2 {
			attemptTimeout = limit
			// Fit two probes and their intervening backoff in the original
			// first attempt. Keep the regular retry on its original schedule
			// even if the peer stays unreachable through both probes.
			if rb.options.fastExpansionProbe && limit >= 3*connectRetryTick {
				attemptTimeout = connectRetryTick
				earlyRetry = limit - attemptTimeout - connectRetryTick
			}
			retryWait = connectRetryTick
		} else if attempt == 2 && earlyRetry > 0 {
			attemptTimeout = min(attemptTimeout, earlyRetry)
			retryWait = connectRetryTick
		}
		err := rb.conn.Connect(rb.remote, attemptTimeout)
		if err != nil && phase == initialConnect && rb.plainOptions != nil && hasNoTLS(err) {
			// No other goroutine uses the backend yet.
			rb.logger.Info("remote has no TLS, use a plain connection to the trusted address",
				append(rb.logFields(), zap.NamedError("handshake", err))...)
			_ = rb.conn.Close()
			rb.conn = goetty.NewIOSession(rb.plainOptions...)
			rb.plainOptions = nil
			// Without time left, keep the error: a dial timeout of 0 means no limit.
			if left := deadline.Sub(rb.options.connectNow()); left > 0 {
				err = rb.conn.Connect(rb.remote, min(attemptTimeout, left))
			}
		}
		finished := rb.options.connectNow()
		rb.metrics.observeConnectAttempt(phase, finished.Sub(dialStart), err)
		attemptFields := func() []zap.Field {
			return append(rb.logFields(),
				zap.String("connect-phase", string(phase)),
				zap.Int("attempt", attempt),
				zap.Duration("attempt-timeout", attemptTimeout),
				zap.Duration("attempt-elapsed", finished.Sub(dialStart)),
				zap.Duration("remaining-budget", max(0, deadline.Sub(finished))))
		}
		if err == nil {
			if phase == initialConnect {
				// A lost attempt and its backoff say nothing about the latency
				// of the successful handshake used for subsequent expansion.
				rb.fastInitialDial = finished.Sub(dialStart) < connectRetryTick
			}
			if ce := rb.logger.Check(zap.DebugLevel, "connect to remote succeed"); ce != nil {
				ce.Write(attemptFields()...)
			}
			// Transport-progress evidence belongs to one physical connection.
			// Never carry a stalled old-generation latch onto a fresh socket.
			rb.resetDataProgress()
			rb.activeReadLoop(false)
			return nil
		}

		rb.metrics.connectFailedCounter.Inc()

		// only retry on temp net error
		canRetry := false
		if ne, ok := err.(net.Error); ok && ne.Timeout() {
			canRetry = true
			rb.metrics.observeBackendError(rb.remote, "connect", err)
		}
		rb.rateLimitLogger.Error("connect-retry",
			"backend connection attempt failed",
			append(attemptFields(),
				zap.Bool("can-retry", canRetry && deadline.Sub(finished) > retryWait),
				zap.Error(err))...)

		if !canRetry {
			err = moerr.NewBackendCannotConnectNoCtx(err)
			rb.metrics.observeBackendError(rb.remote, "connect", err)
			return err
		}
		duration := time.Duration(0)
		for {
			remaining = deadline.Sub(rb.options.connectNow())
			if remaining <= 0 {
				err := moerr.NewRPCTimeoutNoCtx()
				rb.metrics.observeBackendError(rb.remote, "connect", err)
				return err
			}
			delay := connectRetryTick
			if delay > remaining {
				delay = remaining
			}
			if err := rb.options.connectWait(rb.ctx, delay); err != nil {
				return backendClosed
			}
			duration += delay
			if duration >= retryWait {
				break
			}
		}
		if retryWait == wait {
			wait += wait / 2
		}
		// Only a published backend can have pending writes.
		if phase == reconnect {
			rb.notifyAllWaitWritesFailed(moerr.NewBackendCannotConnectNoCtx())
		}
	}
}

func waitConnectRetry(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (rb *remoteBackend) notifyAllWaitWritesFailed(err error) {
	for {
		select {
		case f := <-rb.writeC:
			rb.changeQueueDepth(-1)
			f.messageSent(err)
		default:
			return
		}
	}
}

func (rb *remoteBackend) activeReadLoop(locked bool) {
	if !locked {
		rb.stateMu.Lock()
		defer rb.stateMu.Unlock()
	}

	if rb.stateMu.readLoopActive {
		return
	}

	if err := rb.readStopper.RunTask(rb.readLoop); err != nil {
		rb.logger.Error("active read loop failed", append(rb.logFields(), zap.Error(err))...)
		return
	}
	rb.stateMu.readLoopActive = true
}

func (rb *remoteBackend) inactiveReadLoop() {
	rb.stateMu.Lock()
	defer rb.stateMu.Unlock()

	rb.stateMu.readLoopActive = false
}

func (rb *remoteBackend) runningLocked() bool {
	return rb.stateMu.state == stateRunning
}

func (rb *remoteBackend) scheduleResetConn(err error) {
	rb.stateMu.RLock()
	defer rb.stateMu.RUnlock()

	if !rb.runningLocked() {
		return
	}

	select {
	case rb.resetConnC <- err:
		rb.logger.Debug("schedule reset remote connection", rb.logFields()...)
	default:
	}
}

func (rb *remoteBackend) closeConn(close bool) bool {
	fn := rb.conn.Disconnect
	if close {
		fn = rb.conn.Close
	}

	if err := fn(); err != nil {
		// Filter out expected errors when closing already closed connections
		fields := append(rb.logFields(), zap.Error(err))
		if rb.isExpectedCloseError(err) {
			rb.logger.Debug("close remote conn failed", fields...)
		} else {
			rb.logger.Error("close remote conn failed", fields...)
		}
		return false
	}
	return true
}

// isExpectedReadError checks if the error is an expected error during normal connection lifecycle
func (rb *remoteBackend) isExpectedReadError(err error) bool {
	if err == nil {
		return false
	}

	// Use errors.Is() for accurate matching that supports wrapped errors
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}

	if err == backendClosed {
		return true
	}

	// String pattern matching as fallback for:
	// 1. Platform-specific errors that don't implement Unwrap()
	// 2. moerr-wrapped EOF (moerr.Error doesn't implement Unwrap())
	// 3. goetty or other library wrapped errors
	errStr := err.Error()
	return strings.Contains(errStr, "use of closed network connection") ||
		strings.Contains(errStr, "illegal state") ||
		strings.Contains(errStr, "EOF") || // Fallback for moerr-wrapped EOF
		strings.Contains(errStr, "connection reset") ||
		strings.Contains(errStr, "broken pipe")
}

// isExpectedCloseError checks if the error is an expected error when closing connections
func (rb *remoteBackend) isExpectedCloseError(err error) bool {
	if err == nil {
		return false
	}
	errStr := err.Error()
	// These errors are expected when closing connections:
	// - "use of closed network connection": connection was already closed
	return strings.Contains(errStr, "use of closed network connection")
}

func (rb *remoteBackend) newFuture() *Future {
	return rb.pool.futures.Get().(*Future)
}

func (rb *remoteBackend) nextID() uint64 {
	return atomic.AddUint64(&rb.atomic.id, 1)
}

func (rb *remoteBackend) getPingTimeout() time.Duration {
	if rb.options.livenessProbe != nil {
		return time.Duration(math.MaxInt64)
	}
	if rb.options.readTimeout > 0 {
		return rb.options.readTimeout / 5
	}
	return time.Duration(math.MaxInt64)
}

// keepDataConnectionAfterReadTimeout decides whether a socket read timeout may
// recycle the data connection. A socket read can begin while the connection is
// idle and inherit a deadline that is already mostly consumed when the next
// request arrives. Idle time is not request latency, so admitted traffic is
// judged against request-owned read windows instead of the socket's deadline.
func (rb *remoteBackend) keepDataConnectionAfterReadTimeout(
	ctx context.Context,
	readErr error,
) bool {
	if !isTimeoutError(readErr) {
		return false
	}
	select {
	case <-ctx.Done():
		return false
	default:
	}
	if rb.options.livenessProbe == nil {
		return rb.keepOrdinaryDataConnection()
	}
	return rb.keepProbedDataConnection(ctx)
}

// keepOrdinaryDataConnection is the probe-less policy. Every admitted user
// unary request owns exactly one complete read window: it starts at admission,
// restarts once at the successful flush, and a terminal send failure owns
// none. The oldest window rules the decision: once the oldest admitted request
// has waited one full window without any read progress, the transport is
// stalled and a newer admission cannot rescue it — this also bounds a write
// blocked against a dead peer to one window instead of letting the queued
// state renew the connection until the request deadline. Stream traffic keeps
// the coarser bound of one window from the most recent flushed stream message,
// but only while no unary request owns a window. Once the oldest unary window
// expires, newer stream traffic cannot rescue that already-stalled connection
// generation. An idle backend (no open window at all) keeps the pre-existing
// idle-timeout close behavior.
func (rb *remoteBackend) keepOrdinaryDataConnection() bool {
	now := rb.livenessTick()
	unaryWindow := rb.pendingRequestReadWindow()
	if unaryWindow != 0 {
		return rb.withinReadWindow(now, unaryWindow)
	}
	return rb.withinReadWindow(now, rb.atomic.lastStreamFlushAt.Load())
}

// keepProbedDataConnection is the probe-enabled policy: response inactivity
// beyond one read window stops admission (draining) and consults the
// independent liveness probe, but never closes the data connection here — a
// probe failure is inconclusive because the peer may still return a valid slow
// response on the data connection.
func (rb *remoteBackend) keepProbedDataConnection(ctx context.Context) bool {
	pendingSince := rb.dataPendingSince()
	if pendingSince == 0 {
		return true
	}
	if rb.withinReadWindow(rb.livenessTick(), pendingSince) {
		return true
	}

	rb.stateMu.Lock()
	if rb.stateMu.state != stateRunning {
		rb.stateMu.Unlock()
		return false
	}
	startedDraining := rb.dataPendingSince() != 0 &&
		rb.atomic.draining.CompareAndSwap(false, true)
	rb.stateMu.Unlock()
	if startedDraining {
		// Response inactivity is enough to stop admitting new work to this data
		// generation, but not enough to fail requests that can still complete.
		// Preserve them while the client publishes a fresh generation on demand.
		rb.logger.Debug(
			"data backend draining after response inactivity",
			rb.logFields()...,
		)
		rb.mu.Lock()
		rb.finishDrainingLocked()
		rb.mu.Unlock()
	}

	timeout := rb.options.readTimeout / 5
	if timeout <= 0 || timeout > internalTimeout {
		timeout = internalTimeout
	}
	probeCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if err := rb.options.livenessProbe(probeCtx, rb.remote); err != nil {
		rb.metrics.observeBackendError(rb.remote, "liveness-probe", err)
		// The control transport is independent from this data connection. Its
		// failure is therefore inconclusive: the peer may still return a valid
		// slow response on the data connection. Leave reset and Future failure to
		// a terminal data error or the client's bounded generation lifecycle.
		return true
	}
	return true
}

func (rb *remoteBackend) admissionAvailable() bool {
	return !rb.atomic.draining.Load()
}

// finishDrainingLocked makes a fully drained backend eligible for the client's
// normal inactive cleanup. The caller must hold rb.mu.
func (rb *remoteBackend) finishDrainingLocked() {
	if rb.atomic.draining.Load() &&
		len(rb.mu.futures) == 0 &&
		len(rb.mu.activeStreams) == 0 {
		rb.inactive()
	}
}

func (rb *remoteBackend) livenessTick() int64 {
	return time.Since(rb.livenessEpoch).Nanoseconds() + 1
}

// withinReadWindow reports whether the read window that started at since is
// still open at now. Zero means no window. A start observed slightly after now
// (a flush racing this scan) is inside its window, never expired.
func (rb *remoteBackend) withinReadWindow(now, since int64) bool {
	return since != 0 && now-since < rb.options.readTimeout.Nanoseconds()
}

func (rb *remoteBackend) recordDataWrite(id uint64, at int64) {
	rb.livenessMu.Lock()
	if rb.livenessMu.pending == nil {
		rb.livenessMu.pending = make(map[uint64]struct{})
	}
	if _, exists := rb.livenessMu.pending[id]; !exists &&
		!rb.livenessMu.overflow {
		if len(rb.livenessMu.pending) < rb.options.bufferSize {
			rb.livenessMu.pending[id] = struct{}{}
		} else {
			rb.livenessMu.overflow = true
		}
	}
	if rb.livenessMu.pendingSince == 0 {
		rb.livenessMu.pendingSince = at
	}
	rb.livenessMu.Unlock()
}

func (rb *remoteBackend) rollbackDataWrite(id uint64) {
	rb.livenessMu.Lock()
	delete(rb.livenessMu.pending, id)
	if len(rb.livenessMu.pending) == 0 && !rb.livenessMu.overflow {
		rb.livenessMu.pendingSince = 0
	}
	rb.livenessMu.Unlock()
}

func (rb *remoteBackend) recordDataProgress(id uint64, matchedUnary bool, at int64) {
	rb.livenessMu.Lock()
	if matchedUnary {
		delete(rb.livenessMu.pending, id)
	}
	if len(rb.livenessMu.pending) == 0 && !rb.livenessMu.overflow {
		rb.livenessMu.pendingSince = 0
	} else if rb.livenessMu.pendingSince != 0 {
		// The connection made observable read progress. Give every remaining
		// unmatched write one complete read window before probing again.
		rb.livenessMu.pendingSince = at
	}
	rb.livenessMu.Unlock()
}

func (rb *remoteBackend) dataPendingSince() int64 {
	rb.livenessMu.Lock()
	defer rb.livenessMu.Unlock()
	return rb.livenessMu.pendingSince
}

// pendingRequestReadWindow returns the oldest read-window start among pending
// user unary requests, or zero when none holds a window.
//
// This future scan is the probe-less twin of the livenessMu.pending machinery:
// probe-enabled backends publish per-write progress into livenessMu
// (recordDataWrite/recordDataProgress/resetDataProgress) because the probe
// wants refresh-on-any-read semantics, while probe-less backends derive the
// same "how long has user traffic been unanswered" answer from the
// lifecycle-bounded future set. A timeout-policy change in one tracker usually
// needs a matching look at the other.
func (rb *remoteBackend) pendingRequestReadWindow() int64 {
	rb.mu.RLock()
	defer rb.mu.RUnlock()
	oldest := int64(0)
	for _, f := range rb.mu.futures {
		if !f.isUserUnary() {
			continue
		}
		// Read the publication flag before the timestamp. The success path stores
		// writtenAt and then publishes waiting=true; this order prevents observing
		// the old zero timestamp together with the new success flag.
		waiting := f.waiting.Load()
		start := f.writtenAt.Load()
		if start == 0 {
			if waiting {
				// messageSent publishes waiting=true for both success and failure.
				// Success publishes writtenAt first; therefore zero plus waiting is
				// exactly the terminal-send-failure state, which owns no window.
				continue
			}
			// Admitted/queued/write-in-progress: the window starts at admission.
			// createAt is published by addFuture's lock and cleared only under the
			// same lock in releaseFuture, so this read is synchronized.
			start = f.createAt.Sub(rb.livenessEpoch).Nanoseconds() + 1
		}
		if oldest == 0 || start < oldest {
			oldest = start
		}
	}
	return oldest
}

func (rb *remoteBackend) resetDataProgress() {
	rb.livenessMu.Lock()
	clear(rb.livenessMu.pending)
	rb.livenessMu.pendingSince = 0
	rb.livenessMu.overflow = false
	rb.livenessMu.Unlock()
}

func isTimeoutError(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return true
	}
	text := err.Error()
	return strings.Contains(text, "i/o timeout") ||
		strings.Contains(text, "deadline exceeded")
}

func (rb *remoteBackend) notifyWaitWrite() {
	select {
	case rb.waitWriteC <- struct{}{}:
	default:
	}
}

func (rb *remoteBackend) waitWrite(ctx context.Context) {
	select {
	case <-rb.waitWriteC:
	case <-rb.stopWriteC:
	case <-ctx.Done():
	}
}

type goettyBasedBackendFactory struct {
	codec   Codec
	options []BackendOption
}

var _ ContextBackendFactory = (*goettyBasedBackendFactory)(nil)

func NewGoettyBasedBackendFactory(codec Codec, options ...BackendOption) BackendFactory {
	return &goettyBasedBackendFactory{
		codec:   codec,
		options: options,
	}
}

func (bf *goettyBasedBackendFactory) Create(
	remote string,
	extraOptions ...BackendOption) (Backend, error) {
	opts := make([]BackendOption, 0, len(bf.options)+len(extraOptions))
	opts = append(opts, bf.options...)
	opts = append(opts, extraOptions...)
	return NewRemoteBackend(remote, bf.codec, opts...)
}

// CreateWithContext adapts goetty's timeout-bounded legacy Connect API to the
// contextual factory contract. Cancellation returns the shared factory worker
// immediately. The bounded connect attempt retains ownership of its result and
// closes a late Backend before it can escape into a replacement generation.
func (bf *goettyBasedBackendFactory) CreateWithContext(
	ctx context.Context,
	remote string,
	extraOptions ...BackendOption,
) (Backend, error) {
	slots := goettyContextCreateSlots
	if ctx.Value(burstCreateKey{}) == true {
		slots = goettyBurstCreateSlots
	}
	return boundedBackendCreate(ctx, slots, func() (Backend, error) {
		return bf.Create(remote, extraOptions...)
	})
}

func boundedBackendCreate(
	ctx context.Context,
	slots chan struct{},
	create func() (Backend, error),
) (Backend, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case slots <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	resultC := make(chan backendCreateResult)
	go func() {
		defer func() { <-slots }()
		backend, err := create()
		transferBackendCreateResult(
			ctx,
			resultC,
			backendCreateResult{backend: backend, err: err},
		)
	}()

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case result := <-resultC:
		if err := ctx.Err(); err != nil {
			if result.backend != nil {
				result.backend.Close()
			}
			return nil, err
		}
		return result.backend, result.err
	}
}

type backendCreateResult struct {
	backend Backend
	err     error
}

// transferBackendCreateResult is the ownership linearization point for a
// completed legacy create. An unbuffered transfer gives the Backend to exactly
// one live receiver; if cancellation wins instead, the producer remains its
// owner and destroys it before releasing the shared create slot.
func transferBackendCreateResult(
	ctx context.Context,
	resultC chan<- backendCreateResult,
	result backendCreateResult,
) {
	select {
	case resultC <- result:
	case <-ctx.Done():
		if result.backend != nil {
			result.backend.Close()
		}
	}
}

type stream struct {
	rb               *remoteBackend
	c                chan Message
	sendFunc         func(*Future) error
	activeFunc       func()
	unregisterFunc   func(*stream)
	newFutureFunc    func() *Future
	unlockAfterClose bool
	ctx              context.Context
	cancel           context.CancelFunc

	// reset fields
	id                   uint64
	sequence             uint32
	lastReceivedSequence uint32
	sendSequenceMu       sync.Mutex
	sendSequenceClosed   bool
	mu                   struct {
		sync.RWMutex
		closed   bool
		terminal bool
	}
}

func newStream(
	rb *remoteBackend,
	c chan Message,
	acquireFutureFunc func() *Future,
	sendFunc func(*Future) error,
	unregisterFunc func(*stream),
	activeFunc func()) *stream {
	ctx, cancel := context.WithCancel(context.Background())
	s := &stream{
		rb:             rb,
		c:              c,
		ctx:            ctx,
		cancel:         cancel,
		sendFunc:       sendFunc,
		unregisterFunc: unregisterFunc,
		activeFunc:     activeFunc,
		newFutureFunc:  acquireFutureFunc,
	}
	s.setFinalizer()
	return s
}

func (s *stream) init(id uint64, unlockAfterClose bool) {
	s.id = id
	s.unlockAfterClose = unlockAfterClose
	s.sendSequenceMu.Lock()
	s.sequence = 0
	s.sendSequenceClosed = false
	s.sendSequenceMu.Unlock()
	s.lastReceivedSequence = 0
	s.mu.closed = false
	s.mu.terminal = false
	for {
		select {
		case <-s.c:
		default:
			return
		}
	}
}

func (s *stream) setFinalizer() {
	runtime.SetFinalizer(s, func(s *stream) {
		s.destroy()
	})
}

func (s *stream) destroy() {
	close(s.c)
	if s.cancel != nil {
		s.cancel()
	}
}

func (s *stream) Send(ctx context.Context, request Message) error {
	if s.id != request.GetID() {
		panic("request.id != stream.id")
	}
	if _, ok := ctx.Deadline(); !ok {
		panic("deadline not set in context")
	}
	s.mu.RLock()
	if s.mu.closed || s.mu.terminal {
		s.mu.RUnlock()
		s.rb.logger.Warn("stream is closed on send", append(s.rb.logFields(), zap.Uint64("stream-id", s.id))...)
		return moerr.NewStreamClosedNoCtx()
	}

	f := s.newFutureFunc()
	defer f.Close()
	err := s.doSendLocked(ctx, f, request)
	// unlock before future.close to avoid deadlock with future.Close
	// 1. current goroutine:        stream.RLock
	// 2. backend read goroutine:   cancelActiveStream -> backend.Lock
	// 3. backend read goroutine:   cancelActiveStream -> stream.Lock : deadlock here
	// 4. current goroutine:        f.Close -> backend.Lock           : deadlock here
	s.mu.RUnlock()

	if err != nil {
		return err
	}
	s.activeFunc()
	// stream only wait send completed
	return f.waitSendCompleted()
}

func (s *stream) doSendLocked(
	ctx context.Context,
	f *Future,
	request Message) error {
	f.init(RPCMessage{
		Ctx:     ctx,
		Message: request,
		stream:  true,
	})
	f.streamOwner = s
	f.ref()
	err := s.sendFunc(f)
	if err != nil {
		// The Future never entered the backend write queue, so complete the
		// writer ownership locally before Close returns it to the pool.
		f.messageSent(err)
	}
	return err
}

func (s *stream) Receive() (chan Message, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.mu.closed || s.mu.terminal {
		s.rb.logger.Warn("stream is closed on receive", append(s.rb.logFields(), zap.Uint64("stream-id", s.id))...)
		return nil, moerr.NewStreamClosedNoCtx()
	}
	return s.c, nil
}

func (s *stream) Close(closeConn bool) error {
	s.cancel()
	s.sendSequenceMu.Lock()
	s.sendSequenceClosed = true
	s.sendSequenceMu.Unlock()
	if closeConn {
		s.rb.logger.Info("stream call closed on client", append(s.rb.logFields(), zap.Uint64("stream-id", s.id))...)
		s.rb.Close()
	}
	s.mu.Lock()
	if s.mu.closed {
		s.mu.Unlock()
		return nil
	}

	s.cleanCLocked()
	s.mu.closed = true
	s.mu.Unlock()
	s.unregisterFunc(s)
	// cancel makes every in-flight done stop independently, and unregister
	// observes an empty channel. Publish one terminal response for both close
	// modes so a receiver that obtained the channel before Close is always
	// released. Stream handles/channels are generation-private and never pooled.
	select {
	case s.c <- nil:
	default:
		panic("BUG: stream close notification channel is full")
	}
	return nil
}

// assignSendSequence runs in the single backend write loop after a request has
// passed filter and context checks. Assigning at Stream.Send time would consume
// a sequence for a queued request that expires before transport write, making
// the next control message look out of order to the server.
func (s *stream) assignSendSequence(message *RPCMessage) bool {
	s.sendSequenceMu.Lock()
	defer s.sendSequenceMu.Unlock()
	if s.sendSequenceClosed {
		return false
	}
	s.sequence++
	message.streamSequence = s.sequence
	return true
}

func (s *stream) ID() uint64 {
	return s.id
}

func (s *stream) done(
	ctx context.Context,
	message RPCMessage,
	clean bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if s.mu.closed || s.mu.terminal {
		return
	}

	if clean {
		s.cleanCLocked()
	}
	response := message.Message
	if message.Cancel != nil {
		defer message.Cancel()
	}
	if response != nil && !message.stream {
		panic("BUG")
	}
	if response != nil &&
		message.streamSequence != s.lastReceivedSequence+1 {
		s.rb.logger.Warn("sequence out of order", append(s.rb.logFields(),
			zap.Uint32("new", message.streamSequence), zap.Uint32("last", s.lastReceivedSequence))...)
		response = nil
	}

	s.lastReceivedSequence = message.streamSequence
	moprobe.WithRegion(ctx, moprobe.RPCStreamReceive, func() {
		select {
		case s.c <- response:
		case <-ctx.Done():
		case <-s.ctx.Done():
		}
	})
}

// terminate seals response delivery and publishes exactly one terminal value
// for receivers that already obtained the channel. It deliberately leaves
// unregister ownership with Stream.Close, as required by the Stream contract.
func (s *stream) terminate() {
	s.cancel()
	s.sendSequenceMu.Lock()
	s.sendSequenceClosed = true
	s.sendSequenceMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.mu.closed || s.mu.terminal {
		return
	}
	s.cleanCLocked()
	s.mu.terminal = true
	select {
	case s.c <- nil:
	default:
		panic("BUG: stream terminal notification channel is full")
	}
}

func (s *stream) cleanCLocked() {
	for {
		select {
		case <-s.c:
		default:
			return
		}
	}
}
