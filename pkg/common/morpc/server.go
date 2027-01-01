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
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/fagongzi/goetty/v2"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"go.uber.org/zap"
)

// WithServerLogger set rpc server logger
func WithServerLogger(logger *zap.Logger) ServerOption {
	return func(rs *server) {
		rs.logger = logutil.GetPanicLoggerWithLevel(zap.FatalLevel)
	}
}

// WithServerSessionBufferSize set the buffer size of the write response chan.
// Default is 16.
func WithServerSessionBufferSize(size int) ServerOption {
	return func(s *server) {
		s.options.bufferSize = size
	}
}

// WithServerWriteFilter set write filter func. Input ready to send Messages, output
// is really need to be send Messages.
func WithServerWriteFilter(filter func(Message) bool) ServerOption {
	return func(s *server) {
		s.options.filter = filter
	}
}

// WithServerGoettyOptions set write filter func. Input ready to send Messages, output
// is really need to be send Messages.
func WithServerGoettyOptions(options ...goetty.Option) ServerOption {
	return func(s *server) {
		s.options.goettyOptions = options
	}
}

// WithServerMessageReleaseFunc sets the release callback used for responses
// dropped before goetty takes ownership of them.
func WithServerMessageReleaseFunc(release func(Message)) ServerOption {
	return func(s *server) {
		s.options.releaseMessageFunc = release
	}
}

// WithServerBatchSendSize set the maximum number of messages to be sent together
// at each batch. Default is 8.
func WithServerBatchSendSize(size int) ServerOption {
	return func(s *server) {
		s.options.batchSendSize = size
	}
}

// WithServerBatchWriteTimeout limits I/O for application responses from the
// start of their write batch. Each response context still bounds its delivery,
// including time in the send queue. Zero uses the message deadlines alone.
func WithServerBatchWriteTimeout(timeout time.Duration) ServerOption {
	return func(s *server) {
		s.options.batchWriteTimeout = timeout
	}
}

// WithServerDisableAutoCancelContext disable automatic cancel messaging for the context.
// The server will receive RPC messages from the client, each message comes with a Context,
// and morpc will call the handler to process it, and when the handler returns, the Context
// will be auto cancel the context. But in some scenarios, the handler is asynchronous,
// so morpc can't directly cancel the context after the handler returns, otherwise many strange
// problems will occur.
func WithServerDisableAutoCancelContext() ServerOption {
	return func(s *server) {
		s.options.disableAutoCancelContext = true
	}
}

// WithServerSecurity sets which connections must use mutual TLS.
func WithServerSecurity(security *Security) ServerOption {
	return func(s *server) {
		s.options.security = security
	}
}

// WithServerHandler sets the server handler. It is used in tests for now.
func WithServerHandler(
	h func(
		ctx context.Context,
		request RPCMessage,
		sequence uint64,
		cs ClientSession,
	) error,
) ServerOption {
	return func(s *server) {
		s.handler = h
	}
}

// WithServerMessageCacheScanHookForTesting installs a hook invoked after each
// message cache timeout scan.
func WithServerMessageCacheScanHookForTesting(hook func()) ServerOption {
	return func(s *server) {
		s.options.messageCacheScanHook = hook
	}
}

type server struct {
	name               string
	metrics            *serverMetrics
	address            string
	logger             *zap.Logger
	codec              Codec
	application        goetty.NetApplication
	stopper            *stopper.Stopper
	handler            func(ctx context.Context, request RPCMessage, sequence uint64, cs ClientSession) error
	sessions           *sync.Map // session-id => *clientSession
	sessionOwnershipMu sync.Mutex
	options            struct {
		goettyOptions            []goetty.Option
		bufferSize               int
		batchSendSize            int
		batchWriteTimeout        time.Duration
		filter                   func(Message) bool
		releaseMessageFunc       func(Message)
		disableAutoCancelContext bool
		messageCacheScanHook     func()
		security                 *Security
	}
	pool struct {
		futures *sync.Pool
	}
}

// NewRPCServer create rpc server with options. After the rpc server starts, one link corresponds to two
// goroutines, one read and one write. All messages to be written are first written to a buffer chan and
// sent to the client by the write goroutine.
func NewRPCServer(
	name, address string,
	codec Codec,
	options ...ServerOption) (RPCServer, error) {
	s := &server{
		name:     name,
		metrics:  newServerMetrics(name),
		address:  address,
		codec:    codec,
		stopper:  stopper.NewStopper(name),
		sessions: &sync.Map{},
	}
	for _, opt := range options {
		opt(s)
	}
	s.adjust()

	s.options.goettyOptions = append(s.options.goettyOptions,
		goetty.WithSessionCodec(codec))
	// Don't pass session logger to goetty to avoid noisy error logs from goetty library
	// (e.g., "close connection failed" which is expected during normal connection lifecycle)

	appOptions := []goetty.AppOption{
		goetty.WithAppLogger(s.logger),
		goetty.WithAppSessionOptions(s.options.goettyOptions...),
	}
	var app goetty.NetApplication
	var err error
	if s.options.security == nil || isUnixAddress(s.address) {
		app, err = goetty.NewApplication(s.address, s.onMessage, appOptions...)
	} else {
		var listener net.Listener
		listener, err = newSecureListener(s.name, s.address, s.options.security)
		if err == nil {
			app, err = goetty.NewApplicationWithListeners([]net.Listener{listener}, s.onMessage, appOptions...)
		}
	}
	if err != nil {
		s.logger.Error("create rpc server failed",
			zap.Error(err))
		return nil, err
	}
	s.application = app
	s.pool.futures = &sync.Pool{
		New: func() interface{} {
			return newFuture(s.releaseFuture)
		},
	}
	if err := s.stopper.RunTask(s.closeDisconnectedSession); err != nil {
		panic(err)
	}
	return s, nil
}

func (s *server) Start() error {
	err := s.application.Start()
	if err != nil {
		s.logger.Fatal("start rpc server failed",
			zap.Error(err))
		return err
	}
	return nil
}

func (s *server) Close() error {
	s.stopper.Stop()
	err := s.application.StopAndWait()
	if err != nil {
		s.logger.Error("stop rpc server failed",
			zap.Error(err))
	}
	return err
}

func (s *server) RegisterRequestHandler(handler func(
	ctx context.Context,
	request RPCMessage,
	sequence uint64,
	cs ClientSession) error) {
	s.handler = handler
}

func (s *server) adjust() {
	s.logger = logutil.Adjust(s.logger).With(zap.String("name", s.name))
	if s.options.batchSendSize == 0 {
		s.options.batchSendSize = 8
	}
	if s.options.bufferSize == 0 {
		s.options.bufferSize = 16
	}
	if s.options.filter == nil {
		s.options.filter = func(messages Message) bool {
			return true
		}
	}
}

func (s *server) onMessage(rs goetty.IOSession, value any, sequence uint64) error {
	s.metrics.receiveCounter.Inc()
	request := value.(RPCMessage)
	// Until delegation, this callback owns every decoded context, including
	// internal messages and failures to acquire/validate a session. Async
	// handlers take cancellation ownership only when actually called.
	cancelHere := true
	defer func() {
		if cancelHere && request.Cancel != nil {
			request.Cancel()
		}
	}()

	cs, err := s.getSession(rs)
	if err != nil {
		return err
	}
	s.metrics.inputBytesCounter.Add(float64(request.Message.ProtoSize()))
	if ce := s.logger.Check(zap.DebugLevel, "received request"); ce != nil {
		ce.Write(zap.Uint64("sequence", sequence),
			zap.String("client", rs.RemoteAddress()),
			zap.Uint64("request-id", request.Message.GetID()),
			zap.String("request", request.Message.DebugString()))
	}

	// get requestID here to avoid data race, because the request maybe released in handler
	requestID := request.Message.GetID()

	if request.stream &&
		!cs.validateStreamRequest(requestID, request.streamSequence) {
		s.logger.Error("failed to handle stream request",
			zap.Uint32("last-sequence", cs.lastReceivedStreamSequence(requestID)),
			zap.Uint32("current-sequence", request.streamSequence),
			zap.String("client", rs.RemoteAddress()))
		cs.cancelWrite()
		return moerr.NewStreamClosedNoCtx()
	}
	if request.stream {
		request.Ctx = context.WithValue(request.Ctx, streamTerminalTokenContextKey{}, StreamTerminalToken{
			owner: cs, streamID: requestID, sequence: request.streamSequence,
		})
	}

	// handle internal message
	if request.internal {
		if m, ok := request.Message.(*flagOnlyMessage); ok {
			switch m.flag {
			case flagPing:
				sendAt := time.Now()
				n := len(cs.c)
				err := cs.WriteRPCMessage(RPCMessage{
					Ctx:      request.Ctx,
					internal: true,
					Message: &flagOnlyMessage{
						flag: flagPong,
						id:   m.id,
					},
				})
				if err != nil {
					failedAt := time.Now()
					s.logger.Error("handle ping failed",
						zap.Time("sendAt", sendAt),
						zap.Time("failedAt", failedAt),
						zap.Int("queue-size", n),
						zap.Error(err))
				}
				return nil
			default:
				panic(fmt.Sprintf("invalid internal message, flag %d", m.flag))
			}
		}
	}

	cancelHere = !s.options.disableAutoCancelContext
	if err := s.handler(request.Ctx, request, sequence, cs); err != nil {
		s.logger.Error("handle request failed",
			zap.Uint64("sequence", sequence),
			zap.String("client", rs.RemoteAddress()),
			zap.Error(err))
		cs.cancelWrite()
		return err
	}

	if ce := s.logger.Check(zap.DebugLevel, "handle request completed"); ce != nil {
		ce.Write(zap.Uint64("sequence", sequence),
			zap.String("client", rs.RemoteAddress()),
			zap.Uint64("request-id", requestID))
	}
	return nil
}

func (s *server) startWriteLoop(cs *clientSession) error {
	return s.stopper.RunTask(func(ctx context.Context) {
		defer s.closeClientSession(cs)

		responses := make([]*Future, 0, s.options.batchSendSize)
		needClose := make([]*Future, 0, s.options.batchSendSize)
		fetch := func() bool {
			for i := 0; i < len(responses); i++ {
				responses[i] = nil
			}
			for i := 0; i < len(needClose); i++ {
				needClose[i] = nil
			}
			responses = responses[:0]
			needClose = needClose[:0]

			for i := 0; i < s.options.batchSendSize; i++ {
				if len(responses) == 0 {
					select {
					case <-ctx.Done():
						responses = nil
						return true
					case <-cs.ctx.Done():
						responses = nil
						return true
					case <-cs.disconnectedC:
						responses = nil
						return true
					case resp, ok := <-cs.c:
						if ok {
							cs.changeQueueDepth(-1)
							responses = append(responses, resp)
						}
					}
				} else {
					select {
					case <-ctx.Done():
						return true
					case <-cs.ctx.Done():
						return true
					case <-cs.disconnectedC:
						return true
					case resp, ok := <-cs.c:
						if ok {
							cs.changeQueueDepth(-1)
							responses = append(responses, resp)
						}
					default:
						return false
					}
				}
			}
			return false
		}

		for {
			closed := fetch()

			if len(responses) > 0 {
				s.metrics.sendingBatchSizeGauge.Set(float64(len(responses)))

				start := time.Now()

				var fields []zap.Field
				ce := s.logger.Check(zap.DebugLevel, "write responses")
				if ce != nil {
					fields = append(fields, zap.String("client", cs.conn.RemoteAddress()))
				}

				written := responses[:0]
				var writeDeadline, batchDeadline time.Time
				if s.options.batchWriteTimeout > 0 {
					batchDeadline = start.Add(s.options.batchWriteTimeout)
				}
				closeNeedClose := func() {
					for _, f := range needClose {
						f.Close()
					}
				}
				failUnwritten := func(values []*Future, err error) {
					for _, f := range values {
						oneWay := f.oneWay
						cs.releaseMessage(f.send)
						f.messageSent(err)
						if oneWay {
							f.Close()
						}
					}
				}
				for idx, f := range responses {
					s.metrics.writeLatencyDurationHistogram.Observe(start.Sub(f.createAt).Seconds())
					if f.oneWay {
						needClose = append(needClose, f)
					}

					if !s.options.filter(f.send.Message) {
						cs.releaseMessage(f.send)
						f.messageSent(messageSkipped)
						continue
					}

					if f.send.Timeout() {
						cs.releaseMessage(f.send)
						f.messageSent(f.send.Ctx.Err())
						continue
					}

					now := time.Now()
					v, err := f.send.getTimeoutFromContext(now)
					if err != nil {
						cs.releaseMessage(f.send)
						f.messageSent(err)
						continue
					}
					deadline := now.Add(v)

					if !cs.assignStreamSequence(&f.send) {
						cs.releaseMessage(f.send)
						f.messageSent(backendClosed)
						continue
					}
					writeDeadline = earliestDeadline(writeDeadline, deadline)
					if !batchDeadline.IsZero() && !f.send.InternalMessage() {
						writeDeadline = earliestDeadline(writeDeadline, batchDeadline)
						deadline = writeDeadline // payloads can write to the socket before Flush
					}
					// Record the information of some responses in advance, because after flush,
					// these responses will be released, thus avoiding causing data race.
					if ce != nil {
						fields = append(fields, zap.Uint64("request-id",
							f.send.Message.GetID()))
						fields = append(fields, zap.String("response",
							f.send.Message.DebugString()))
					}
					conn := cs.conn.RawConn()
					if _, ok := f.send.Message.(PayloadMessage); ok && conn != nil {
						conn.SetWriteDeadline(deadline)
					}
					if err := cs.conn.Write(f.send, goetty.WriteOptions{}); err != nil {
						s.logger.Error("write response failed",
							zap.Uint64("request-id", f.getSendMessageID()),
							zap.Error(err))
						if err == goetty.ErrIllegalState {
							cs.releaseMessage(f.send)
						}
						f.messageSent(err)
						for _, writtenFuture := range written {
							writtenFuture.messageSent(err)
						}
						failUnwritten(responses[idx+1:], err)
						closeNeedClose()
						return
					}
					written = append(written, f)
				}

				if len(written) > 0 {
					s.metrics.outputBytesCounter.Add(float64(cs.conn.OutBuf().Readable()))
					timeout := remainingDeadlineTimeout(writeDeadline, time.Now())
					err := cs.conn.Flush(timeout)
					if err != nil {
						if ce != nil {
							fields = append(fields, zap.Error(err))
						}
						for _, f := range written {
							id := f.getSendMessageID()
							s.logger.Error("write response failed",
								zap.Uint64("request-id", id),
								zap.Error(err))
							f.messageSent(err)
						}
					}
					if ce != nil {
						ce.Write(fields...)
					}
					if err != nil {
						closeNeedClose()
						return
					}
				}

				for _, f := range written {
					f.messageSent(nil)
				}
				closeNeedClose()

				s.metrics.writeDurationHistogram.Observe(time.Since(start).Seconds())
			}

			if closed {
				return
			}
		}
	})
}

func (s *server) closeClientSession(cs *clientSession) {
	s.deleteClientSession(cs.conn.ID(), cs)
	if err := cs.Close(); err != nil {
		s.logger.Error("close client session failed",
			zap.Error(err))
	}
	// Only the writer's finalizer (or rejected start) releases getSession's
	// reference, after the last Encode/Flush access to the session buffers.
	if err := cs.conn.Close(); err != nil {
		s.logger.Error("release client session transport failed", zap.Error(err))
	}
}

func (s *server) getSession(rs goetty.IOSession) (*clientSession, error) {
	if v, ok := s.sessions.Load(rs.ID()); ok {
		return v.(*clientSession), nil
	}

	cs := newClientSession(s.metrics, rs, s.codec, s.newFuture, s.options.releaseMessageFunc)
	cs.messageCacheScanHook = s.options.messageCacheScanHook
	v, loaded := s.loadOrStoreClientSession(rs.ID(), cs)
	if loaded {
		close(cs.c)
		return v, nil
	}

	rs.Ref()
	if err := s.startWriteLoop(cs); err != nil {
		s.closeClientSession(cs)
		return nil, err
	}
	return cs, nil
}

// loadOrStoreClientSession couples the session's map ownership with its gauge
// ownership. Only the generation that wins LoadOrStore contributes +1.
func (s *server) loadOrStoreClientSession(
	id uint64,
	cs *clientSession,
) (*clientSession, bool) {
	s.sessionOwnershipMu.Lock()
	defer s.sessionOwnershipMu.Unlock()
	v, loaded := s.sessions.LoadOrStore(id, cs)
	if !loaded && s.metrics != nil {
		s.metrics.sessionSizeGauge.Inc()
	}
	return v.(*clientSession), loaded
}

// deleteClientSession retires only the matching generation. This prevents a
// repeated or stale close from removing a replacement or decrementing twice.
func (s *server) deleteClientSession(id uint64, cs *clientSession) bool {
	s.sessionOwnershipMu.Lock()
	defer s.sessionOwnershipMu.Unlock()
	if !s.sessions.CompareAndDelete(id, cs) {
		return false
	}
	if s.metrics != nil {
		s.metrics.sessionSizeGauge.Dec()
	}
	return true
}

func (s *server) releaseFuture(f *Future) {
	f.reset()
	s.pool.futures.Put(f)
}

func (s *server) newFuture() *Future {
	return s.pool.futures.Get().(*Future)
}

func (s *server) closeDisconnectedSession(ctx context.Context) {
	// TODO(fagongzi): modify goetty to support connection event
	timer := time.NewTicker(time.Second * 10)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			s.sessions.Range(func(key, value any) bool {
				id := key.(uint64)
				rs, err := s.application.GetSession(id)
				if err == nil && rs == nil {
					value.(*clientSession).disconnected()
				}
				return true
			})
		}
	}
}

// sentStreamState owns the complete lifecycle of server-side stream response
// sequences. Its lock is never held across queue operations, network I/O, or
// future waits.
type sentStreamState struct {
	mu        sync.Mutex
	closed    bool
	sequences map[uint64]uint32
}

func (s *sentStreamState) start(id uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false
	}
	if s.sequences == nil {
		s.sequences = make(map[uint64]uint32)
	}
	if _, ok := s.sequences[id]; ok {
		return false
	}
	s.sequences[id] = 0
	return true
}

func (s *sentStreamState) next(id uint64) (uint32, bool, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, false, false
	}
	seq, ok := s.sequences[id]
	if !ok {
		return 0, false, true
	}
	seq++
	s.sequences[id] = seq
	return seq, true, true
}

func (s *sentStreamState) finish(id uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.sequences, id)
}

func (s *sentStreamState) close() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0
	}
	s.closed = true
	count := len(s.sequences)
	clear(s.sequences)
	return count
}

func (s *sentStreamState) contains(id uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.sequences[id]
	return ok
}

type receivedStreamState struct {
	sequence  uint32
	finishing bool
}

type clientSession struct {
	metrics       *serverMetrics
	codec         Codec
	conn          goetty.IOSession
	c             chan *Future
	newFutureFunc func() *Future
	// streaming id -> last received sequence. FinishStream also accesses this
	// map from a handler goroutine, so streamStateMu is the synchronization
	// boundary for validation and terminal retirement.
	streamStateMu           sync.Mutex
	receivedStreamSequences map[uint64]receivedStreamState
	sentStreams             sentStreamState
	cancel                  context.CancelFunc
	ctx                     context.Context
	releaseMessageFunc      func(Message)
	checkTimeoutCacheOnce   sync.Once
	messageCacheScanHook    func()
	closedC                 chan struct{}
	disconnectedC           chan struct{}
	queueMetricMu           struct {
		sync.Mutex
		accounted sync.Cond
		depth     int
		waiters   int
	}
	mu struct {
		sync.RWMutex
		closed bool
		caches map[uint64]cacheWithContext
	}
}

func newClientSession(
	metrics *serverMetrics,
	conn goetty.IOSession,
	codec Codec,
	newFutureFunc func() *Future,
	releaseMessageFunc func(Message)) *clientSession {
	ctx, cancel := context.WithCancel(context.Background())
	cs := &clientSession{
		metrics:                 metrics,
		closedC:                 make(chan struct{}),
		disconnectedC:           make(chan struct{}, 1),
		codec:                   codec,
		c:                       make(chan *Future, 1024),
		receivedStreamSequences: make(map[uint64]receivedStreamState),
		conn:                    conn,
		ctx:                     ctx,
		cancel:                  cancel,
		newFutureFunc:           newFutureFunc,
		releaseMessageFunc:      releaseMessageFunc,
	}
	cs.queueMetricMu.accounted.L = &cs.queueMetricMu.Mutex
	cs.mu.caches = make(map[uint64]cacheWithContext)
	return cs
}

func (cs *clientSession) RemoteAddress() string {
	return cs.conn.RemoteAddress()
}

func (cs *clientSession) Close() error {
	cs.streamStateMu.Lock()
	cs.mu.Lock()
	if cs.mu.closed {
		cs.mu.Unlock()
		cs.streamStateMu.Unlock()
		return nil
	}
	close(cs.closedC)
	cs.cleanSend()
	close(cs.c)
	cs.mu.closed = true
	sentCount := cs.sentStreams.close()
	if cs.metrics != nil {
		cs.metrics.receivedStreamStateGauge.Sub(float64(len(cs.receivedStreamSequences)))
		cs.metrics.sentStreamStateGauge.Sub(float64(sentCount))
		cs.metrics.messageCacheStateGauge.Sub(float64(len(cs.mu.caches)))
	}
	clear(cs.receivedStreamSequences)
	caches := make([]cacheWithContext, 0, len(cs.mu.caches))
	for _, c := range cs.mu.caches {
		c.closeCache()
		caches = append(caches, c)
	}
	cs.mu.caches = nil
	cs.mu.Unlock()
	cs.streamStateMu.Unlock()

	for _, c := range caches {
		c.cancelContexts()
	}
	cs.cancelWrite()
	// Interrupt socket I/O without releasing the active writer's buffers.
	return cs.conn.Disconnect()
}

func (cs *clientSession) disconnected() {
	select {
	case cs.disconnectedC <- struct{}{}:
	default:
	}
}

func (cs *clientSession) SessionCtx() context.Context {
	return cs.ctx
}

func (cs *clientSession) cleanSend() {
	for {
		select {
		case f, ok := <-cs.c:
			if !ok {
				return
			}
			cs.changeQueueDepth(-1)
			oneWay := f.oneWay
			cs.releaseMessage(f.send)
			f.messageSent(backendClosed)
			if oneWay {
				f.Close()
			}
		default:
			return
		}
	}
}

func (cs *clientSession) WriteRPCMessage(msg RPCMessage) error {
	f, err := cs.send(msg)
	if err != nil {
		return err
	}
	defer f.Close()

	// stream only wait send completed
	return f.waitSendCompleted()
}

func (cs *clientSession) Write(
	ctx context.Context,
	response Message) error {
	if ctx == nil {
		panic("Write nil context")
	}
	return cs.WriteRPCMessage(RPCMessage{
		Ctx:     ctx,
		Message: response,
	})
}

func (cs *clientSession) AsyncWrite(response Message) error {
	_, err := cs.send(RPCMessage{
		Ctx:     context.Background(),
		Message: response,
		oneWay:  true,
	})
	return err
}

func (cs *clientSession) send(msg RPCMessage) (*Future, error) {
	cs.metrics.sendCounter.Inc()

	response := msg.Message
	if err := cs.codec.Valid(response); err != nil {
		cs.releaseMessage(msg)
		return nil, err
	}

	cs.mu.RLock()
	defer cs.mu.RUnlock()

	if cs.mu.closed {
		cs.releaseMessage(msg)
		return nil, moerr.NewClientClosedNoCtx()
	}

	f := cs.newFutureFunc()
	f.init(msg)
	if !f.oneWay {
		f.ref()
	}
	select {
	case cs.c <- f:
		cs.changeQueueDepth(1)
	case <-msg.Ctx.Done():
		oneWay := f.oneWay
		cs.releaseMessage(msg)
		f.Close()
		if !oneWay {
			f.unRef()
		}
		return nil, msg.Ctx.Err()
	}
	return f, nil
}

func (cs *clientSession) changeQueueDepth(delta int) {
	cs.queueMetricMu.Lock()
	defer cs.queueMetricMu.Unlock()
	for cs.queueMetricMu.depth+delta < 0 {
		// A receive can win scheduling immediately after its matching send.
		// Wait only for that sender's post-admission accounting; the sender does
		// not depend on this receiver and Cond.Wait releases the mutex.
		cs.queueMetricMu.waiters++
		cs.queueMetricMu.accounted.Wait()
		cs.queueMetricMu.waiters--
	}
	depth := cs.queueMetricMu.depth + delta
	cs.queueMetricMu.depth = depth
	if cs.metrics != nil {
		cs.metrics.sendingQueueSizeGauge.Add(float64(delta))
	}
	if delta > 0 && cs.queueMetricMu.waiters > 0 {
		cs.queueMetricMu.accounted.Signal()
	}
}

// assignStreamSequence runs in the single server write loop after a response
// has passed the filter and context checks. Assigning the sequence at enqueue
// time leaves a permanent gap when the queued response expires before it is
// written, causing the client to tear down an otherwise healthy stream.
func (cs *clientSession) assignStreamSequence(msg *RPCMessage) bool {
	seq, stream, open := cs.sentStreams.next(msg.Message.GetID())
	if !open {
		return false
	}
	if stream {
		msg.stream = true
		msg.streamSequence = seq
	}
	return true
}

func (cs *clientSession) releaseMessage(msg RPCMessage) {
	if cs.releaseMessageFunc == nil || msg.InternalMessage() {
		return
	}
	cs.releaseMessageFunc(msg.Message)
}

func (cs *clientSession) startCheckCacheTimeout() {
	cs.checkTimeoutCacheOnce.Do(cs.checkCacheTimeout)
}

func (cs *clientSession) checkCacheTimeout() {
	go func() {
		timer := time.NewTimer(time.Second)
		defer timer.Stop()
		for {
			select {
			case <-cs.closedC:
				return
			case <-timer.C:
				var expired []cacheWithContext
				cs.mu.Lock()
				for k, c := range cs.mu.caches {
					if c.closeIfTimeout() {
						retired, _ := cs.retireCacheLocked(k)
						expired = append(expired, retired)
					}
				}
				cs.mu.Unlock()
				for _, c := range expired {
					c.cancelContexts()
				}
				if cs.messageCacheScanHook != nil {
					cs.messageCacheScanHook()
				}
				timer.Reset(time.Second)
			}
		}
	}()
}

func (cs *clientSession) cancelWrite() {
	cs.cancel()
}

func (cs *clientSession) validateStreamRequest(
	id uint64,
	sequence uint32) bool {
	cs.streamStateMu.Lock()
	defer cs.streamStateMu.Unlock()
	cs.mu.RLock()
	closed := cs.mu.closed
	cs.mu.RUnlock()
	if closed {
		return false
	}
	state := cs.receivedStreamSequences[id]
	expectSequence := state.sequence + 1
	if state.finishing || sequence != expectSequence {
		return false
	}
	if sequence == 1 {
		if !cs.sentStreams.start(id) {
			return false
		}
		if cs.metrics != nil {
			cs.metrics.receivedStreamStateGauge.Inc()
			cs.metrics.sentStreamStateGauge.Inc()
		}
	}
	cs.receivedStreamSequences[id] = receivedStreamState{sequence: sequence}
	return true
}

func (cs *clientSession) lastReceivedStreamSequence(id uint64) uint32 {
	cs.streamStateMu.Lock()
	defer cs.streamStateMu.Unlock()
	return cs.receivedStreamSequences[id].sequence
}

// FinishStream synchronously flushes the final response before removing both
// receive and send sequence entries. A terminal claim excludes later requests
// without holding streamStateMu across a send that Close may need to complete.
func (cs *clientSession) FinishStream(
	ctx context.Context,
	token StreamTerminalToken,
	response Message,
) error {
	cs.streamStateMu.Lock()
	state, exists := cs.receivedStreamSequences[token.streamID]
	valid := exists && !state.finishing && token.owner == cs &&
		state.sequence == token.sequence &&
		response != nil && response.GetID() == token.streamID
	if !valid {
		cs.streamStateMu.Unlock()
		if response != nil {
			cs.releaseMessage(RPCMessage{Message: response})
		}
		_ = cs.Close()
		return moerr.NewStreamClosedNoCtx()
	}
	state.finishing = true
	cs.receivedStreamSequences[token.streamID] = state
	cs.streamStateMu.Unlock()

	cache, err := cs.GetCache(token.streamID)
	if err != nil || cache != nil {
		cs.releaseMessage(RPCMessage{Message: response})
		_ = cs.Close()
		if err != nil {
			return err
		}
		return moerr.NewInternalErrorNoCtx("cannot finish stream with pending message cache")
	}

	err = cs.Write(ctx, response)
	if err != nil {
		_ = cs.Close()
		return err
	}
	cs.streamStateMu.Lock()
	defer cs.streamStateMu.Unlock()
	current, exists := cs.receivedStreamSequences[token.streamID]
	if !exists || current != state {
		return moerr.NewStreamClosedNoCtx()
	}
	delete(cs.receivedStreamSequences, token.streamID)
	cs.sentStreams.finish(token.streamID)
	if cs.metrics != nil {
		cs.metrics.receivedStreamStateGauge.Dec()
		cs.metrics.sentStreamStateGauge.Dec()
	}
	return nil
}

func (cs *clientSession) CreateCache(
	ctx context.Context,
	cacheID uint64) (MessageCache, error) {
	return cs.CreateCacheWithCancel(ctx, cacheID, nil)
}

func (cs *clientSession) CreateCacheWithCancel(
	ctx context.Context,
	cacheID uint64,
	cancel context.CancelFunc) (MessageCache, error) {
	cs.mu.Lock()
	defer cs.mu.Unlock()

	if cs.mu.closed {
		return nil, moerr.NewClientClosedNoCtx()
	}

	v, ok := cs.mu.caches[cacheID]
	if !ok {
		v = cacheWithContext{ctx: ctx, cache: newCache()}
		if cs.metrics != nil {
			cs.metrics.messageCacheStateGauge.Inc()
		}
		cs.startCheckCacheTimeout()
	}
	if cancel != nil {
		v.cancels = append(v.cancels, cancel)
	}
	cs.mu.caches[cacheID] = v
	return v.cache, nil
}

func (cs *clientSession) DeleteCache(cacheID uint64) {
	cs.mu.Lock()
	if cs.mu.closed {
		cs.mu.Unlock()
		return
	}
	c, ok := cs.retireCacheLocked(cacheID)
	cs.mu.Unlock()
	if ok {
		c.cancelContexts()
	}
}

// retireCacheLocked closes a cache before publishing its removal. This keeps
// the registry and every cache handle in one lifecycle state: once callers can
// no longer discover the cache, previously returned handles are already closed.
// The caller must hold cs.mu for writing. Transferred context cancellation is
// deliberately deferred until after the lock is released because it may re-enter
// the session.
func (cs *clientSession) retireCacheLocked(cacheID uint64) (cacheWithContext, bool) {
	c, ok := cs.mu.caches[cacheID]
	if !ok {
		return cacheWithContext{}, false
	}
	c.closeCache()
	delete(cs.mu.caches, cacheID)
	if cs.metrics != nil {
		cs.metrics.messageCacheStateGauge.Dec()
	}
	return c, true
}

func (cs *clientSession) GetCache(cacheID uint64) (MessageCache, error) {
	cs.mu.RLock()
	defer cs.mu.RUnlock()

	if cs.mu.closed {
		return nil, moerr.NewClientClosedNoCtx()
	}

	if c, ok := cs.mu.caches[cacheID]; ok {
		return c.cache, nil
	}
	return nil, nil
}

type cacheWithContext struct {
	ctx     context.Context
	cache   MessageCache
	cancels []context.CancelFunc
}

func (c cacheWithContext) closeCache() {
	c.cache.Close()
}

func (c cacheWithContext) cancelContexts() {
	for _, cancel := range c.cancels {
		cancel()
	}
}

func (c cacheWithContext) closeIfTimeout() bool {
	select {
	case <-c.ctx.Done():
		return true
	default:
		return false
	}
}
