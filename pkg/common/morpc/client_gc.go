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
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"
)

const (
	// DefaultGCIdleCheckInterval is the default interval for checking idle backends.
	// This value is shared between client_gc.go and cfg.go.
	DefaultGCIdleCheckInterval = time.Second

	// DefaultGCInactiveCheckInterval is the interval for proactively removing
	// explicitly closed (inactive) backends. Such backends are removed within
	// this period instead of waiting for the normal idle timeout (e.g. 1 minute).
	DefaultGCInactiveCheckInterval = 10 * time.Second

	// DefaultGCChannelBufferSize is the default buffer size for GC task channels.
	// Increased from 1024 to 4096 to reduce request drops in high-load scenarios.
	DefaultGCChannelBufferSize = 4096

	// Ordinary automatic creates share four workers. A sustained exclusive
	// stream burst may additionally use one process-wide, unbuffered worker.
	backendCreateWorkerCount = 4

	// Leave one ordinary worker available for a different remote or client.
	maxSharedStreamCreates    = backendCreateWorkerCount - 1
	maxStreamCreatesPerRemote = maxSharedStreamCreates + 1
)

var (
	// globalGCIdleCheckInterval controls how often the global GC manager
	// checks for idle backends. Default is 1 second for timely cleanup.
	// This can be overridden via:
	// 1. MORPC_GC_IDLE_INTERVAL environment variable
	// 2. Config.GCIdleCheckInterval (takes precedence)
	// Note: The actual GC decision still uses each client's maxIdleDuration,
	// this only controls the check frequency.
	globalGCIdleCheckInterval = getGCIdleCheckInterval()

	// globalGCChannelBufferSize controls the buffer size for GC task channels.
	// Default is 4096. Can be overridden via Config.GCChannelBufferSize.
	globalGCChannelBufferSize = getGCChannelBufferSize()

	// globalClientGCMu protects initialization of globalClientGC
	globalClientGCMu sync.RWMutex
	globalClientGC   = newClientGCManager()
)

// getGCIdleCheckInterval reads GC idle check interval from environment variable.
// Default is DefaultGCIdleCheckInterval (1 second). This allows fine-tuning for different environments.
// Config values take precedence and should be set via InitGlobalGCManager.
func getGCIdleCheckInterval() time.Duration {
	if v := os.Getenv("MORPC_GC_IDLE_INTERVAL"); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			return d
		}
	}
	return DefaultGCIdleCheckInterval
}

// getGCChannelBufferSize reads GC channel buffer size from environment variable.
// Default is DefaultGCChannelBufferSize (4096).
// Config values take precedence and should be set via InitGlobalGCManager.
func getGCChannelBufferSize() int {
	if v := os.Getenv("MORPC_GC_CHANNEL_BUFFER_SIZE"); v != "" {
		if size, err := strconv.Atoi(v); err == nil && size > 0 {
			return size
		}
	}
	return DefaultGCChannelBufferSize
}

// InitGlobalGCManager initializes the global GC manager with config values.
// This should be called before creating any clients if you want to use config values.
// If not called, environment variables or defaults will be used.
//
// Before the first client registers, this replaces the package-prestarted empty
// manager so both values take effect. With active clients, the idle interval is
// updated live; channel capacity remains fixed for that manager incarnation.
//
// Thread-safety: This function is safe to call concurrently. It uses a separate mutex
// to protect the global manager initialization to avoid lock issues when replacing
// the manager instance.
func InitGlobalGCManager(checkInterval time.Duration, channelBufferSize int) {
	globalClientGCMu.Lock()
	defer globalClientGCMu.Unlock()

	manager := globalClientGC
	manager.mu.RLock()
	clientCount := len(manager.clients)
	started := manager.started
	currentInterval := manager.gcIdleCheckInterval
	currentCapacity := cap(manager.gcInactiveC)
	manager.mu.RUnlock()

	// Package initialization pre-starts the manager for leak-test stability.
	// Before the first client registers, it is safe to replace that empty
	// incarnation when (and only when) Config requests a different channel
	// capacity. Avoid churn when repeated clients use the same configuration.
	if checkInterval > 0 {
		globalGCIdleCheckInterval = checkInterval
	}
	if clientCount == 0 && channelBufferSize > 0 {
		globalGCChannelBufferSize = channelBufferSize
	}
	if clientCount == 0 &&
		channelBufferSize > 0 &&
		channelBufferSize != currentCapacity {
		manager.stop()
		replacement := newClientGCManager()
		replacement.mu.Lock()
		replacement.ensureStartedLocked()
		replacement.mu.Unlock()
		globalClientGC = replacement
		return
	}

	// Idle-check interval changes are applied live by resetting the loop's
	// ticker rather than merely mutating a global for future managers.
	if checkInterval > 0 && checkInterval != currentInterval {
		manager.updateGCIdleCheckInterval(checkInterval)
		manager.logger.Info("GC idle check interval updated",
			zap.Duration("new-interval", checkInterval))
	}
	if !started {
		manager.mu.Lock()
		manager.ensureStartedLocked()
		manager.mu.Unlock()
	}
	// Active clients pin this manager incarnation, so its channels cannot be
	// resized until the manager becomes empty.
	if clientCount > 0 &&
		channelBufferSize > 0 &&
		channelBufferSize != currentCapacity {
		manager.logger.Warn("InitGlobalGCManager: channel buffer size cannot be changed while clients are registered",
			zap.Int("requested-size", channelBufferSize),
			zap.Int("current-size", currentCapacity))
	}
}

// clientGCManager manages GC tasks for all morpc clients globally.
// Instead of each client creating 3 goroutines (gcIdleTask, gcInactiveTask, createTask),
// all clients share a single global GC manager that handles these tasks.
//
// This design is similar to mainstream RPC frameworks (gRPC, Thrift, etc.) which use
// global connection pools and resource managers rather than per-client goroutines.
//
// Thread-safety: All operations are thread-safe and support concurrent client registration/
// unregistration. This works correctly even in single-process multi-service scenarios
// (e.g., multiple CN/TN/Proxy nodes in integration tests).
type clientGCManager struct {
	mu       sync.RWMutex
	clients  map[*client]struct{}
	started  bool
	stopping bool
	stopC    chan struct{}
	stopDone chan struct{}
	wg       sync.WaitGroup
	logger   *zap.Logger

	// Config values captured at creation time to avoid race conditions
	gcIdleCheckInterval     time.Duration
	gcInactiveCheckInterval time.Duration
	channelBufferSize       int

	// Channels for coordinating GC tasks
	gcInactiveC chan gcInactiveRequest
	createC     chan createRequest
	burstC      chan createRequest

	// Count from admission through worker completion, including dequeued
	// requests waiting for the client lock and stale factory calls after reset.
	outstandingCreates atomic.Int64

	// gcIdleIntervalC carries live ticker resets for an active manager. Capacity
	// one coalesces rapid config updates to the newest interval.
	gcIdleIntervalC chan time.Duration

	// Metrics for monitoring channel drops
	gcInactiveDropCounter prometheus.Counter
	createDropCounter     prometheus.Counter

	// Metrics for monitoring GC operations
	registeredClientsGauge     prometheus.Gauge
	gcInactiveQueueLengthGauge prometheus.Gauge
	createQueueLengthGauge     prometheus.Gauge
	gcInactiveProcessedCounter prometheus.Counter
	createProcessedCounter     prometheus.Counter
	idleBackendsCleanedCounter prometheus.Counter
}

type gcInactiveRequest struct {
	c      *client
	remote string
}

type createRequest struct {
	c       *client
	backend string
	state   *backendCreateState
}

func newClientGCManager() *clientGCManager {
	// Capture config values at creation time to avoid race conditions
	// These values are read from global variables which are protected by globalClientGCMu
	interval := globalGCIdleCheckInterval
	bufferSize := globalGCChannelBufferSize

	// Initialize counters to ensure they appear in Prometheus even when value is 0
	gcInactiveDropCounter := v2.NewRPCGCChannelDropCounter("gc_inactive")
	createDropCounter := v2.NewRPCGCChannelDropCounter("create")
	gcInactiveDropCounter.Add(0)
	createDropCounter.Add(0)

	// Initialize gauges
	registeredClientsGauge := v2.GetRPCGCRegisteredClientsGauge()
	registeredClientsGauge.Set(0)
	gcInactiveQueueLengthGauge := v2.NewRPCGCChannelQueueLengthGauge("gc_inactive")
	gcInactiveQueueLengthGauge.Set(0)
	createQueueLengthGauge := v2.NewRPCGCChannelQueueLengthGauge("create")
	createQueueLengthGauge.Set(0)

	// Initialize counters
	gcInactiveProcessedCounter := v2.GetRPCGCInactiveProcessedCounter()
	gcInactiveProcessedCounter.Add(0)
	createProcessedCounter := v2.GetRPCGCCreateProcessedCounter()
	createProcessedCounter.Add(0)
	idleBackendsCleanedCounter := v2.GetRPCGCIdleBackendsCleanedCounter()
	idleBackendsCleanedCounter.Add(0)

	return &clientGCManager{
		clients:                    make(map[*client]struct{}),
		stopC:                      make(chan struct{}),
		stopDone:                   make(chan struct{}),
		gcIdleCheckInterval:        interval,
		gcInactiveCheckInterval:    DefaultGCInactiveCheckInterval,
		channelBufferSize:          bufferSize,
		gcInactiveC:                make(chan gcInactiveRequest, bufferSize),
		createC:                    make(chan createRequest, bufferSize),
		burstC:                     make(chan createRequest),
		gcIdleIntervalC:            make(chan time.Duration, 1),
		logger:                     logutil.GetPanicLoggerWithLevel(zap.ErrorLevel).Named("morpc-gc"),
		gcInactiveDropCounter:      gcInactiveDropCounter,
		createDropCounter:          createDropCounter,
		registeredClientsGauge:     registeredClientsGauge,
		gcInactiveQueueLengthGauge: gcInactiveQueueLengthGauge,
		createQueueLengthGauge:     createQueueLengthGauge,
		gcInactiveProcessedCounter: gcInactiveProcessedCounter,
		createProcessedCounter:     createProcessedCounter,
		idleBackendsCleanedCounter: idleBackendsCleanedCounter,
	}
}

// register registers a client with the global GC manager and starts the GC loop if needed.
func (m *clientGCManager) register(c *client) {
	for {
		m.mu.Lock()
		if !m.stopping {
			m.clients[c] = struct{}{}
			m.registeredClientsGauge.Set(float64(len(m.clients)))
			m.ensureStartedLocked()
			m.mu.Unlock()
			return
		}
		stopDone := m.stopDone
		m.mu.Unlock()
		<-stopDone
	}
}

// ensureStartedLocked starts the GC goroutines if not already started.
// Must be called with m.mu held.
func (m *clientGCManager) ensureStartedLocked() {
	if !m.started {
		m.started = true
		workerCount := 2 + backendCreateWorkerCount + 1
		m.wg.Add(workerCount)
		// "started" is also a readiness contract for callers such as package
		// initialization. Do not return while a newly launched loop is still
		// only runnable: leak snapshots taken immediately after initialization
		// could otherwise observe an arbitrary subset of these process-lifetime
		// goroutines and report the late starters as test leaks.
		startedC := make(chan struct{}, workerCount)
		initialIdleInterval := m.gcIdleCheckInterval
		go func() {
			startedC <- struct{}{}
			m.runGCIdleLoop(initialIdleInterval)
		}()
		go func() {
			startedC <- struct{}{}
			m.runGCInactiveLoop()
		}()
		for worker := range backendCreateWorkerCount {
			go func() {
				startedC <- struct{}{}
				m.runCreateLoop(m.createC, worker == 0)
			}()
		}
		go func() {
			startedC <- struct{}{}
			m.runCreateLoop(m.burstC, false)
		}()
		for range workerCount {
			<-startedC
		}
	}
}

// unregister removes a client from the global GC manager.
func (m *clientGCManager) unregister(c *client) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.clients, c)
	m.registeredClientsGauge.Set(float64(len(m.clients)))
}

func init() {
	// Pre-start the GC manager so leaktest.AfterTest() snapshot includes it.
	// This prevents false positive goroutine leak reports in tests.
	globalClientGC.mu.Lock()
	globalClientGC.ensureStartedLocked()
	globalClientGC.mu.Unlock()
}

// ResetGlobalClientGCManagerForTest resets the global GC manager for testing purposes.
// This stops the current manager and creates a new one.
// WARNING: Only use this in tests!
func ResetGlobalClientGCManagerForTest() {
	globalClientGCMu.Lock()
	defer globalClientGCMu.Unlock()
	mgr := globalClientGC
	mgr.stop()
	replacement := newClientGCManager()
	replacement.mu.Lock()
	replacement.ensureStartedLocked()
	replacement.mu.Unlock()
	globalClientGC = replacement
}

// triggerGCInactive triggers GC inactive task for a specific client and backend.
// If channel is full, the request is dropped to avoid blocking.
func (m *clientGCManager) triggerGCInactive(c *client, remote string) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.stopping {
		m.gcInactiveDropCounter.Inc()
		return
	}
	select {
	case m.gcInactiveC <- gcInactiveRequest{c: c, remote: remote}:
	default:
		// Channel is full, skip to avoid blocking
		m.gcInactiveDropCounter.Inc()
		m.logger.Debug("gc inactive channel full, skipping",
			zap.String("remote", remote),
			zap.Int("channel-capacity", cap(m.gcInactiveC)))
	}
}

// triggerCreateAtGeneration records demand for a client/backend generation.
// It returns true when creation is already pending or newly queued. It returns
// false when admission is invalid or the queue is full. Queue saturation never
// bypasses the process-wide factory concurrency bound.
func (m *clientGCManager) triggerCreateAtGeneration(
	c *client,
	backend string,
	generation *backendGeneration,
) bool {
	_, ok := m.triggerCreateAtGenerationState(c, backend, generation)
	return ok
}

func (m *clientGCManager) triggerCreateAtGenerationState(
	c *client,
	backend string,
	generation *backendGeneration,
) (*backendCreateState, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return m.triggerCreateAtGenerationLocked(c, backend, generation, false, nil)
}

// triggerCreateAtGenerationLocked coalesces creation per remote generation.
// Only competing exclusive stream lookups may request parallel expansion.
// The caller must hold c.mu.
func (m *clientGCManager) triggerCreateAtGenerationLocked(
	c *client,
	backend string,
	generation *backendGeneration,
	expand bool,
	prior *backendCreateState,
) (*backendCreateState, bool) {
	if generation == nil || c.mu.closing || c.mu.closed ||
		c.mu.backendGeneration[backend] != generation ||
		!c.canCreateLocked(backend) {
		return nil, false
	}
	head := c.mu.creating[backend]
	tail, least := head, head
	count := 0
	shared := 0
	if head != nil {
		if head.generation != generation || !expand || head.assignments == 0 {
			return head, head.generation == generation
		}
		// One successful create can satisfy only one exclusive stream.
		// Balance misses across the pending claims without borrowing the
		// extra host slot reserved for a draining connection.
		for claim := head; claim != nil; claim = claim.next {
			count++
			if !claim.burst {
				shared++
			}
			tail = claim
			if claim.assignments < least.assignments {
				least = claim
			}
		}
		// Keep the first wave at two. A waiter that missed out on a
		// published backend can establish sustained demand. Once a second
		// destination is known, keep both at two even between bursts. A
		// running dial cannot be preempted when that destination resumes.
		sustained := prior != nil && prior.generation == generation && prior.published
		if count >= maxStreamCreatesPerRemote ||
			len(c.mu.backends[backend])+count >= c.options.maxBackendsPerHost ||
			(count >= 2 && (len(c.mu.backends) != 1 || least.assignments == 1 || !sustained)) {
			least.assignments++
			return least, true
		}
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.stopping {
		return nil, false
	}
	// Allow expansion past two only while these exact claims account for
	// all outstanding work, including requests already dequeued by workers.
	if count >= 2 {
		if len(m.createC) != 0 || !m.outstandingCreates.CompareAndSwap(int64(count), int64(count+1)) {
			least.assignments++
			return least, true
		}
	} else {
		m.outstandingCreates.Add(1)
	}
	pending := newBackendCreateState(generation)
	if expand {
		pending.assignments = 1
	}
	// Track the lane on the claim: an ordinary dial may finish before
	// the burst dial. Never let one destination take all shared workers.
	// The extra worker accepts a direct handoff only, so there is no
	// second queue to drain on reset or shutdown.
	queue := m.createC
	if shared == maxSharedStreamCreates {
		pending.burst = true
		queue = m.burstC
	}
	select {
	case queue <- createRequest{
		c:       c,
		backend: backend,
		state:   pending,
	}:
		// Workers must acquire c.mu before acting on the queued claim.
		if head == nil {
			c.mu.creating[backend] = pending
		} else {
			tail.next = pending
		}
		return pending, true
	default:
		m.outstandingCreates.Add(-1)
		// Optional expansion must never turn a waitable create into a
		// queue-full error. No new claim was published.
		if least != nil {
			least.assignments++
			return least, true
		}
		m.createDropCounter.Inc()
		m.logger.Debug("create channel full, skipping",
			zap.String("backend", backend),
			zap.Int("channel-capacity", cap(m.createC)))
		return nil, false
	}
}

// runGCIdleLoop periodically closes idle backends for all registered clients,
// and every gcInactiveCheckInterval (10s) also runs inactive cleanup so explicitly
// closed backends are removed without waiting for the 1-minute idle timeout.
// Uses a single goroutine: 1s tick for idle GC, 10s tick for inactive GC.
//
// Note: The check frequency is global, but each client's maxIdleDuration is still
// used to determine if a backend should be GC'd. This means:
// - Backends are checked more frequently (every 1s by default vs every maxIdleDuration)
// - But GC decision still respects each client's maxIdleDuration setting
// - This provides more timely cleanup without changing the GC semantics
func (m *clientGCManager) runGCIdleLoop(initialInterval time.Duration) {
	defer m.wg.Done()
	m.logger.Debug("global GC idle loop started",
		zap.Duration("idle-check", initialInterval),
		zap.Duration("inactive-check", m.gcInactiveCheckInterval))
	defer m.logger.Debug("global GC idle loop stopped")

	idleTicker := time.NewTicker(initialInterval)
	inactiveTicker := time.NewTicker(m.gcInactiveCheckInterval)
	defer idleTicker.Stop()
	defer inactiveTicker.Stop()

	for {
		select {
		case <-m.stopC:
			return
		case interval := <-m.gcIdleIntervalC:
			idleTicker.Reset(interval)
		case <-idleTicker.C:
			m.doGCIdle()
		case <-inactiveTicker.C:
			m.doGCInactivePeriodic()
		}
	}
}

// doGCInactivePeriodic runs doRemoveInactiveAll for every registered client.
// Removes explicitly closed (LastActiveTime == zero) backends per remote; does not
// mix backends across different remotes (each remote has its own slice in backends map).
func (m *clientGCManager) doGCInactivePeriodic() {
	m.mu.RLock()
	clients := make([]*client, 0, len(m.clients))
	for c := range m.clients {
		clients = append(clients, c)
	}
	m.mu.RUnlock()

	for _, c := range clients {
		c.doRemoveInactiveAll()
	}
}

// runGCInactiveLoop handles inactive backend cleanup requests.
func (m *clientGCManager) runGCInactiveLoop() {
	defer m.wg.Done()
	m.logger.Debug("global GC inactive loop started")
	defer m.logger.Debug("global GC inactive loop stopped")

	// Update queue length periodically
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-m.stopC:
			return
		case <-ticker.C:
			// Update queue length gauge
			m.gcInactiveQueueLengthGauge.Set(float64(len(m.gcInactiveC)))
		case req, ok := <-m.gcInactiveC:
			if !ok {
				// Channel closed, exit
				return
			}
			// Update queue length after receiving
			m.gcInactiveQueueLengthGauge.Set(float64(len(m.gcInactiveC)))
			// Check if client is still registered
			m.mu.RLock()
			_, registered := m.clients[req.c]
			m.mu.RUnlock()
			if registered {
				// doRemoveInactive safely handles closed clients
				req.c.doRemoveInactive(req.remote)
				m.gcInactiveProcessedCounter.Inc()
			}
		}
	}
}

// runCreateLoop handles backend creation requests.
func (m *clientGCManager) runCreateLoop(queue <-chan createRequest, updateQueueGauge bool) {
	defer m.wg.Done()
	m.logger.Debug("global create loop started")
	defer m.logger.Debug("global create loop stopped")

	// Only one of the fixed workers periodically samples queue length. Giving
	// every worker its own ticker would create redundant wakeups and multiple
	// concurrent writes to the same Prometheus gauge cache line.
	var ticker *time.Ticker
	var tickerC <-chan time.Time
	if updateQueueGauge {
		ticker = time.NewTicker(time.Second)
		tickerC = ticker.C
		defer ticker.Stop()
	}

	for {
		select {
		case <-m.stopC:
			return
		case <-tickerC:
			// Update queue length gauge
			m.createQueueLengthGauge.Set(float64(len(m.createC)))
		case req, ok := <-queue:
			if !ok {
				// Channel closed, exit
				return
			}
			// stop() publishes stopping before closing stopC. Since a select may
			// still choose a queued request when stopC is also ready, re-check
			// that publication after dequeue. No factory I/O may start beyond
			// this gate.
			m.mu.RLock()
			_, registered := m.clients[req.c]
			stopping := m.stopping
			m.mu.RUnlock()
			if registered && !stopping {
				// Factory.Create may perform DNS and network I/O. The bookkeeping
				// path validates the captured generation both before and after that
				// I/O without holding c.mu, so targeted reset remains responsive.
				if _, err := req.c.createBackendForClaimedState(
					req.backend,
					false,
					req.state,
					true,
				); err != nil {
					if !moerr.IsMoErrCode(err, moerr.ErrBackendClosed) &&
						!moerr.IsMoErrCode(err, moerr.ErrClientClosed) &&
						!isBackendCreateQueueCongestion(err) {
						req.c.logger.Error("create backend failed",
							zap.String("backend", req.backend),
							zap.Error(err))
					}
				} else {
					m.createProcessedCounter.Inc()
				}
			} else {
				req.c.releaseBackendCreate(req.backend, req.state)
			}
			m.outstandingCreates.Add(-1)
			if stopping {
				return
			}
		}
	}
}

// doGCIdle performs idle backend cleanup for all registered clients.
// This uses Copy-on-Write pattern to minimize lock contention:
// 1. Acquire read lock and copy client list (fast, allows concurrent register/unregister)
// 2. Release lock before iterating
// 3. Call closeIdleBackends() without holding global lock (each client has its own lock)
//
// Thread-safety: closeIdleBackends() checks c.mu.closed under lock, so it's safe
// even if client is closed after we copy the list.
func (m *clientGCManager) doGCIdle() {
	// Copy-on-Write: acquire read lock, copy client list, release lock
	m.mu.RLock()
	clients := make([]*client, 0, len(m.clients))
	for c := range m.clients {
		clients = append(clients, c)
	}
	m.mu.RUnlock()

	// Iterate without holding global lock
	// closeIdleBackends() safely handles closed clients by checking c.mu.closed under lock
	totalCleaned := 0
	for _, c := range clients {
		if c.options.maxIdleDuration > 0 {
			cleaned := c.closeIdleBackends()
			totalCleaned += cleaned
		}
	}
	if totalCleaned > 0 {
		m.idleBackendsCleanedCounter.Add(float64(totalCleaned))
	}
}

// stop stops the global GC manager. This is mainly for testing purposes.
func (m *clientGCManager) stop() {
	m.mu.Lock()
	if m.stopping {
		stopDone := m.stopDone
		m.mu.Unlock()
		<-stopDone
		return
	}
	m.stopping = true
	started := m.started
	if started {
		close(m.stopC)
	}
	m.mu.Unlock()

	if started {
		m.wg.Wait()
	}

	// Trigger functions hold m.mu.RLock while sending and observe stopping
	// before admission. Once stopping is set, no sender can race this drain or
	// the channel replacement below. Every unprocessed exact state is
	// terminated so waiters cannot remain blocked on done forever.
	m.drainGCInactiveQueue()
	m.drainCreateQueue()

	m.mu.Lock()
	m.started = false
	m.clients = make(map[*client]struct{})
	m.stopC = make(chan struct{})
	m.gcInactiveC = make(chan gcInactiveRequest, m.channelBufferSize)
	m.createC = make(chan createRequest, m.channelBufferSize)
	m.gcIdleIntervalC = make(chan time.Duration, 1)
	m.registeredClientsGauge.Set(0)
	m.gcInactiveQueueLengthGauge.Set(0)
	m.createQueueLengthGauge.Set(0)
	stopDone := m.stopDone
	m.stopDone = make(chan struct{})
	m.stopping = false
	close(stopDone)
	m.mu.Unlock()
}

func (m *clientGCManager) updateGCIdleCheckInterval(interval time.Duration) {
	if interval <= 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stopping {
		return
	}
	m.gcIdleCheckInterval = interval
	if !m.started {
		return
	}
	select {
	case m.gcIdleIntervalC <- interval:
	default:
		// Preserve only the newest requested interval.
		select {
		case <-m.gcIdleIntervalC:
		default:
		}
		m.gcIdleIntervalC <- interval
	}
}

func (m *clientGCManager) drainGCInactiveQueue() {
	for {
		select {
		case <-m.gcInactiveC:
		default:
			return
		}
	}
}

func (m *clientGCManager) drainCreateQueue() {
	for {
		select {
		case req := <-m.createC:
			req.c.releaseBackendCreate(req.backend, req.state)
			m.outstandingCreates.Add(-1)
		default:
			return
		}
	}
}
