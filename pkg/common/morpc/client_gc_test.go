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
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func triggerCreateForTest(mgr *clientGCManager, c *client, backend string) bool {
	c.mu.Lock()
	generation := c.backendGenerationLocked(backend)
	c.mu.Unlock()
	return mgr.triggerCreateAtGeneration(c, backend, generation)
}

type cappedCreateFactory struct {
	entered chan string
	release chan struct{}
	active  atomic.Int32
	max     atomic.Int32
	nextID  atomic.Int32
}

func (f *cappedCreateFactory) Create(
	backend string,
	_ ...BackendOption,
) (Backend, error) {
	active := f.active.Add(1)
	for {
		maxActive := f.max.Load()
		if active <= maxActive || f.max.CompareAndSwap(maxActive, active) {
			break
		}
	}
	f.entered <- backend
	<-f.release
	f.active.Add(-1)
	return &testBackend{
		id:         int(f.nextID.Add(1)),
		activeTime: time.Now(),
	}, nil
}

// After one successful expansion, keep three other creations in flight.
// A burst of exclusive streams must still be able to use a healthy fourth
// path before their cumulative wait expires. Use real backend locks and
// publication signals, but gate the factory instead of relying on packet loss.
func TestPipelineBurstProgress(t *testing.T) {
	testRPCServer(t, func(_ *server) {
		first := make(chan struct{})
		stalled := make(chan struct{})
		fourth := make(chan struct{})
		releaseFourth := make(chan struct{})
		resume := sync.OnceFunc(func() { close(releaseFourth) })
		var calls atomic.Int32
		factory := NewGoettyBasedBackendFactory(newTestCodec(), func(*remoteBackend) {
			switch calls.Add(1) {
			case 2:
				<-first
			case 3, 4, 5:
				<-stalled
			case 6:
				close(fourth)
				<-releaseFourth
			}
		})
		rc, err := NewClient(t.Name(), factory, WithClientParallelStreamExpansion(),
			WithClientMaxBackendPerHost(12), WithClientAutoCreateWaitTimeout(5*time.Second))
		require.NoError(t, err)
		defer func() { assert.NoError(t, rc.Close()) }()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		warm, err := rc.NewStream(ctx, testAddr, true)
		require.NoError(t, err)
		defer func() { assert.NoError(t, warm.Close(false)) }()

		const burst = 10
		results := make(chan error, burst)
		var wg sync.WaitGroup
		publish := sync.OnceFunc(func() { close(first) })
		defer func() {
			cancel()
			publish()
			resume()
			close(stalled)
			wg.Wait()
		}()
		for range burst {
			wg.Go(func() {
				s, err := rc.NewStream(ctx, testAddr, true)
				results <- err
				if err == nil {
					<-ctx.Done() // do not allow reuse to mask a stalled expansion
					_ = s.Close(false)
				}
			})
		}
		c := rc.(*client)
		require.Eventually(t, func() bool {
			c.mu.Lock()
			defer c.mu.Unlock()
			return calls.Load() == 3 && atomic.LoadUint64(&c.mu.ops[testAddr].seq) >= burst+1
		}, 3*time.Second, time.Millisecond)
		publish()
		progress := func() {
			t.Helper()
			select {
			case err := <-results:
				require.NoError(t, err, "factory calls: %d", calls.Load())
			case <-ctx.Done():
				t.Fatal("no stream progress")
			}
		}
		progress()
		select {
		case <-fourth:
		case err := <-results:
			t.Fatalf("no burst worker: %v (factory calls: %d)", err, calls.Load())
		case <-ctx.Done():
			t.Fatal("no fourth creation")
		}
		// Even with all four blocked, another client must retain both
		// a manager worker and a lower-level Goetty dial slot.
		other := newTestClient(t)
		defer func() { assert.NoError(t, other.Close()) }()
		s, err := other.NewStream(ctx, testAddr, true)
		require.NoError(t, err)
		require.NoError(t, s.Close(false))
		require.Equal(t, int32(6), calls.Load())
		resume()
		progress()
	})
}

type burstPublicationFactory struct{}

func (burstPublicationFactory) Create(string, ...BackendOption) (Backend, error) {
	rb := &remoteBackend{}
	rb.atomic.lastActiveTime.Store(time.Now())
	return rb, nil
}

func newBurstAdmissionClient(t *testing.T) (*client, *backendGeneration, func(*backendGeneration)) {
	t.Helper()
	m := newClientGCManager()
	t.Cleanup(m.stop)
	c := &client{
		gcManager: m, logger: m.logger,
		metrics: newMetrics(t.Name()), factory: burstPublicationFactory{},
	}
	c.options.enableAutoCreate = true
	c.options.maxBackendsPerHost = 3
	WithClientParallelStreamExpansion()(c)
	rb := &remoteBackend{}
	rb.atomic.lastActiveTime.Store(time.Now())
	rb.Lock()
	t.Cleanup(rb.Unlock)
	c.mu.backends = map[string][]Backend{"peer": {rb}}
	c.mu.ops = map[string]*op{"peer": {}}
	c.mu.creating = make(map[string]*backendCreateState)
	g := c.backendGenerationLocked("peer")
	g.publications = 1
	miss := func(prior *backendGeneration) {
		t.Helper()
		progress := streamExpansionProgress{generation: prior}
		_, _, err := c.lookupBackend("peer", true, &progress)
		require.ErrorIs(t, err, ErrBackendCreating)
	}
	return c, g, miss
}

func TestPipelineBurstPublicationAccounting(t *testing.T) {
	c, g, miss := newBurstAdmissionClient(t)
	m := c.gcManager
	c.options.maxBackendsPerHost = 8
	for range 6 {
		miss(g)
	}
	require.Len(t, m.createC, 2)
	head, second := <-m.createC, <-m.createC
	miss(g)
	require.Len(t, m.createC, 1)
	third := <-m.createC
	observed := head.state.reuse.Load().done
	// Execute just the publication, not the manager's subsequent metrics
	// bookkeeping. A woken waiter can run at precisely this boundary.
	b, err := c.createBackendForClaimedState("peer", false, third.state, true)
	require.NoError(t, err)
	select {
	case <-observed:
	default:
		t.Fatal("companion did not signal publication")
	}
	require.Equal(t, int64(2), m.outstandingCreates.Load())
	b.Lock() // another stream won the published backend
	defer b.Unlock()
	for range 8 {
		miss(g)
	}
	require.Len(t, m.createC, 1, "waiters must be able to replace the third creation immediately")
	require.Same(t, second.state, head.state.companion)
	third.state.retireCreate() // returning worker must not retire the replacement
	require.Equal(t, int64(3), m.outstandingCreates.Load())
	replacement := <-m.createC
	miss(g)
	require.Len(t, m.burstC, 1)
	fourth := <-m.burstC
	burst, err := c.createBackendForClaimedState("peer", false, fourth.state, true)
	require.NoError(t, err)
	burst.Lock()
	defer burst.Unlock()
	// No worker is receiving yet. Retain exactly one eligible replacement
	// even when every waiter runs before the worker's next receive.
	for range 10 {
		miss(g)
	}
	require.Len(t, m.burstC, 1)
	require.Empty(t, m.createC)
	fourth.state.retireCreate()
	require.Equal(t, int64(4), m.outstandingCreates.Load())
	queuedBurst := replacement.state.companion
	require.NotNil(t, queuedBurst)
	m.stop()
	require.True(t, backendCreateDone(queuedBurst))
	require.Equal(t, int64(3), m.outstandingCreates.Load())
	for _, req := range []createRequest{head, second, replacement} {
		req.state.retireCreate()
		c.releaseBackendCreate(req.backend, req.state)
	}
	require.Zero(t, m.outstandingCreates.Load())
	require.Empty(t, c.mu.creating)
}

func TestPipelineBurstAdmissionAndReset(t *testing.T) {
	// Drain requests by hand so an empty queue can be distinguished from
	// a worker that has dequeued a different client's request.
	c, g, miss := newBurstAdmissionClient(t)
	m := c.gcManager
	for range 10 {
		miss(g)
	}
	require.Len(t, m.createC, 2, "respect the host limit including pending claims")
	head, middle := (<-m.createC).state, (<-m.createC).state
	c.options.maxBackendsPerHost = 8
	miss(nil)
	miss(&backendGeneration{})
	c.mu.backends["other"] = nil
	miss(g)
	delete(c.mu.backends, "other")
	m.outstandingCreates.Add(1)
	miss(g)
	m.outstandingCreates.Add(-1)
	require.Empty(t, m.createC, "fresh, stale and competing lookups must not borrow a third slot")
	miss(g)
	require.Len(t, m.createC, 1)
	tail := (<-m.createC).state
	miss(g)
	require.Empty(t, m.createC)
	require.Len(t, m.burstC, 1)
	require.Equal(t, int64(4), m.outstandingCreates.Load())
	require.True(t, c.expireBackendCreateQueue("peer", middle))
	c.releaseBackendCreate("peer", middle) // late worker after expiry
	require.Same(t, tail, head.companion)
	c.releaseBackendCreate("peer", head)
	require.Same(t, tail, c.mu.creating["peer"])
	c.invalidateBackendCreateLocked("peer")
	require.Empty(t, c.mu.creating)
	require.Equal(t, int64(4), m.outstandingCreates.Load(), "reset must not retire queued or in-flight work")
	for _, claim := range []*backendCreateState{head, middle, tail} {
		require.True(t, backendCreateDone(claim))
		require.ErrorIs(t, claim.ctx.Err(), context.Canceled)
		claim.retireCreate()
	}
	require.Equal(t, int64(1), m.outstandingCreates.Load())
	m.stop() // discard the stale queued burst
	require.Zero(t, m.outstandingCreates.Load())
}

// Helper function to get backend while the manager completes async creation.
func getBackendWithRetry(t *testing.T, client *client, backend string, lock bool) Backend {
	var b Backend
	var err error
	require.Eventually(t, func() bool {
		b, err = client.getBackend(backend, lock)
		return err == nil && b != nil
	}, time.Second, time.Millisecond)
	require.NoError(t, err)
	require.NotNil(t, b)
	return b
}

func TestGlobalClientGC_RegisterUnregister(t *testing.T) {
	// Create a new manager for testing
	mgr := newClientGCManager()

	// Create test clients
	c1, err := NewClient("test-client-1", newTestBackendFactory())
	require.NoError(t, err)
	defer c1.Close()

	c2, err := NewClient("test-client-2", newTestBackendFactory())
	require.NoError(t, err)
	defer c2.Close()

	// Register clients
	mgr.register(c1.(*client))
	mgr.register(c2.(*client))

	// Verify clients are registered
	mgr.mu.RLock()
	assert.Equal(t, 2, len(mgr.clients))
	_, ok1 := mgr.clients[c1.(*client)]
	_, ok2 := mgr.clients[c2.(*client)]
	mgr.mu.RUnlock()
	assert.True(t, ok1)
	assert.True(t, ok2)
	assert.True(t, mgr.started)

	// Unregister one client
	mgr.unregister(c1.(*client))

	// Verify one client remains
	mgr.mu.RLock()
	assert.Equal(t, 1, len(mgr.clients))
	_, ok1 = mgr.clients[c1.(*client)]
	_, ok2 = mgr.clients[c2.(*client)]
	mgr.mu.RUnlock()
	assert.False(t, ok1)
	assert.True(t, ok2)

	// Unregister the other client
	mgr.unregister(c2.(*client))

	// Verify no clients remain
	mgr.mu.RLock()
	assert.Equal(t, 0, len(mgr.clients))
	mgr.mu.RUnlock()

	// Stop the manager
	mgr.stop()
}

func TestGlobalClientGC_GCIdleLoop(t *testing.T) {
	mgr := newClientGCManager()
	defer mgr.stop()

	// Create a client with idle duration
	c, err := NewClient("test-client",
		newTestBackendFactory(),
		WithClientMaxBackendMaxIdleDuration(time.Millisecond*100),
		WithClientEnableAutoCreateBackend())
	require.NoError(t, err)
	defer c.Close()

	client := c.(*client)
	mgr.register(client)

	// Create a backend - use helper for async creation
	b := getBackendWithRetry(t, client, "b1", false)

	// Mark backend as idle by setting activeTime to old time
	tb := b.(*testBackend)
	tb.RWMutex.Lock()
	tb.activeTime = time.Now().Add(-time.Second * 2)
	tb.RWMutex.Unlock()

	// Bypass the ticker: doGCIdle owns the cleanup operation and scans
	// synchronously when invoked directly.
	mgr.doGCIdle()

	// Verify backend was closed
	client.mu.Lock()
	backends := client.mu.backends["b1"]
	client.mu.Unlock()

	assert.Empty(t, backends, "idle backend should be removed")
	require.Eventually(t, func() bool {
		tb.RWMutex.RLock()
		defer tb.RWMutex.RUnlock()
		return tb.closed
	}, time.Second, time.Millisecond)

}

func TestGlobalClientGC_GCInactiveLoop(t *testing.T) {
	mgr := newClientGCManager()
	defer mgr.stop()

	c, err := NewClient("test-client", newTestBackendFactory(), WithClientEnableAutoCreateBackend())
	require.NoError(t, err)
	defer c.Close()

	client := c.(*client)
	mgr.register(client)

	// Create a backend and mark it as inactive
	b := getBackendWithRetry(t, client, "b1", false)
	require.NoError(t, err)
	require.NotNil(t, b)

	tb := b.(*testBackend)
	tb.RWMutex.Lock()
	tb.activeTime = time.Time{} // Mark as inactive
	tb.RWMutex.Unlock()

	// Trigger GC inactive
	mgr.triggerGCInactive(client, "b1")

	// Verify the asynchronous worker reaches the terminal removal state.
	require.Eventually(t, func() bool {
		client.mu.Lock()
		defer client.mu.Unlock()
		return len(client.mu.backends["b1"]) == 0
	}, time.Second, time.Millisecond)

}

func TestGlobalClientGC_CreateLoop(t *testing.T) {
	mgr := newClientGCManager()
	defer mgr.stop()

	c, err := NewClient("test-client",
		newTestBackendFactory(),
		WithClientMaxBackendPerHost(2),
		WithClientEnableAutoCreateBackend())
	require.NoError(t, err)
	defer c.Close()

	client := c.(*client)
	mgr.register(client)

	// Initially no backends
	client.mu.Lock()
	backends := client.mu.backends["b1"]
	client.mu.Unlock()
	assert.Equal(t, 0, len(backends))

	// Trigger create
	triggerCreateForTest(mgr, client, "b1")

	// Verify the asynchronous worker publishes the backend.
	require.Eventually(t, func() bool {
		client.mu.Lock()
		defer client.mu.Unlock()
		return len(client.mu.backends["b1"]) == 1
	}, time.Second, time.Millisecond)

}

func TestGlobalClientGC_CreateWorkersBoundFactoryConcurrency(t *testing.T) {
	mgr := newClientGCManager()
	factory := &cappedCreateFactory{
		entered: make(chan string, 8),
		release: make(chan struct{}),
	}
	rpcClient, err := NewClient(
		"bounded-create-workers",
		factory,
		WithClientMaxBackendPerHost(1),
		WithClientEnableAutoCreateBackend(),
	)
	require.NoError(t, err)
	client := rpcClient.(*client)
	released := false
	defer func() {
		if !released {
			close(factory.release)
		}
		mgr.unregister(client)
		mgr.stop()
		require.NoError(t, rpcClient.Close())
	}()
	mgr.register(client)

	backends := []string{
		"create-0", "create-1", "create-2", "create-3",
		"create-4", "create-5", "create-6", "create-7",
	}
	for _, backend := range backends {
		require.True(t, triggerCreateForTest(mgr, client, backend))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for range backendCreateWorkerCount {
		select {
		case <-factory.entered:
		case <-ctx.Done():
			t.Fatalf("factory did not admit %d workers: %v",
				backendCreateWorkerCount, context.Cause(ctx))
		}
	}

	// All workers are now blocked inside Create, so these observations require
	// no timing window: the remaining requests cannot enter until release.
	require.Equal(t, int32(backendCreateWorkerCount), factory.active.Load())
	require.Equal(t, int32(backendCreateWorkerCount), factory.max.Load())
	require.Len(t, mgr.createC, len(backends)-backendCreateWorkerCount)
	require.Empty(t, factory.entered)

	close(factory.release)
	released = true
	require.Eventually(t, func() bool {
		client.mu.Lock()
		defer client.mu.Unlock()
		for _, backend := range backends {
			if len(client.mu.backends[backend]) != 1 {
				return false
			}
		}
		return true
	}, 5*time.Second, time.Millisecond)
	require.Equal(t, int32(backendCreateWorkerCount), factory.max.Load())
}

func TestGlobalClientGC_StopDrainsQueuedCreateState(t *testing.T) {
	mgr := newClientGCManager()
	rpcClient, err := NewClient(
		"stop-drains-create",
		newTestBackendFactory(),
		WithClientMaxBackendPerHost(1),
		WithClientEnableAutoCreateBackend(),
	)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, rpcClient.Close())
	}()
	client := rpcClient.(*client)

	client.mu.Lock()
	generation := client.backendGenerationLocked("queued")
	client.mu.Unlock()
	state, queued := mgr.triggerCreateAtGenerationState(
		client,
		"queued",
		generation,
	)
	require.True(t, queued)
	require.NotNil(t, state)
	require.Len(t, mgr.createC, 1)

	// The manager has no running workers. stop must still drain the request and
	// close its exact completion state before replacing the channels.
	mgr.stop()
	require.True(t, backendCreateDone(state))
	client.mu.Lock()
	require.Nil(t, client.mu.creating["queued"])
	client.mu.Unlock()
}

func TestGlobalClientGC_DropsCreateQueuedBeforeBackendReset(t *testing.T) {
	mgr := newClientGCManager()
	factory := &createNotifyFactory{
		inner:   newTestBackendFactory(),
		created: make(chan struct{}, 2),
	}
	rc, err := NewClient("test-stale-create",
		factory,
		WithClientMaxBackendPerHost(2),
		WithClientEnableAutoCreateBackend())
	require.NoError(t, err)
	client := rc.(*client)
	defer func() {
		mgr.unregister(client)
		mgr.stop()
		require.NoError(t, client.Close())
	}()
	mgr.register(client)

	client.mu.Lock()
	staleGeneration := client.backendGenerationLocked("b1")
	staleState := newBackendCreateState(staleGeneration)
	client.mu.creating["b1"] = staleState
	client.mu.Unlock()
	// Reset removes the captured token. Inject a request that was admitted before
	// reset directly into the worker queue, then use another remote as a FIFO barrier.
	require.NoError(t, client.CloseBackendFor("b1"))
	mgr.createC <- createRequest{
		c:       client,
		backend: "b1",
		state:   staleState,
	}
	require.True(t, triggerCreateForTest(mgr, client, "barrier"))
	select {
	case <-factory.created:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for create-loop barrier")
	}

	require.Eventually(t, func() bool {
		client.mu.Lock()
		defer client.mu.Unlock()
		return len(client.mu.backends["b1"]) == 0 &&
			len(client.mu.backends["barrier"]) == 1
	}, 5*time.Second, 10*time.Millisecond)

	// A request with a fresh generation is still admitted normally.
	require.True(t, triggerCreateForTest(mgr, client, "b1"))
	select {
	case <-factory.created:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for current-epoch create")
	}
	require.Eventually(t, func() bool {
		client.mu.Lock()
		defer client.mu.Unlock()
		return len(client.mu.backends["b1"]) == 1
	}, 5*time.Second, 10*time.Millisecond)
}

func TestGlobalClientGC_StopGateRejectsDequeuedRegisteredCreate(t *testing.T) {
	mgr := newClientGCManager()
	factory := &failingCreateFactory{}
	rc, err := NewClient(
		t.Name(),
		factory,
		WithClientMaxBackendPerHost(1),
		WithClientDisableCircuitBreaker(),
	)
	require.NoError(t, err)
	c := rc.(*client)
	defer func() { require.NoError(t, c.Close()) }()

	c.mu.Lock()
	generation := c.backendGenerationLocked("remote")
	state := newBackendCreateState(generation)
	c.mu.creating["remote"] = state
	c.mu.Unlock()
	mgr.createC <- createRequest{
		c:       c,
		backend: "remote",
		state:   state,
	}

	// Force the exact stop race deterministically: the worker dequeues while
	// stopC is still open, then blocks on m.mu until stop publication closes
	// stopC and sets stopping. registered remains true throughout.
	mgr.mu.Lock()
	mgr.clients[c] = struct{}{}
	mgr.wg.Add(1)
	go mgr.runCreateLoop(mgr.createC, false)
	dequeueDeadline := time.Now().Add(5 * time.Second)
	for len(mgr.createC) != 0 && time.Now().Before(dequeueDeadline) {
		runtime.Gosched()
	}
	if len(mgr.createC) != 0 {
		mgr.mu.Unlock()
		t.Fatal("create worker did not dequeue the registered request")
	}
	mgr.stopping = true
	close(mgr.stopC)
	mgr.mu.Unlock()

	select {
	case <-state.done:
	case <-time.After(5 * time.Second):
		t.Fatal("stopped manager did not release the exact create state")
	}
	mgr.wg.Wait()
	require.Zero(t, factory.attempts.Load(),
		"factory work must not start after stop publication")
	select {
	case <-state.started:
		t.Fatal("stopped queued create was marked as factory-admitted")
	default:
	}
	c.mu.Lock()
	pending := c.mu.creating["remote"]
	c.mu.Unlock()
	require.Nil(t, pending)
}

func TestGlobalClientGC_ResetDoesNotWaitForQueuedFactoryIO(t *testing.T) {
	mgr := newClientGCManager()
	factory := &blockingCreateFactory{
		entered: make(chan struct{}),
		release: make(chan struct{}),
		backend: &testBackend{id: 1, activeTime: time.Now()},
	}
	rc, err := NewClient(
		"test-reset-during-gc-create",
		factory,
		WithClientMaxBackendPerHost(1),
	)
	require.NoError(t, err)
	client := rc.(*client)
	defer func() {
		select {
		case <-factory.release:
		default:
			close(factory.release)
		}
		mgr.unregister(client)
		mgr.stop()
		require.NoError(t, client.Close())
	}()
	mgr.register(client)

	require.True(t, triggerCreateForTest(mgr, client, "b1"))
	select {
	case <-factory.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("queued factory create did not start")
	}

	resetDone := make(chan error, 1)
	go func() { resetDone <- client.CloseBackendFor("b1") }()
	select {
	case err := <-resetDone:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("targeted reset blocked behind queued factory I/O")
	}

	close(factory.release)
	require.Eventually(t, func() bool {
		factory.backend.RWMutex.RLock()
		defer factory.backend.RWMutex.RUnlock()
		return factory.backend.closed
	}, 5*time.Second, 10*time.Millisecond)
	client.mu.Lock()
	backendCount := len(client.mu.backends["b1"])
	client.mu.Unlock()
	require.Zero(t, backendCount)
}

func TestGlobalClientGC_DeduplicatesQueuedAndInflightCreate(t *testing.T) {
	mgr := newClientGCManager()
	factory := &blockingCreateFactory{
		entered: make(chan struct{}),
		release: make(chan struct{}),
		backend: &testBackend{id: 1, activeTime: time.Now()},
	}
	rc, err := NewClient(
		"test-deduplicate-create",
		factory,
		WithClientMaxBackendPerHost(2),
		WithClientEnableAutoCreateBackend(),
	)
	require.NoError(t, err)
	client := rc.(*client)
	defer func() {
		select {
		case <-factory.release:
		default:
			close(factory.release)
		}
		mgr.unregister(client)
		mgr.stop()
		require.NoError(t, client.Close())
	}()
	mgr.register(client)

	require.True(t, triggerCreateForTest(mgr, client, "b1"))
	select {
	case <-factory.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("queued factory create did not start")
	}
	for i := 0; i < 100; i++ {
		require.True(t, triggerCreateForTest(mgr, client, "b1"))
	}
	require.Empty(t, mgr.createC, "duplicate demand must not enqueue duplicate factory calls")

	close(factory.release)
	require.Eventually(t, func() bool {
		client.mu.Lock()
		defer client.mu.Unlock()
		return len(client.mu.backends["b1"]) == 1 && client.mu.creating["b1"] == nil
	}, 5*time.Second, 10*time.Millisecond)
}

func TestGlobalClientGC_ConcurrentClients(t *testing.T) {
	mgr := newClientGCManager()

	const numClients = 10
	clients := make([]*client, numClients)

	// Create multiple clients concurrently
	var wg sync.WaitGroup
	for i := 0; i < numClients; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			c, err := NewClient("test-client", newTestBackendFactory())
			require.NoError(t, err)
			clients[idx] = c.(*client)
			mgr.register(c.(*client))
		}(i)
	}
	wg.Wait()

	// Verify all clients are registered
	mgr.mu.RLock()
	assert.Equal(t, numClients, len(mgr.clients))
	mgr.mu.RUnlock()

	// Unregister all clients concurrently
	wg = sync.WaitGroup{}
	for i := 0; i < numClients; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			mgr.unregister(clients[idx])
			clients[idx].Close()
		}(i)
	}
	wg.Wait()

	// Verify no clients remain
	mgr.mu.RLock()
	assert.Equal(t, 0, len(mgr.clients))
	mgr.mu.RUnlock()

	mgr.stop()
}

func TestGlobalClientGC_ChannelFull(t *testing.T) {
	mgr := newClientGCManager()

	c, err := NewClient("test-client", newTestBackendFactory())
	require.NoError(t, err)
	defer c.Close()

	client := c.(*client)
	mgr.register(client)

	// Fill up the channels
	for i := 0; i < 1025; i++ {
		mgr.triggerGCInactive(client, "b1")
		triggerCreateForTest(mgr, client, "b1")
	}

	mgr.unregister(client)
	mgr.stop()
}

func TestGlobalClientGC_UnregisteredClientIgnored(t *testing.T) {
	mgr := newClientGCManager()
	defer mgr.stop()
	factory := newTestBackendFactory()
	c, err := NewClient("test-client", factory)
	require.NoError(t, err)
	client := c.(*client)
	t.Cleanup(func() { assert.NoError(t, c.Close()) })

	// Register and then unregister
	mgr.register(client)
	mgr.unregister(client)

	// Try to trigger GC on unregistered client
	mgr.triggerGCInactive(client, "b1")
	client.mu.Lock()
	generation := client.backendGenerationLocked("b1")
	client.mu.Unlock()
	state, admitted := mgr.triggerCreateAtGenerationState(client, "b1", generation)
	require.True(t, admitted)
	require.NotNil(t, state)
	select {
	case <-state.done:
	case <-time.After(time.Second):
		t.Fatal("unregistered create request did not complete")
	}

	factory.RLock()
	attempts := factory.id
	factory.RUnlock()
	require.Zero(t, attempts, "unregistered client must not enter the factory")

	// Should not process requests for unregistered client
	client.mu.Lock()
	backends := client.mu.backends["b1"]
	client.mu.Unlock()
	require.Empty(t, backends)
}

func TestGlobalClientGC_Stop(t *testing.T) {
	mgr := newClientGCManager()

	c, err := NewClient("test-client", newTestBackendFactory())
	require.NoError(t, err)
	defer c.Close()

	client := c.(*client)
	mgr.register(client)

	// Verify it's started
	assert.True(t, mgr.started)

	// Stop the manager
	mgr.stop()

	// Verify it's stopped
	mgr.mu.RLock()
	assert.False(t, mgr.started)
	assert.Equal(t, 0, len(mgr.clients))
	mgr.mu.RUnlock()

	// Should be able to stop again without panic
	mgr.stop()
}

func TestGlobalClientGC_GCIdleRespectsMaxIdleDuration(t *testing.T) {
	mgr := newClientGCManager()
	defer mgr.stop()

	// Create client without maxIdleDuration (should not GC)
	c1, err := NewClient("test-client-1", newTestBackendFactory(), WithClientEnableAutoCreateBackend())
	require.NoError(t, err)
	defer c1.Close()

	client1 := c1.(*client)
	mgr.register(client1)

	// Create backend
	b1 := getBackendWithRetry(t, client1, "b1", false)
	require.NoError(t, err)
	require.NotNil(t, b1)

	// Create client with maxIdleDuration
	c2, err := NewClient("test-client-2",
		newTestBackendFactory(),
		WithClientMaxBackendMaxIdleDuration(time.Millisecond*100),
		WithClientEnableAutoCreateBackend())
	require.NoError(t, err)
	defer c2.Close()

	client2 := c2.(*client)
	mgr.register(client2)

	// Create backend
	b2 := getBackendWithRetry(t, client2, "b2", false)
	require.NoError(t, err)
	require.NotNil(t, b2)

	// Mark both as idle
	tb1 := b1.(*testBackend)
	tb1.RWMutex.Lock()
	tb1.activeTime = time.Now().Add(-time.Second * 2)
	tb1.RWMutex.Unlock()

	tb2 := b2.(*testBackend)
	tb2.RWMutex.Lock()
	tb2.activeTime = time.Now().Add(-time.Second * 2)
	tb2.RWMutex.Unlock()

	// Run GC
	mgr.doGCIdle()

	// Client1 should not GC (no maxIdleDuration)
	client1.mu.Lock()
	backends1 := client1.mu.backends["b1"]
	client1.mu.Unlock()

	// Client2 should GC (has maxIdleDuration)
	client2.mu.Lock()
	backends2 := client2.mu.backends["b2"]
	client2.mu.Unlock()

	// Client1 should still have backend (no GC)
	assert.Greater(t, len(backends1), 0, "client without maxIdleDuration should not GC")
	assert.Empty(t, backends2, "client with maxIdleDuration should GC idle backend")
	require.Eventually(t, func() bool {
		tb2.RWMutex.RLock()
		defer tb2.RWMutex.RUnlock()
		return tb2.closed
	}, time.Second, time.Millisecond)

}

func TestGlobalClientGC_Integration(t *testing.T) {
	// Test that the global GC manager works with actual client operations
	c, err := NewClient("test-client",
		newTestBackendFactory(),
		WithClientMaxBackendPerHost(2),
		WithClientMaxBackendMaxIdleDuration(time.Millisecond*200),
		WithClientEnableAutoCreateBackend())
	require.NoError(t, err)
	defer c.Close()

	// Pre-create backend to avoid async creation delay
	client := c.(*client)
	_ = getBackendWithRetry(t, client, "b1", false)

	// Send a request to create a backend
	ctx, cancel := context.WithTimeout(context.Background(), time.Second*5)
	defer cancel()

	msg := newTestMessage(1)
	f, err := c.Send(ctx, "b1", msg)
	require.NoError(t, err)
	require.NotNil(t, f)

	// Wait for response
	_, err = f.Get()
	require.NoError(t, err)
	f.Close()

	// Verify backend was created
	client.mu.Lock()
	backends := client.mu.backends["b1"]
	client.mu.Unlock()
	assert.Greater(t, len(backends), 0, "backend should be created")

}

func TestGlobalClientGC_StressTest(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping stress test in short mode")
	}

	mgr := newClientGCManager()

	const numClients = 50
	const numOpsPerClient = 100

	var opsCount int64
	clients := make([]*client, numClients)

	// Create clients
	for i := 0; i < numClients; i++ {
		c, err := NewClient("test-client", newTestBackendFactory())
		require.NoError(t, err)
		clients[i] = c.(*client)
		mgr.register(clients[i])
	}

	// Run concurrent operations
	var wg sync.WaitGroup
	for i := 0; i < numClients; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			client := clients[idx]
			for j := 0; j < numOpsPerClient; j++ {
				mgr.triggerGCInactive(client, "b1")
				atomic.AddInt64(&opsCount, 1)
				triggerCreateForTest(mgr, client, "b1")
				atomic.AddInt64(&opsCount, 1)
			}
		}(i)
	}

	wg.Wait()

	// Verify all operations completed (each client does numOpsPerClient * 2 operations)
	assert.Equal(t, int64(numClients*numOpsPerClient*2), opsCount)

	// Cleanup
	for i := 0; i < numClients; i++ {
		mgr.unregister(clients[i])
		clients[i].Close()
	}

	mgr.stop()
}

func TestGlobalClientGC_TriggerCreateReturnValue(t *testing.T) {
	mgr := newClientGCManager()
	// Keep the manager stopped and use a tiny queue so admission is deterministic.
	mgr.createC = make(chan createRequest, 1)

	c, err := NewClient("test-client",
		newTestBackendFactory(),
		WithClientMaxBackendPerHost(2),
		WithClientEnableAutoCreateBackend())
	require.NoError(t, err)
	defer c.Close()

	client := c.(*client)

	// First request should succeed (channel is empty)
	require.True(t, triggerCreateForTest(mgr, client, "b1"))
	// Duplicate demand is coalesced and does not consume another queue slot.
	require.True(t, triggerCreateForTest(mgr, client, "b1"))
	require.Len(t, mgr.createC, 1)

	// A distinct request observes the full queue and releases its admission slot.
	require.False(t, triggerCreateForTest(mgr, client, "b2"))
	client.mu.Lock()
	pending := client.mu.creating["b2"]
	client.mu.Unlock()
	require.Nil(t, pending)

	queued := <-mgr.createC
	queued.c.releaseBackendCreate(queued.backend, queued.state)
	require.True(t, triggerCreateForTest(mgr, client, "b2"))
}

func TestGlobalClientGC_InitGlobalGCManagerConcurrent(t *testing.T) {
	globalClientGCMu.Lock()
	originalManager := globalClientGC
	originalInterval := globalGCIdleCheckInterval
	originalBufferSize := globalGCChannelBufferSize
	globalGCIdleCheckInterval = DefaultGCIdleCheckInterval
	globalGCChannelBufferSize = DefaultGCChannelBufferSize
	testManager := newClientGCManager()
	testManager.mu.Lock()
	testManager.ensureStartedLocked()
	testManager.mu.Unlock()
	globalClientGC = testManager
	globalClientGCMu.Unlock()

	defer func() {
		globalClientGCMu.Lock()
		currentManager := globalClientGC
		globalClientGC = originalManager
		globalGCIdleCheckInterval = originalInterval
		globalGCChannelBufferSize = originalBufferSize
		globalClientGCMu.Unlock()
		currentManager.stop()
	}()

	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			interval := time.Duration(idx+1) * time.Second
			bufferSize := (idx + 1) * 1000
			InitGlobalGCManager(interval, bufferSize)
		}(i)
	}

	wg.Wait()

	// Should not panic or deadlock
	// Values should be set (we don't know which goroutine won, but that's OK)
	globalClientGCMu.RLock()
	intervalOK := globalGCIdleCheckInterval > 0
	bufferSizeOK := globalGCChannelBufferSize > 0
	globalClientGCMu.RUnlock()
	assert.True(t, intervalOK, "interval should be positive")
	assert.True(t, bufferSizeOK, "buffer size should be positive")
}

func TestGlobalClientGC_FirstConfigReplacesPrestartedEmptyManager(t *testing.T) {
	const (
		configuredInterval = 17 * time.Millisecond
		configuredCapacity = 7
	)

	globalClientGCMu.Lock()
	originalManager := globalClientGC
	originalInterval := globalGCIdleCheckInterval
	originalBufferSize := globalGCChannelBufferSize
	globalGCIdleCheckInterval = DefaultGCIdleCheckInterval
	globalGCChannelBufferSize = DefaultGCChannelBufferSize
	prestarted := newClientGCManager()
	prestarted.mu.Lock()
	prestarted.ensureStartedLocked()
	prestarted.mu.Unlock()
	globalClientGC = prestarted
	globalClientGCMu.Unlock()
	defer func() {
		globalClientGCMu.Lock()
		configuredManager := globalClientGC
		globalClientGC = originalManager
		globalGCIdleCheckInterval = originalInterval
		globalGCChannelBufferSize = originalBufferSize
		globalClientGCMu.Unlock()
		configuredManager.stop()
	}()

	InitGlobalGCManager(configuredInterval, configuredCapacity)

	globalClientGCMu.RLock()
	configuredManager := globalClientGC
	globalClientGCMu.RUnlock()
	require.NotSame(t, prestarted, configuredManager)
	require.Equal(t, configuredCapacity, cap(configuredManager.gcInactiveC))
	require.Equal(t, configuredCapacity, cap(configuredManager.createC))
	require.Equal(t, configuredInterval, configuredManager.gcIdleCheckInterval)
	configuredManager.mu.RLock()
	require.True(t, configuredManager.started)
	require.Empty(t, configuredManager.clients)
	configuredManager.mu.RUnlock()

	rpcClient, err := NewClient("configured-manager-client", newTestBackendFactory())
	require.NoError(t, err)
	client := rpcClient.(*client)
	require.Same(t, configuredManager, client.gcManager)
	require.NoError(t, rpcClient.Close())
}

func TestGlobalClientGC_InitGlobalGCManagerAfterStart(t *testing.T) {
	// Save original manager (protected by mutex)
	globalClientGCMu.Lock()
	originalManager := globalClientGC
	originalInterval := globalGCIdleCheckInterval

	// Create a new manager for testing
	testMgr := newClientGCManager()
	globalClientGC = testMgr
	globalClientGCMu.Unlock()

	defer func() {
		// Restore original manager (protected by mutex)
		testMgr.stop()
		globalClientGCMu.Lock()
		globalClientGC = originalManager
		globalGCIdleCheckInterval = originalInterval
		globalClientGCMu.Unlock()
	}()

	// Create a client to start the manager
	c, err := NewClient("test-client", newTestBackendFactory())
	require.NoError(t, err)
	defer c.Close()

	// Manager should now be started
	testMgr.mu.RLock()
	started := testMgr.started
	originalCapacity := cap(testMgr.createC)
	testMgr.mu.RUnlock()
	assert.True(t, started, "manager should be started after client creation")

	// Try to change config after start
	newInterval := time.Hour // Very different value

	InitGlobalGCManager(newInterval, 8192)

	// Interval should be updated (even after start)
	globalClientGCMu.RLock()
	currentInterval := globalGCIdleCheckInterval
	globalClientGCMu.RUnlock()
	assert.Equal(t, newInterval, currentInterval, "interval should be updated")
	testMgr.mu.RLock()
	assert.Equal(t, newInterval, testMgr.gcIdleCheckInterval,
		"active manager must receive the live interval update")
	assert.Equal(t, originalCapacity, cap(testMgr.createC))
	testMgr.mu.RUnlock()

	// But channel buffer size cannot be changed after start
	// (verified by warning log, not by value change)
}

func TestGlobalClientGC_DefaultConstants(t *testing.T) {
	// Verify default constants are correct
	assert.Equal(t, time.Second, DefaultGCIdleCheckInterval)
	assert.Equal(t, 4096, DefaultGCChannelBufferSize)

	// Verify defaults are used in new manager
	mgr := newClientGCManager()
	assert.Equal(t, DefaultGCChannelBufferSize, cap(mgr.gcInactiveC))
	assert.Equal(t, DefaultGCChannelBufferSize, cap(mgr.createC))
	mgr.stop()
}

func TestGlobalClientGC_TryCreateReturnsCorrectValue(t *testing.T) {
	// Test that client.tryCreate returns the correct value from triggerCreate
	c1, err := NewClient("test-client",
		newTestBackendFactory(),
		WithClientMaxBackendPerHost(2),
		WithClientEnableAutoCreateBackend())
	require.NoError(t, err)
	defer c1.Close()

	cli1 := c1.(*client)

	// tryCreate should return true when auto-create is enabled and channel has space
	cli1.mu.Lock()
	ok := cli1.tryCreate("b1")
	cli1.mu.Unlock()
	assert.True(t, ok, "tryCreate should return true when successful")

	// Create a client with auto-create explicitly disabled
	c2, err := NewClient("test-client-2",
		newTestBackendFactory(),
		WithClientMaxBackendPerHost(2),
		WithClientDisableAutoCreateBackend())
	require.NoError(t, err)
	defer c2.Close()

	cli2 := c2.(*client)

	// tryCreate should return false when auto-create is disabled
	cli2.mu.Lock()
	ok = cli2.tryCreate("b1")
	cli2.mu.Unlock()
	assert.False(t, ok, "tryCreate should return false when auto-create is disabled")
}

func TestWithClientMaxBackendMaxIdleDuration_ExplicitZero(t *testing.T) {
	// Test that explicitly setting maxIdleDuration to 0 disables idle timeout
	// (not overridden by default in adjust())

	// Case 1: Not set - should use default
	c1, err := NewClient("test-client-1", newTestBackendFactory())
	require.NoError(t, err)
	defer c1.Close()

	cli1 := c1.(*client)
	assert.Greater(t, cli1.options.maxIdleDuration, time.Duration(0),
		"default maxIdleDuration should be positive")

	// Case 2: Explicitly set to 0 - should stay 0 (disabled)
	c2, err := NewClient("test-client-2",
		newTestBackendFactory(),
		WithClientMaxBackendMaxIdleDuration(0))
	require.NoError(t, err)
	defer c2.Close()

	cli2 := c2.(*client)
	assert.Equal(t, time.Duration(0), cli2.options.maxIdleDuration,
		"maxIdleDuration should be 0 when explicitly set to 0 (disabled)")

	// Case 3: Explicitly set to positive value - should use that value (with jitter)
	c3, err := NewClient("test-client-3",
		newTestBackendFactory(),
		WithClientMaxBackendMaxIdleDuration(time.Minute))
	require.NoError(t, err)
	defer c3.Close()

	cli3 := c3.(*client)
	// With ±10% jitter, value should be between 54s and 66s
	assert.Greater(t, cli3.options.maxIdleDuration, time.Second*50,
		"maxIdleDuration should be around 1 minute")
	assert.Less(t, cli3.options.maxIdleDuration, time.Second*70,
		"maxIdleDuration should be around 1 minute")
}

// TestGlobalClientGC_ConcurrentCloseAndGC tests that GC operations are safe
// when clients are being closed concurrently. This is a critical test for
// the race condition fix.
func TestGlobalClientGC_ConcurrentCloseAndGC(t *testing.T) {
	const numClients = 20
	const numIterations = 50

	for iter := 0; iter < numIterations; iter++ {
		mgr := newClientGCManager()
		clients := make([]*client, numClients)

		// Create and register clients
		for i := 0; i < numClients; i++ {
			c, err := NewClient("test-client",
				newTestBackendFactory(),
				WithClientMaxBackendMaxIdleDuration(time.Millisecond*10))
			require.NoError(t, err)
			clients[i] = c.(*client)
			mgr.register(clients[i])

			// Create a backend for each client
			_, _ = clients[i].getBackend("b1", false)
		}

		var wg sync.WaitGroup

		// Goroutine 1: Continuously trigger GC
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				mgr.doGCIdle()
				time.Sleep(time.Microsecond * 100)
			}
		}()

		// Goroutine 2: Continuously trigger GC inactive
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				for _, c := range clients {
					mgr.triggerGCInactive(c, "b1")
				}
				time.Sleep(time.Microsecond * 50)
			}
		}()

		// Goroutine 3: Close clients concurrently
		wg.Add(1)
		go func() {
			defer wg.Done()
			time.Sleep(time.Millisecond * 5) // Let GC run a bit first
			for _, c := range clients {
				mgr.unregister(c)
				c.Close()
			}
		}()

		wg.Wait()
		mgr.stop()
	}
	// Test passes if no panic, deadlock, or race condition
}

// TestGlobalClientGC_CloseIdleBackendsOnClosedClient tests that closeIdleBackends
// safely handles a closed client.
func TestGlobalClientGC_CloseIdleBackendsOnClosedClient(t *testing.T) {
	c, err := NewClient("test-client",
		newTestBackendFactory(),
		WithClientMaxBackendMaxIdleDuration(time.Millisecond*10),
		WithClientEnableAutoCreateBackend())
	require.NoError(t, err)
	defer c.Close()

	client := c.(*client)

	// Create a backend
	_ = getBackendWithRetry(t, client, "b1", false)

	// Close the client
	c.Close()

	// Now call closeIdleBackends on closed client - should not panic
	client.closeIdleBackends()

	// Verify client is closed
	client.mu.Lock()
	closed := client.mu.closed
	client.mu.Unlock()
	assert.True(t, closed)
}

// TestGlobalClientGC_DoRemoveInactiveOnClosedClient tests that doRemoveInactive
// safely handles a closed client.
func TestGlobalClientGC_DoRemoveInactiveOnClosedClient(t *testing.T) {
	c, err := NewClient("test-client", newTestBackendFactory(),
		WithClientEnableAutoCreateBackend())
	require.NoError(t, err)
	defer c.Close()

	client := c.(*client)

	// Create a backend
	_ = getBackendWithRetry(t, client, "b1", false)

	// Close the client
	c.Close()

	// Now call doRemoveInactive on closed client - should not panic
	client.doRemoveInactive("b1")

	// Verify client is closed
	client.mu.Lock()
	closed := client.mu.closed
	client.mu.Unlock()
	assert.True(t, closed)
}

// TestGlobalClientGC_CreateOnClosedClient tests that create requests
// are safely ignored for closed clients.
func TestGlobalClientGC_CreateOnClosedClient(t *testing.T) {
	mgr := newClientGCManager()

	c, err := NewClient("test-client",
		newTestBackendFactory(),
		WithClientEnableAutoCreateBackend())
	require.NoError(t, err)

	client := c.(*client)
	mgr.register(client)
	defer func() {
		mgr.stop()
		client.mu.Lock()
		client.mu.closed = false
		client.mu.Unlock()
		c.Close()
	}()

	// Close the client but keep it registered (simulates race condition)
	client.mu.Lock()
	client.mu.closed = true
	client.mu.Unlock()

	// Trigger create - should be safely ignored
	require.False(t, triggerCreateForTest(mgr, client, "b1"))

	// Verify no backends were created (client was closed)
	client.mu.Lock()
	backends := client.mu.backends["b1"]
	client.mu.Unlock()
	assert.Equal(t, 0, len(backends), "no backends should be created for closed client")

}

func TestGlobalClientGC_RaceConditionSimulation(t *testing.T) {
	const numIterations = 100

	for iter := 0; iter < numIterations; iter++ {
		mgr := newClientGCManager()

		c, err := NewClient("test-client",
			newTestBackendFactory(),
			WithClientMaxBackendMaxIdleDuration(time.Nanosecond)) // Very short to trigger GC
		require.NoError(t, err)

		client := c.(*client)
		mgr.register(client)

		// Create backends
		for i := 0; i < 5; i++ {
			_, _ = client.getBackend("b1", false)
		}

		// Start GC in background
		done := make(chan struct{})
		go func() {
			for {
				select {
				case <-done:
					return
				default:
					mgr.doGCIdle()
				}
			}
		}()

		// Immediately close client (race with GC)
		mgr.unregister(client)
		c.Close()

		close(done)
		mgr.stop()
	}
	// Test passes if no panic or deadlock
}
