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
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/fagongzi/goetty/v2"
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

// Helper function to get backend with retry for async creation
func getBackendWithRetry(t *testing.T, client *client, backend string, lock bool) Backend {
	var b Backend
	var err error
	for i := 0; i < 10; i++ {
		b, err = client.getBackend(backend, lock)
		if err == nil && b != nil {
			return b
		}
		time.Sleep(10 * time.Millisecond)
	}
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

	// Wait for GC to run (ticker is 10 seconds, but we can trigger manually)
	// Since we can't easily test the ticker, we'll test the doGCIdle method directly
	time.Sleep(time.Millisecond * 50)
	mgr.doGCIdle()

	// Wait a bit for cleanup
	time.Sleep(time.Millisecond * 50)

	// Verify backend was closed
	client.mu.Lock()
	backends := client.mu.backends["b1"]
	client.mu.Unlock()

	// Backend should be removed if it was idle
	tb.RWMutex.RLock()
	closed := tb.closed
	tb.RWMutex.RUnlock()

	// The backend should be closed if it was idle
	if len(backends) == 0 {
		assert.True(t, closed, "idle backend should be closed")
	}

	mgr.unregister(client)
	mgr.stop()
}

func TestGlobalClientGC_GCInactiveLoop(t *testing.T) {
	mgr := newClientGCManager()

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

	// Wait for processing
	time.Sleep(time.Millisecond * 100)

	// Verify backend was removed
	client.mu.Lock()
	backends := client.mu.backends["b1"]
	client.mu.Unlock()

	// Backend should be removed
	assert.Equal(t, 0, len(backends), "inactive backend should be removed")

	mgr.unregister(client)
	mgr.stop()
}

func TestGlobalClientGC_CreateLoop(t *testing.T) {
	mgr := newClientGCManager()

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

	// Wait for processing
	time.Sleep(time.Millisecond * 100)

	// Verify backend was created
	client.mu.Lock()
	backends = client.mu.backends["b1"]
	client.mu.Unlock()
	assert.Equal(t, 1, len(backends), "backend should be created")

	mgr.unregister(client)
	mgr.stop()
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
	require.Equal(t, int64(len(backends)), mgr.outstandingCreates.Load())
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
		return mgr.outstandingCreates.Load() == 0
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
	require.Zero(t, mgr.outstandingCreates.Load())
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
	// Admit before reset, but start workers only after the queued claim is stale.
	require.True(t, triggerCreateForTest(mgr, client, "b1"))
	require.NoError(t, client.CloseBackendFor("b1"))
	mgr.register(client)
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

	require.True(t, triggerCreateForTest(mgr, c, "remote"))
	c.mu.Lock()
	state := c.mu.creating["remote"]
	c.mu.Unlock()
	require.NotNil(t, state)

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
	require.Zero(t, mgr.outstandingCreates.Load())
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

	// Should not block or panic
	time.Sleep(time.Millisecond * 50)

	mgr.unregister(client)
	mgr.stop()
}

func TestGlobalClientGC_UnregisteredClientIgnored(t *testing.T) {
	mgr := newClientGCManager()

	c, err := NewClient("test-client", newTestBackendFactory())
	require.NoError(t, err)
	defer c.Close()

	client := c.(*client)

	// Register and then unregister
	mgr.register(client)
	mgr.unregister(client)

	// Try to trigger GC on unregistered client
	mgr.triggerGCInactive(client, "b1")
	triggerCreateForTest(mgr, client, "b1")

	// Wait a bit
	time.Sleep(time.Millisecond * 100)

	// Should not process requests for unregistered client
	client.mu.Lock()
	backends := client.mu.backends["b1"]
	client.mu.Unlock()

	// No backend should be created since client is unregistered
	assert.Equal(t, 0, len(backends))

	mgr.stop()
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

	// Wait a bit
	time.Sleep(time.Millisecond * 50)

	// Client1 should not GC (no maxIdleDuration)
	client1.mu.Lock()
	backends1 := client1.mu.backends["b1"]
	client1.mu.Unlock()

	// Client2 should GC (has maxIdleDuration)
	client2.mu.Lock()
	_ = client2.mu.backends["b2"]
	client2.mu.Unlock()

	// Client1 should still have backend (no GC)
	assert.Greater(t, len(backends1), 0, "client without maxIdleDuration should not GC")

	mgr.unregister(client1)
	mgr.unregister(client2)
	mgr.stop()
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

	// Wait for idle GC
	time.Sleep(time.Millisecond * 300)

	// Backend might be GC'd if idle, but that's OK
	// No need to check as the test just verifies the integration works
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

	require.Equal(t, int64(1), mgr.outstandingCreates.Load())
	mgr.drainCreateQueue()
	require.Zero(t, mgr.outstandingCreates.Load())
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

	// Close the client but keep it registered (simulates race condition)
	client.mu.Lock()
	client.mu.closed = true
	client.mu.Unlock()

	// Trigger create - should be safely ignored
	triggerCreateForTest(mgr, client, "b1")

	// Give time for the create loop to process
	time.Sleep(time.Millisecond * 50)

	// Verify no backends were created (client was closed)
	client.mu.Lock()
	backends := client.mu.backends["b1"]
	client.mu.Unlock()
	assert.Equal(t, 0, len(backends), "no backends should be created for closed client")

	mgr.unregister(client)
	mgr.stop()

	// Properly close the client
	client.mu.Lock()
	client.mu.closed = false // Reset for proper Close()
	client.mu.Unlock()
	c.Close()
}

// TestGlobalClientGC_RaceConditionSimulation simulates the exact race condition
// that was fixed: GC goroutine accessing client while it's being closed.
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

// Keep the first connection occupied. Neither additional factory can finish
// until both have started, so serial expansion cannot pass this test.
func TestExclusiveStreamExpansion(t *testing.T) {
	factory := &cappedCreateFactory{entered: make(chan string, 3), release: make(chan struct{}, 1)}
	factory.release <- struct{}{}
	c, err := NewClient(t.Name(), factory, WithClientMaxBackendPerHost(3),
		WithClientInitBackends([]string{"peer"}, []int{1}), WithClientParallelStreamExpansion())
	require.NoError(t, err)
	defer func() { require.NoError(t, c.Close()) }()
	require.Len(t, factory.entered, 1)
	<-factory.entered
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	first, err := c.NewStream(ctx, "peer", true)
	require.NoError(t, err)
	defer func() { require.NoError(t, first.Close(false)) }()

	var wg sync.WaitGroup
	unblock := sync.OnceFunc(func() { close(factory.release) })
	defer func() { cancel(); unblock(); wg.Wait() }()
	results := make(chan error, 2)
	for range 2 {
		wg.Go(func() {
			s, err := c.NewStream(ctx, "peer", true)
			if err == nil {
				err = s.Close(false)
			}
			results <- err
		})
	}
	deadline := time.After(5 * time.Second)
	for range 2 {
		select {
		case <-factory.entered:
		case <-deadline:
			t.Fatal("competing streams did not start both creates")
		}
	}
	unblock()
	for range 2 {
		select {
		case err := <-results:
			require.NoError(t, err)
		case <-deadline:
			t.Fatal("stream waiters did not observe both completions")
		}
	}
	require.Equal(t, int32(2), factory.max.Load())
	require.Equal(t, int32(3), factory.nextID.Load())
}

// Leave the worker queue under test control, without starting a second
// worker pool. Restore the registered manager before closing the client.
func newQueuedStreamClient(t *testing.T, size int, f BackendFactory, opts ...ClientOption) *client {
	t.Helper()
	rc, err := NewClient(t.Name(), f, opts...)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, rc.Close()) })
	c := rc.(*client)
	original := c.gcManager
	mgr := newClientGCManager()
	mgr.createC = make(chan createRequest, size)
	c.gcManager = mgr
	t.Cleanup(func() { c.gcManager = original; mgr.stop() })
	return c
}

func TestStreamExpansionClaims(t *testing.T) {
	for _, tc := range []struct {
		name               string
		enabled, exclusive bool
		capacity, queue    int
		wantParallel       bool
	}{
		{"default", false, true, 4, 2, false},
		{"shared", true, false, 4, 2, false},
		{"last slot", true, true, 2, 2, false},
		{"full queue", true, true, 4, 1, false},
		{"expand", true, true, 4, 4, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := []ClientOption{
				WithClientMaxBackendPerHost(tc.capacity),
				WithClientInitBackends([]string{"peer"}, []int{1}),
			}
			if tc.enabled {
				opts = append(opts, WithClientParallelStreamExpansion())
			}
			c := newQueuedStreamClient(t, tc.queue, newTestBackendFactory(), opts...)
			b, _, err := c.getBackendForOperation("peer", true, nil)
			require.NoError(t, err)
			defer b.Unlock()
			miss := func() *backendCreateState {
				t.Helper()
				_, claim, err := c.getBackendForOperation("peer", tc.exclusive, nil)
				require.ErrorIs(t, err, ErrBackendCreating)
				require.NotNil(t, claim.state)
				if !tc.enabled || !tc.exclusive {
					require.Nil(t, claim.capacity)
				}
				return claim.state
			}
			head := miss()
			other := miss()
			if !tc.wantParallel {
				require.Same(t, head, other)
				require.Len(t, c.gcManager.createC, 1)
				return
			}
			require.NotSame(t, head, other)
			require.Same(t, head, miss())
			require.Same(t, other, miss())
			require.Len(t, c.gcManager.createC, 2)
			<-c.gcManager.createC
			<-c.gcManager.createC
			// Cancellation belongs to one waiter, not to the shared claim.
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			var start time.Time
			require.ErrorIs(t, c.waitBackendChange(ctx, "peer", &start, backendCreateWait{state: other}, 0), context.Canceled)
			require.False(t, backendCreateDone(other))

			// The secondary can fail before the head. Its replacement
			// survives expiry of the head, then becomes the new head.
			c.mu.Lock()
			other.markStarted()
			other.markCompleted(time.Now())
			c.failBackendCreateLocked("peer", other, backendClosed)
			c.mu.Unlock()
			require.True(t, backendCreateDone(other))
			require.ErrorIs(t, other.factoryErr, backendClosed)
			require.False(t, backendCreateDone(head))
			other = miss()
			require.Len(t, c.gcManager.createC, 1)
			<-c.gcManager.createC
			require.True(t, c.expireBackendCreateQueue("peer", head))
			require.True(t, backendCreateDone(head))
			require.False(t, backendCreateDone(other))
			replacement := miss()
			require.NotSame(t, other, replacement)
			c.releaseBackendCreate("peer", head)
			require.False(t, backendCreateDone(replacement))
			require.NoError(t, c.CloseBackendFor("peer"))
			require.True(t, backendCreateDone(other))
			require.True(t, backendCreateDone(replacement))
			cold := miss()
			require.Same(t, cold, miss())
			for _, stale := range []*backendCreateState{head, other, replacement} {
				_, err := c.createBackendForClaimedState("peer", false, stale, true)
				require.Error(t, err)
				require.False(t, backendCreateDone(cold))
			}
		})
	}
}

// Use the worker queue as a barrier so admission never depends on dial timing.
func TestStreamExpansionBurst(t *testing.T) {
	for _, tc := range []struct {
		name  string
		limit int
	}{
		{"host bound", 3},
		{"last slot", 4},
		{"shared worker finishes before burst worker", 5},
		{"worker bound", 8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newQueuedStreamClient(t, 8, newTestBackendFactory(),
				WithClientMaxBackendPerHost(tc.limit), WithClientParallelStreamExpansion())
			m := c.gcManager
			miss := func(prior *backendCreateState) *backendCreateState {
				t.Helper()
				_, wait, err := c.getBackendForOperation("peer", true, prior)
				require.ErrorIs(t, err, ErrBackendCreating)
				require.NotNil(t, wait.state)
				return wait.state
			}
			take := func(want *backendCreateState) createRequest {
				t.Helper()
				require.NotEmpty(t, m.createC)
				req := <-m.createC
				require.Same(t, want, req.state)
				return req
			}
			finish := func(req createRequest) (Backend, error) {
				defer m.outstandingCreates.Add(-1)
				return req.c.createBackendForClaimedState(req.backend, false, req.state, true)
			}

			// A competitor takes the published backend before our waiter resumes.
			prior := miss(nil)
			b, err := finish(take(prior))
			require.NoError(t, err)
			b.Lock()
			defer b.Unlock()
			first, second := miss(nil), miss(nil)
			require.NotSame(t, first, second)
			r1, r2 := take(first), take(second)
			require.Same(t, first, miss(prior))
			require.Same(t, second, miss(prior))
			// Even a large initial wave of fresh callers cannot take a third slot.
			require.Same(t, first, miss(nil))
			require.Empty(t, m.createC)

			_, other, err := c.getBackendForOperation("other", true, nil)
			require.ErrorIs(t, err, ErrBackendCreating)
			require.Same(t, second, miss(prior))
			foreign := take(other.state)
			// An empty queue is insufficient. The other worker is still busy,
			// even if its generation is reset before it returns.
			require.Empty(t, m.createC)
			require.Same(t, first, miss(prior))
			require.NoError(t, c.CloseBackendFor("other"))
			require.Same(t, second, miss(prior))
			require.Empty(t, m.createC)
			_, err = finish(foreign)
			require.Error(t, err)
			// The other destination can be between bursts. Keep its two
			// slots available even after its worker has finished.
			_, next, err := c.getBackendForOperation("other", true, nil)
			require.ErrorIs(t, err, ErrBackendCreating)
			_, err = finish(take(next.state))
			require.NoError(t, err)
			require.Equal(t, int64(2), m.outstandingCreates.Load())
			require.Same(t, first, miss(prior))
			require.Empty(t, m.createC)
			require.NoError(t, c.CloseBackendFor("other"))
			third := miss(prior)
			pending := []createRequest{r1, r2}
			switch tc.limit {
			case 3:
				require.Same(t, second, third)
			case 4:
				// Expire the middle claim. A stale delivery cannot detach the tail.
				r3 := take(third)
				require.True(t, c.expireBackendCreateQueue("peer", second))
				_, err = finish(r2)
				require.Error(t, err)
				require.False(t, backendCreateDone(first))
				require.False(t, backendCreateDone(third))
				created, err := finish(r3)
				require.NoError(t, err)
				got, _, err := c.getBackendForOperation("peer", true, nil)
				require.NoError(t, err)
				defer got.Unlock()
				require.Same(t, created, got)
				pending = pending[:1]
			case 5:
				pending = append(pending, take(third))
				// Model a ready burst receiver. The first miss must join
				// the third claim before all three have been shared.
				m.burstC = make(chan createRequest, 1)
				require.Same(t, third, miss(prior))
				fourth := miss(prior)
				require.Len(t, m.burstC, 1)
				burst := <-m.burstC
				require.Same(t, fourth, burst.state)
				pending = append(pending, burst)

				// One ordinary claim expires. The replacement must use
				// its shared slot, not wait for the busy burst worker.
				require.True(t, c.expireBackendCreateQueue("peer", first))
				_, err = finish(r1)
				require.Error(t, err)
				pending = pending[1:]
				require.Same(t, fourth, miss(prior))
				pending = append(pending, take(miss(prior)))
				require.Empty(t, m.burstC)
			case 8:
				pending = append(pending, take(third))
				// Without a listening burst worker, keep coalescing.
				for range 6 {
					miss(prior)
				}
			}
			require.Empty(t, m.createC)
			require.NoError(t, c.CloseBackendFor("peer"))
			for _, req := range pending {
				require.True(t, backendCreateDone(req.state))
				_, err = finish(req)
				require.Error(t, err)
			}
			require.Zero(t, m.outstandingCreates.Load())
		})
	}
}

// A full wave of exclusive streams must not spend the entire creation
// budget queued behind three slow but successful dials (#29407). Hold those
// dials open and require a fourth to enter without using the last shared slot.
func TestStreamExpansionBurstWorker(t *testing.T) {
	factory := &cappedCreateFactory{entered: make(chan string, 8), release: make(chan struct{}, 1)}
	c := newQueuedStreamClient(t, 8, factory,
		WithClientMaxBackendPerHost(8), WithClientParallelStreamExpansion())
	m := c.gcManager
	m.register(c)
	defer func() {
		close(factory.release)
		m.stop()
	}()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	entered := func(peer string) {
		t.Helper()
		select {
		case got := <-factory.entered:
			require.Equal(t, peer, got)
		case <-ctx.Done():
			t.Fatalf("no worker available for %s", peer)
		}
	}
	miss := func(peer string, prior *backendCreateState) *backendCreateState {
		t.Helper()
		_, wait, err := c.getBackendForOperation(peer, true, prior)
		require.ErrorIs(t, err, ErrBackendCreating)
		return wait.state
	}

	prior := miss("peer", nil)
	entered("peer")
	factory.release <- struct{}{}
	select {
	case <-prior.done:
	case <-ctx.Done():
		t.Fatal("initial publication timed out")
	}
	b, _, err := c.getBackendForOperation("peer", true, nil)
	require.NoError(t, err)
	defer b.Unlock()
	// Model waiters that lost the race for the first publication. No
	// assumption about when the unbuffered receiver starts listening.
	retry := time.NewTicker(time.Millisecond)
	defer retry.Stop()
	for factory.active.Load() < 4 {
		select {
		case <-ctx.Done():
			t.Fatalf("only %d concurrent creates entered", factory.active.Load())
		case <-retry.C:
			miss("peer", prior)
		}
	}
	for range 4 {
		entered("peer")
	}
	for range 8 {
		miss("peer", prior)
	}
	require.Equal(t, int64(4), m.outstandingCreates.Load())
	miss("other", nil)
	entered("other")
	require.Equal(t, int32(5), factory.max.Load())
}

// The caller whose creation succeeds has already canceled. Its sibling must
// use the published backend even if its own worker never makes progress.
func TestStreamExpansionSiblingPublication(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		publishFirst, started bool
	}{
		{"queued head", false, false},
		{"running head", false, true},
		{"queued second", true, false},
		{"running second", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newQueuedStreamClient(t, 2, newTestBackendFactory(), WithClientMaxBackendPerHost(3),
				WithClientInitBackends([]string{"peer"}, []int{1}), WithClientParallelStreamExpansion(),
				WithClientAutoCreateQueueWaitTimeout(5*time.Second), WithClientAutoCreateWaitTimeout(5*time.Second))
			b, err := c.getBackend("peer", true)
			require.NoError(t, err)
			defer b.Unlock()

			var wg sync.WaitGroup
			defer wg.Wait()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			abandoned, leave := context.WithCancel(ctx)
			defer leave()
			hold := make(chan struct{})
			defer close(hold)
			deadline := time.After(5 * time.Second)
			start := func(ctx context.Context) (*backendCreateState, <-chan error) {
				t.Helper()
				result := make(chan error, 1)
				wg.Go(func() {
					s, err := c.NewStream(ctx, "peer", true)
					result <- err
					if err == nil {
						<-hold
						assert.NoError(t, s.Close(false))
					}
				})
				select {
				case req := <-c.gcManager.createC:
					return req.state, result
				case <-deadline:
					t.Fatal("missing create request")
					return nil, nil
				}
			}
			receive := func(result <-chan error) error {
				t.Helper()
				select {
				case err := <-result:
					return err
				case <-deadline:
					t.Fatal("stream waiter did not return")
					return nil
				}
			}
			var slow, fast *backendCreateState
			var waiting, canceled <-chan error
			if tc.publishFirst {
				fast, canceled = start(abandoned)
				slow, waiting = start(ctx)
			} else {
				slow, waiting = start(ctx)
				fast, canceled = start(abandoned)
			}
			if tc.started {
				c.mu.Lock()
				slow.markStarted()
				c.mu.Unlock()
			}
			leave()
			require.ErrorIs(t, receive(canceled), context.Canceled)
			_, err = c.createBackendForClaimedState("peer", false, fast, true)
			require.NoError(t, err)
			require.NoError(t, receive(waiting))
			require.False(t, backendCreateDone(slow))
			require.Empty(t, c.gcManager.createC)

			// Keep the stream open. A new miss must wait for another
			// publication, even though it joins the same slow claim.
			_, next, err := c.getBackendForOperation("peer", true, nil)
			require.ErrorIs(t, err, ErrBackendCreating)
			require.Same(t, slow, next.state)
			require.NotNil(t, next.available())
			require.False(t, next.publishedBy(time.Time{}))
		})
	}
}

// The worker error and the pool signal are independent. Exercise the entire
// wait, including backoff, after both events are already observable.
func TestStreamExpansionPublicationBudget(t *testing.T) {
	const budget = time.Second
	rc, err := NewClient(t.Name(), newTestBackendFactory(), WithClientAutoCreateWaitTimeout(budget))
	require.NoError(t, err)
	defer func() { require.NoError(t, rc.Close()) }()
	c := rc.(*client)
	original := time.Now().Add(-3 * budget)
	for _, tc := range []struct {
		name         string
		failed, late bool
	}{
		{"on time", false, false},
		{"late", false, true},
		{"on time with failed dial", true, false},
		{"late with failed dial", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state := newBackendCreateState(&backendGeneration{})
			state.startedAt = original.Add(budget / 2)
			close(state.started)
			if tc.failed {
				state.markCompleted(original.Add(budget))
				state.factoryErr = io.ErrUnexpectedEOF
				close(state.done)
			}
			at := original.Add(budget)
			if tc.late {
				at = at.Add(time.Nanosecond)
			}
			wait := backendCreateWait{state: state, capacity: &backendCapacity{ready: make(chan struct{}), at: at}}
			close(wait.capacity.ready)
			start := original
			err := c.waitBackendChange(t.Context(), "peer", &start, wait, budget)
			if tc.late {
				require.ErrorIs(t, err, ErrBackendCreateTimeout)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, original, start)
		})
	}
}

func TestStreamExpansionDuringBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &client{}
		state := newBackendCreateState(&backendGeneration{})
		state.markStarted()
		state.markCompleted(time.Now())
		state.factoryErr = io.ErrUnexpectedEOF
		close(state.done)
		wait := backendCreateWait{state: state, capacity: &backendCapacity{ready: make(chan struct{})}}
		done := make(chan error, 1)
		go func() {
			var start time.Time
			done <- c.waitBackendChange(t.Context(), "peer", &start, wait, time.Hour)
		}()
		synctest.Wait()
		require.Empty(t, done, "a failed dial alone must retain backoff")
		wait.capacity.notify()
		require.NoError(t, <-done)
		require.Equal(t, state.startedAt, time.Now(), "capacity must interrupt retry backoff")
	})
}

// Both creates stay queued. Return the only connection, let a competitor
// take it first, then require both callers to reuse it within one attempt.
func TestStreamExpansionPoolReturn(t *testing.T) {
	dir, err := os.MkdirTemp("", "mo-return-")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(dir)) })
	socket := filepath.Join(dir, "rpc.sock")
	addr := "unix://" + socket
	app := newTestAppWithAddr(t, addr, socket, func(conn goetty.IOSession, msg any, _ uint64) error {
		return conn.Write(msg, goetty.WriteOptions{Flush: true})
	})
	require.NoError(t, app.Start())
	t.Cleanup(func() { require.NoError(t, app.Stop()) })
	c := newQueuedStreamClient(t, 2, NewGoettyBasedBackendFactory(newTestCodec()),
		WithClientInitBackends([]string{addr}, []int{1}), WithClientMaxBackendPerHost(4),
		WithClientParallelStreamExpansion(), WithClientRetryPolicy(RetryPolicy{MaxRetries: 2}))
	var wg sync.WaitGroup
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer func() { cancel(); wg.Wait() }()
	first, err := c.NewStream(ctx, addr, true)
	require.NoError(t, err)
	defer first.Close(false)
	results := make(chan error, 2)
	for range 2 {
		wg.Go(func() {
			s, err := c.NewStream(ctx, addr, true)
			if err == nil {
				err = s.Close(false)
			}
			results <- err
		})
		select {
		case <-c.gcManager.createC:
		case <-ctx.Done():
			t.Fatal("missing expansion")
		}
	}
	c.mu.Lock()
	b := c.mu.backends[addr][0]
	g := c.mu.backendGeneration[addr]
	before := g.capacity
	err = first.Close(false)
	b.Lock()
	c.mu.Unlock()
	release := sync.OnceFunc(b.Unlock)
	defer release()
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return g.capacity != before
	}, 5*time.Second, time.Millisecond, "a miss after a pool wake must rearm the signal")
	release()
	for range 2 {
		require.NoError(t, <-results)
	}
	require.Empty(t, c.gcManager.createC)
}
