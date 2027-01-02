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

package cache

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
	"github.com/stretchr/testify/require"
)

type gatedLoadAlgo struct {
	preloadStarted chan struct{}
	preloadRelease chan struct{}
	loadStarted    chan struct{}
	loadRelease    chan struct{}
	searchStarted  chan struct{}
	searchRelease  chan struct{}
	destroyStarted chan struct{}
	destroyRelease chan struct{}

	preloadOnce sync.Once
	loadOnce    sync.Once
	searchOnce  sync.Once
	destroyOnce sync.Once

	panicPreload    bool
	panicGetSize    bool
	panicReserved   bool
	panicLoad       bool
	panicInvalidate bool
	panicDestroy    bool
	panicIsStale    bool
	preloadErr      error
	loadErr         error
	searchIntoErr   error
	searchIntoDirty bool
	searchErr       error
	staleResult     bool
	staleErr        error

	hostBytes int64
	loads     atomic.Int32
	searches  atomic.Int32
	destroys  atomic.Int32
	staleHits atomic.Int32
}

func (a *gatedLoadAlgo) Preload(*sqlexec.SqlProcess) error {
	if a.preloadStarted != nil {
		a.preloadOnce.Do(func() { close(a.preloadStarted) })
	}
	if a.preloadRelease != nil {
		<-a.preloadRelease
	}
	if a.panicPreload {
		panic("synthetic preload panic")
	}
	return a.preloadErr
}

func (a *gatedLoadAlgo) Load(*sqlexec.SqlProcess) error {
	a.loads.Add(1)
	if a.loadStarted != nil {
		a.loadOnce.Do(func() { close(a.loadStarted) })
	}
	if a.loadRelease != nil {
		<-a.loadRelease
	}
	if a.panicLoad {
		panic("synthetic load panic")
	}
	return a.loadErr
}

func (a *gatedLoadAlgo) GetIndexSize() (int64, int64) {
	if a.panicGetSize {
		panic("synthetic get index size panic")
	}
	return a.hostBytes, 0
}

func (a *gatedLoadAlgo) SetReservedAhead(int64) {
	if a.panicReserved {
		panic("synthetic set reserved ahead panic")
	}
}

func (a *gatedLoadAlgo) BuildTS() int64 { return 0 }

func (a *gatedLoadAlgo) OnCacheInvalidated(string) {
	if a.panicInvalidate {
		panic("synthetic invalidation panic")
	}
}

func (a *gatedLoadAlgo) IsStale() (bool, error) {
	a.staleHits.Add(1)
	if a.panicIsStale {
		panic("synthetic isStale panic")
	}
	return a.staleResult, a.staleErr
}

func (a *gatedLoadAlgo) Search(*sqlexec.SqlProcess, any, vectorindex.RuntimeConfig) (any, []float64, error) {
	a.searches.Add(1)
	if a.searchStarted != nil {
		a.searchOnce.Do(func() { close(a.searchStarted) })
	}
	if a.searchRelease != nil {
		<-a.searchRelease
	}
	if a.searchErr != nil {
		return []int64{42}, []float64{1.0}, a.searchErr
	}
	return []int64{42}, []float64{1.0}, nil
}

func (a *gatedLoadAlgo) SearchFloat32(*sqlexec.SqlProcess, any, vectorindex.RuntimeConfig, []int64, []float32) error {
	return nil
}

func (a *gatedLoadAlgo) SearchInto(_ *sqlexec.SqlProcess, _ any, _ vectorindex.RuntimeConfig, out *vectorindex.SearchOutput) error {
	a.searches.Add(1)
	if a.searchStarted != nil {
		a.searchOnce.Do(func() { close(a.searchStarted) })
	}
	if a.searchRelease != nil {
		<-a.searchRelease
	}
	if a.searchIntoDirty && out != nil {
		if out.Keys != nil {
			out.Keys.Data = append(out.Keys.Data, 1, 2, 3, 4, 5, 6, 7, 8)
			out.Keys.N++
		}
		out.Dists = append(out.Dists, 3.14)
		for _, col := range out.Include {
			if col != nil {
				col.Data = append(col.Data, 1, 2, 3, 4, 5, 6, 7, 8)
				col.Nulls = append(col.Nulls, false)
				col.N++
			}
		}
	}
	return a.searchIntoErr
}

func (a *gatedLoadAlgo) Destroy() {
	a.destroys.Add(1)
	if a.destroyStarted != nil {
		a.destroyOnce.Do(func() { close(a.destroyStarted) })
	}
	if a.destroyRelease != nil {
		<-a.destroyRelease
	}
	if a.panicDestroy {
		panic("synthetic destroy panic")
	}
}

func ctxSqlProc(ctx context.Context) *sqlexec.SqlProcess {
	return &sqlexec.SqlProcess{SqlCtx: &sqlexec.SqlContext{Ctx: ctx}}
}

type cancelOnLoadAlgo struct {
	gatedLoadAlgo
	cancel context.CancelFunc
	empty  bool
}

var _ VectorIndexSearchIf = (*cancelOnLoadAlgo)(nil)

func (a *cancelOnLoadAlgo) Load(*sqlexec.SqlProcess) error {
	a.loads.Add(1)
	// Load succeeds, but the caller is cancelled before it can take the read lock.
	a.cancel()
	return nil
}

func (a *cancelOnLoadAlgo) EmptyGeneration() bool { return a.empty }

func TestCacheCancelAfterLoadRetiresOnlyEmptyGeneration(t *testing.T) {
	for _, path := range []string{"Search", "SearchInto", "Read", "Search/EmitDone", "SearchInto/EmitDone"} {
		for _, empty := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/empty=%t", path, empty), func(t *testing.T) {
				c := NewVectorIndexCache()
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				sp := ctxSqlProc(ctx)
				rt := vectorindex.RuntimeConfig{}
				if path == "Search/EmitDone" || path == "SearchInto/EmitDone" {
					sp = ctxSqlProc(context.Background())
					rt.EmitDone = ctx.Done()
				}
				algo := &cancelOnLoadAlgo{cancel: cancel, empty: empty}
				next := &gatedLoadAlgo{}
				t.Cleanup(func() {
					c.Destroy()
					require.Equal(t, int32(1), algo.destroys.Load())
					// A cache hit never transfers ownership of the unused candidate.
					require.Equal(t, next.loads.Load(), next.destroys.Load())
				})
				var err error
				switch path {
				case "Search", "Search/EmitDone":
					_, _, err = c.Search(sp, "k", algo, nil, rt)
				case "SearchInto", "SearchInto/EmitDone":
					err = c.SearchInto(sp, "k", algo, nil, rt, &vectorindex.SearchOutput{})
				case "Read":
					err = c.Read(sp, "k", algo, func(VectorIndexSearchIf) error {
						return errors.New("cancelled read reached its callback")
					})
				}
				require.ErrorIs(t, err, context.Canceled)
				require.Equal(t, int32(1), algo.loads.Load())
				require.Zero(t, algo.searches.Load())
				_, retained := c.IndexMap.Load("k")
				require.Equal(t, !empty, retained)
				if empty {
					require.Equal(t, int32(1), algo.destroys.Load())
				} else {
					require.Zero(t, algo.destroys.Load())
				}

				// With the same key, only a previously empty generation needs to reload.
				keys, _, err := c.Search(ctxSqlProc(context.Background()), "k", next, nil, vectorindex.RuntimeConfig{})
				require.NoError(t, err)
				require.Equal(t, []int64{42}, keys)
				require.Zero(t, next.destroys.Load())
				if empty {
					require.Equal(t, int32(1), next.loads.Load())
					require.Equal(t, int32(1), next.searches.Load())
				} else {
					require.Zero(t, next.loads.Load())
					require.Equal(t, int32(1), algo.searches.Load())
				}
			})
		}
	}
}

func TestAwaitReadyCancelCtxDuringPreloadAndLoad(t *testing.T) {
	phases := []string{"preload", "load"}
	paths := []struct {
		name string
		call func(*VectorIndexCache, *sqlexec.SqlProcess, string, VectorIndexSearchIf, vectorindex.RuntimeConfig) error
	}{
		{
			name: "Search",
			call: func(c *VectorIndexCache, sp *sqlexec.SqlProcess, key string, algo VectorIndexSearchIf, rt vectorindex.RuntimeConfig) error {
				_, _, err := c.Search(sp, key, algo, nil, rt)
				return err
			},
		},
		{
			name: "SearchInto",
			call: func(c *VectorIndexCache, sp *sqlexec.SqlProcess, key string, algo VectorIndexSearchIf, rt vectorindex.RuntimeConfig) error {
				return c.SearchInto(sp, key, algo, nil, rt, &vectorindex.SearchOutput{})
			},
		},
		{
			name: "Read",
			call: func(c *VectorIndexCache, sp *sqlexec.SqlProcess, key string, algo VectorIndexSearchIf, _ vectorindex.RuntimeConfig) error {
				return c.Read(sp, key, algo, func(VectorIndexSearchIf) error { return nil })
			},
		},
	}

	for _, phase := range phases {
		for _, path := range paths {
			t.Run(phase+"/"+path.name, func(t *testing.T) {
				c := NewVectorIndexCache()
				t.Cleanup(func() { c.Destroy() })

				loaderAlgo := &gatedLoadAlgo{}
				var started, release chan struct{}
				if phase == "preload" {
					started = make(chan struct{})
					release = make(chan struct{})
					loaderAlgo.preloadStarted = started
					loaderAlgo.preloadRelease = release
				} else {
					started = make(chan struct{})
					release = make(chan struct{})
					loaderAlgo.loadStarted = started
					loaderAlgo.loadRelease = release
				}
				var releaseOnce sync.Once
				unblock := func() { releaseOnce.Do(func() { close(release) }) }
				t.Cleanup(unblock)

				loaderDone := make(chan error, 1)
				go func() {
					_, _, err := c.Search(ctxSqlProc(context.Background()), "k", loaderAlgo, nil, vectorindex.RuntimeConfig{})
					loaderDone <- err
				}()
				<-started

				raw, ok := c.IndexMap.Load("k")
				require.True(t, ok)
				entry := raw.(*VectorIndexSearch)

				waiterCtx, cancel := context.WithCancel(context.Background())
				t.Cleanup(cancel)
				waiterDone := make(chan error, 1)
				go func() {
					waiterDone <- path.call(c, ctxSqlProc(waiterCtx), "k", &gatedLoadAlgo{}, vectorindex.RuntimeConfig{})
				}()

				require.Eventually(t, func() bool {
					return entry.loadWaiters.Load() == 1
				}, 2*time.Second, time.Millisecond)

				cancel()
				select {
				case err := <-waiterDone:
					require.ErrorIs(t, err, context.Canceled)
				case <-time.After(2 * time.Second):
					t.Fatal("waiter did not exit promptly after context cancellation")
				}
				require.Eventually(t, func() bool {
					return entry.loadWaiters.Load() == 0
				}, 2*time.Second, time.Millisecond)

				// Loader is unaffected and finishes cleanly.
				unblock()
				select {
				case err := <-loaderDone:
					require.NoError(t, err)
				case <-time.After(2 * time.Second):
					t.Fatal("loader did not finish after release")
				}

				// Entry is warm and serves subsequent callers.
				require.NoError(t, path.call(c, ctxSqlProc(context.Background()), "k", &gatedLoadAlgo{}, vectorindex.RuntimeConfig{}))
				require.Zero(t, loaderAlgo.destroys.Load())
				c.Remove("k")
				require.Equal(t, int32(1), loaderAlgo.destroys.Load())
			})
		}
	}
}

func TestAwaitReadyCancelPreservesDeadlineExceededAndEmitDone(t *testing.T) {
	c := NewVectorIndexCache()
	t.Cleanup(func() { c.Destroy() })

	loaderAlgo := &gatedLoadAlgo{
		loadStarted: make(chan struct{}),
		loadRelease: make(chan struct{}),
	}
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(loaderAlgo.loadRelease) }) }
	t.Cleanup(unblock)

	loaderDone := make(chan error, 1)
	go func() {
		_, _, err := c.Search(ctxSqlProc(context.Background()), "k", loaderAlgo, nil, vectorindex.RuntimeConfig{})
		loaderDone <- err
	}()
	<-loaderAlgo.loadStarted

	// 1. DeadlineExceeded preserved verbatim.
	dlCtx, dlCancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	t.Cleanup(dlCancel)
	err := c.SearchInto(ctxSqlProc(dlCtx), "k", &gatedLoadAlgo{}, nil, vectorindex.RuntimeConfig{}, &vectorindex.SearchOutput{})
	require.ErrorIs(t, err, context.DeadlineExceeded)

	// 2. Stream EmitDone unblocks awaitReady even while parent sqlproc ctx is still alive.
	emitDone := make(chan struct{})
	streamWaiterDone := make(chan error, 1)
	go func() {
		_, _, serr := c.Search(ctxSqlProc(context.Background()), "k", &gatedLoadAlgo{}, nil, vectorindex.RuntimeConfig{
			EmitDone: emitDone,
		})
		streamWaiterDone <- serr
	}()
	raw, ok := c.IndexMap.Load("k")
	require.True(t, ok)
	entry := raw.(*VectorIndexSearch)
	require.Eventually(t, func() bool {
		return entry.loadWaiters.Load() == 1
	}, 2*time.Second, time.Millisecond)

	close(emitDone)
	select {
	case serr := <-streamWaiterDone:
		require.ErrorIs(t, serr, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("streaming waiter did not exit promptly when EmitDone closed")
	}
	require.Eventually(t, func() bool {
		return entry.loadWaiters.Load() == 0
	}, 2*time.Second, time.Millisecond)

	unblock()
	require.NoError(t, <-loaderDone)
}

func TestAcquireReadLockNoABBADeadlockWithEvictIdleEntry(t *testing.T) {
	c := NewVectorIndexCache()
	t.Cleanup(func() { c.Destroy() })

	// Seed a loaded entry.
	initial := &gatedLoadAlgo{}
	_, _, err := c.Search(ctxSqlProc(context.Background()), "k", initial, nil, vectorindex.RuntimeConfig{})
	require.NoError(t, err)

	// Pause evictIdleEntry right after tryClaimIdle (holding Mutex.Lock, before ttlMu.Lock).
	claimEntered := make(chan struct{})
	claimRelease := make(chan struct{})
	var claimOnce sync.Once
	var releaseOnce sync.Once
	unblockClaim := func() { releaseOnce.Do(func() { close(claimRelease) }) }
	t.Cleanup(unblockClaim)

	prevHook := afterIdleClaim
	afterIdleClaim = func(key string) {
		if key == "k" {
			claimOnce.Do(func() {
				close(claimEntered)
				<-claimRelease
			})
		}
	}
	t.Cleanup(func() { afterIdleClaim = prevHook })

	evictDone := make(chan bool, 1)
	go func() {
		evictDone <- c.RemoveIdle("k", timestamp.Timestamp{}, ReasonGenerationChanged)
	}()
	<-claimEntered

	// While evictIdleEntry holds Mutex.Lock and waits to take ttlMu in beginEviction:
	// (a) A cancelled reader must return ctx.Err() promptly instead of hanging or deadlocking.
	cancelCtx, cancel := context.WithCancel(context.Background())
	cancelledDone := make(chan error, 1)
	go func() {
		cancelledDone <- c.SearchInto(ctxSqlProc(cancelCtx), "k", &gatedLoadAlgo{}, nil, vectorindex.RuntimeConfig{}, &vectorindex.SearchOutput{})
	}()
	time.Sleep(10 * time.Millisecond)
	cancel()
	select {
	case err := <-cancelledDone:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("reader did not cancel while evictIdleEntry held write lock")
	}

	// (b) Live readers racing with evictIdleEntry must not AB-BA deadlock and must retry cleanly.
	liveDone := make(chan error, 2)
	go func() {
		_, _, serr := c.Search(ctxSqlProc(context.Background()), "k", &gatedLoadAlgo{}, nil, vectorindex.RuntimeConfig{})
		liveDone <- serr
	}()
	go func() {
		liveDone <- c.SearchInto(ctxSqlProc(context.Background()), "k", &gatedLoadAlgo{}, nil, vectorindex.RuntimeConfig{}, &vectorindex.SearchOutput{})
	}()
	time.Sleep(10 * time.Millisecond)

	unblockClaim()
	select {
	case evicted := <-evictDone:
		require.True(t, evicted)
	case <-time.After(5 * time.Second):
		t.Fatal("evictIdleEntry deadlocked against concurrent readers")
	}
	for i := 0; i < 2; i++ {
		select {
		case err := <-liveDone:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("live reader did not finish after eviction")
		}
	}

	// High-concurrency stress: interleave Search/SearchInto with RemoveIdle without deadlock.
	afterIdleClaim = nil
	var wg sync.WaitGroup
	stop := make(chan struct{})
	errCh := make(chan error, 1)
	recordErr := func(err error) {
		select {
		case errCh <- err:
		default:
		}
	}
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if id%2 == 0 {
					if _, _, serr := c.Search(ctxSqlProc(context.Background()), "stress", &gatedLoadAlgo{}, nil, vectorindex.RuntimeConfig{}); serr != nil {
						recordErr(serr)
						return
					}
				} else {
					if serr := c.SearchInto(ctxSqlProc(context.Background()), "stress", &gatedLoadAlgo{}, nil, vectorindex.RuntimeConfig{}, &vectorindex.SearchOutput{}); serr != nil {
						recordErr(serr)
						return
					}
				}
			}
		}(i)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				c.RemoveIdle("stress", timestamp.Timestamp{}, ReasonGenerationChanged)
			}
		}
	}()
	time.Sleep(100 * time.Millisecond)
	close(stop)
	stressDone := make(chan struct{})
	go func() {
		wg.Wait()
		close(stressDone)
	}()
	select {
	case <-stressDone:
	case <-time.After(5 * time.Second):
		t.Fatal("stress loop deadlocked between Search/SearchInto and RemoveIdle")
	}
	select {
	case err := <-errCh:
		require.NoError(t, err)
	default:
	}
}

func TestAcquireReadLockCancelBehindDirectDestroy(t *testing.T) {
	algo := &gatedLoadAlgo{
		destroyStarted: make(chan struct{}),
		destroyRelease: make(chan struct{}),
	}
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(algo.destroyRelease) }) }
	t.Cleanup(unblock)

	s := newVectorIndexSearch(algo)
	require.NoError(t, s.Load(nil))

	destroyDone := make(chan struct{})
	go func() {
		defer close(destroyDone)
		s.Destroy()
	}()
	<-algo.destroyStarted

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	searchDone := make(chan error, 1)
	go func() {
		searchDone <- s.SearchInto(ctxSqlProc(ctx), nil, vectorindex.RuntimeConfig{}, &vectorindex.SearchOutput{})
	}()

	time.Sleep(10 * time.Millisecond)
	cancel()
	select {
	case err := <-searchDone:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("reader blocked behind Destroy did not cancel promptly")
	}

	unblock()
	<-destroyDone
	require.Equal(t, int32(STATUS_DESTROYED), s.Status.Load())
}

func TestAwaitDestroyedHonorsEmitDone(t *testing.T) {
	c := NewVectorIndexCache()
	t.Cleanup(func() { c.Destroy() })

	preloadStarted := make(chan struct{})
	preloadRelease := make(chan struct{})
	destroyStarted := make(chan struct{})
	destroyRelease := make(chan struct{})
	var pOnce, dOnce sync.Once
	t.Cleanup(func() {
		pOnce.Do(func() { close(preloadRelease) })
		dOnce.Do(func() { close(destroyRelease) })
	})

	algo := &gatedLoadAlgo{
		preloadStarted: preloadStarted,
		preloadRelease: preloadRelease,
		destroyStarted: destroyStarted,
		destroyRelease: destroyRelease,
	}

	emitDone := make(chan struct{})
	searchDone := make(chan error, 1)
	go func() {
		_, _, err := c.Search(ctxSqlProc(context.Background()), "k_await_destroyed", algo, nil, vectorindex.RuntimeConfig{
			EmitDone: emitDone,
		})
		searchDone <- err
	}()
	<-preloadStarted

	evictDone := make(chan int64, 1)
	go func() {
		evictDone <- c.EvictKey(context.Background(), "k_await_destroyed")
	}()
	require.Eventually(t, func() bool {
		return c.CountKey("k_await_destroyed") == 0
	}, 2*time.Second, time.Millisecond)

	pOnce.Do(func() { close(preloadRelease) })
	<-destroyStarted

	// Closing EmitDone (simulating streaming reader.Close()/stopStream()) must unblock
	// loadNewEntry's awaitDestroyed even while the parent sqlproc context stays alive.
	close(emitDone)

	select {
	case err := <-searchDone:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("streaming Search blocked in awaitDestroyed ignored EmitDone")
	}

	dOnce.Do(func() { close(destroyRelease) })
	require.Equal(t, int64(1), <-evictDone)
}

func TestCachePanicRecoveryPublishesTerminalStateAndRecovers(t *testing.T) {
	t.Run("preload_panic_unblocks_waiters_and_clears_map", func(t *testing.T) {
		c := NewVectorIndexCache()
		t.Cleanup(func() { c.Destroy() })

		panicAlgo := &gatedLoadAlgo{
			preloadStarted: make(chan struct{}),
			preloadRelease: make(chan struct{}),
			panicPreload:   true,
		}
		var releaseOnce sync.Once
		unblock := func() { releaseOnce.Do(func() { close(panicAlgo.preloadRelease) }) }
		t.Cleanup(unblock)

		loaderPanic := make(chan any, 1)
		go func() {
			defer func() { loaderPanic <- recover() }()
			_, _, _ = c.Search(ctxSqlProc(context.Background()), "k", panicAlgo, nil, vectorindex.RuntimeConfig{})
		}()
		<-panicAlgo.preloadStarted

		raw, ok := c.IndexMap.Load("k")
		require.True(t, ok)
		entry := raw.(*VectorIndexSearch)

		waiterDone := make(chan error, 1)
		go func() {
			waiterDone <- c.SearchInto(ctxSqlProc(context.Background()), "k", &gatedLoadAlgo{}, nil, vectorindex.RuntimeConfig{}, &vectorindex.SearchOutput{})
		}()
		require.Eventually(t, func() bool {
			return entry.loadWaiters.Load() == 1
		}, 2*time.Second, time.Millisecond)

		unblock()
		select {
		case p := <-loaderPanic:
			require.Equal(t, "synthetic preload panic", p)
			require.Equal(t, int32(1), panicAlgo.destroys.Load())
		case <-time.After(2 * time.Second):
			t.Fatal("loader did not return after preload panic")
		}
		select {
		case <-waiterDone:
			// Waiter either saw the error or retried and loaded cleanly.
		case <-time.After(2 * time.Second):
			t.Fatal("waiter hung after preload panic")
		}

		// Subsequent search succeeds cleanly.
		_, _, err := c.Search(ctxSqlProc(context.Background()), "k", &gatedLoadAlgo{}, nil, vectorindex.RuntimeConfig{})
		require.NoError(t, err)
	})

	t.Run("load_panic_SearchInto_unblocks_waiters_and_clears_map", func(t *testing.T) {
		c := NewVectorIndexCache()
		t.Cleanup(func() { c.Destroy() })

		panicAlgo := &gatedLoadAlgo{
			loadStarted: make(chan struct{}),
			loadRelease: make(chan struct{}),
			panicLoad:   true,
		}
		var releaseOnce sync.Once
		unblock := func() { releaseOnce.Do(func() { close(panicAlgo.loadRelease) }) }
		t.Cleanup(unblock)

		loaderPanic := make(chan any, 1)
		go func() {
			defer func() { loaderPanic <- recover() }()
			_ = c.SearchInto(ctxSqlProc(context.Background()), "k", panicAlgo, nil, vectorindex.RuntimeConfig{}, &vectorindex.SearchOutput{})
		}()
		<-panicAlgo.loadStarted

		raw, ok := c.IndexMap.Load("k")
		require.True(t, ok)
		entry := raw.(*VectorIndexSearch)

		waiterDone := make(chan error, 1)
		go func() {
			_, _, err := c.Search(ctxSqlProc(context.Background()), "k", &gatedLoadAlgo{}, nil, vectorindex.RuntimeConfig{})
			waiterDone <- err
		}()
		require.Eventually(t, func() bool {
			return entry.loadWaiters.Load() == 1
		}, 2*time.Second, time.Millisecond)

		unblock()
		select {
		case p := <-loaderPanic:
			require.Equal(t, "synthetic load panic", p)
			require.Equal(t, int32(1), panicAlgo.destroys.Load())
		case <-time.After(2 * time.Second):
			t.Fatal("loader did not return after load panic")
		}
		select {
		case <-waiterDone:
		case <-time.After(2 * time.Second):
			t.Fatal("waiter hung after load panic")
		}

		// Subsequent SearchInto recovers cleanly.
		require.NoError(t, c.SearchInto(ctxSqlProc(context.Background()), "k", &gatedLoadAlgo{}, nil, vectorindex.RuntimeConfig{}, &vectorindex.SearchOutput{}))
	})

	t.Run("makeRoom_SetReservedAhead_panic_releases_inflight_and_unblocks_waiters", func(t *testing.T) {
		c := NewVectorIndexCache()
		t.Cleanup(func() { c.Destroy() })
		// Set a non-zero sys cap so makeRoom reaches g.reserve() and SetReservedAhead().
		c.gov().sysLimit.mu.Lock()
		c.gov().sysLimit.value = caps{host: 1024 * 1024}
		c.gov().sysLimit.fetched = time.Now()
		c.gov().sysLimit.mu.Unlock()

		panicAlgo := &gatedLoadAlgo{
			preloadStarted: make(chan struct{}),
			preloadRelease: make(chan struct{}),
			hostBytes:      1024,
			panicReserved:  true,
		}
		var releaseOnce sync.Once
		unblock := func() { releaseOnce.Do(func() { close(panicAlgo.preloadRelease) }) }
		t.Cleanup(unblock)

		loaderPanic := make(chan any, 1)
		go func() {
			defer func() { loaderPanic <- recover() }()
			_, _, _ = c.Search(ctxSqlProc(context.Background()), "k", panicAlgo, nil, vectorindex.RuntimeConfig{})
		}()
		<-panicAlgo.preloadStarted

		raw, ok := c.IndexMap.Load("k")
		require.True(t, ok)
		entry := raw.(*VectorIndexSearch)

		waiterDone := make(chan error, 1)
		go func() {
			waiterDone <- c.SearchInto(ctxSqlProc(context.Background()), "k", &gatedLoadAlgo{hostBytes: 1024}, nil, vectorindex.RuntimeConfig{}, &vectorindex.SearchOutput{})
		}()
		require.Eventually(t, func() bool {
			return entry.loadWaiters.Load() == 1
		}, 2*time.Second, time.Millisecond)

		unblock()
		select {
		case p := <-loaderPanic:
			require.Equal(t, "synthetic set reserved ahead panic", p)
			require.Equal(t, int32(1), panicAlgo.destroys.Load())
		case <-time.After(2 * time.Second):
			t.Fatal("loader did not return after makeRoom panic")
		}
		select {
		case err := <-waiterDone:
			require.NoError(t, err, "waiter should retry cleanly after failed loader discards panicked entry")
		case <-time.After(2 * time.Second):
			t.Fatal("waiter hung after makeRoom panic")
		}

		// Governor inflight map must be completely empty (no leaked reservation).
		inflightCount := 0
		c.gov().inflight.Range(func(_, _ any) bool {
			inflightCount++
			return true
		})
		require.Zero(t, inflightCount, "governor inflight reservation leaked on makeRoom panic")
	})

	t.Run("invalidation_and_destroy_panics_complete_teardown_and_signals", func(t *testing.T) {
		c := NewVectorIndexCache()
		t.Cleanup(func() { c.Destroy() })

		// 1. Algo.Destroy panic during RemoveIdle still publishes STATUS_DESTROYED,
		//    unlocks Mutex, closes destroyed/ready, and clears evictInFlight.
		algo := &gatedLoadAlgo{panicDestroy: true}
		_, _, err := c.Search(ctxSqlProc(context.Background()), "k", algo, nil, vectorindex.RuntimeConfig{})
		require.NoError(t, err)
		raw, ok := c.IndexMap.Load("k")
		require.True(t, ok)
		entry := raw.(*VectorIndexSearch)

		require.PanicsWithValue(t, "synthetic destroy panic", func() {
			c.RemoveIdle("k", timestamp.Timestamp{}, ReasonGenerationChanged)
		})
		require.Equal(t, int32(STATUS_DESTROYED), entry.Status.Load())
		require.NoError(t, entry.awaitDestroyed(context.Background()))
		require.Zero(t, c.CountKey("k"))
		require.False(t, c.hasInFlightEviction("k"))
		require.Equal(t, int32(1), algo.destroys.Load())
		// Mutex must be unlocked after destroyClaimed unwinds.
		require.True(t, entry.Mutex.TryLock())
		entry.Mutex.Unlock()

		// 2. Even if invalidation panics, both eviction paths must destroy the
		// algorithm exactly once before publishing completion.
		for _, idle := range []bool{true, false} {
			algoInv := &gatedLoadAlgo{panicInvalidate: true}
			_, _, err = c.Search(ctxSqlProc(context.Background()), "k_inv", algoInv, nil, vectorindex.RuntimeConfig{})
			require.NoError(t, err)
			rawInv, ok := c.IndexMap.Load("k_inv")
			require.True(t, ok)
			entryInv := rawInv.(*VectorIndexSearch)

			require.PanicsWithValue(t, "synthetic invalidation panic", func() {
				if idle {
					c.RemoveIdle("k_inv", timestamp.Timestamp{}, ReasonGenerationChanged)
				} else {
					c.RemoveWithReason("k_inv", ReasonGenerationChanged)
				}
			})
			require.Equal(t, int32(1), algoInv.destroys.Load(), "idle=%t", idle)
			require.Equal(t, int32(STATUS_DESTROYED), entryInv.Status.Load())
			require.NoError(t, entryInv.awaitDestroyed(context.Background()))
			require.Zero(t, c.CountKey("k_inv"))
			require.False(t, c.hasInFlightEviction("k_inv"))
			require.True(t, entryInv.Mutex.TryLock())
			entryInv.Mutex.Unlock()
		}

		// 3. EvictKey on a panicking Destroy still completes teardown signals and clears evictInFlight.
		algo2 := &gatedLoadAlgo{panicDestroy: true}
		_, _, err = c.Search(ctxSqlProc(context.Background()), "k2", algo2, nil, vectorindex.RuntimeConfig{})
		require.NoError(t, err)
		require.PanicsWithValue(t, "synthetic destroy panic", func() {
			c.EvictKey(context.Background(), "k2")
		})
		require.Zero(t, c.CountKey("k2"))
		require.False(t, c.hasInFlightEviction("k2"))
	})
}

func TestCheckStaleTransientErrorsDoNotTriggerReloadStorm(t *testing.T) {
	c := NewVectorIndexCache()
	t.Cleanup(func() { c.Destroy() })

	const n = 5
	algos := make([]*gatedLoadAlgo, n)
	for i := range n {
		algos[i] = &gatedLoadAlgo{
			staleResult: false,
			staleErr:    errors.New("transient rpc timeout"),
		}
		_, _, err := c.Search(ctxSqlProc(context.Background()), fmt.Sprintf("k%d", i), algos[i], nil, vectorindex.RuntimeConfig{})
		require.NoError(t, err)
	}

	// Transient errors returning (false, err) must keep every entry cached (zero evictions,
	// zero Destroy calls, zero reloads).
	c.checkStale()
	c.HouseKeeping()
	require.Equal(t, int64(n), c.CountKey(""))
	for i := range n {
		require.Zero(t, algos[i].destroys.Load(), "entry %d must not be evicted on transient IsStale error", i)
		require.Equal(t, int32(1), algos[i].loads.Load())
	}

	// Permanent drop (true, err) on k0 and generation change (true, nil) on k1 evict only those two.
	algos[0].staleResult = true
	algos[0].staleErr = errors.New("table dropped")
	algos[1].staleResult = true
	algos[1].staleErr = nil
	c.checkStale()
	c.HouseKeeping()

	require.Equal(t, int64(n-2), c.CountKey(""))
	require.Equal(t, int32(1), algos[0].destroys.Load())
	require.Equal(t, int32(1), algos[1].destroys.Load())
	for i := 2; i < n; i++ {
		require.Zero(t, algos[i].destroys.Load())
	}
}

func TestCacheSearchIntoClearsOutputAndPreservesCapacityOnError(t *testing.T) {
	makeDirtyOut := func() (*vectorindex.SearchOutput, *vectorindex.ColumnBuffer) {
		incCol := &vectorindex.ColumnBuffer{
			Type:  types.T_int64,
			Data:  make([]byte, 8, 64),
			Nulls: make([]bool, 1, 8),
			N:     1,
		}
		incSlice := make([]*vectorindex.ColumnBuffer, 1, 2)
		incSlice[0] = incCol
		dists := make([]float32, 1, 16)
		dists[0] = 9.5
		return &vectorindex.SearchOutput{
			Keys:    &vectorindex.ColumnBuffer{Type: types.T_int64, Data: make([]byte, 8, 64), Nulls: make([]bool, 1, 8), N: 1},
			Dists:   dists,
			Include: incSlice,
		}, incCol
	}
	assertClearedWithCap := func(t *testing.T, out *vectorindex.SearchOutput, incCol *vectorindex.ColumnBuffer) {
		t.Helper()
		require.Zero(t, out.Keys.N)
		require.Empty(t, out.Keys.Data)
		require.Equal(t, 64, cap(out.Keys.Data))
		require.Empty(t, out.Keys.Nulls)
		require.Equal(t, 8, cap(out.Keys.Nulls))
		require.Empty(t, out.Dists)
		require.Equal(t, 16, cap(out.Dists))
		require.Empty(t, out.Include)
		require.Equal(t, 2, cap(out.Include))
		require.Zero(t, incCol.N)
		require.Empty(t, incCol.Data)
		require.Equal(t, 64, cap(incCol.Data))
		require.Empty(t, incCol.Nulls)
		require.Equal(t, 8, cap(incCol.Nulls))
	}

	t.Run("pre_cancelled_ctx_and_emit_done", func(t *testing.T) {
		c := NewVectorIndexCache()
		t.Cleanup(func() { c.Destroy() })

		dlCtx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
		defer cancel()
		out, inc := makeDirtyOut()
		err := c.SearchInto(ctxSqlProc(dlCtx), "k_dl", &gatedLoadAlgo{}, nil, vectorindex.RuntimeConfig{}, out)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		assertClearedWithCap(t, out, inc)

		closed := make(chan struct{})
		close(closed)
		out, inc = makeDirtyOut()
		err = c.SearchInto(ctxSqlProc(context.Background()), "k_done", &gatedLoadAlgo{}, nil, vectorindex.RuntimeConfig{EmitDone: closed}, out)
		require.ErrorIs(t, err, context.Canceled)
		assertClearedWithCap(t, out, inc)
	})

	t.Run("preload_and_load_errors", func(t *testing.T) {
		c := NewVectorIndexCache()
		t.Cleanup(func() { c.Destroy() })

		preloadErr := errors.New("synthetic preload failure")
		out, inc := makeDirtyOut()
		err := c.SearchInto(ctxSqlProc(context.Background()), "k_preload", &gatedLoadAlgo{preloadErr: preloadErr}, nil, vectorindex.RuntimeConfig{}, out)
		require.ErrorIs(t, err, preloadErr)
		assertClearedWithCap(t, out, inc)

		loadErr := errors.New("synthetic load failure")
		out, inc = makeDirtyOut()
		err = c.SearchInto(ctxSqlProc(context.Background()), "k_load", &gatedLoadAlgo{loadErr: loadErr}, nil, vectorindex.RuntimeConfig{}, out)
		require.ErrorIs(t, err, loadErr)
		assertClearedWithCap(t, out, inc)
	})

	t.Run("algo_search_into_partial_write_error_and_direct_entry_error", func(t *testing.T) {
		c := NewVectorIndexCache()
		t.Cleanup(func() { c.Destroy() })

		searchErr := errors.New("synthetic algo searchInto failure")
		out, inc := makeDirtyOut()
		err := c.SearchInto(ctxSqlProc(context.Background()), "k_algo", &gatedLoadAlgo{
			searchIntoDirty: true,
			searchIntoErr:   searchErr,
		}, nil, vectorindex.RuntimeConfig{}, out)
		require.ErrorIs(t, err, searchErr)
		assertClearedWithCap(t, out, inc)

		// Direct VectorIndexSearch.SearchInto and Search error exits.
		entry := newVectorIndexSearch(&gatedLoadAlgo{
			searchIntoDirty: true,
			searchIntoErr:   searchErr,
			searchErr:       searchErr,
		})
		require.NoError(t, entry.Load(nil))
		t.Cleanup(func() { entry.Destroy() })

		out, inc = makeDirtyOut()
		err = entry.SearchInto(ctxSqlProc(context.Background()), nil, vectorindex.RuntimeConfig{}, out)
		require.ErrorIs(t, err, searchErr)
		assertClearedWithCap(t, out, inc)

		dlCtx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
		defer cancel()
		out, inc = makeDirtyOut()
		err = entry.SearchInto(ctxSqlProc(dlCtx), nil, vectorindex.RuntimeConfig{}, out)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		assertClearedWithCap(t, out, inc)

		keys, dists, err := entry.Search(ctxSqlProc(context.Background()), nil, nil, vectorindex.RuntimeConfig{})
		require.ErrorIs(t, err, searchErr)
		require.Nil(t, keys)
		require.Nil(t, dists)
	})
}
