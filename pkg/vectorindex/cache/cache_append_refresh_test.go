// Copyright 2027 Matrix Origin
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

	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
	"github.com/stretchr/testify/require"
)

// appendStore is an index whose content is the newest append. A loaded generation has the
// newest one that its loader could see.
type appendStore struct {
	commits  atomic.Int64
	loads    atomic.Int64
	destroys atomic.Int64
	live     atomic.Int64 // loaded and not destroyed
	// hold blocks the searches that find it, after they signal entered.
	hold    chan struct{}
	entered chan struct{}
	// size is what a generation needs in memory, measured before its load.
	size int64
	// deviceSize is the same for GPU memory.
	deviceSize int64
	// onLoad runs in each load, and its error is the result of the load.
	onLoad func() error
	// empty makes the loaded generations empty.
	empty atomic.Bool
	// onDestroy runs before a loaded generation is destroyed.
	onDestroy func(got int64)
}

type appendSearch struct {
	MockSearch
	store *appendStore
	got   int64
	live  bool
}

func (*appendSearch) RefreshesAfterAppend() {}

func (s *appendSearch) GetIndexSize() (int64, int64) { return s.store.size, s.store.deviceSize }

func (s *appendSearch) Load(proc *sqlexec.SqlProcess) error {
	s.store.loads.Add(1)
	if s.store.onLoad != nil {
		if err := s.store.onLoad(); err != nil {
			return err
		}
	}
	s.store.live.Add(1)
	s.live = true
	snapshot, _ := proc.ReadSnapshotTS()
	s.got = min(s.store.commits.Load(), snapshot.PhysicalTime)
	return nil
}

func (s *appendSearch) Search(_ *sqlexec.SqlProcess, query any, _ vectorindex.RuntimeConfig) (any, []float64, error) {
	if query == "hold" {
		close(s.store.entered)
		<-s.store.hold
	}
	return s.got, nil, nil
}

func (s *appendSearch) SearchInto(_ *sqlexec.SqlProcess, _ any, _ vectorindex.RuntimeConfig, out *vectorindex.SearchOutput) error {
	out.Dists = append(out.Dists[:0], float32(s.got))
	return nil
}

func (s *appendSearch) EmptyGeneration() bool { return s.store.empty.Load() }

func (s *appendSearch) Destroy() {
	s.store.destroys.Add(1)
	if s.live {
		if s.store.onDestroy != nil {
			s.store.onDestroy(s.got)
		}
		s.live = false
		s.store.live.Add(-1)
	}
}

func at(ts int64) timestamp.Timestamp { return timestamp.Timestamp{PhysicalTime: ts} }

func procAt(ts int64) *sqlexec.SqlProcess { return procWith(context.Background(), ts) }

func procWith(ctx context.Context, ts int64) *sqlexec.SqlProcess {
	return sqlexec.NewSqlProcessWithContext(sqlexec.NewSqlContext(ctx, "gov-test-cn",
		refillSnapshotTxn{snapshot: at(ts)}, 0, nil))
}

const appendTestTimeout = 10 * time.Second

// receive returns the next value of ch, or the zero value if ch is closed, and fails the test
// if that takes too long.
func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(appendTestTimeout):
		require.FailNow(t, "timeout")
		panic("unreachable")
	}
}

type searchResult struct {
	value int64
	err   error
}

type appendFixture struct {
	t     *testing.T
	c     *VectorIndexCache
	store *appendStore
	// release ends the held search.
	release func()
}

const appendKey = "ft2-storage"

func newAppendFixture(t *testing.T) *appendFixture {
	f := &appendFixture{t: t, c: NewVectorIndexCache(), store: &appendStore{
		hold: make(chan struct{}), entered: make(chan struct{}),
	}}
	f.release = sync.OnceFunc(func() { close(f.store.hold) })
	stubSysLimit(t, f.c, caps{})
	t.Cleanup(f.c.Destroy)
	return f
}

func (f *appendFixture) trySearch(ctx context.Context, snapshot int64) (int64, error) {
	keys, _, err := f.c.Search(procWith(ctx, snapshot), appendKey, &appendSearch{store: f.store}, nil, vectorindex.RuntimeConfig{})
	if err != nil {
		return 0, err
	}
	return keys.(int64), nil
}

// start runs search in a goroutine. The end of the test cancels it, lets a held search go on,
// and waits for it, also if the test failed.
func (f *appendFixture) start(ctx context.Context, search func(context.Context) (int64, error)) <-chan searchResult {
	ctx, cancel := context.WithCancel(ctx)
	got, ended := make(chan searchResult, 1), make(chan struct{})
	f.t.Cleanup(func() {
		cancel()
		f.release()
		select {
		case <-ended:
		case <-time.After(appendTestTimeout):
			f.t.Error("a search did not end")
		}
	})
	go func() {
		defer close(ended)
		value, err := search(ctx)
		got <- searchResult{value, err}
	}()
	return got
}

// startSearch starts a search of a transaction with the snapshot.
func (f *appendFixture) startSearch(ctx context.Context, snapshot int64) <-chan searchResult {
	return f.start(ctx, func(ctx context.Context) (int64, error) { return f.trySearch(ctx, snapshot) })
}

// result returns what a started search found.
func (f *appendFixture) result(got <-chan searchResult) int64 {
	f.t.Helper()
	r := receive(f.t, got)
	require.NoError(f.t, r.err)
	return r.value
}

// search returns what a transaction with the snapshot finds.
func (f *appendFixture) search(snapshot int64) int64 {
	f.t.Helper()
	return f.result(f.startSearch(context.Background(), snapshot))
}

func (f *appendFixture) searchInto(snapshot int64) int64 {
	f.t.Helper()
	return f.result(f.start(context.Background(), func(ctx context.Context) (int64, error) {
		var out vectorindex.SearchOutput
		if err := f.c.SearchInto(procWith(ctx, snapshot), appendKey, &appendSearch{store: f.store}, nil, vectorindex.RuntimeConfig{}, &out); err != nil {
			return 0, err
		}
		return int64(out.Dists[0]), nil
	}))
}

// startEvict evicts the entry in a goroutine, which waits for the searches on it.
func (f *appendFixture) startEvict(entry *VectorIndexSearch) {
	f.start(context.Background(), func(context.Context) (int64, error) {
		f.c.evictEntry(appendKey, entry, "ddl")
		return 0, nil
	})
}

// reservations returns the number of loads that the governor still counts.
func (f *appendFixture) reservations() (n int) {
	f.c.gov().inflight.Range(func(_, _ any) bool { n++; return true })
	return n
}

func (f *appendFixture) commit(ts int64) bool {
	f.store.commits.Store(ts)
	return f.c.RemoveIdle(appendKey, at(ts), "cdc")
}

// served makes the current entry old enough to be replaced.
func (f *appendFixture) served() {
	entryOf(f.t, f.c, appendKey).LastUpdate.Store(time.Now().Add(-time.Hour).UnixMicro())
}

// startHeld starts a search that runs until the returned function is called, which
// returns its result.
func (f *appendFixture) startHeld(snapshot int64) func() int64 {
	f.t.Helper()
	got := f.start(context.Background(), func(ctx context.Context) (int64, error) {
		keys, _, err := f.c.Search(procWith(ctx, snapshot), appendKey, &appendSearch{store: f.store}, "hold", vectorindex.RuntimeConfig{})
		if err != nil {
			return 0, err
		}
		return keys.(int64), nil
	})
	receive(f.t, f.store.entered)
	return func() int64 {
		f.release()
		return f.result(got)
	}
}

// A search that runs during the commit must not hide the append from later searches
// (#37329), and keeps its own generation until it ends.
func TestAppendDuringSearchIsVisibleToTheNextSearch(t *testing.T) {
	f := newAppendFixture(t)
	f.store.commits.Store(1)
	require.EqualValues(t, 1, f.search(1))
	finish := f.startHeld(1)
	require.False(t, f.commit(2), "a busy entry is not evicted")
	f.served()

	// The first search still runs, so this also shows that the next one does not wait.
	require.EqualValues(t, 2, f.search(2))
	require.EqualValues(t, 2, f.search(2))
	require.EqualValues(t, 2, f.store.loads.Load())
	require.Zero(t, f.store.destroys.Load(), "the old generation is in use")

	require.EqualValues(t, 1, finish())
	require.Eventually(t, func() bool { return f.store.destroys.Load() == 1 }, 10*time.Second, time.Millisecond)
	require.EqualValues(t, 2, f.search(2))
	require.EqualValues(t, 2, f.store.loads.Load())
}

func TestAppendDuringSearchIsVisibleToSearchInto(t *testing.T) {
	f := newAppendFixture(t)
	f.store.commits.Store(1)
	searchInto := f.searchInto
	require.EqualValues(t, 1, searchInto(1))
	finish := f.startHeld(1)
	require.False(t, f.commit(2))
	f.served()
	require.EqualValues(t, 2, searchInto(2))
	require.EqualValues(t, 1, finish())

	// The loader of SearchInto is checked as well.
	require.True(t, f.commit(3))
	require.EqualValues(t, 2, searchInto(2))
	f.served()
	require.EqualValues(t, 3, searchInto(3))
}

// An old transaction can load the previous generation after the append evicted it. That
// entry must not stay, and the old transaction must not replace it again and again.
func TestOldSnapshotLoaderDoesNotHideAnAppend(t *testing.T) {
	f := newAppendFixture(t)
	f.store.commits.Store(1)
	require.EqualValues(t, 1, f.search(1))
	require.True(t, f.commit(3), "an idle entry is evicted")

	for range 3 {
		require.EqualValues(t, 1, f.search(1))
		f.served()
	}
	require.EqualValues(t, 2, f.store.loads.Load())
	require.EqualValues(t, 3, f.search(3))
	require.EqualValues(t, 3, f.store.loads.Load())
	// The new generation is shared and stays.
	require.EqualValues(t, 3, f.search(1))
	require.EqualValues(t, 3, f.search(4))
	require.EqualValues(t, 3, f.store.loads.Load())
}

// The entry can be loaded between the commit and RemoveIdle. It has the append already.
func TestAppendKeepsAnEntryThatHasIt(t *testing.T) {
	f := newAppendFixture(t)
	f.store.commits.Store(2)
	require.EqualValues(t, 2, f.search(2))
	require.False(t, f.commit(2))
	f.served()
	require.EqualValues(t, 2, f.search(3))
	require.EqualValues(t, 1, f.store.loads.Load())
}

// Frequent appends must not make searches load the index all the time.
func TestAppendRefreshIsLimitedByTheLoadTime(t *testing.T) {
	f := newAppendFixture(t)
	f.store.commits.Store(1)
	require.EqualValues(t, 1, f.search(1))
	finish := f.startHeld(1)
	require.False(t, f.commit(2))
	entry := entryOf(t, f.c, appendKey)
	require.Positive(t, entry.loadTime.Load())
	entry.loadTime.Store(int64(time.Minute))
	entry.LastUpdate.Store(time.Now().Add(-9 * time.Minute).UnixMicro())
	require.EqualValues(t, 1, f.search(2))
	entry.LastUpdate.Store(time.Now().Add(-11 * time.Minute).UnixMicro())
	require.EqualValues(t, 2, f.search(2))
	require.EqualValues(t, 1, finish())
}

// A snapshot generation is complete for its timestamp, whatever is appended later.
func TestAppendDoesNotOutdateSnapshotGenerations(t *testing.T) {
	f := newAppendFixture(t)
	key := SnapshotKey(appendKey, at(1))
	f.c.appendedAt[appendBucket(key)].Store(&timestamp.Timestamp{PhysicalTime: 5})
	_, _, err := f.c.Search(procAt(1), key, &appendSearch{store: f.store}, nil, vectorindex.RuntimeConfig{})
	require.NoError(t, err)
	require.Nil(t, entryOf(t, f.c, key).outdatedBy.Load())
}

// Searches and appends at the same time: a search that starts after an append returned
// finds it as soon as the entry may be replaced, and no loaded generation is left behind.
func TestConcurrentAppendsAndSearches(t *testing.T) {
	f := newAppendFixture(t)
	f.store.commits.Store(1)
	var clock atomic.Int64
	clock.Store(1)
	ctx, cancel := context.WithCancel(context.Background())
	workers := make(chan error, 8)
	running := cap(workers)
	// join stops the workers and returns their errors. It also runs if an assertion fails.
	join := sync.OnceValue(func() (err error) {
		cancel()
		timeout := time.After(appendTestTimeout)
		for ; running > 0; running-- {
			select {
			case werr := <-workers:
				err = errors.Join(err, werr)
			case <-timeout:
				return errors.Join(err, errors.New("a worker did not stop"))
			}
		}
		return err
	})
	t.Cleanup(func() { _ = join() })
	for range running {
		go func() {
			for ctx.Err() == nil {
				if _, err := f.trySearch(ctx, clock.Load()); err != nil && ctx.Err() == nil {
					workers <- err
					return
				}
			}
			workers <- nil
		}()
	}
	for ts := int64(2); ts <= 200; ts++ {
		f.commit(ts)
		clock.Store(ts)
	}
	var got int64
	var err error
	for deadline := time.Now().Add(appendTestTimeout); got != 200 && err == nil && time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		r := receive(t, f.startSearch(ctx, 200))
		got, err = r.value, r.err
	}
	require.NoError(t, join())
	require.NoError(t, err)
	require.EqualValues(t, 200, got)
	f.c.Destroy()
	require.Eventually(t, func() bool { return f.store.live.Load() == 0 }, appendTestTimeout, time.Millisecond)
}

// Another key of the bucket with a newer commit must not hide the commit of this key from a
// search between the two.
func TestBucketCollisionDoesNotHideAnAppend(t *testing.T) {
	for name, search := range map[string]func(*appendFixture, int64) int64{
		"Search":     func(f *appendFixture, ts int64) int64 { return f.search(ts) },
		"SearchInto": func(f *appendFixture, ts int64) int64 { return f.searchInto(ts) },
	} {
		t.Run(name, func(t *testing.T) {
			f := newAppendFixture(t)
			f.store.commits.Store(10)
			require.EqualValues(t, 10, search(f, 10))
			require.True(t, f.commit(20))
			raiseTS(&f.c.appendedAt[appendBucket(appendKey)], at(30)) // the other key

			require.EqualValues(t, 10, search(f, 10), "an old transaction loads the old generation")
			f.served()
			require.EqualValues(t, 10, search(f, 10))
			require.EqualValues(t, 2, f.store.loads.Load(), "the same snapshot does not load it again")
			require.EqualValues(t, 20, search(f, 20))
			f.served()
			require.EqualValues(t, 20, search(f, 25))
			f.served()
			require.EqualValues(t, 20, search(f, 30))
			loads := f.store.loads.Load()
			for range 3 {
				f.served()
				require.EqualValues(t, 20, search(f, 31))
			}
			require.Equal(t, loads, f.store.loads.Load(), "no more reloads after the newest commit")
		})
	}
}

// A search can see the first of two commits that a busy entry does not have.
func TestSearchBetweenTwoAppends(t *testing.T) {
	f := newAppendFixture(t)
	f.store.commits.Store(1)
	require.EqualValues(t, 1, f.search(1))
	finish := f.startHeld(1)
	require.False(t, f.commit(20))
	require.False(t, f.commit(30))
	f.served()
	require.EqualValues(t, 1, f.search(19))
	require.EqualValues(t, 25, f.search(25), "the store returns its snapshot, which is after commit 20")
	f.served()
	require.EqualValues(t, 30, f.search(30))
	require.EqualValues(t, 1, finish())
}

// Two generations must not exceed the limit together. The searches keep the old one, and do
// not fail, until it can be replaced.
func TestAppendRefreshStaysInTheMemoryLimit(t *testing.T) {
	f := newAppendFixture(t)
	f.store.size = 60
	stubSysLimit(t, f.c, hostCap(100))
	f.store.commits.Store(1)
	require.EqualValues(t, 1, f.search(1))
	finish := f.startHeld(1)
	require.False(t, f.commit(2))
	f.served()
	for range 3 {
		require.EqualValues(t, 1, f.search(2))
		entryOf(t, f.c, appendKey).refreshAt.Store(0)
	}
	require.EqualValues(t, 1, f.store.loads.Load())
	require.EqualValues(t, 1, finish())
	require.EqualValues(t, 2, f.search(2), "the entry is idle now")
	require.EqualValues(t, 1, f.store.live.Load())
}

// The size of the new generation counts, not the size of the old one.
func TestAppendRefreshMeasuresTheNewGeneration(t *testing.T) {
	for limit, want := range map[int64]int64{125: 1, 130: 2} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			f := newAppendFixture(t)
			f.store.size = 60
			stubSysLimit(t, f.c, hostCap(limit))
			f.store.commits.Store(1)
			require.EqualValues(t, 1, f.search(1))
			finish := f.startHeld(1)
			f.store.size = 70
			require.False(t, f.commit(2))
			f.served()
			require.Equal(t, want, f.search(2))
			require.Equal(t, want, f.store.loads.Load())
			require.EqualValues(t, 1, finish())
			require.EqualValues(t, 0, f.reservations())
		})
	}
}

// The old generation serves until the new one is loaded, and stays if the load fails.
func TestOldGenerationServesDuringTheRefresh(t *testing.T) {
	setup := func(t *testing.T) (f *appendFixture, finish func() int64, loading chan struct{}, result chan error) {
		f = newAppendFixture(t)
		f.store.commits.Store(1)
		require.EqualValues(t, 1, f.search(1))
		finish = f.startHeld(1)
		require.False(t, f.commit(2))
		f.served()
		loading, result = make(chan struct{}), make(chan error)
		f.store.onLoad = func() error {
			close(loading)
			select {
			case err := <-result:
				return err
			case <-time.After(appendTestTimeout):
				return errors.New("the test did not end the load")
			}
		}
		return f, finish, loading, result
	}
	send := func(t *testing.T, result chan error, err error) {
		t.Helper()
		select {
		case result <- err:
		case <-time.After(appendTestTimeout):
			require.FailNow(t, "timeout")
		}
	}
	t.Run("success", func(t *testing.T) {
		f, _, loading, result := setup(t)
		got := f.startSearch(context.Background(), 2)
		receive(t, loading)
		require.EqualValues(t, 1, f.search(2), "another search does not wait for the load")
		send(t, result, nil)
		require.EqualValues(t, 2, f.result(got))
		require.EqualValues(t, 2, f.search(2))
		require.EqualValues(t, 2, f.store.loads.Load())
	})
	t.Run("load error", func(t *testing.T) {
		f, _, loading, result := setup(t)
		got := f.startSearch(context.Background(), 2)
		receive(t, loading)
		send(t, result, errors.New("load failed"))
		require.EqualValues(t, 1, f.result(got), "the search uses the old generation")
		require.EqualValues(t, 1, f.search(2), "the next attempt is later")
		require.EqualValues(t, 2, f.store.loads.Load())
		f.store.onLoad = nil
		entryOf(t, f.c, appendKey).refreshAt.Store(0)
		require.EqualValues(t, 2, f.search(2))
	})
	t.Run("load error of an idle entry", func(t *testing.T) {
		f, finish, _, _ := setup(t)
		require.EqualValues(t, 1, finish())
		entry := entryOf(t, f.c, appendKey)
		f.store.onLoad = func() error { return errors.New("load failed") }
		for range 2 {
			entry.refreshAt.Store(0)
			require.EqualValues(t, 1, f.search(2))
			require.EqualValues(t, 1, f.searchInto(2))
			require.Same(t, entry, entryOf(t, f.c, appendKey))
		}
		require.EqualValues(t, 3, f.store.loads.Load())
		require.EqualValues(t, 1, f.store.live.Load())
	})
	t.Run("unknown memory size", func(t *testing.T) {
		f, finish, _, _ := setup(t)
		require.EqualValues(t, 1, finish())
		entry := entryOf(t, f.c, appendKey)
		f.store.deviceSize = 60
		g := f.c.gov()
		g.defaultLimitMu.Lock()
		g.defaultLimitDeviceErr, g.defaultLimitDeviceReady = errors.New("device probe failed"), true
		g.defaultLimitMu.Unlock()
		require.EqualValues(t, 1, f.search(2))
		require.Same(t, entry, entryOf(t, f.c, appendKey))
		require.EqualValues(t, 1, f.store.loads.Load())
	})
	t.Run("empty", func(t *testing.T) {
		f, finish, _, _ := setup(t)
		require.EqualValues(t, 1, finish())
		f.store.onLoad = nil
		f.store.empty.Store(true)
		require.EqualValues(t, 2, f.search(2), "the search loads the empty generation")
		require.False(t, isResident(f.c, appendKey))
	})
	t.Run("evicted meanwhile", func(t *testing.T) {
		f, _, loading, result := setup(t)
		f.store.size = 60
		var reserved atomic.Int64
		f.store.onDestroy = func(got int64) {
			if got == 2 {
				reserved.Store(int64(f.reservations()))
			}
		}
		got := f.startSearch(context.Background(), 2)
		receive(t, loading)
		old := entryOf(t, f.c, appendKey)
		f.startEvict(old)
		receive(t, old.evictingCh)
		f.store.onLoad = nil
		send(t, result, nil)
		require.EqualValues(t, 2, f.result(got), "the search loads the index again")
		require.EqualValues(t, 3, f.store.loads.Load())
		require.EqualValues(t, 2, f.store.live.Load(), "the one in use and the newest")
		require.EqualValues(t, 1, reserved.Load(), "the unused generation counts until it is destroyed")
		require.Zero(t, f.reservations())
	})
}

// An idle index is no reason to keep an old generation.
func TestAppendRefreshEvictsIdleEntries(t *testing.T) {
	f := newAppendFixture(t)
	f.store.size = 60
	stubSysLimit(t, f.c, hostCap(130))
	loadInto(t, f.c, procAt(1), "idle", 50, 0)
	f.store.commits.Store(1)
	require.EqualValues(t, 1, f.search(1))
	finish := f.startHeld(1)
	require.False(t, f.commit(2))
	f.served()
	require.EqualValues(t, 2, f.search(2))
	require.False(t, isResident(f.c, "idle"))
	require.EqualValues(t, 1, finish())
}

// An evicted entry counts until the last search on it ends, for every reason of the
// eviction.
func TestLoadWaitsForTheMemoryOfAnEvictedEntry(t *testing.T) {
	setup := func(t *testing.T, limit int64) (*appendFixture, func() int64) {
		f := newAppendFixture(t)
		f.store.size = 60
		stubSysLimit(t, f.c, hostCap(limit))
		f.store.commits.Store(1)
		require.EqualValues(t, 1, f.search(1))
		finish := f.startHeld(1)
		entry := entryOf(t, f.c, appendKey)
		f.startEvict(entry)
		require.Eventually(t, func() bool { return !isResident(f.c, appendKey) }, appendTestTimeout, time.Millisecond)
		return f, finish
	}
	// load returns after the load found that it has to wait.
	load := func(f *appendFixture, ctx context.Context) <-chan searchResult {
		waiting := make(chan struct{}, 1)
		f.c.gov().onRetiringWait = func() { waiting <- struct{}{} }
		got := f.startSearch(ctx, 2)
		receive(f.t, waiting)
		return got
	}
	t.Run("waits", func(t *testing.T) {
		f, finish := setup(t, 100)
		got := load(f, t.Context())
		require.EqualValues(t, 1, f.store.loads.Load())
		finish()
		f.result(got)
		require.EqualValues(t, 2, f.store.loads.Load())
	})
	t.Run("fits", func(t *testing.T) {
		f, _ := setup(t, 120)
		require.EqualValues(t, 1, f.search(2))
		require.EqualValues(t, 2, f.store.live.Load())
	})
	t.Run("canceled", func(t *testing.T) {
		f, _ := setup(t, 100)
		ctx, cancel := context.WithCancel(t.Context())
		got := load(f, ctx)
		cancel()
		require.ErrorIs(t, receive(t, got).err, context.Canceled)
		require.EqualValues(t, 1, f.store.loads.Load())
	})
	t.Run("timeout", func(t *testing.T) {
		f, _ := setup(t, 100)
		f.c.gov().retiringWait = 20 * time.Millisecond
		got := load(f, t.Context())
		require.ErrorContains(t, receive(t, got).err, "index cache is full")
		require.EqualValues(t, 1, f.store.loads.Load())
	})
}
