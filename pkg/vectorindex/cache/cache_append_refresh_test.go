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
}

type appendSearch struct {
	MockSearch
	store *appendStore
	got   int64
	live  bool
}

func (*appendSearch) RefreshesAfterAppend() {}

func (s *appendSearch) Load(proc *sqlexec.SqlProcess) error {
	s.store.loads.Add(1)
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

func (s *appendSearch) Destroy() {
	s.store.destroys.Add(1)
	if s.live {
		s.live = false
		s.store.live.Add(-1)
	}
}

func at(ts int64) timestamp.Timestamp { return timestamp.Timestamp{PhysicalTime: ts} }

func procAt(ts int64) *sqlexec.SqlProcess {
	return sqlexec.NewSqlProcessWithContext(sqlexec.NewSqlContext(context.Background(), "",
		refillSnapshotTxn{snapshot: at(ts)}, 0, nil))
}

type appendFixture struct {
	t     *testing.T
	c     *VectorIndexCache
	store *appendStore
}

const appendKey = "ft2-storage"

func newAppendFixture(t *testing.T) *appendFixture {
	f := &appendFixture{t: t, c: NewVectorIndexCache(), store: &appendStore{
		hold: make(chan struct{}), entered: make(chan struct{}),
	}}
	t.Cleanup(f.c.Destroy)
	return f
}

// search returns what a transaction with the snapshot finds.
func (f *appendFixture) search(snapshot int64) int64 {
	f.t.Helper()
	keys, _, err := f.c.Search(procAt(snapshot), appendKey, &appendSearch{store: f.store}, nil, vectorindex.RuntimeConfig{})
	require.NoError(f.t, err)
	return keys.(int64)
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
	type result struct {
		keys any
		err  error
	}
	done := make(chan result, 1)
	go func() {
		keys, _, err := f.c.Search(procAt(snapshot), appendKey, &appendSearch{store: f.store}, "hold", vectorindex.RuntimeConfig{})
		done <- result{keys, err}
	}()
	var once sync.Once
	release := func() { once.Do(func() { close(f.store.hold) }) }
	f.t.Cleanup(release)
	select {
	case <-f.store.entered:
	case <-time.After(10 * time.Second):
		f.t.Fatal("the search did not start")
	}
	return func() int64 {
		release()
		select {
		case r := <-done:
			require.NoError(f.t, r.err)
			return r.keys.(int64)
		case <-time.After(10 * time.Second):
			f.t.Fatal("the search did not finish")
			return 0
		}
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
	searchInto := func(snapshot int64) float32 {
		var out vectorindex.SearchOutput
		require.NoError(t, f.c.SearchInto(procAt(snapshot), appendKey, &appendSearch{store: f.store}, nil, vectorindex.RuntimeConfig{}, &out))
		return out.Dists[0]
	}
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
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				_, _, err := f.c.Search(procAt(clock.Load()), appendKey, &appendSearch{store: f.store}, nil, vectorindex.RuntimeConfig{})
				if err != nil {
					t.Errorf("search: %v", err)
					return
				}
			}
		})
	}
	for ts := int64(2); ts <= 200; ts++ {
		f.commit(ts)
		clock.Store(ts)
	}
	require.Eventually(t, func() bool { return f.search(200) == 200 }, 30*time.Second, time.Millisecond)
	close(stop)
	wg.Wait()
	f.c.Destroy()
	require.Eventually(t, func() bool { return f.store.live.Load() == 0 }, 10*time.Second, time.Millisecond)
}
