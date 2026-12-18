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

// Tests for named-snapshot cache keys: shared loads per timestamp, and the staleness
// exemption that keeps an immutable snapshot generation from being swept (#27927).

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

const boundIdxTable = "__mo_index_secondary_bound_test"

// countingSearch counts Load calls and reports a fixed per-arena size.
type countingSearch struct {
	loads  atomic.Int64
	stale  bool
	host   int64
	device int64
}

func (m *countingSearch) Preload(*sqlexec.SqlProcess) error { return nil }
func (m *countingSearch) GetIndexSize() (int64, int64)      { return m.host, m.device }

func (m *countingSearch) Search(*sqlexec.SqlProcess, any, vectorindex.RuntimeConfig) (any, []float64, error) {
	return []int64{1}, []float64{2.0}, nil
}
func (m *countingSearch) SearchFloat32(*sqlexec.SqlProcess, any, vectorindex.RuntimeConfig, []int64, []float32) error {
	return nil
}
func (m *countingSearch) SearchInto(*sqlexec.SqlProcess, any, vectorindex.RuntimeConfig, *vectorindex.SearchOutput) error {
	return nil
}
func (m *countingSearch) Load(*sqlexec.SqlProcess) error { m.loads.Add(1); return nil }
func (m *countingSearch) Destroy()                       {}

// IsStale implements StaleChecker.
func (m *countingSearch) IsStale() (bool, error) { return m.stale, nil }

func (m *countingSearch) SnapshotStaleCheck() func() (bool, error) {
	stale := m.stale
	return func() (bool, error) { return stale, nil }
}

func snapshotTS(physical int64) timestamp.Timestamp {
	return timestamp.Timestamp{PhysicalTime: physical, LogicalTime: 1}
}

// newBoundCache returns a private cache, emptied on cleanup.
func newBoundCache(t *testing.T) *VectorIndexCache {
	t.Helper()
	c := NewVectorIndexCache()
	t.Cleanup(func() {
		c.IndexMap.Range(func(key, _ any) bool {
			c.IndexMap.Delete(key)
			return true
		})
	})
	return c
}

func searchAt(c *VectorIndexCache, key string, algo VectorIndexSearchIf) error {
	_, _, err := c.Search(nil, key, algo, nil, vectorindex.RuntimeConfig{})
	return err
}

// Queries on the same snapshot share one entry and one Load.
func TestSnapshotBoundSameTSSharesOneLoad(t *testing.T) {
	c := newBoundCache(t)
	key := SnapshotKey(boundIdxTable, snapshotTS(100))

	shared := &countingSearch{}
	for i := 0; i < 5; i++ {
		require.NoError(t, searchAt(c, key, shared))
	}
	require.EqualValues(t, 1, shared.loads.Load(), "same-TS queries must share one load")

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); _ = searchAt(c, key, shared) }()
	}
	wg.Wait()
	require.EqualValues(t, 1, shared.loads.Load())
	require.NoError(t, searchAt(c, key, shared), "a resident generation is never refused")
}

// checkStale skips snapshot entries and evicts stale current generations.
func TestStaleSweepSkipsSnapshotGenerations(t *testing.T) {
	c := newBoundCache(t)

	current := &countingSearch{stale: true}
	historical := &countingSearch{stale: true}
	require.NoError(t, searchAt(c, boundIdxTable, current))
	histKey := SnapshotKey(boundIdxTable, snapshotTS(100))
	require.NoError(t, searchAt(c, histKey, historical))

	c.checkStale(true)
	_, ok := c.IndexMap.Load(boundIdxTable)
	require.False(t, ok, "evict the stale current generation in this sweep")
	_, ok = c.IndexMap.Load(histKey)
	require.True(t, ok, "a snapshot generation is immutable")

	houseKeepingSync(t, c)
	_, ok = c.IndexMap.Load(histKey)
	require.True(t, ok, "the snapshot generation must survive HouseKeeping")
}

// SnapshotKey format and IsSnapshotKey classification.
func TestSnapshotKeyRoundTrip(t *testing.T) {
	key := SnapshotKey(boundIdxTable, timestamp.Timestamp{PhysicalTime: 17, LogicalTime: 3})
	require.Equal(t, boundIdxTable+"@17-3", key)
	require.True(t, IsSnapshotKey(key))
	require.False(t, IsSnapshotKey(boundIdxTable), "a bare index table name is the current generation")
	require.NotEqual(t, key, SnapshotKey(boundIdxTable, timestamp.Timestamp{PhysicalTime: 17, LogicalTime: 4}),
		"the logical clock must be part of the identity")
}

// BuildTS stubs (fulltext2 async-freshness interface method).
func (m *countingSearch) BuildTS() int64 { return 0 }

func TestActiveSweepRetiresBusyGeneration(t *testing.T) {
	c := newBoundCache(t)
	old := &countingSearch{stale: true}
	require.NoError(t, searchAt(c, boundIdxTable, old))
	value, _ := c.IndexMap.Load(boundIdxTable)
	entry := value.(*VectorIndexSearch)

	// Hold a reader through detection. New reads must reject the stale
	// generation while the old reader still pins its memory.
	started, release := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- c.Read(nil, boundIdxTable, old, func(VectorIndexSearchIf) error {
			close(started)
			<-release
			return nil
		})
	}()
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("reader failed to start")
	}
	c.checkStale(true)
	require.True(t, entry.stale.Load())
	// Wait until the drain writer queues, then exercise a full sweep that
	// includes the draining entry as well as an unrelated stale index.
	require.Eventually(t, func() bool {
		if !entry.Mutex.TryRLock() {
			return true
		}
		entry.Mutex.RUnlock()
		return false
	}, 5*time.Second, time.Millisecond)
	require.NoError(t, searchAt(c, "other", &countingSearch{stale: true}))
	swept := make(chan struct{})
	go func() {
		c.checkStale(false)
		close(swept)
	}()
	select {
	case <-swept:
	case <-time.After(5 * time.Second):
		t.Fatal("draining entry blocked unrelated freshness checks")
	}
	require.Zero(t, c.CountKey("other"))
	require.EqualValues(t, 1, c.CountKey(boundIdxTable))
	loaded, err := c.ReadIfLoaded(boundIdxTable, func(VectorIndexSearchIf) error {
		t.Fatal("admitted reader to stale generation")
		return nil
	})
	require.NoError(t, err)
	require.False(t, loaded)
	require.Equal(t, int32(STATUS_LOADED), entry.Status.Load())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	proc := sqlexec.NewSqlProcessWithContext(sqlexec.NewSqlContext(ctx, "", nil, 0, nil))
	_, _, err = c.Search(proc, boundIdxTable, old, nil, vectorindex.RuntimeConfig{})
	require.ErrorIs(t, err, context.Canceled)
	err = c.SearchInto(proc, boundIdxTable, old, nil, vectorindex.RuntimeConfig{}, &vectorindex.SearchOutput{})
	require.ErrorIs(t, err, context.Canceled)
	unblock()
	require.NoError(t, <-done)
	replacement := &countingSearch{}
	require.NoError(t, searchAt(c, boundIdxTable, replacement))
	require.EqualValues(t, 1, replacement.loads.Load())
	require.False(t, c.evictEntry(boundIdxTable, entry, ReasonGenerationChanged))
	require.Eventually(t, func() bool { return entry.Status.Load() == STATUS_DESTROYED }, 5*time.Second, time.Millisecond)
	require.EqualValues(t, 1, c.CountKey(boundIdxTable))
}

func TestActiveSweepSkipsIdleUntilNextRead(t *testing.T) {
	c := newBoundCache(t)
	algo := &countingSearch{}
	require.NoError(t, searchAt(c, boundIdxTable, algo))
	c.checkStale(true)
	algo.stale = true
	c.checkStale(true)
	require.EqualValues(t, 1, c.CountKey(boundIdxTable))
	require.NoError(t, c.SearchInto(nil, boundIdxTable, algo, nil, vectorindex.RuntimeConfig{}, &vectorindex.SearchOutput{}))
	c.checkStale(true)
	require.Zero(t, c.CountKey(boundIdxTable))
}

type storageChangeSearch struct{ countingSearch }

func (*storageChangeSearch) InvalidateOnStorageChange() {}

func TestLogtailInvalidatesOnlyLiveGeneration(t *testing.T) {
	c := newBoundCache(t)
	snapshot := SnapshotKey(boundIdxTable, timestamp.Timestamp{PhysicalTime: 3})
	require.NoError(t, searchAt(c, snapshot, &storageChangeSearch{}))
	require.NoError(t, searchAt(c, "other", &countingSearch{}))
	c.InvalidateOnLogtail("other")
	other, _ := c.IndexMap.Load("other")
	require.False(t, other.(*VectorIndexSearch).stale.Load())

	require.NoError(t, searchAt(c, boundIdxTable, &storageChangeSearch{}))
	value, _ := c.IndexMap.Load(boundIdxTable)
	entry := value.(*VectorIndexSearch)
	entry.Mutex.RLock()
	c.InvalidateOnLogtail(boundIdxTable)
	c.InvalidateOnLogtail(boundIdxTable)
	entry.Mutex.RUnlock()
	require.True(t, entry.stale.Load())
	require.Eventually(t, func() bool { return c.CountKey(boundIdxTable) == 0 }, 5*time.Second, time.Millisecond)
	require.EqualValues(t, 1, c.CountKey(snapshot))
}

type gatedStorageSearch struct {
	storageChangeSearch
	started chan struct{}
	release chan struct{}
}

func (s *gatedStorageSearch) Load(*sqlexec.SqlProcess) error {
	if s.loads.Add(1) == 1 {
		close(s.started)
		<-s.release
	}
	return nil
}

func TestLogtailDuringLoadDoesNotRestartSnapshot(t *testing.T) {
	c := newBoundCache(t)
	old := &gatedStorageSearch{started: make(chan struct{}), release: make(chan struct{})}
	old.stale = true
	done := make(chan error, 1)
	go func() { done <- searchAt(c, boundIdxTable, old) }()
	unblock := sync.OnceFunc(func() { close(old.release) })
	defer unblock()
	select {
	case <-old.started:
	case <-time.After(5 * time.Second):
		t.Fatal("load did not start")
	}
	c.InvalidateOnLogtail(boundIdxTable)
	unblock()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("search stalled during CDC")
	}
	require.EqualValues(t, 1, old.loads.Load())
	c.checkStale(true)
	fresh := &storageChangeSearch{}
	require.NoError(t, searchAt(c, boundIdxTable, fresh))
	require.EqualValues(t, 1, fresh.loads.Load())
}
