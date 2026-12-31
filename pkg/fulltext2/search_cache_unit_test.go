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

package fulltext2

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	veccache "github.com/matrixorigin/matrixone/pkg/vectorindex/cache"
	cuvscdc "github.com/matrixorigin/matrixone/pkg/vectorindex/cuvs"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
	"github.com/stretchr/testify/require"
)

func newSearchProc(t *testing.T) *sqlexec.SqlProcess {
	return sqlexec.NewSqlProcess(testutil.NewProc(t))
}

// loadedSearch builds a Fulltext2Search whose Index is assembled in memory (via the
// serialize→deserialize loadedSeg path), bypassing Load/DB.
func loadedSearch(t *testing.T) *Fulltext2Search {
	bb := NewBuilder("base", int32(types.T_int64))
	feed(t, bb, int64(0), "quick", "brown", "fox")
	feed(t, bb, int64(1), "quick", "brown", "dog")
	feed(t, bb, int64(2), "lazy", "fox", "sleeps")
	seg := loadedSeg(t, bb)
	s := NewFulltext2Search(TableConfig{IndexTable: "__store", Parser: ParserDefault})
	s.idx = NewIndex([]*Segment{seg}, nil)
	s.loaded = true
	return s
}

func TestFulltext2SearchNewAndUnloaded(t *testing.T) {
	proc := newSearchProc(t)
	s := NewFulltext2Search(TableConfig{IndexTable: "__store"})
	require.Equal(t, "__store", s.cfg.IndexTable)
	require.False(t, s.loaded)

	// Search before Load → "not loaded".
	_, _, err := s.Search(proc, Fulltext2Query{Pattern: []byte("fox")}, vectorindex.RuntimeConfig{})
	require.ErrorContains(t, err, "not loaded")

	// SearchFloat32 is unsupported.
	require.ErrorContains(t, s.SearchFloat32(proc, nil, vectorindex.RuntimeConfig{}, nil, nil), "not supported")
}

func TestFulltext2CacheDistinguishesEmptyGenerations(t *testing.T) {
	b := NewBuilder("tail", int32(types.T_int64))
	feed(t, b, int64(42), "apple")
	seg, err := b.Finish()
	require.NoError(t, err)
	frame, err := FrameSegment(seg)
	require.NoError(t, err)
	for _, into := range []bool{false, true} {
		t.Run(map[bool]string{false: "Search", true: "SearchInto"}[into], func(t *testing.T) {
			sp, mp := mockSqlProc(t)
			cfg := testStorageCfg()
			c := veccache.NewVectorIndexCache()
			t.Cleanup(c.Destroy)
			var chunks []TailChunk
			var tailReads int
			swapRunSql(t, func(_ *sqlexec.SqlProcess, sql string) (executor.Result, error) {
				var result *batch.Batch
				switch {
				case strings.Contains(sql, "MIN(chunk_id)"):
					if len(chunks) == 0 {
						result = tailBoundsBatch(mp, -1, -1)
					} else {
						result = tailBoundsBatch(mp, chunks[0].ChunkId, chunks[len(chunks)-1].ChunkId)
					}
				case strings.Contains(sql, "MAX(timestamp)"), strings.Contains(sql, "LENGTH("):
					result = int64Batch(mp, 0)
				case strings.Contains(sql, vectorindex.CdcTailId):
					tailReads++
					result = tailChunkBatch(mp, chunks)
				default:
					return executor.Result{}, nil // no base segments
				}
				return executor.Result{Mp: mp, Batches: []*batch.Batch{result}}, nil
			})
			search := func(term string, hits int) {
				q := Fulltext2Query{Pattern: []byte(term), Algo: BM25}
				rt := vectorindex.RuntimeConfig{Limit: 1}
				handle := NewFulltext2Search(cfg)
				if into {
					var out vectorindex.SearchOutput
					require.NoError(t, c.SearchInto(sp, cfg.IndexTable, handle, q, rt, &out))
					require.Equal(t, hits, out.Keys.N)
					require.Len(t, out.Dists, hits)
					return
				}
				keys, scores, err := c.Search(sp, cfg.IndexTable, handle, q, rt)
				require.NoError(t, err)
				require.Len(t, keys, hits)
				require.Len(t, scores, hits)
			}
			search("apple", 0)
			_, cached := c.IndexMap.Load(cfg.IndexTable)
			require.False(t, cached, "storage with no physical rows must reload on the next search")

			chunks = []TailChunk{{ChunkId: 3, Data: cuvscdc.FrameCdcChunk(nil, nil, 0, 0, 0)}}
			search("apple", 0)
			marker, cached := c.IndexMap.Load(cfg.IndexTable)
			require.True(t, cached, "a persisted marker is a durable generation")
			require.Equal(t, 2, tailReads, "the next search loaded the new generation")
			require.Equal(t, int64(3), marker.(*veccache.VectorIndexSearch).Algo.(*Fulltext2Search).loadedTail)

			c.Remove(cfg.IndexTable) // the existing local CDC invalidation path
			chunks = append(chunks, splitFrameChunks(4, frame)...)
			search("banana", 0)
			populated, cached := c.IndexMap.Load(cfg.IndexTable)
			require.True(t, cached, "a normal zero-hit query must keep its generation")
			search("apple", 1)
			warm, _ := c.IndexMap.Load(cfg.IndexTable)
			require.Same(t, populated, warm)
			require.Equal(t, 3, tailReads, "the hit used the same warm generation")
		})
	}
}

func TestFulltext2SearchLoadFailurePreservesOtherGeneration(t *testing.T) {
	loadedBasePool.clearAll()
	loadedTailPool.clearAll()
	t.Cleanup(func() {
		loadedBasePool.clearAll()
		loadedTailPool.clearAll()
	})

	cfg := testStorageCfg()
	baseKey := baseKey{index: "db.__store", id: "base-0", checksum: "sum", filesize: 1}
	view, err := loadedBasePool.acquire(context.Background(), baseKey, func() (*Segment, error) {
		return NewSegment("base-0", 0), nil
	}, 0)
	require.NoError(t, err)
	view.Free()
	tailViews, _ := loadedTailPool.installAndAcquire("db.__store", newTailState(1, 1, 1, []*Segment{NewSegment("tail-1", 0)}, nil))
	freeSegs(tailViews)

	sp, mp := mockSqlProc(t)
	swapRunSql(t, func(_ *sqlexec.SqlProcess, _ string) (executor.Result, error) {
		return executor.Result{Mp: mp, Batches: []*batch.Batch{int64Batch(mp, int64(1)<<50)}}, nil
	})
	s := NewFulltext2Search(cfg)
	require.Error(t, s.Load(sp))

	loadedBasePool.mu.Lock()
	baseEntries := len(loadedBasePool.entries)
	loadedBasePool.mu.Unlock()
	loadedTailPool.mu.Lock()
	tailStates := len(loadedTailPool.states)
	loadedTailPool.mu.Unlock()
	require.Equal(t, 1, baseEntries)
	require.Equal(t, 1, tailStates)
}

func TestFulltext2SearchLoadConsumesInvalidationReasonAfterSuccess(t *testing.T) {
	for _, reason := range []LoadMissReason{LoadMissCDCFlush, LoadMissMerge, LoadMissRebuild} {
		t.Run(string(reason), func(t *testing.T) {
			sp := &sqlexec.SqlProcess{SqlCtx: sqlexec.NewSqlContext(context.Background(), "cn-1", nil, 7, nil)}
			mp := mpool.MustNewZero()
			cfg := testStorageCfg()
			var events []LoadEvent
			restore := setLoadObserver(func(event LoadEvent) { events = append(events, event) })
			defer restore()

			pendingLoadReasons.Lock()
			oldReasons := pendingLoadReasons.m
			pendingLoadReasons.m = make(map[string]pendingLoadReason)
			pendingLoadReasons.Unlock()
			loadGenerations.Lock()
			oldGenerations := loadGenerations.m
			loadGenerations.m = make(map[string]loadGenerationState)
			loadGenerations.Unlock()
			t.Cleanup(func() {
				pendingLoadReasons.Lock()
				pendingLoadReasons.m = oldReasons
				pendingLoadReasons.Unlock()
				loadGenerations.Lock()
				loadGenerations.m = oldGenerations
				loadGenerations.Unlock()
			})

			swapRunSql(t, func(_ *sqlexec.SqlProcess, sql string) (executor.Result, error) {
				switch {
				case strings.Contains(sql, "CAST(COALESCE"):
					return executor.Result{Mp: mp, Batches: []*batch.Batch{int64Batch(mp, 0)}}, nil
				case strings.Contains(sql, "MAX(timestamp)"):
					return executor.Result{Mp: mp, Batches: []*batch.Batch{int64Batch(mp, 11)}}, nil
				case strings.Contains(sql, "MAX(chunk_id)"):
					return executor.Result{Mp: mp, Batches: []*batch.Batch{tailBoundsBatch(mp, 22, 22)}}, nil
				case strings.Contains(sql, "LENGTH("):
					return executor.Result{Mp: mp, Batches: []*batch.Batch{int64Batch(mp, 0)}}, nil
				default:
					return executor.Result{Mp: mp}, nil
				}
			})
			invalidateLoadGeneration(cfg, reason)

			s := NewFulltext2Search(cfg)
			require.NoError(t, s.Load(sp))
			s.FinishLoadObservation()
			require.Len(t, events, 1)
			require.Equal(t, reason, events[0].MissReason)
			require.Equal(t, int64(11), events[0].BaseGeneration)
			require.Equal(t, int64(22), events[0].TailGeneration)
			require.True(t, events[0].LoadSuccess)
			gotReason, generation := peekLoadReason(loadReasonKey(cfg.DbName, cfg.IndexTable))
			require.Empty(t, gotReason)
			require.Zero(t, generation)
			s.Destroy()
		})
	}
}

func TestFulltext2SearchLoadClassifiesQueryInterruptionAsCancel(t *testing.T) {
	sp := &sqlexec.SqlProcess{SqlCtx: sqlexec.NewSqlContext(context.Background(), "cn-1", nil, 7, nil)}
	var event LoadEvent
	restore := setLoadObserver(func(got LoadEvent) { event = got })
	defer restore()
	swapRunSql(t, func(_ *sqlexec.SqlProcess, _ string) (executor.Result, error) {
		return executor.Result{}, moerr.NewQueryInterrupted(context.Background())
	})

	s := NewFulltext2Search(testStorageCfg())
	require.Error(t, s.Load(sp))
	s.FinishLoadObservation()
	require.True(t, event.LoadCancel)
	require.False(t, event.LoadError)
	require.False(t, event.LoadSuccess)
}

func TestFulltext2SearchLoadRetainsInvalidationReasonAfterFailure(t *testing.T) {
	for _, reason := range []LoadMissReason{LoadMissCDCFlush, LoadMissMerge, LoadMissRebuild} {
		t.Run(string(reason), func(t *testing.T) {
			sp := &sqlexec.SqlProcess{SqlCtx: sqlexec.NewSqlContext(context.Background(), "cn-1", nil, 7, nil)}
			cfg := testStorageCfg()
			var events []LoadEvent
			restore := setLoadObserver(func(got LoadEvent) { events = append(events, got) })
			defer restore()

			pendingLoadReasons.Lock()
			oldReasons := pendingLoadReasons.m
			pendingLoadReasons.m = make(map[string]pendingLoadReason)
			pendingLoadReasons.Unlock()
			loadGenerations.Lock()
			oldGenerations := loadGenerations.m
			loadGenerations.m = make(map[string]loadGenerationState)
			loadGenerations.Unlock()
			t.Cleanup(func() {
				pendingLoadReasons.Lock()
				pendingLoadReasons.m = oldReasons
				pendingLoadReasons.Unlock()
				loadGenerations.Lock()
				loadGenerations.m = oldGenerations
				loadGenerations.Unlock()
			})

			swapRunSql(t, func(_ *sqlexec.SqlProcess, _ string) (executor.Result, error) {
				return executor.Result{}, moerr.NewQueryInterrupted(context.Background())
			})
			invalidateLoadGeneration(cfg, reason)

			s := NewFulltext2Search(cfg)
			require.Error(t, s.Load(sp))
			s.FinishLoadObservation()
			require.Error(t, s.Load(sp))
			s.FinishLoadObservation()

			require.Len(t, events, 2)
			require.Equal(t, reason, events[0].MissReason)
			require.Equal(t, reason, events[1].MissReason)
			require.True(t, events[0].LoadCancel)
			require.True(t, events[1].LoadCancel)
			s.Destroy()
		})
	}
}

// cachedFulltextFixture starts with an already assembled index while using the
// cache's normal admission and publication path.
type cachedFulltextFixture struct{ *Fulltext2Search }

func (*cachedFulltextFixture) Load(*sqlexec.SqlProcess) error { return nil }

func (*cachedFulltextFixture) Search(*sqlexec.SqlProcess, any, vectorindex.RuntimeConfig) (any, []float64, error) {
	return nil, nil, nil
}

type panickingFulltextInvalidation struct {
	*cachedFulltextFixture
	loadStarted, releaseLoad, notified chan struct{}
	panicBeforeHook                    bool
}

func (s *panickingFulltextInvalidation) Load(*sqlexec.SqlProcess) error {
	close(s.loadStarted)
	<-s.releaseLoad
	return nil
}

func (s *panickingFulltextInvalidation) OnCacheInvalidated(reason string) {
	if !s.panicBeforeHook || reason != string(LoadMissGenerationChange) {
		s.Fulltext2Search.OnCacheInvalidated(reason)
	}
	if reason == string(LoadMissGenerationChange) {
		close(s.notified)
		panic(moerr.NewInvalidStateNoCtx("injected fulltext invalidation failure"))
	}
}

func TestFulltextInvalidationFailureIsIsolatedByCache(t *testing.T) {
	for _, panicBeforeHook := range []bool{true, false} {
		t.Run(map[bool]string{true: "before-hook", false: "after-hook"}[panicBeforeHook], func(t *testing.T) {
			badCfg := TableConfig{DbName: "recovery-cache-test", IndexTable: "bad"}
			otherCfg := TableConfig{DbName: "recovery-cache-test", IndexTable: "other"}
			badKey := loadReasonKey(badCfg.DbName, badCfg.IndexTable)
			otherKey := loadReasonKey(otherCfg.DbName, otherCfg.IndexTable)
			badGeneration := beginLoadGeneration(badKey)
			otherGeneration := beginLoadGeneration(otherKey)
			t.Cleanup(func() {
				endLoadGeneration(badGeneration)
				endLoadGeneration(otherGeneration)
				clearLoadGeneration(badKey)
				clearLoadGeneration(otherKey)
			})
			c := veccache.NewVectorIndexCache()
			bad := &panickingFulltextInvalidation{
				cachedFulltextFixture: &cachedFulltextFixture{NewFulltext2Search(badCfg)},
				loadStarted:           make(chan struct{}), releaseLoad: make(chan struct{}), notified: make(chan struct{}),
				panicBeforeHook: panicBeforeHook,
			}
			var once sync.Once
			release := func() { once.Do(func() { close(bad.releaseLoad) }) }
			t.Cleanup(func() {
				release()
				done := make(chan struct{})
				go func() { c.Destroy(); close(done) }()
				select {
				case <-done:
				case <-time.After(5 * time.Second):
					t.Error("cache shutdown did not finish")
				}
			})
			other := &cachedFulltextFixture{NewFulltext2Search(otherCfg)}
			_, _, err := c.Search(nil, "other", other, nil, vectorindex.RuntimeConfig{})
			require.NoError(t, err)
			owner := make(chan error, 1)
			go func() { _, _, e := c.Search(nil, "bad", bad, nil, vectorindex.RuntimeConfig{}); owner <- e }()
			select {
			case <-bad.loadStarted:
			case <-time.After(time.Second):
				t.Fatal("fulltext load did not start")
			}
			removed := make(chan struct{})
			go func() { c.RemoveWithReason("bad", string(LoadMissGenerationChange)); close(removed) }()
			select {
			case <-bad.notified:
			case <-time.After(time.Second):
				t.Fatal("fulltext invalidation did not run")
			}
			follower := make(chan error, 1)
			go func() {
				_, _, e := c.Search(nil, "bad", &cachedFulltextFixture{NewFulltext2Search(badCfg)}, nil, vectorindex.RuntimeConfig{})
				follower <- e
			}()
			select {
			case e := <-follower:
				require.ErrorContains(t, e, "injected fulltext invalidation failure")
			case <-time.After(time.Second):
				t.Fatal("fulltext follower waited for the blocked load")
			}
			_, _, err = c.Search(nil, "other", other, nil, vectorindex.RuntimeConfig{})
			require.NoError(t, err)
			require.True(t, loadGenerationCurrent(otherGeneration))
			if panicBeforeHook {
				require.True(t, loadGenerationCurrent(badGeneration), "repair must wait for the old load")
			}
			release()
			select {
			case e := <-owner:
				require.ErrorContains(t, e, "injected fulltext invalidation failure")
			case <-time.After(time.Second):
				t.Fatal("fulltext load owner did not return")
			}
			select {
			case <-removed:
			case <-time.After(time.Second):
				t.Fatal("fulltext invalidation did not return")
			}
			require.Eventually(t, func() bool { _, found := c.IndexMap.Load("bad"); return !found }, time.Second, time.Millisecond)
			require.False(t, loadGenerationCurrent(badGeneration))
			require.True(t, loadGenerationCurrent(otherGeneration))
			_, _, err = c.Search(nil, "bad", &cachedFulltextFixture{NewFulltext2Search(badCfg)}, nil, vectorindex.RuntimeConfig{})
			require.NoError(t, err)
		})
	}
}

func seedFulltextCache(t *testing.T, s *Fulltext2Search) *veccache.VectorIndexSearch {
	t.Helper()
	c := veccache.Cache
	_, _, err := c.Search(nil, s.cfg.IndexTable, &cachedFulltextFixture{s}, nil, vectorindex.RuntimeConfig{})
	require.NoError(t, err)
	t.Cleanup(func() { c.Remove(s.cfg.IndexTable) })
	entry, ok := c.IndexMap.Load(s.cfg.IndexTable)
	require.True(t, ok)
	return entry.(*veccache.VectorIndexSearch)
}

func TestFulltext2SearchInvalidationEvictionRecordsOneReason(t *testing.T) {
	cleanupObserver := setLoadObserver(func(LoadEvent) {})
	defer cleanupObserver()

	pendingLoadReasons.Lock()
	previousReasons := pendingLoadReasons.m
	pendingLoadReasons.m = make(map[string]pendingLoadReason)
	pendingLoadReasons.Unlock()
	t.Cleanup(func() {
		pendingLoadReasons.Lock()
		pendingLoadReasons.m = previousReasons
		pendingLoadReasons.Unlock()
	})

	previousCache := veccache.Cache
	veccache.Cache = veccache.NewVectorIndexCache()
	t.Cleanup(func() { veccache.Cache = previousCache })

	cfg := testStorageCfg()
	old := NewFulltext2Search(cfg)
	old.idx = NewIndex(nil, nil)
	old.loaded = true
	oldEntry := seedFulltextCache(t, old)

	// Production mutation order: record the reason before evicting the local
	// entry. Hold the old entry lock so Remove has deleted the old map entry but
	// is blocked before destruction; a replacement can therefore start while
	// the old eviction is still in flight.
	oldEntry.Mutex.Lock()
	var unlock sync.Once
	unlockOld := func() { unlock.Do(oldEntry.Mutex.Unlock) }
	defer unlockOld()
	old.OnCacheInvalidated(string(LoadMissCDCFlush))
	removed := make(chan struct{})
	go func() {
		veccache.Cache.Remove(cfg.IndexTable)
		close(removed)
	}()
	t.Cleanup(func() {
		unlockOld()
		select {
		case <-removed:
		case <-time.After(time.Second):
			t.Error("old cache eviction did not finish during cleanup")
		}
	})
	require.Eventually(t, func() bool {
		_, loaded := veccache.Cache.IndexMap.Load(cfg.IndexTable)
		return !loaded
	}, time.Second, time.Millisecond)
	replacement := NewFulltext2Search(cfg)
	replacement.idx = NewIndex(nil, nil)
	replacement.loaded = true
	seedFulltextCache(t, replacement)

	reason, generation := peekLoadReason(loadReasonKey(cfg.DbName, cfg.IndexTable))
	require.Equal(t, LoadMissCDCFlush, reason)
	require.NotZero(t, generation)
	consumeLoadReason(loadReasonKey(cfg.DbName, cfg.IndexTable), generation)
	unlockOld()
	select {
	case <-removed:
	case <-time.After(time.Second):
		t.Fatal("old cache eviction did not finish")
	}
	reason, generation = peekLoadReason(loadReasonKey(cfg.DbName, cfg.IndexTable))
	require.Empty(t, reason)
	require.Zero(t, generation)
	veccache.Cache.Remove(cfg.IndexTable)
}

func TestHouseKeepingPublishesGenerationBeforeReplacementLoad(t *testing.T) {
	cleanupObserver := setLoadObserver(func(LoadEvent) {})
	defer cleanupObserver()

	previousCache := veccache.Cache
	veccache.Cache = veccache.NewVectorIndexCache()
	t.Cleanup(func() { veccache.Cache = previousCache })

	loadGenerations.Lock()
	previousGenerations := loadGenerations.m
	loadGenerations.m = make(map[string]loadGenerationState)
	loadGenerations.Unlock()
	t.Cleanup(func() {
		loadGenerations.Lock()
		loadGenerations.m = previousGenerations
		loadGenerations.Unlock()
	})

	cfg := testStorageCfg()
	old := NewFulltext2Search(cfg)
	old.idx = NewIndex(nil, nil)
	old.loaded = true
	oldEntry := seedFulltextCache(t, old)
	oldEntry.ExpireAt.Store(time.Now().Add(-time.Second).UnixMicro())

	oldEntry.Mutex.Lock()
	var unlock sync.Once
	unlockOld := func() { unlock.Do(oldEntry.Mutex.Unlock) }
	defer unlockOld()
	done := make(chan struct{})
	go func() {
		veccache.Cache.HouseKeeping()
		close(done)
	}()
	t.Cleanup(func() {
		unlockOld()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("housekeeping did not finish during cleanup")
		}
	})
	require.Eventually(t, func() bool {
		_, loaded := veccache.Cache.IndexMap.Load(cfg.IndexTable)
		return !loaded
	}, time.Second, time.Millisecond)
	reason, observedGeneration := peekLoadReason(loadReasonKey(cfg.DbName, cfg.IndexTable))
	require.Equal(t, LoadMissTTLExpired, reason)
	require.NotZero(t, observedGeneration)
	consumeLoadReason(loadReasonKey(cfg.DbName, cfg.IndexTable), observedGeneration)

	replacement := NewFulltext2Search(cfg)
	replacement.idx = NewIndex(nil, nil)
	replacement.loaded = true
	seedFulltextCache(t, replacement)

	loadGen := beginLoadGeneration(loadReasonKey(cfg.DbName, cfg.IndexTable))
	require.True(t, loadGenerationCurrent(loadGen))
	endLoadGeneration(loadGen)

	unlockOld()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("housekeeping eviction did not finish")
	}
	require.True(t, loadGenerationCurrent(loadGen))
	veccache.Cache.Remove(cfg.IndexTable)
}

func TestFulltext2SupersededLoadIsRetryable(t *testing.T) {
	require.True(t, veccache.IsRetryableLoadError(errLoadGenerationSuperseded))
	require.Contains(t, errLoadGenerationSuperseded.Error(), "fulltext2 load superseded by a newer generation")
}

func TestVectorIndexCacheRetriesSupersededFulltext2Load(t *testing.T) {
	for _, tc := range []struct {
		name string
		call func(*sqlexec.SqlProcess, *Fulltext2Search, TableConfig) error
	}{
		{
			name: "Search",
			call: func(proc *sqlexec.SqlProcess, loader *Fulltext2Search, cfg TableConfig) error {
				_, _, err := veccache.Cache.Search(proc, cfg.IndexTable, loader,
					Fulltext2Query{Pattern: []byte("x")}, vectorindex.RuntimeConfig{Limit: 1})
				return err
			},
		},
		{
			name: "SearchInto",
			call: func(proc *sqlexec.SqlProcess, loader *Fulltext2Search, cfg TableConfig) error {
				return veccache.Cache.SearchInto(proc, cfg.IndexTable, loader,
					Fulltext2Query{Pattern: []byte("x")}, vectorindex.RuntimeConfig{Limit: 1}, &vectorindex.SearchOutput{})
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			previousCache := veccache.Cache
			veccache.Cache = veccache.NewVectorIndexCache()
			t.Cleanup(func() { veccache.Cache = previousCache })

			pendingLoadReasons.Lock()
			previousReasons := pendingLoadReasons.m
			pendingLoadReasons.m = make(map[string]pendingLoadReason)
			pendingLoadReasons.Unlock()
			t.Cleanup(func() {
				pendingLoadReasons.Lock()
				pendingLoadReasons.m = previousReasons
				pendingLoadReasons.Unlock()
			})
			loadGenerations.Lock()
			previousGenerations := loadGenerations.m
			loadGenerations.m = make(map[string]loadGenerationState)
			loadGenerations.Unlock()
			t.Cleanup(func() {
				loadGenerations.Lock()
				loadGenerations.m = previousGenerations
				loadGenerations.Unlock()
			})

			cfg := testStorageCfg()
			proc, mp := mockSqlProc(t)
			var invalidated atomic.Bool
			swapRunSql(t, func(_ *sqlexec.SqlProcess, sql string) (executor.Result, error) {
				if strings.Contains(sql, "index_id") && strings.Contains(sql, "__meta") {
					if invalidated.CompareAndSwap(false, true) {
						// This is the production publication-before-remove window: the
						// loading cache entry still owns the key while the generation bump
						// becomes visible to its Fulltext2Search.Load.
						NewFulltext2Search(cfg).OnCacheInvalidated(string(LoadMissCDCFlush))
					}
					return executor.Result{Mp: mp}, nil
				}
				if strings.Contains(sql, "chunk_id, data") {
					return executor.Result{Mp: mp}, nil
				}
				return executor.Result{Mp: mp, Batches: []*batch.Batch{int64Batch(mp, 0)}}, nil
			})

			loader := NewFulltext2Search(cfg)
			require.NoError(t, tc.call(proc, loader, cfg))
			require.True(t, invalidated.Load())
			veccache.Cache.Remove(cfg.IndexTable)
		})
	}
}

// TestStaleGenSqls pins the cache-freshness generation queries: MAX(timestamp) over the
// metadata table (REBUILD/MERGE signal) and MAX(chunk_id) over the tag=1 CdcTail (CDC-append
// signal), scoped to (CdcTailId, tag=1) so a base sub-index cannot mask a fresh append.
func TestStaleGenSqls(t *testing.T) {
	cfg := TableConfig{DbName: "db", IndexTable: "__store", MetadataTable: "__meta"}
	tsSQL, tailSQL := StaleGenSqls(cfg)
	require.Contains(t, tsSQL, "MAX(timestamp)")
	require.Contains(t, tsSQL, "`db`.`__meta`")
	require.Contains(t, tailSQL, "MAX(chunk_id)")
	require.Contains(t, tailSQL, "`db`.`__store`")
	require.Contains(t, tailSQL, "tag = 1")             // tag=Tag_CdcEvents
	require.Contains(t, tailSQL, vectorindex.CdcTailId) // scoped to the single CDC tail
}

// TestIsStaleUncheckableEvicts: the index loaded fine (loadedSearch assembles segments in memory)
// but no generation was captured (genValid=false — the load-time capture failed). IsStale must
// report stale, NOT a no-op: an uncheckable entry whose TTL keeps sliding on every search would
// otherwise serve pre-CDC/rebuild data forever. Reporting stale forces a bounded evict+reload
// that retries capture and self-heals once it succeeds.
func TestIsStaleUncheckableEvicts(t *testing.T) {
	s := loadedSearch(t)
	require.False(t, s.genValid) // loaded, but generation never captured
	stale, err := s.IsStale()
	require.NoError(t, err)
	require.True(t, stale, "an entry that can't self-check freshness must be evicted, not pinned")
}

func TestFulltext2SearchEmptyIndex(t *testing.T) {
	proc := newSearchProc(t)
	s := NewFulltext2Search(TableConfig{IndexTable: "__store", Parser: ParserDefault})
	s.idx = NewIndex(nil, nil) // loaded but doc-less
	s.loaded = true

	keys, dists, err := s.Search(proc, Fulltext2Query{Pattern: []byte("fox")}, vectorindex.RuntimeConfig{})
	require.NoError(t, err)
	require.Empty(t, keys)
	require.Empty(t, dists)
}

func TestFulltext2SearchInvalidPayload(t *testing.T) {
	proc := newSearchProc(t)
	s := loadedSearch(t)
	defer s.Destroy()

	_, _, err := s.Search(proc, "not a query", vectorindex.RuntimeConfig{})
	require.ErrorContains(t, err, "invalid query payload")
}

func TestFulltext2SearchTopK(t *testing.T) {
	proc := newSearchProc(t)
	s := loadedSearch(t)
	defer s.Destroy()

	// single-term NL query with a pushed LIMIT.
	keys, dists, err := s.Search(proc, Fulltext2Query{Pattern: []byte("fox"), Algo: BM25},
		vectorindex.RuntimeConfig{Limit: 10})
	require.NoError(t, err)
	ks, ok := keys.([]any)
	require.True(t, ok)
	require.Len(t, dists, len(ks))
	require.NotEmpty(t, ks) // "fox" hits docs 0 and 2

	// k <= 0 (no pushed LIMIT) falls back to NumDocs.
	keys, _, err = s.Search(proc, Fulltext2Query{Pattern: []byte("fox"), Algo: BM25},
		vectorindex.RuntimeConfig{Limit: 0})
	require.NoError(t, err)
	require.NotEmpty(t, keys.([]any))

	// an absurd LIMIT past MaxInt32 is clamped, not wrapped negative.
	keys, _, err = s.Search(proc, Fulltext2Query{Pattern: []byte("fox"), Algo: BM25},
		vectorindex.RuntimeConfig{Limit: uint(math.MaxInt32) + 100})
	require.NoError(t, err)
	require.NotEmpty(t, keys.([]any))

	// bag-of-words (IN BM25 MODE) path.
	keys, _, err = s.Search(proc, Fulltext2Query{Pattern: []byte("quick fox"), BagOfWords: true, Algo: BM25},
		vectorindex.RuntimeConfig{Limit: 10})
	require.NoError(t, err)
	require.NotEmpty(t, keys.([]any))
}

func TestFulltext2SearchStreamingEmit(t *testing.T) {
	proc := newSearchProc(t)
	s := loadedSearch(t)
	defer s.Destroy()

	// Emit set + no pushed LIMIT → streaming: results handed off via Emit, empty return.
	for _, bagOfWords := range []bool{false, true} {
		emitted := 0
		emit := func(o *vectorindex.SearchOutput) error {
			emitted += o.Keys.N
			PutColumnBuffer(o.Keys) // recycle like the real consumer
			return nil
		}
		keys, dists, err := s.Search(proc,
			Fulltext2Query{Pattern: []byte("fox"), BagOfWords: bagOfWords, Algo: BM25},
			vectorindex.RuntimeConfig{Emit: emit})
		require.NoError(t, err)
		require.Empty(t, keys)
		require.Empty(t, dists)
		require.Positive(t, emitted, "bagOfWords=%v should emit docs", bagOfWords)
	}
}

func TestFulltext2SearchDestroy(t *testing.T) {
	s := loadedSearch(t)

	// The cached config is immutable for the entry's lifetime (no UpdateConfig hook —
	// a config change evicts the entry), so Search is pure-read; here we just pin that
	// the constructed cfg is what Load queries with and that Destroy tears down cleanly.
	require.Equal(t, ParserDefault, s.cfg.Parser)

	// Destroy frees and clears the loaded index.
	s.Destroy()
	require.Nil(t, s.idx)
	require.False(t, s.loaded)
}

// TestLoadGenerationHappy stubs the package runSql to cover the fulltext2 generation reader
// (StaleGenSqls + resultScalarInt64 + the two-read LoadGeneration body).
func TestLoadGenerationHappy(t *testing.T) {
	mp := mpool.MustNewZero()
	old := runSql
	defer func() { runSql = old }()
	n := 0
	runSql = func(_ *sqlexec.SqlProcess, _ string) (executor.Result, error) {
		n++
		bat := int64Batch(mp, 11)
		if n == 2 {
			bat.Clean(mp)
			bat = tailBoundsBatch(mp, 13, 22)
		}
		return executor.Result{Mp: mp, Batches: []*batch.Batch{bat}}, nil
	}
	ts, first, tail, err := LoadGeneration(nil, TableConfig{DbName: "db", MetadataTable: "m", IndexTable: "s"})
	require.NoError(t, err)
	require.Equal(t, int64(11), ts) // MAX(timestamp)
	require.Equal(t, int64(13), first)
	require.Equal(t, int64(22), tail) // MAX(chunk_id) tag=1
}

// TestLoadGenerationRecover: if the generation read panics (e.g. a background housekeeping call
// hits a torn-down executor), LoadGeneration must recover it into an error — never let it crash
// the caller. The caller then leaves genValid=false, and IsStale evicts to retry (see
// TestIsStaleUncheckableEvicts).
func TestLoadGenerationRecover(t *testing.T) {
	old := runSql
	defer func() { runSql = old }()
	runSql = func(_ *sqlexec.SqlProcess, _ string) (executor.Result, error) {
		panic("simulated executor teardown")
	}
	_, _, _, err := LoadGeneration(nil, TableConfig{DbName: "db", MetadataTable: "m", IndexTable: "s"})
	require.Error(t, err)
	require.Contains(t, err.Error(), "LoadGeneration recovered")
}

// TestFulltext2IsStaleQueryError: with a captured generation but an unresolvable CN service, the
// background QueryGeneration read errors (its recover turns the ServiceRuntime panic into an
// error), and IsStale treats that transient error as non-stale so a brief CN/TN blip does not
// trigger a cache reload storm — while surfacing the error for logging.
func TestFulltext2IsStaleQueryError(t *testing.T) {
	s := NewFulltext2Search(TableConfig{DbName: "db", MetadataTable: "m", IndexTable: "s"})
	s.genValid = true
	s.cnUUID = "no-such-cn-uuid"
	stale, err := s.IsStale()
	require.Error(t, err)
	require.False(t, stale)
}

func TestFulltext2IsStaleErrorClassification(t *testing.T) {
	old := runSqlAutoCommit
	defer func() { runSqlAutoCommit = old }()

	noSuchTbl := moerr.NewNoSuchTableNoCtx("db", "m")
	badDB := moerr.NewBadDBNoCtx("db")
	rpcTimeout := moerr.NewRPCTimeoutNoCtx()

	cases := []struct {
		name      string
		queryErr  error
		wantStale bool
	}{
		{name: "no_such_table", queryErr: noSuchTbl, wantStale: true},
		{name: "joined_no_such_table", queryErr: errors.Join(noSuchTbl, nil), wantStale: true},
		{name: "wrapped_no_such_table", queryErr: fmt.Errorf("lookup: %w", noSuchTbl), wantStale: true},
		{name: "bad_db_excluded", queryErr: badDB, wantStale: false},
		{name: "rpc_timeout", queryErr: rpcTimeout, wantStale: false},
		{name: "joined_rpc_timeout", queryErr: errors.Join(rpcTimeout, nil), wantStale: false},
		{name: "deadline_exceeded", queryErr: context.DeadlineExceeded, wantStale: false},
		{name: "internal_error", queryErr: moerr.NewInternalErrorNoCtx("transient"), wantStale: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			runSqlAutoCommit = func(_ context.Context, _ string, _ uint32, _, _ string) (executor.Result, error) {
				return executor.Result{}, tc.queryErr
			}
			s := NewFulltext2Search(TableConfig{DbName: "db", MetadataTable: "m", IndexTable: "s"})
			s.genValid = true
			s.cnUUID = "cn-1"
			stale, err := s.IsStale()
			require.Error(t, err)
			require.Equal(t, tc.wantStale, stale)
		})
	}
}

func TestFulltext2IsStaleConcurrentWithLoad(t *testing.T) {
	oldAuto := runSqlAutoCommit
	defer func() { runSqlAutoCommit = oldAuto }()

	const service = "test-cn"
	const accountID = uint32(42)
	sp := sqlexec.NewSqlProcessWithContext(sqlexec.NewSqlContext(t.Context(), service, nil, accountID, nil))
	mp := mpool.MustNewZero()
	cfg := testStorageCfg()
	defer mpool.DeleteMPool(mp)
	rpcTimeout := moerr.NewRPCTimeoutNoCtx()
	var failGen bool
	swapRunSql(t, func(_ *sqlexec.SqlProcess, sql string) (executor.Result, error) {
		switch {
		case strings.Contains(sql, "MIN(chunk_id)"):
			if failGen {
				return executor.Result{}, rpcTimeout
			}
			return executor.Result{Mp: mp, Batches: []*batch.Batch{tailBoundsBatch(mp, -1, -1)}}, nil
		case strings.Contains(sql, "MAX(timestamp)"):
			if failGen {
				return executor.Result{}, rpcTimeout
			}
			return executor.Result{Mp: mp, Batches: []*batch.Batch{int64Batch(mp, 42)}}, nil
		case strings.Contains(sql, "LENGTH("):
			return executor.Result{Mp: mp, Batches: []*batch.Batch{int64Batch(mp, 0)}}, nil
		default:
			return executor.Result{}, nil // empty base/tail
		}
	})

	s := NewFulltext2Search(cfg)
	query, _ := StaleGenSqls(cfg)
	calls := 0
	runSqlAutoCommit = func(_ context.Context, cn string, account uint32, db, sql string) (executor.Result, error) {
		calls++
		if cn != service || account != accountID || db != cfg.DbName || sql != query {
			t.Errorf("unexpected generation query: service=%q account=%d db=%q sql=%q", cn, account, db, sql)
		}
		return executor.Result{}, rpcTimeout
	}

	require.NoError(t, s.Load(sp))
	require.True(t, s.genValid)

	// The first reload keeps both snapshots valid, so the concurrent reader
	// must query. Later checks may see either side of a generation reset.
	for i := 0; i < 40; i++ {
		failGen = i%2 == 1
		before := calls
		var stale bool
		var err error
		done := make(chan struct{})
		go func() {
			defer close(done)
			stale, err = s.IsStale()
		}()
		loadErr := s.Load(sp)
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("IsStale did not complete during reload")
		}
		require.NoError(t, loadErr)
		require.Equal(t, !failGen, s.genValid)
		if i == 0 || err != nil {
			require.Equal(t, before+1, calls)
			require.ErrorIs(t, err, rpcTimeout)
			require.False(t, stale)
		} else {
			require.Equal(t, before, calls)
			require.True(t, stale)
		}
	}

	// The last reload failed to capture a generation. It must not reuse
	// the previous snapshot for a background query.
	require.False(t, s.genValid)
	before := calls
	stale, err := s.IsStale()
	require.NoError(t, err)
	require.True(t, stale)
	require.Equal(t, before, calls)
}

// TestFulltext2SearchInto pins the box-free LIMIT path: SearchInto fills the caller-owned
// SearchOutput (pk column, float32 scores, one nullable ColumnBuffer per FULL INCLUDE column)
// — box-free and reused across calls. incIdx has 5 docs all matching "x", includes
// [status varchar, prio int64] with a NULL status (pk4).
func TestFulltext2SearchInto(t *testing.T) {
	proc := newSearchProc(t)
	idx := incIdx(t)
	s := &Fulltext2Search{idx: idx, loaded: true, cfg: TableConfig{IndexTable: "__store", Parser: ParserDefault}}
	mp := mpool.MustNewZero()

	out := &vectorindex.SearchOutput{}
	rt := vectorindex.RuntimeConfig{Limit: 10, RequestedIncludeColumns: []string{"status", "prio"}}
	require.NoError(t, s.SearchInto(proc, Fulltext2Query{Pattern: []byte("x"), Algo: BM25}, rt, out))

	require.Equal(t, 5, out.Keys.N) // all 5 docs contain "x"
	require.Len(t, out.Dists, 5)
	require.Len(t, out.Include, 2) // status, prio (FULL include order)

	// Decode the box-free buffers into vectors and zip by row (Keys[i] <-> Include[*][i]) into
	// a pk -> (status, prio) map (result order is score-desc; equal scores are unspecified).
	keyVec := vector.NewVec(types.T_int64.ToType())
	require.NoError(t, vectorindex.AppendColumnBuffer(out.Keys, keyVec, mp))
	statusVec := vector.NewVec(types.T_varchar.ToType())
	require.NoError(t, vectorindex.AppendColumnBuffer(out.Include[0], statusVec, mp))
	prioVec := vector.NewVec(types.T_int64.ToType())
	require.NoError(t, vectorindex.AppendColumnBuffer(out.Include[1], prioVec, mp))

	pks := vector.MustFixedColWithTypeCheck[int64](keyVec)
	prios := vector.MustFixedColWithTypeCheck[int64](prioVec)
	require.Len(t, pks, 5)
	type sv struct {
		status any
		prio   int64
	}
	got := map[int64]sv{}
	for i := range pks {
		var st any
		if !statusVec.IsNull(uint64(i)) {
			st = statusVec.GetStringAt(i)
		}
		got[pks[i]] = sv{st, prios[i]}
	}
	require.Equal(t, sv{"active", int64(10)}, got[1])
	require.Equal(t, sv{"inactive", int64(20)}, got[2])
	require.Equal(t, sv{"active", int64(30)}, got[3])
	require.Equal(t, sv{nil, int64(40)}, got[4]) // NULL status preserved
	require.Equal(t, sv{"archived", int64(5)}, got[5])

	// Reuse: a second SearchInto Resets out and refills (no stale rows accumulated).
	require.NoError(t, s.SearchInto(proc, Fulltext2Query{Pattern: []byte("x"), Algo: BM25}, rt, out))
	require.Equal(t, 5, out.Keys.N)
	require.Len(t, out.Dists, 5)

	// No requested INCLUDE columns → out.Include emptied.
	require.NoError(t, s.SearchInto(proc, Fulltext2Query{Pattern: []byte("x"), Algo: BM25},
		vectorindex.RuntimeConfig{Limit: 10}, out))
	require.Equal(t, 5, out.Keys.N)
	require.Empty(t, out.Include)

	// nil out → error, not a nil-deref.
	require.Error(t, s.SearchInto(proc, Fulltext2Query{Pattern: []byte("x")}, rt, nil))
}

// TestFulltext2SearchIntoNotLoaded / empty: the two prepare() early-outs on the SearchInto path.
func TestFulltext2SearchIntoNotLoadedAndEmpty(t *testing.T) {
	proc := newSearchProc(t)
	out := &vectorindex.SearchOutput{}

	// not loaded → error.
	s := NewFulltext2Search(TableConfig{IndexTable: "__store"})
	require.ErrorContains(t, s.SearchInto(proc, Fulltext2Query{Pattern: []byte("x")}, vectorindex.RuntimeConfig{Limit: 10}, out), "not loaded")

	// loaded but empty index → no rows, no error, out emptied.
	s2 := &Fulltext2Search{idx: NewIndex(nil, nil), loaded: true, cfg: TableConfig{IndexTable: "__store"}}
	require.NoError(t, s2.SearchInto(proc, Fulltext2Query{Pattern: []byte("x")}, vectorindex.RuntimeConfig{Limit: 10}, out))
}
