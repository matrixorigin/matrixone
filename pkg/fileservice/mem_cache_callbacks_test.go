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

package fileservice

import (
	"context"
	"fmt"
	"hash/maphash"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/matrixorigin/matrixone/pkg/fileservice/s3fifo"
	"github.com/stretchr/testify/require"
)

func newCallbackTestVector(cache *MemCache, path, text string) *IOVector {
	return &IOVector{FilePath: path, Entries: []IOEntry{{
		Size: int64(len(text)), CachedData: cache.CopyToCacheData(context.Background(), []byte(text)),
	}}}
}

func TestMemCachePostEvictOnly(t *testing.T) {
	ctx := context.Background()
	var events []string
	cache := NewMemCache(fscache.ConstCapacity(1024), &CacheCallbacks{
		PostEvict: []CacheCallbackFunc{func(_ fscache.CacheKey, value fscache.Data) {
			require.Equal(t, int32(2), value.(*Bytes).refs.Load())
			events = append(events, "evict:"+string(value.Bytes()))
		}},
	}, nil, "")
	defer cache.Close(ctx)
	v := newCallbackTestVector(cache, "object", "x")
	defer v.Release()
	require.NoError(t, cache.Update(ctx, v, false))
	require.Empty(t, events)
	require.NoError(t, cache.DeletePaths(ctx, []string{"object"}))
	require.Equal(t, []string{"evict:x"}, events)
	require.Equal(t, int32(1), v.Entries[0].CachedData.(*Bytes).refs.Load())
}

func TestMemCacheCallbackSelfDelete(t *testing.T) {
	for _, tc := range []struct {
		name           string
		withPostEvict  bool
		emptyPostEvict bool
	}{
		{name: "post_set_only"},
		{name: "post_set_and_evict", withPostEvict: true},
		{name: "empty_post_evict", withPostEvict: true, emptyPostEvict: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			var events []string
			var data *Bytes
			var cache *MemCache
			callbacks := &CacheCallbacks{PostSet: []CacheCallbackFunc{func(k fscache.CacheKey, _ fscache.Data) {
				events = append(events, "set:start")
				require.NoError(t, cache.DeletePaths(ctx, []string{k.Path}))
				require.Equal(t, int32(1), data.refs.Load())
				events = append(events, "set:end")
			}}}
			if tc.withPostEvict {
				callbacks.PostEvict = []CacheCallbackFunc{func(_ fscache.CacheKey, value fscache.Data) {
					if tc.emptyPostEvict {
						return
					}
					require.Same(t, data, value)
					require.Equal(t, int32(1), data.refs.Load())
					require.Equal(t, []byte("x"), value.Bytes())
					events = append(events, "evict")
				}}
			}
			cache = NewMemCache(fscache.ConstCapacity(1024), callbacks, nil, "")
			defer cache.Close(ctx)
			v := newCallbackTestVector(cache, "object", "x")
			data = v.Entries[0].CachedData.(*Bytes)
			released := false
			defer func() {
				if !released {
					v.Release()
				}
			}()
			require.NoError(t, cache.Update(ctx, v, false))
			wantEvents := []string{"set:start", "set:end"}
			if tc.withPostEvict && !tc.emptyPostEvict {
				wantEvents = append(wantEvents, "evict")
			}
			require.Equal(t, wantEvents, events)
			require.Equal(t, int32(1), data.refs.Load())
			v.Release()
			released = true
			require.Zero(t, data.refs.Load())
		})
	}
}

func TestMemCacheCallbackPanicReleasesPending(t *testing.T) {
	for _, tc := range []struct {
		name             string
		panicInPostSet   bool
		panicInPostEvict bool
		goexit           bool
	}{
		{name: "post_set", panicInPostSet: true},
		{name: "post_set_goexit", panicInPostSet: true, goexit: true},
		{name: "post_evict", panicInPostEvict: true},
		{name: "post_set_and_post_evict", panicInPostSet: true, panicInPostEvict: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			var cache *MemCache
			var events []string
			postSetArmed := true
			postEvictArmed := true
			cache = NewMemCache(fscache.ConstCapacity(1024), &CacheCallbacks{
				PostSet: []CacheCallbackFunc{func(k fscache.CacheKey, _ fscache.Data) {
					if k.Path != "object" || !postSetArmed {
						return
					}
					postSetArmed = false
					require.NoError(t, cache.DeletePaths(ctx, []string{k.Path, "other"}))
					if tc.panicInPostSet {
						if tc.goexit {
							runtime.Goexit()
						}
						panic("post-set panic")
					}
				}},
				PostEvict: []CacheCallbackFunc{func(k fscache.CacheKey, _ fscache.Data) {
					events = append(events, "evict:"+k.Path)
					if k.Path == "object" && tc.panicInPostEvict && postEvictArmed {
						postEvictArmed = false
						panic("post-evict panic")
					}
				}},
			}, nil, "")
			defer cache.Close(ctx)
			other := newCallbackTestVector(cache, "other", "o")
			defer other.Release()
			require.NoError(t, cache.Update(ctx, other, false))
			first := newCallbackTestVector(cache, "object", "x")
			firstReleased := false
			defer func() {
				if !firstReleased {
					first.Release()
				}
			}()
			if tc.goexit {
				done := make(chan struct{})
				var returned atomic.Bool
				go func() {
					defer close(done)
					_ = cache.Update(ctx, first, false)
					returned.Store(true)
				}()
				select {
				case <-done:
				case <-time.After(5 * time.Second):
					t.Fatal("Goexit cleanup did not finish")
				}
				require.False(t, returned.Load())
			} else {
				require.Panics(t, func() { _ = cache.Update(ctx, first, false) })
			}
			require.ElementsMatch(t, []string{"evict:object", "evict:other"}, events)
			firstData := first.Entries[0].CachedData.(*Bytes)
			require.Equal(t, int32(1), firstData.refs.Load())
			require.Equal(t, int32(1), other.Entries[0].CachedData.(*Bytes).refs.Load())
			second := newCallbackTestVector(cache, "object", "y")
			require.NoError(t, cache.Update(ctx, second, false))
			require.NoError(t, cache.DeletePaths(ctx, []string{"object"}))
			require.Equal(t, int32(1), second.Entries[0].CachedData.(*Bytes).refs.Load())
			second.Release()
			first.Release()
			firstReleased = true
			require.Zero(t, firstData.refs.Load())
		})
	}
}

func testCallbackCollisionShard(key fscache.CacheKey) uint64 {
	return maphash.Comparable(memCacheCallbackSeed, key) % 256
}

func testCallbackCollidingPath(t *testing.T, target fscache.CacheKey, collide bool) string {
	t.Helper()
	for i := 0; ; i++ {
		path := fmt.Sprintf("other-%d", i)
		key := fscache.CacheKey{Path: path, Sz: 1, Representation: rawCacheFormat}
		if (testCallbackCollisionShard(target) == testCallbackCollisionShard(key)) == collide {
			return path
		}
	}
}

func TestMemCacheCallbackDeleteOtherObject(t *testing.T) {
	for _, colliding := range []bool{false, true} {
		t.Run(fmt.Sprintf("colliding=%v", colliding), func(t *testing.T) {
			ctx := context.Background()
			var cache *MemCache
			var events []string
			target := fscache.CacheKey{Path: "object", Sz: 1, Representation: rawCacheFormat}
			otherPath := testCallbackCollidingPath(t, target, colliding)
			cache = NewMemCache(fscache.ConstCapacity(1024), &CacheCallbacks{
				PostSet: []CacheCallbackFunc{func(k fscache.CacheKey, _ fscache.Data) {
					if k.Path != target.Path {
						return
					}
					events = append(events, "set:start")
					require.NoError(t, cache.DeletePaths(ctx, []string{otherPath}))
					events = append(events, "set:end")
				}},
				PostEvict: []CacheCallbackFunc{func(k fscache.CacheKey, _ fscache.Data) {
					if k.Path == otherPath {
						events = append(events, "evict")
					}
				}},
			}, nil, "")
			defer cache.Close(ctx)
			other := newCallbackTestVector(cache, otherPath, "o")
			defer other.Release()
			require.NoError(t, cache.Update(ctx, other, false))
			object := newCallbackTestVector(cache, target.Path, "x")
			defer object.Release()
			require.NoError(t, cache.Update(ctx, object, false))
			require.Equal(t, []string{"set:start", "evict", "set:end"}, events)
			require.Equal(t, int32(1), other.Entries[0].CachedData.(*Bytes).refs.Load())
		})
	}
}

func TestMemCacheCallbackPostEvictReentrantDelete(t *testing.T) {
	ctx := context.Background()
	var cache *MemCache
	var events []string
	target := fscache.CacheKey{Path: "object", Sz: 1, Representation: rawCacheFormat}
	otherPath := testCallbackCollidingPath(t, target, true)
	cache = NewMemCache(fscache.ConstCapacity(1024), &CacheCallbacks{PostEvict: []CacheCallbackFunc{
		func(k fscache.CacheKey, _ fscache.Data) {
			if k.Path != target.Path {
				return
			}
			events = append(events, "object:first:start")
			require.NoError(t, cache.DeletePaths(ctx, []string{otherPath}))
			events = append(events, "object:first:end")
		},
		func(k fscache.CacheKey, _ fscache.Data) {
			if k.Path == target.Path {
				events = append(events, "object:second")
			}
		},
		func(k fscache.CacheKey, _ fscache.Data) {
			if k.Path == otherPath {
				events = append(events, "other")
			}
		},
	}}, nil, "")
	defer cache.Close(ctx)
	for _, path := range []string{target.Path, otherPath} {
		v := newCallbackTestVector(cache, path, "x")
		require.NoError(t, cache.Update(ctx, v, false))
		v.Release()
	}
	require.NoError(t, cache.DeletePaths(ctx, []string{target.Path}))
	require.Equal(t, []string{"object:first:start", "other", "object:first:end", "object:second"}, events)
}

func TestMemCacheCallbackBacklogBoundedByRemovedValues(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	started := make(chan struct{})
	unblock := make(chan struct{})
	unblockOnce := sync.OnceFunc(func() { close(unblock) })
	var evictions atomic.Int64
	cache := NewMemCache(fscache.ConstCapacity(1024), &CacheCallbacks{
		PostSet: []CacheCallbackFunc{func(fscache.CacheKey, fscache.Data) {
			close(started)
			<-unblock
		}},
		PostEvict: []CacheCallbackFunc{func(fscache.CacheKey, fscache.Data) { evictions.Add(1) }},
	}, nil, "")
	defer cache.Close(ctx)
	var workers sync.WaitGroup
	v := newCallbackTestVector(cache, "object", "x")
	defer v.Release()
	data := v.Entries[0].CachedData.(*Bytes)
	defer workers.Wait()
	defer unblockOnce()
	updateDone := make(chan error, 1)
	workers.Go(func() { updateDone <- cache.Update(ctx, v, false) })
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("PostSet did not start")
	}
	require.NoError(t, cache.DeletePaths(ctx, []string{"object"}))
	require.NoError(t, cache.DeletePaths(ctx, []string{"object"}))
	require.Zero(t, evictions.Load(), "PostEvict must wait for every PostSet callback")
	require.Equal(t, int32(1), data.refs.Load(), "the caller owns the only remaining reference")
	unblockOnce()
	select {
	case err := <-updateDone:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("deferred handoff did not finish")
	}
	require.Equal(t, int64(1), evictions.Load())
	require.Equal(t, int32(1), data.refs.Load())
}

func TestMemCachePostEvictOnlyBackpressureBoundsPending(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	started := make(chan struct{})
	unblock := make(chan struct{})
	unblockOnce := sync.OnceFunc(func() { close(unblock) })
	events := make(chan string, 2)
	cache := NewMemCache(fscache.ConstCapacity(1024), &CacheCallbacks{PostEvict: []CacheCallbackFunc{
		func(_ fscache.CacheKey, value fscache.Data) {
			text := string(value.Bytes())
			if text == "old" {
				close(started)
				<-unblock
			}
			events <- "evict:" + text
		},
	}}, nil, "")
	defer cache.Close(ctx)
	var workers sync.WaitGroup
	old := newCallbackTestVector(cache, "object", "old")
	require.NoError(t, cache.Update(ctx, old, false))
	oldData := old.Entries[0].CachedData.(*Bytes)
	old.Release()
	fresh := newCallbackTestVector(cache, "object", "new")
	defer fresh.Release()
	defer workers.Wait()
	defer unblockOnce()
	firstDeleteDone := make(chan error, 1)
	workers.Go(func() { firstDeleteDone <- cache.DeletePaths(ctx, []string{"object"}) })
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("first PostEvict did not start")
	}

	updateDone := make(chan error, 1)
	workers.Go(func() { updateDone <- cache.Update(ctx, fresh, false) })
	select {
	case err := <-updateDone:
		require.NoError(t, err, "insertion must not wait for PostEvict")
	case <-ctx.Done():
		t.Fatal("PostEvict-only insertion waited for the active callback")
	}
	secondDeleteDone := make(chan error, 1)
	workers.Go(func() { secondDeleteDone <- cache.DeletePaths(ctx, []string{"object"}) })
	require.Eventually(t, func() bool {
		for i := range cache.callbackShards {
			shard := &cache.callbackShards[i]
			shard.Lock()
			for _, s := range shard.active {
				if s.done != nil {
					shard.Unlock()
					return true
				}
			}
			shard.Unlock()
		}
		return false
	}, time.Second, time.Millisecond, "second removal must enter backpressure")
	select {
	case err := <-secondDeleteDone:
		require.NoError(t, err)
		t.Fatal("same-key removal returned before the active PostEvict finished")
	default:
	}
	unblockOnce()
	for _, done := range []<-chan error{firstDeleteDone, secondDeleteDone} {
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-ctx.Done():
			t.Fatal("removal did not finish")
		}
	}
	require.NotEmpty(t, events)
	require.Equal(t, "evict:old", <-events)
	require.NotEmpty(t, events)
	require.Equal(t, "evict:new", <-events)
	require.Zero(t, oldData.refs.Load())
	require.Equal(t, int32(1), fresh.Entries[0].CachedData.(*Bytes).refs.Load())
}

func TestMemCachePostEvictOnlyReinsertDuringCallback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	started := make(chan struct{})
	unblock := make(chan struct{})
	unblockOnce := sync.OnceFunc(func() { close(unblock) })

	events := make(chan string, 2)
	cache := NewMemCache(fscache.ConstCapacity(1024), &CacheCallbacks{PostEvict: []CacheCallbackFunc{
		func(_ fscache.CacheKey, value fscache.Data) {
			text := string(value.Bytes())
			if text == "old" {
				close(started)
				<-unblock
			}
			events <- "evict:" + text
		},
	}}, nil, "")
	defer cache.Close(ctx)
	var workers sync.WaitGroup
	first := newCallbackTestVector(cache, "object", "old")
	defer first.Release()
	second := newCallbackTestVector(cache, "object", "new")
	defer second.Release()
	require.NoError(t, cache.Update(ctx, first, false))
	defer workers.Wait()
	defer unblockOnce()
	deleteDone := make(chan error, 1)
	workers.Go(func() { deleteDone <- cache.DeletePaths(ctx, []string{"object"}) })
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("old PostEvict did not start")
	}
	updated := make(chan error, 1)
	workers.Go(func() { updated <- cache.Update(ctx, second, false) })
	select {
	case err := <-updated:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("insertion waited for PostEvict")
	}
	unblockOnce()
	select {
	case err := <-deleteDone:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("old PostEvict did not finish")
	}
	require.NotEmpty(t, events)
	require.Equal(t, "evict:old", <-events)
	readVector := &IOVector{FilePath: "object", Entries: []IOEntry{{Size: 3}}}
	require.NoError(t, cache.Read(ctx, readVector))
	require.True(t, readVector.Entries[0].done)
	require.NotNil(t, readVector.Entries[0].CachedData)
	require.Equal(t, []byte("new"), readVector.Entries[0].CachedData.Bytes())
	readVector.Release()
	require.NoError(t, cache.DeletePaths(ctx, []string{"object"}))
	require.NotEmpty(t, events)
	require.Equal(t, "evict:new", <-events)
}

func TestMemCacheCallbackReinsertAfterSelfDelete(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var cache *MemCache
	var second *IOVector
	var events []string
	var workers sync.WaitGroup
	secondDone := make(chan error, 1)
	cache = NewMemCache(fscache.ConstCapacity(1024), &CacheCallbacks{
		PostSet: []CacheCallbackFunc{func(k fscache.CacheKey, value fscache.Data) {
			text := string(value.Bytes())
			events = append(events, "set:"+text)
			if text != "old" {
				return
			}
			require.NoError(t, cache.DeletePaths(ctx, []string{k.Path}))
			workers.Go(func() { secondDone <- cache.Update(ctx, second, false) })
			require.Eventually(t, func() bool {
				_, cached := cache.cache.(*s3fifo.DataCache).CurrentSeq(k)
				return cached
			}, 5*time.Second, time.Millisecond)
			events = append(events, "set:old:return")
		}},
		PostEvict: []CacheCallbackFunc{func(_ fscache.CacheKey, value fscache.Data) {
			events = append(events, "evict:"+string(value.Bytes()))
		}},
	}, nil, "")
	defer cache.Close(ctx)
	first := newCallbackTestVector(cache, "object", "old")
	defer first.Release()
	second = newCallbackTestVector(cache, "object", "new")
	defer second.Release()
	defer workers.Wait()
	require.NoError(t, cache.Update(ctx, first, false))
	select {
	case err := <-secondDone:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("reinserting update did not finish")
	}
	require.Equal(t, []string{"set:old", "set:old:return", "set:new"}, events)
	require.Equal(t, int32(1), first.Entries[0].CachedData.(*Bytes).refs.Load())
	require.Equal(t, int32(2), second.Entries[0].CachedData.(*Bytes).refs.Load())
	readVector := &IOVector{FilePath: "object", Entries: []IOEntry{{Size: 3}}}
	defer readVector.Release()
	require.NoError(t, cache.Read(ctx, readVector))
	require.True(t, readVector.Entries[0].done)
	require.NotNil(t, readVector.Entries[0].CachedData)
	require.Equal(t, []byte("new"), readVector.Entries[0].CachedData.Bytes())
}

// A replacement is visible in the index before its OnInsert can run. A
// PostSet that deletes its own path can therefore remove a different value.
func TestMemCachePostSetDeletesReplacement(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	started := make(chan struct{})
	resume := make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	var cache *MemCache
	key := fscache.CacheKey{Path: "object", Sz: 1}
	events := make(chan string, 8)
	cache = NewMemCache(fscache.ConstCapacity(1024), &CacheCallbacks{
		PostSet: []CacheCallbackFunc{func(k fscache.CacheKey, d fscache.Data) {
			events <- "set:" + string(d.Bytes())
			if string(d.Bytes()) != "a" {
				return
			}
			close(started)
			select {
			case <-resume:
			case <-ctx.Done():
				return
			}
			cache.cache.DeletePaths(ctx, []string{k.Path})
			events <- "returned"
		}},
		PostEvict: []CacheCallbackFunc{func(_ fscache.CacheKey, d fscache.Data) {
			events <- "evict:" + string(d.Bytes())
		}},
	}, nil, "")
	a := cache.CopyToCacheData(ctx, []byte("a")).(*Bytes)
	b := cache.CopyToCacheData(ctx, []byte("b")).(*Bytes)
	var workers sync.WaitGroup
	defer func() {
		release()
		done := make(chan struct{})
		go func() { workers.Wait(); close(done) }()
		select {
		case <-done:
			cache.Close(context.WithoutCancel(ctx))
			a.Release()
			b.Release()
		case <-time.After(time.Second):
			t.Error("cache callbacks did not drain")
		}
	}()
	insert := func(d *Bytes) <-chan error {
		done := make(chan error, 1)
		workers.Go(func() { _, err := cache.cache.Set(ctx, key, d); done <- err })
		return done
	}
	first := insert(a)
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("initial PostSet did not start")
	}
	cache.cache.DeletePaths(ctx, []string{key.Path})
	second := insert(b)
	require.Eventually(t, func() bool {
		_, ok := cache.cache.(*s3fifo.DataCache).CurrentSeq(key)
		return ok
	}, time.Second, time.Millisecond)
	release()
	for _, done := range []<-chan error{first, second} {
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-ctx.Done():
			t.Fatal("PostSet waited for its own return while deleting a replacement")
		}
	}
	close(events)
	var got []string
	for event := range events {
		got = append(got, event)
	}
	require.Equal(t, []string{"set:a", "returned", "evict:a"}, got)
	require.Zero(t, cache.cache.Used())
	require.Equal(t, int32(1), a.refs.Load())
	require.Equal(t, int32(1), b.refs.Load())
	require.Empty(t, cache.callbackShard(key).active)
}

// A replacement may lose its cache reference before the old callback
// returns. Only a still-current value may be announced, even on panic.
func TestMemCacheCallbackPendingSetLifetime(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprintf("panic=%v", fail), func(t *testing.T) {
			ctx := t.Context()
			var cache *MemCache
			key := fscache.CacheKey{Path: "object", Sz: 1}
			var events []string
			var fresh *Bytes
			insert := func(text string) *Bytes {
				d := cache.CopyToCacheData(ctx, []byte(text)).(*Bytes)
				requireDataCacheSet(t, cache.cache, ctx, key, d)
				d.Release()
				return d
			}
			cache = NewMemCache(fscache.ConstCapacity(1024), &CacheCallbacks{
				PostSet: []CacheCallbackFunc{func(k fscache.CacheKey, d fscache.Data) {
					events = append(events, "set:"+string(d.Bytes()))
				}},
				PostEvict: []CacheCallbackFunc{func(k fscache.CacheKey, d fscache.Data) {
					events = append(events, "evict:"+string(d.Bytes()))
					if string(d.Bytes()) != "a" {
						return
					}
					stale := insert("b")
					cache.cache.DeletePaths(ctx, []string{k.Path})
					require.Zero(t, stale.refs.Load())
					fresh = insert("c")
					require.Equal(t, int32(1), fresh.refs.Load())
					events = append(events, "return")
					if fail {
						panic("eviction")
					}
				}},
			}, nil, "")
			defer cache.Close(ctx)
			a := insert("a")
			remove := func() { cache.cache.DeletePaths(ctx, []string{key.Path}) }
			if fail {
				require.PanicsWithValue(t, "eviction", remove)
			} else {
				remove()
			}
			require.Zero(t, a.refs.Load())
			require.Equal(t, int32(1), fresh.refs.Load())
			remove()
			require.Zero(t, fresh.refs.Load())
			require.Equal(t, []string{"set:a", "evict:a", "return", "set:c", "evict:c"}, events)
			require.Empty(t, cache.callbackShard(key).active)
		})
	}
}
