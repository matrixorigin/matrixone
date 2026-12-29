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
	"bytes"
	"context"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/stretchr/testify/require"
)

const evictNestedReadPolicy = SkipFullFilePreloads | SkipMemoryCacheReads

func newEvictNestedVector(cached bool) *IOVector {
	entry := IOEntry{Offset: 1, Size: 2}
	if cached {
		entry.ToCacheData = CacheOriginalData
	}
	return &IOVector{FilePath: "object", Policy: evictNestedReadPolicy, Entries: []IOEntry{entry}}
}

func evictNestedCached(ctx context.Context, fs FileService) bool {
	probe := &IOVector{FilePath: "object", Entries: []IOEntry{{Offset: 1, Size: 2}}}
	defer probe.Release()
	return TryReadMemoryCache(ctx, fs, probe)
}

type evictNestedResult struct {
	err    error
	data   []byte
	cached bool
}

func awaitEvictNested[T any](t *testing.T, ctx context.Context, done <-chan T) T {
	t.Helper()
	select {
	case result := <-done:
		return result
	case <-ctx.Done():
		t.Fatalf("nested-read scenario did not reach its next transition: %v", ctx.Err())
		var zero T
		return zero
	}
}

func TestLocalFSPostEvictNestedReadDuringUpdate(t *testing.T) {
	testPostEvictRead(t, true, false, false)
}

func TestS3FSPostEvictNestedReadJoinedBeforeUpdate(t *testing.T) {
	testPostEvictRead(t, false, true, false)
}

func TestMemoryCachePostEvictOnlyCallbackReadDoesNotJoinCacheUpdate(t *testing.T) {
	testPostEvictRead(t, false, false, false)
}

func TestLocalFSPostEvictNestedReadWithPostSet(t *testing.T) {
	testPostEvictRead(t, true, false, true)
}

func TestS3FSPostEvictNestedReadWithPostSet(t *testing.T) {
	testPostEvictRead(t, false, true, true)
}

// In the pre-publication case the callback must join the merge before the
// leader can update the cache. In the other cases it starts after publication.
func testPostEvictRead(t *testing.T, local, beforeUpdate, withPostSet bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	callbackStarted := make(chan struct{})
	startNested := make(chan struct{})
	nestedDone := make(chan evictNestedResult, 1)
	outerDone := make(chan error, 1)
	evictDone := make(chan error, 1)
	nestedWait := WithEventLogger(ctx)
	var callbackOnce sync.Once
	var fs FileService
	callbacks := CacheCallbacks{PostEvict: []CacheCallbackFunc{func(fscache.CacheKey, fscache.Data) {
		callbackOnce.Do(func() {
			close(callbackStarted)
			select {
			case <-startNested:
			case <-ctx.Done():
				nestedDone <- evictNestedResult{err: ctx.Err()}
				return
			}
			nestedCtx, nestedCancel := context.WithTimeout(nestedWait, 8*time.Second)
			defer nestedCancel()

			vector := newEvictNestedVector(false)
			err := fs.Read(nestedCtx, vector)
			result := evictNestedResult{err: err, cached: vector.Entries[0].CachedData != nil}
			if result.cached {
				result.data = bytes.Clone(vector.Entries[0].CachedData.Bytes())
			} else {
				result.data = bytes.Clone(vector.Entries[0].Data)
			}
			vector.Release()
			nestedDone <- result
		})
	}}}
	var sets atomic.Int32
	if withPostSet {
		callbacks.PostSet = []CacheCallbackFunc{func(fscache.CacheKey, fscache.Data) { sets.Add(1) }}
	}
	var mem *MemCache
	gate := &evictReadStorage{outerStarted: make(chan struct{}), releaseOuter: make(chan struct{})}
	release := sync.OnceFunc(func() { close(gate.releaseOuter) })
	if local {
		l, err := NewLocalFS(ctx, "local", t.TempDir(), CacheConfig{MemoryCapacity: ptrTo(toml.ByteSize(64 << 20)), CacheCallbacks: callbacks}, nil)
		require.NoError(t, err)
		fs, mem = l, l.memCache
	} else {
		f, err := NewS3FS(ctx, ObjectStorageArguments{Name: "s3", Endpoint: "disk", Bucket: t.TempDir()}, CacheConfig{
			DiskCapacity: ptrTo[toml.ByteSize](0), MemoryCapacity: ptrTo(toml.ByteSize(64 << 20)), CacheCallbacks: callbacks,
		}, nil, false, false)
		require.NoError(t, err)
		fs, mem = f, f.memCache
	}
	start := sync.OnceFunc(func() { close(startNested) })
	var workers sync.WaitGroup
	var outer, warm *IOVector
	outerReleased := false
	warmReleased := false
	t.Cleanup(func() {
		start()
		release()
		cancel()
		done := make(chan struct{})
		go func() {
			workers.Wait()
			close(done)
		}()
		select {
		case <-done:
			if warm != nil && !warmReleased {
				warm.Release()
			}
			if outer != nil && !outerReleased {
				outer.Release()
			}
			mem.cache.Flush(context.WithoutCancel(ctx))
		case <-time.After(5 * time.Second):
			t.Error("nested-read workers did not finish during cleanup")
			return
		}
		fs.Close(context.WithoutCancel(ctx))
	})

	require.NoError(t, fs.Write(ctx, IOVector{
		FilePath: "object",
		Policy:   SkipAllCache,
		Entries:  []IOEntry{{Size: 4, Data: []byte("abcd")}},
	}))
	warm = newEvictNestedVector(true)
	require.NoError(t, fs.Read(ctx, warm))
	require.NotNil(t, warm.Entries[0].CachedData)
	require.Equal(t, "bc", string(warm.Entries[0].CachedData.Bytes()))
	warmData := warm.Entries[0].CachedData.(*Bytes)
	warm.Release()
	warmReleased = true
	require.True(t, evictNestedCached(ctx, fs))
	if f, ok := fs.(*S3FS); ok {
		gate.ObjectStorage = f.server.raw
		f.server.raw = gate
	}
	if !beforeUpdate {
		release()
	}

	workers.Add(1)
	go func() {
		defer workers.Done()
		evictDone <- mem.DeletePaths(ctx, []string{"object"})
	}()
	awaitEvictNested(t, ctx, callbackStarted)

	outer = newEvictNestedVector(true)
	workers.Add(1)
	go func() {
		defer workers.Done()
		outerDone <- fs.Read(ctx, outer)
	}()
	if beforeUpdate {
		awaitEvictNested(t, ctx, gate.outerStarted)
		start()
		require.Eventually(t, func() bool { return loggedMergeWait(nestedWait) }, 5*time.Second, time.Millisecond, "nested read did not join the leader")
		require.Equal(t, int32(1), gate.reads.Load())
		release()
	} else {
		require.Eventually(t, func() bool { return evictNestedCached(ctx, fs) }, 5*time.Second, time.Millisecond, "outer value was not published")
		start()
	}
	nested := awaitEvictNested(t, ctx, nestedDone)
	evictErr := awaitEvictNested(t, ctx, evictDone)
	outerErr := awaitEvictNested(t, ctx, outerDone)
	require.NoError(t, nested.err)
	require.NoError(t, evictErr)
	require.NoError(t, outerErr)
	if withPostSet {
		require.Equal(t, int32(2), sets.Load(), "both warm and fresh values must be announced")
	}
	require.False(t, nested.cached, "the callback read must not insert into the cache")
	require.Equal(t, "bc", string(nested.data))
	require.NotNil(t, outer.Entries[0].CachedData)
	require.Equal(t, "bc", string(outer.Entries[0].CachedData.Bytes()))
	require.Zero(t, warmData.refs.Load(), "the warm value must be released after its eviction")

	outerData := outer.Entries[0].CachedData.(*Bytes)
	require.Equal(t, int32(2), outerData.refs.Load(), "caller and cache each retain the fresh value")
	require.NoError(t, mem.DeletePaths(ctx, []string{"object"}))
	require.Zero(t, mem.cache.Used())
	require.Equal(t, int32(1), outerData.refs.Load(), "only the caller retains the removed fresh value")
	outer.Release()
	outerReleased = true
	require.Zero(t, outerData.refs.Load())
	if !local {
		require.Equal(t, int32(2), gate.reads.Load(), "both reads must reach storage")
	}
}

type evictReadStorage struct {
	ObjectStorage
	outerStarted chan struct{}
	releaseOuter chan struct{}
	reads        atomic.Int32
}

func (s *evictReadStorage) Read(ctx context.Context, key string, min, max *int64) (io.ReadCloser, error) {
	if s.reads.Add(1) == 1 {
		close(s.outerStarted)
		select {
		case <-s.releaseOuter:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return s.ObjectStorage.Read(ctx, key, min, max)
}
