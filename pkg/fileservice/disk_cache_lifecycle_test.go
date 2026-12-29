// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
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
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	metric "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/stretchr/testify/require"
)

// Lifecycle tests use explicit phase barriers. This timeout is only a hang
// guard for a broken transition, so leave enough room for a loaded race/CI
// worker to schedule the goroutine that owns the release edge.
const diskCacheLifecycleTestTimeout = 5 * time.Second

type panickingDiskCacheCallbackPanicValue struct{}

func (panickingDiskCacheCallbackPanicValue) String() string {
	panic("panic value String must not run")
}

func newLifecycleTestDiskCache(t *testing.T) *DiskCache {
	t.Helper()
	cache, err := NewDiskCache(
		context.Background(),
		t.TempDir(),
		fscache.ConstCapacity(1<<20),
		nil,
		false,
		nil,
		"",
	)
	require.NoError(t, err)
	t.Cleanup(func() {
		cache.Close(context.Background())
	})
	return cache
}

type notifyingDiskCacheLocker struct {
	sync.Mutex
	unlocked chan struct{}
}

type blockingDiskCacheWriter struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

// installBlockedDiskCacheFileSync isolates lifecycle scheduling from real
// filesystem sync latency. The injected call still marks the exact finalizer
// phase and blocks until released; normal cache writes retain the production
// file.Sync implementation.
func installBlockedDiskCacheFileSync(cache *DiskCache) (<-chan struct{}, func()) {
	started := make(chan struct{})
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	cache.fileSync = func(*os.File) error {
		close(started)
		<-release
		return nil
	}
	return started, unblock
}

func (w *blockingDiskCacheWriter) Write(p []byte) (int, error) {
	w.once.Do(func() { close(w.started) })
	<-w.release
	return len(p), nil
}

func (l *notifyingDiskCacheLocker) Unlock() {
	l.Mutex.Unlock()
	select {
	case l.unlocked <- struct{}{}:
	default:
	}
}

func installNotifyingDiskCacheLocker(cache *DiskCache) *notifyingDiskCacheLocker {
	locker := &notifyingDiskCacheLocker{unlocked: make(chan struct{}, 16)}
	for i := range cache.updatingPaths {
		cache.updatingPaths[i].cond = sync.Cond{L: locker}
	}
	return locker
}

func activeDiskCacheReadGenerations(cache *DiskCache) int {
	total := 0
	for i := range cache.updatingPaths {
		shard := &cache.updatingPaths[i]
		shard.cond.L.Lock()
		total += len(shard.readGenerations)
		shard.cond.L.Unlock()
	}
	return total
}

func requireDiskCacheUnlock(t *testing.T, locker *notifyingDiskCacheLocker) {
	t.Helper()
	select {
	case <-locker.unlocked:
	case <-time.After(diskCacheLifecycleTestTimeout):
		t.Fatal("disk-cache operation did not reach the expected wait phase")
	}
}

func TestDiskCacheIOEntryWaitHonorsCancellation(t *testing.T) {
	cache := newLifecycleTestDiskCache(t)
	locker := installNotifyingDiskCacheLocker(cache)
	diskPath := rangeFilePath(cache.rangeDirectory("foo"), IOEntry{Offset: 0, Size: 1})
	release := cache.startUpdate(diskPath)
	requireDiskCacheUnlock(t, locker)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- cache.Read(ctx, &IOVector{
			FilePath: "foo",
			Entries:  []IOEntry{{Offset: 0, Size: 1}},
		})
	}()
	requireDiskCacheUnlock(t, locker)
	cancel()

	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(diskCacheLifecycleTestTimeout):
		release()
		<-done
		t.Fatal("canceled disk-cache read remained blocked by an IOEntry update")
	}
	release()
}

func TestDiskCacheIOEntryWaitIsBoundedDuringAsyncFinalize(t *testing.T) {
	cache := newLifecycleTestDiskCache(t)
	originalShortWait := shortIOWaitDuration
	shortIOWaitDuration = 5 * time.Millisecond
	t.Cleanup(func() { shortIOWaitDuration = originalShortWait })

	syncStarted, unblock := installBlockedDiskCacheFileSync(cache)
	t.Cleanup(unblock)
	require.NoError(t, cache.Update(context.Background(), &IOVector{
		FilePath: "foo",
		Entries:  []IOEntry{{Offset: 0, Size: 1, Data: []byte("x")}},
	}, true))
	select {
	case <-syncStarted:
	case <-time.After(diskCacheLifecycleTestTimeout):
		t.Fatal("async IOEntry finalizer did not start")
	}

	vector := &IOVector{FilePath: "foo", Entries: []IOEntry{{Offset: 0, Size: 1}}}
	readDone := make(chan error, 1)
	go func() { readDone <- cache.Read(context.Background(), vector) }()
	select {
	case err := <-readDone:
		defer vector.Release()
		require.NoError(t, err)
	case <-time.After(diskCacheLifecycleTestTimeout):
		unblock()
		<-readDone
		vector.Release()
		t.Fatal("IOEntry cache read waited for async disk finalization")
	}
	require.False(t, vector.Entries[0].done)

	unblock()
	flushCtx, cancel := context.WithTimeout(context.Background(), diskCacheLifecycleTestTimeout)
	defer cancel()
	cache.Flush(flushCtx)
	require.NoError(t, flushCtx.Err())
	require.NoError(t, cache.Read(context.Background(), vector))
	require.True(t, vector.Entries[0].done)
	require.Equal(t, []byte("x"), vector.Entries[0].Data)
}

func TestDiskCacheReadSharesDownloadWaitAcrossEntries(t *testing.T) {
	cache := newLifecycleTestDiskCache(t)
	temp := filepath.Join(t.TempDir(), "partial")
	require.NoError(t, os.WriteFile(temp, []byte("abc"), 0600))
	path := cache.pathForFile("obj")
	synctest.Test(t, func(t *testing.T) {
		release := cache.startUpdate(path)
		defer release()
		download := cache.startDownload(path, temp)
		require.NotNil(t, download)
		defer cache.finishDownload(path, download)
		download.advance(3)

		// A distant range declines immediately. Two nearby misses share one
		// wait, and a subsequent hit must still read the staged prefix.
		v := &IOVector{FilePath: "obj", Entries: []IOEntry{
			{Offset: 100 << 20, Size: 1},
			{Offset: 10, Size: 1},
			{Offset: 20, Size: 1},
			{Offset: 1, Size: 2},
		}}
		defer v.Release()
		budget := cache.downloads.rangeCost.cost(1) + cache.downloadMaxExtraWait
		start := time.Now()
		require.NoError(t, cache.Read(t.Context(), v))
		require.Equal(t, budget, time.Since(start))
		require.True(t, v.downloadDeclined)
		for i := range 3 {
			require.False(t, v.Entries[i].done)
		}
		require.True(t, v.Entries[3].done)
		require.Equal(t, []byte("bc"), v.Entries[3].Data)

		// A separate read has its own budget and can join the same download.
		next := &IOVector{FilePath: "obj", Entries: []IOEntry{{Offset: 10, Size: 1}}}
		defer next.Release()
		start = time.Now()
		require.NoError(t, cache.Read(t.Context(), next))
		require.Equal(t, budget, time.Since(start))
	})
}

func TestDownloadReadWaitResetsForNewDownload(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var waits downloadReadWait
		first := &objectDownload{changed: make(chan struct{})}
		start := time.Now()
		require.False(t, waits.waitFor(t.Context(), first, 5, time.Second))
		require.Equal(t, time.Second, time.Since(start))

		// A larger estimate extends the budget only by the difference.
		require.False(t, waits.waitFor(t.Context(), first, 9, 3*time.Second))
		require.Equal(t, 3*time.Second, time.Since(start))

		replacement := &objectDownload{changed: make(chan struct{})}
		require.False(t, waits.waitFor(t.Context(), replacement, 2, time.Second))
		require.Equal(t, 4*time.Second, time.Since(start))
	})
}

func TestDiskCacheReadSharesWaitBudgetAcrossEntries(t *testing.T) {
	originalShortWait := shortIOWaitDuration
	shortIOWaitDuration = 20 * time.Millisecond
	t.Cleanup(func() { shortIOWaitDuration = originalShortWait })

	for _, tc := range []struct {
		name      string
		holdPaths func(*DiskCache, []IOEntry) []string
	}{
		{
			name: "full file",
			holdPaths: func(cache *DiskCache, _ []IOEntry) []string {
				return []string{cache.pathForFile("foo")}
			},
		},
		{
			name: "distinct ranges",
			holdPaths: func(cache *DiskCache, entries []IOEntry) []string {
				paths := make([]string, 0, len(entries))
				for _, entry := range entries {
					paths = append(paths, rangeFilePath(cache.rangeDirectory("foo"), entry))
				}
				return paths
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// The cache uses the process-wide allocator. Initialize it outside the
			// virtual clock so its channels can also be used by later tests.
			cache := newLifecycleTestDiskCache(t)
			synctest.Test(t, func(t *testing.T) {
				entries := make([]IOEntry, 64)
				for i := range entries {
					entries[i] = IOEntry{Offset: int64(i), Size: 1}
				}

				var releases []func()
				for _, path := range tc.holdPaths(cache, entries) {
					releases = append(releases, cache.startUpdate(path))
				}
				releaseAll := sync.OnceFunc(func() {
					for _, release := range releases {
						release()
					}
				})
				t.Cleanup(releaseAll)

				ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
				defer cancel()
				started := time.Now()
				require.NoError(t, cache.Read(ctx, &IOVector{
					FilePath: "foo",
					Entries:  entries,
				}))
				require.NoError(t, ctx.Err(), "one Read exhausted a per-entry wait budget")
				require.Equal(t, shortIOWaitDuration, time.Since(started), "all contended paths share one timer budget")
				releaseAll()
			})
		})
	}
}

func TestDiskCacheSynchronousUpdateWaitHonorsCancellation(t *testing.T) {
	cache := newLifecycleTestDiskCache(t)
	locker := installNotifyingDiskCacheLocker(cache)
	diskPath := rangeFilePath(cache.rangeDirectory("foo"), IOEntry{Offset: 0, Size: 1})
	release := cache.startUpdate(diskPath)
	requireDiskCacheUnlock(t, locker)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- cache.Update(ctx, &IOVector{
			FilePath: "foo",
			Entries:  []IOEntry{{Offset: 0, Size: 1, Data: []byte("x")}},
		}, false)
	}()
	requireDiskCacheUnlock(t, locker)
	cancel()

	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(diskCacheLifecycleTestTimeout):
		release()
		<-done
		t.Fatal("canceled disk-cache update remained blocked by another update")
	}
	release()
}

func TestDiskCacheDeletePathsWaitHonorsCancellation(t *testing.T) {
	cache := newLifecycleTestDiskCache(t)
	locker := installNotifyingDiskCacheLocker(cache)
	release := cache.startUpdate(cache.pathForFile("foo"))
	requireDiskCacheUnlock(t, locker)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- cache.DeletePaths(ctx, []string{"foo"})
	}()
	requireDiskCacheUnlock(t, locker)
	cancel()

	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(diskCacheLifecycleTestTimeout):
		release()
		<-done
		t.Fatal("canceled disk-cache delete remained blocked by an update")
	}
	release()
}

func TestDiskCacheCleanupDoesNotBlockIndependentPath(t *testing.T) {
	cache := newLifecycleTestDiskCache(t)
	cleanupEntered := make(chan struct{})
	releaseCleanup := make(chan struct{})
	doneFirst := cache.startUpdateWithCleanup("first", func() error {
		close(cleanupEntered)
		<-releaseCleanup
		return nil
	})
	firstDone := make(chan error, 1)
	go func() {
		firstDone <- doneFirst()
	}()
	<-cleanupEntered

	secondStarted := make(chan func(), 1)
	go func() {
		secondStarted <- cache.startUpdate("second")
	}()

	select {
	case doneSecond := <-secondStarted:
		doneSecond()
	case <-time.After(diskCacheLifecycleTestTimeout):
		close(releaseCleanup)
		require.NoError(t, <-firstDone)
		doneSecond := <-secondStarted
		doneSecond()
		t.Fatal("cleanup for one path held the global update lock")
	}
	close(releaseCleanup)
	require.NoError(t, <-firstDone)
}

func TestDiskCacheCleanupKeepsSamePathExcluded(t *testing.T) {
	cache := newLifecycleTestDiskCache(t)
	cleanupEntered := make(chan struct{})
	releaseCleanup := make(chan struct{})
	doneFirst := cache.startUpdateWithCleanup("same", func() error {
		close(cleanupEntered)
		<-releaseCleanup
		return nil
	})
	firstDone := make(chan error, 1)
	go func() {
		firstDone <- doneFirst()
	}()
	<-cleanupEntered

	waitCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := cache.startUpdateWithCleanupContext(waitCtx, "same", nil)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	close(releaseCleanup)
	require.NoError(t, <-firstDone)
	doneSecond, err := cache.startUpdateWithCleanupContext(context.Background(), "same", nil)
	require.NoError(t, err)
	require.NoError(t, doneSecond())
}

func TestDiskCacheEvictionTransfersToCleanupOwner(t *testing.T) {
	cache := newLifecycleTestDiskCache(t)
	ctx := context.Background()
	diskPath := cache.pathForFile("foo")
	require.NoError(t, os.WriteFile(diskPath, []byte("payload"), 0o644))
	cache.cache.Set(ctx, diskPath, struct{}{}, int64(len("payload")))

	cleanupObservedIndex := make(chan bool, 1)
	releaseCleanup := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(releaseCleanup) })
	t.Cleanup(unblock)
	doneUpdate := cache.startUpdateWithCleanup(diskPath, func() error {
		cleanupObservedIndex <- cache.cache.Contains(diskPath)
		<-releaseCleanup
		return nil
	})
	updateDone := make(chan error, 1)
	go func() { updateDone <- doneUpdate() }()

	select {
	case contained := <-cleanupObservedIndex:
		require.True(t, contained)
	case <-time.After(diskCacheLifecycleTestTimeout):
		t.Fatal("cleanup owner did not reach its index check")
	}

	cache.cache.ForceEvictWithWait(ctx, int64(len("payload")))
	require.False(t, cache.cache.Contains(diskPath))
	unblock()
	select {
	case err := <-updateDone:
		require.NoError(t, err)
	case <-time.After(diskCacheLifecycleTestTimeout):
		t.Fatal("cleanup owner did not release the path")
	}
	_, err := os.Stat(diskPath)
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestDiskCacheEvictionTransfersToPlainPathOwner(t *testing.T) {
	cache := newLifecycleTestDiskCache(t)
	ctx := context.Background()
	diskPath := cache.pathForFile("foo")
	require.NoError(t, os.WriteFile(diskPath, []byte("payload"), 0o644))
	cache.cache.Set(ctx, diskPath, struct{}{}, int64(len("payload")))

	release := cache.startUpdate(diskPath)
	releaseOnce := sync.OnceFunc(release)
	t.Cleanup(releaseOnce)
	cache.cache.ForceEvictWithWait(ctx, int64(len("payload")))
	require.False(t, cache.cache.Contains(diskPath))
	_, err := os.Stat(diskPath)
	require.NoError(t, err)

	releaseOnce()
	_, err = os.Stat(diskPath)
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestDiskCacheOpenReaderCannotReindexEvictedPath(t *testing.T) {
	tests := []struct {
		name  string
		evict func(context.Context, *DiskCache, string)
	}{
		{
			name: "Delete",
			evict: func(ctx context.Context, cache *DiskCache, diskPath string) {
				cache.cache.Delete(ctx, diskPath)
			},
		},
		{
			name: "ForceEvict",
			evict: func(ctx context.Context, cache *DiskCache, _ string) {
				cache.cache.ForceEvictWithWait(ctx, cache.cache.Used())
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cache := newLifecycleTestDiskCache(t)
			ctx := context.Background()
			require.NoError(t, cache.SetFile(ctx, "foo", func(context.Context) (io.ReadCloser, error) {
				return io.NopCloser(strings.NewReader("ab")), nil
			}))

			diskPath := cache.pathForFile("foo")
			writer := &blockingDiskCacheWriter{
				started: make(chan struct{}),
				release: make(chan struct{}),
			}
			releaseWriter := sync.OnceFunc(func() { close(writer.release) })
			vector := &IOVector{
				FilePath: "foo",
				Entries: []IOEntry{
					{Offset: 0, Size: 1, WriterForRead: writer},
					{Offset: 1, Size: 1},
				},
			}
			readDone := make(chan struct{})
			var readErr error
			go func() {
				defer close(readDone)
				readErr = cache.Read(ctx, vector)
			}()
			t.Cleanup(func() {
				releaseWriter()
				select {
				case <-readDone:
					vector.Release()
				case <-time.After(diskCacheLifecycleTestTimeout):
					t.Error("disk-cache reader did not finish during cleanup")
				}
			})

			select {
			case <-writer.started:
			case <-time.After(diskCacheLifecycleTestTimeout):
				t.Fatal("disk-cache reader did not open the full-file cache entry")
			}
			test.evict(ctx, cache, diskPath)
			require.False(t, cache.cache.Contains(diskPath))
			_, err := os.Stat(diskPath)
			require.ErrorIs(t, err, os.ErrNotExist)

			releaseWriter()
			select {
			case <-readDone:
				require.NoError(t, readErr)
			case <-time.After(diskCacheLifecycleTestTimeout):
				t.Fatal("disk-cache reader did not finish after eviction")
			}
			require.True(t, vector.Entries[0].done)
			require.True(t, vector.Entries[1].done)
			require.Equal(t, []byte("b"), vector.Entries[1].Data)
			require.False(t, cache.cache.Contains(diskPath))
			_, err = os.Stat(diskPath)
			require.ErrorIs(t, err, os.ErrNotExist)
			require.Zero(t, activeDiskCacheReadGenerations(cache))
		})
	}
}

// A reader that indexes a path again after it left the index, before its eviction starts,
// keeps the file: the eviction removes a file only while its path is not indexed.
func TestDiskCacheReindexBeforeEvictionStartKeepsFile(t *testing.T) {
	tests := []struct {
		name  string
		evict func(context.Context, *DiskCache, string)
	}{
		{
			name: "Delete",
			evict: func(ctx context.Context, cache *DiskCache, diskPath string) {
				cache.cache.Delete(ctx, diskPath)
			},
		},
		{
			name: "ForceEvict",
			evict: func(ctx context.Context, cache *DiskCache, _ string) {
				cache.cache.ForceEvictWithWait(ctx, cache.cache.Used())
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cache := newLifecycleTestDiskCache(t)
			ctx := context.Background()
			require.NoError(t, cache.SetFile(ctx, "foo", func(context.Context) (io.ReadCloser, error) {
				return io.NopCloser(strings.NewReader("ab")), nil
			}))
			diskPath := cache.pathForFile("foo")

			entered := make(chan struct{})
			release := make(chan struct{})
			cache.beforeEvictionStart = func(path string) {
				if path == diskPath {
					close(entered)
					<-release
				}
			}
			evicted := make(chan struct{})
			go func() {
				defer close(evicted)
				test.evict(ctx, cache, diskPath)
			}()
			select {
			case <-entered:
			case <-time.After(diskCacheLifecycleTestTimeout):
				t.Fatal("the eviction did not start")
			}
			require.False(t, cache.cache.Contains(diskPath))

			vector := &IOVector{FilePath: "foo", Entries: []IOEntry{{Offset: 1, Size: 1}}}
			defer vector.Release()
			require.NoError(t, cache.Read(ctx, vector))
			require.True(t, vector.Entries[0].done)
			require.Equal(t, []byte("b"), vector.Entries[0].Data)
			require.True(t, cache.cache.Contains(diskPath), "the reader indexed the path again")

			close(release)
			select {
			case <-evicted:
			case <-time.After(diskCacheLifecycleTestTimeout):
				t.Fatal("the eviction did not finish")
			}
			require.True(t, cache.cache.Contains(diskPath))
			_, err := os.Stat(diskPath)
			require.NoError(t, err, "the indexed file is kept")
			require.False(t, cache.isUpdating(diskPath))
		})
	}
}

func TestDiskCacheCurrentReaderReindexesUntrackedPath(t *testing.T) {
	cache := newLifecycleTestDiskCache(t)
	ctx := context.Background()
	diskPath := cache.pathForFile("foo")
	require.NoError(t, os.WriteFile(diskPath, []byte("ab"), 0o644))
	require.False(t, cache.cache.Contains(diskPath))

	vector := &IOVector{
		FilePath: "foo",
		Entries:  []IOEntry{{Offset: 1, Size: 1}},
	}
	defer vector.Release()
	require.NoError(t, cache.Read(ctx, vector))
	require.True(t, vector.Entries[0].done)
	require.Equal(t, []byte("b"), vector.Entries[0].Data)
	require.True(t, cache.cache.Contains(diskPath))
	_, err := os.Stat(diskPath)
	require.NoError(t, err)
	require.Zero(t, activeDiskCacheReadGenerations(cache))
}

func TestDiskCacheCompletedOwnerCannotReleaseNextGeneration(t *testing.T) {
	cache := newLifecycleTestDiskCache(t)
	doneFirst := cache.startUpdate("same")
	doneFirst()

	doneSecond := cache.startUpdate("same")
	doneFirst()
	require.True(t, cache.isUpdating("same"))
	doneSecond()
	require.False(t, cache.isUpdating("same"))
}

func TestDiskCacheAsyncUpdateReturnsBeforePathAvailable(t *testing.T) {
	cache := newLifecycleTestDiskCache(t)
	// This test owns the scheduling gates, not the filesystem's sync latency.
	syncStarted, unblockSync := installBlockedDiskCacheFileSync(cache)
	t.Cleanup(unblockSync)
	diskPath := rangeFilePath(cache.rangeDirectory("foo"), IOEntry{Offset: 0, Size: 1})
	release := cache.startUpdate(diskPath)
	t.Cleanup(release)
	data := []byte("x")
	written := make(chan IOEntry, 1)
	ctx := OnDiskCacheWritten(context.Background(), func(_ string, entry IOEntry) {
		written <- entry
	})

	done := make(chan error, 1)
	go func() {
		done <- cache.Update(ctx, &IOVector{
			FilePath: "foo",
			Entries:  []IOEntry{{Offset: 0, Size: 1, Data: data}},
		}, true)
	}()

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(diskCacheLifecycleTestTimeout):
		t.Fatal("async disk-cache update waited for the current path owner")
	}

	select {
	case <-written:
		t.Fatal("async callback ran before the cache file was written")
	default:
	}
	data[0] = 'y'
	release()
	select {
	case <-syncStarted:
	case <-time.After(diskCacheLifecycleTestTimeout):
		t.Fatal("async disk-cache update did not reach finalization after path release")
	}
	select {
	case <-written:
		t.Fatal("async callback ran before cache finalization completed")
	default:
	}
	unblockSync()
	flushCtx, cancel := context.WithTimeout(context.Background(), diskCacheLifecycleTestTimeout)
	defer cancel()
	cache.Flush(flushCtx)
	require.NoError(t, flushCtx.Err())
	// Flush drains pending writes, but callbacks run independently afterward.
	select {
	case writtenEntry := <-written:
		require.Equal(t, []byte("x"), writtenEntry.Data)
	case <-time.After(diskCacheLifecycleTestTimeout):
		t.Fatal("async disk-cache update did not deliver its completion callback")
	}

	vector := &IOVector{FilePath: "foo", Entries: []IOEntry{{Offset: 0, Size: 1}}}
	defer vector.Release()
	require.NoError(t, cache.Read(context.Background(), vector))
	require.True(t, vector.Entries[0].done)
	require.Equal(t, []byte("x"), vector.Entries[0].Data)
}

func TestDiskCacheAsyncCallbackCanReenterCompletionMethods(t *testing.T) {
	for _, test := range []struct {
		name string
		call func(context.Context, *DiskCache)
	}{
		{
			name: "flush",
			call: func(ctx context.Context, cache *DiskCache) { cache.Flush(ctx) },
		},
		{
			name: "close",
			call: func(ctx context.Context, cache *DiskCache) { cache.Close(ctx) },
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			cache := newLifecycleTestDiskCache(t)
			callbackCtx, cancel := context.WithCancel(context.Background())
			defer cancel()
			callbackStarted := make(chan struct{})
			callbackDone := make(chan struct{})
			ctx := OnDiskCacheWritten(context.Background(), func(string, IOEntry) {
				close(callbackStarted)
				test.call(callbackCtx, cache)
				close(callbackDone)
			})

			require.NoError(t, cache.Update(ctx, &IOVector{
				FilePath: "foo",
				Entries:  []IOEntry{{Offset: 0, Size: 1, Data: []byte("x")}},
			}, true))
			select {
			case <-callbackStarted:
			case <-time.After(diskCacheLifecycleTestTimeout):
				t.Fatal("async callback did not start")
			}
			select {
			case <-callbackDone:
			case <-time.After(diskCacheLifecycleTestTimeout):
				cancel()
				<-callbackDone
				t.Fatalf("async callback deadlocked while reentering %s", test.name)
			}
			require.Eventually(t, func() bool {
				cache.async.mu.Lock()
				defer cache.async.mu.Unlock()
				return len(cache.async.slots) == 0 && cache.async.mu.pendingBytes == 0
			}, diskCacheLifecycleTestTimeout, time.Millisecond)
		})
	}
}

func TestDiskCacheAsyncCallbackPanicIsContained(t *testing.T) {
	cache := newLifecycleTestDiskCache(t)
	cache.fileSync = func(*os.File) error { return nil }
	panicCountBefore := promtestutil.ToFloat64(metric.FSDiskCacheAsyncCallbackPanicCounter)

	var callbackOrder []string
	record := func(value string) {
		callbackOrder = append(callbackOrder, value)
	}
	firstCtx := OnDiskCacheWritten(context.Background(), func(string, IOEntry) {
		record("panicking callback")
		panic("injected async disk-cache callback panic")
	})
	firstCtx = OnDiskCacheWritten(firstCtx, func(string, IOEntry) {
		record("same update after panic")
		panic(panickingDiskCacheCallbackPanicValue{})
	})
	firstCtx = OnDiskCacheWritten(firstCtx, func(string, IOEntry) {
		record("same update after unformattable panic")
	})
	nextUpdateDone := make(chan struct{})
	secondCtx := OnDiskCacheWritten(context.Background(), func(string, IOEntry) {
		record("next update after panic")
		close(nextUpdateDone)
	})

	require.NoError(t, cache.Update(firstCtx, &IOVector{
		FilePath: "first",
		Entries:  []IOEntry{{Offset: 0, Size: 1, Data: []byte("x")}},
	}, true))
	require.NoError(t, cache.Update(secondCtx, &IOVector{
		FilePath: "second",
		Entries:  []IOEntry{{Offset: 0, Size: 1, Data: []byte("y")}},
	}, true))
	select {
	case <-nextUpdateDone:
	case <-time.After(diskCacheLifecycleTestTimeout):
		t.Fatal("callback panic stopped the ordered callback chain")
	}
	require.Equal(t, []string{
		"panicking callback",
		"same update after panic",
		"same update after unformattable panic",
		"next update after panic",
	}, callbackOrder)
	require.Equal(t, panicCountBefore+2,
		promtestutil.ToFloat64(metric.FSDiskCacheAsyncCallbackPanicCounter))
	require.Eventually(t, func() bool {
		cache.async.mu.Lock()
		defer cache.async.mu.Unlock()
		return len(cache.async.mu.pending) == 0 &&
			len(cache.async.slots) == 0 &&
			cache.async.mu.pendingBytes == 0
	}, diskCacheLifecycleTestTimeout, time.Millisecond)
}

func TestDiskCacheAsyncCallbacksRemainOrderedAndBounded(t *testing.T) {
	cache := newLifecycleTestDiskCache(t)
	cache.fileSync = func(*os.File) error { return nil }
	releaseCallbacks := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(releaseCallbacks) })
	t.Cleanup(unblock)
	callbackStarted := make(chan struct{})
	var startedOnce sync.Once
	var callbackMu sync.Mutex
	var callbackPaths []string
	ctx := OnDiskCacheWritten(context.Background(), func(filePath string, _ IOEntry) {
		startedOnce.Do(func() { close(callbackStarted) })
		<-releaseCallbacks
		callbackMu.Lock()
		callbackPaths = append(callbackPaths, filePath)
		callbackMu.Unlock()
	})

	expectedPaths := make([]string, 0, cap(cache.async.slots))
	for i := 0; i < cap(cache.async.slots); i++ {
		filePath := fmt.Sprintf("file-%02d", i)
		expectedPaths = append(expectedPaths, filePath)
		require.NoError(t, cache.Update(ctx, &IOVector{
			FilePath: filePath,
			Entries:  []IOEntry{{Offset: 0, Size: 1, Data: []byte("x")}},
		}, true))
	}
	select {
	case <-callbackStarted:
	case <-time.After(diskCacheLifecycleTestTimeout):
		t.Fatal("async callback did not start")
	}
	// Flush completes when all writes drain; callbacks remain deliberately
	// outside that barrier. Do not turn scheduler latency into the oracle by
	// applying a lifecycle-test deadline to this contract.
	cache.Flush(context.Background())

	require.NoError(t, cache.Update(ctx, &IOVector{
		FilePath: "overflow",
		Entries:  []IOEntry{{Offset: 0, Size: 1, Data: []byte("y")}},
	}, true))
	cache.async.mu.Lock()
	require.Empty(t, cache.async.mu.pending)
	require.Len(t, cache.async.slots, cap(cache.async.slots))
	require.Equal(t, int64(cap(cache.async.slots)), cache.async.mu.pendingBytes)
	require.Equal(t, int64(1), cache.async.mu.dropped)
	cache.async.mu.Unlock()

	unblock()
	require.Eventually(t, func() bool {
		cache.async.mu.Lock()
		defer cache.async.mu.Unlock()
		return len(cache.async.slots) == 0 && cache.async.mu.pendingBytes == 0
	}, diskCacheLifecycleTestTimeout, time.Millisecond)
	callbackMu.Lock()
	require.Equal(t, expectedPaths, callbackPaths)
	callbackMu.Unlock()
}

func TestDiskCacheAsyncSetFileReturnsBeforeFinalize(t *testing.T) {
	cache := newLifecycleTestDiskCache(t)
	syncStarted, unblock := installBlockedDiskCacheFileSync(cache)
	t.Cleanup(unblock)

	readerOpened := false
	require.NoError(t, cache.setFile(
		context.Background(),
		"foo",
		func(context.Context) (io.ReadCloser, error) {
			readerOpened = true
			return io.NopCloser(strings.NewReader("payload")), nil
		},
		true, fscache.ReadVersion{},
	))
	require.True(t, readerOpened)
	select {
	case <-syncStarted:
	case <-time.After(diskCacheLifecycleTestTimeout):
		t.Fatal("async full-file finalizer did not start")
	}

	diskPath := cache.pathForFile("foo")
	_, err := os.Stat(diskPath)
	require.ErrorIs(t, err, os.ErrNotExist)
	require.True(t, cache.isUpdating(diskPath))

	duplicateReaderOpened := false
	require.NoError(t, cache.setFile(
		context.Background(),
		"foo",
		func(context.Context) (io.ReadCloser, error) {
			duplicateReaderOpened = true
			return io.NopCloser(strings.NewReader("duplicate")), nil
		},
		true, fscache.ReadVersion{},
	))
	require.False(t, duplicateReaderOpened)

	unblock()
	flushCtx, cancel := context.WithTimeout(context.Background(), diskCacheLifecycleTestTimeout)
	defer cancel()
	cache.Flush(flushCtx)
	require.NoError(t, flushCtx.Err())
	require.False(t, cache.isUpdating(diskPath))
	data, err := os.ReadFile(diskPath)
	require.NoError(t, err)
	require.Equal(t, []byte("payload"), data)
	require.False(t, cache.writeFailures.failed.Load())
}

func TestDiskCacheAsyncSetFileSkipsSourceWhenFinalizeCapacityIsFull(t *testing.T) {
	cache := newLifecycleTestDiskCache(t)
	for i := 0; i < cap(cache.async.slots); i++ {
		cache.async.slots <- struct{}{}
	}
	t.Cleanup(func() {
		for i := 0; i < cap(cache.async.slots); i++ {
			<-cache.async.slots
		}
	})

	readerOpened := false
	require.NoError(t, cache.setFile(
		context.Background(),
		"foo",
		func(context.Context) (io.ReadCloser, error) {
			readerOpened = true
			return io.NopCloser(strings.NewReader("payload")), nil
		},
		true, fscache.ReadVersion{},
	))
	require.False(t, readerOpened)
	require.False(t, cache.isUpdating(cache.pathForFile("foo")))
	require.Equal(t, int64(1), cache.async.mu.dropped)
}

func TestDiskCacheAsyncSetFileSourceErrorReleasesOwnership(t *testing.T) {
	cache := newLifecycleTestDiskCache(t)
	expectedErr := io.ErrUnexpectedEOF
	err := cache.setFile(
		context.Background(),
		"foo",
		func(context.Context) (io.ReadCloser, error) {
			return nil, expectedErr
		},
		true, fscache.ReadVersion{},
	)
	require.ErrorIs(t, err, expectedErr)
	require.False(t, cache.isUpdating(cache.pathForFile("foo")))
	require.Empty(t, cache.async.slots)
	cache.async.mu.Lock()
	require.Empty(t, cache.async.mu.pending)
	cache.async.mu.Unlock()
	require.False(t, cache.writeFailures.failed.Load())
}

func TestDiskCacheAsyncSetFileFinalizeErrorIsFailOpenAndObservable(t *testing.T) {
	cache := newLifecycleTestDiskCache(t)
	core, logs := observer.New(zap.DebugLevel)
	cache.writeFailures.logger = logutil.NewRateLimitedLoggerWithConfig(
		zap.New(core),
		logutil.RateLimitedLoggerConfig{MaxKeys: 1},
	)
	cache.fileSync = func(*os.File) error { return os.ErrPermission }

	require.NoError(t, cache.setFile(
		context.Background(),
		"foo",
		func(context.Context) (io.ReadCloser, error) {
			return io.NopCloser(strings.NewReader("payload")), nil
		},
		true, fscache.ReadVersion{},
	))
	flushCtx, cancel := context.WithTimeout(context.Background(), diskCacheLifecycleTestTimeout)
	defer cancel()
	cache.Flush(flushCtx)
	require.NoError(t, flushCtx.Err())
	require.Zero(t, cache.async.mu.stagedBytes)
	require.Equal(t, 1, logs.FilterMessage("write disk cache error").Len())
	require.True(t, cache.writeFailures.failed.Load())
	require.False(t, cache.isUpdating(cache.pathForFile("foo")))
	require.Empty(t, cache.async.slots)
	_, err := os.Stat(cache.pathForFile("foo"))
	require.ErrorIs(t, err, os.ErrNotExist)
}

// Close stops new foreground fills and drains a fill admitted before the seal.
func TestDiskCacheCloseDrainsForeground(t *testing.T) {
	// The process-wide allocator must not be initialized inside a bubble.
	_ = DefaultCacheDataAllocator()
	synctest.Test(t, func(t *testing.T) {
		cache := newLifecycleTestDiskCache(t)
		update := func(key string) error {
			return cache.Update(t.Context(), &IOVector{
				FilePath: key,
				Entries:  []IOEntry{{Size: 3, Data: []byte("old")}},
			}, false)
		}
		started, resume := make(chan struct{}), make(chan struct{})
		release := sync.OnceFunc(func() { close(resume) })
		defer release()
		var syncs atomic.Int32
		cache.fileSync = func(*os.File) error {
			if syncs.Add(1) == 1 {
				close(started)
				<-resume
			}
			return nil
		}
		writer := make(chan error, 1)
		go func() {
			writer <- update("admitted")
		}()
		<-started

		expired, expire := context.WithCancel(context.Background())
		expire()
		cache.Close(expired)
		lateUpdateErr := update("late")
		opened := false
		lateSetErr := cache.SetFile(context.Background(), "late-file", func(context.Context) (io.ReadCloser, error) {
			opened = true
			return io.NopCloser(strings.NewReader("old")), nil
		})
		closed := make(chan struct{})
		go func() {
			cache.Close(context.Background())
			close(closed)
		}()
		synctest.Wait()
		returned := false
		select {
		case <-closed:
			returned = true
		default:
		}
		release()
		require.NoError(t, <-writer)
		<-closed

		require.NoError(t, lateUpdateErr)
		require.NoError(t, lateSetErr)
		require.False(t, returned, "Close returned before the admitted Update released its temporary file")
		require.False(t, opened, "SetFile opened its source after Close started")
		require.EqualValues(t, 1, syncs.Load(), "a late foreground fill reached file sync")

		second, err := NewDiskCache(context.Background(), cache.path, fscache.ConstCapacity(1<<20), nil, false, nil, "")
		require.NoError(t, err)
		t.Cleanup(func() { second.Close(context.Background()) })
		for _, key := range []string{"late", "late-file"} {
			v := &IOVector{FilePath: key, Entries: []IOEntry{{Size: 3}}}
			err := second.Read(context.Background(), v)
			hit := v.Entries[0].WasFromCache()
			v.Release()
			require.NoError(t, err)
			require.False(t, hit, "%s survived directory handoff", key)
		}
	})
}

func TestDiskCacheForegroundCallbackMayClose(t *testing.T) {
	cache := newLifecycleTestDiskCache(t)
	closeCtx, cancel := context.WithTimeout(t.Context(), diskCacheLifecycleTestTimeout)
	defer cancel()
	called := false
	ctx := OnDiskCacheWritten(t.Context(), func(string, IOEntry) {
		cache.Close(closeCtx)
		called = true
	})
	require.NoError(t, cache.Update(ctx, &IOVector{
		FilePath: "key",
		Entries:  []IOEntry{{Size: 3, Data: []byte("old")}},
	}, false))
	require.True(t, called)
	require.NoError(t, closeCtx.Err(), "callback waited for its own Update")
}

func TestDiskCacheCloseDrainsQueuedFileFinalize(t *testing.T) {
	cache := newLifecycleTestDiskCache(t)
	syncStarted, unblock := installBlockedDiskCacheFileSync(cache)
	t.Cleanup(unblock)

	open := func(value string) func(context.Context) (io.ReadCloser, error) {
		return func(context.Context) (io.ReadCloser, error) {
			return io.NopCloser(strings.NewReader(value)), nil
		}
	}
	require.NoError(t, cache.setFile(context.Background(), "first", open("first"), true, fscache.ReadVersion{}))
	firstPath := cache.pathForFile("first")
	select {
	case <-syncStarted:
	case <-time.After(diskCacheLifecycleTestTimeout):
		t.Fatal("first full-file finalizer did not start")
	}
	require.NoError(t, cache.setFile(context.Background(), "queued", open("queued"), true, fscache.ReadVersion{}))
	queuedPath := cache.pathForFile("queued")
	require.True(t, cache.isUpdating(queuedPath))
	// Canceling a queued finalizer only cleans its temporary artifact; it must
	// not claim that a previous disk-write failure recovered.
	cache.writeFailures.failed.Store(true)
	locker := installNotifyingDiskCacheLocker(cache)

	closeCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	cache.Close(closeCtx)
	require.ErrorIs(t, closeCtx.Err(), context.DeadlineExceeded)
	// A timed-out Close starts the background drain but does not join it. Wait
	// for the queued finalizer to release its path explicitly before inspecting
	// the cleanup result; the first finalizer is still blocked in file.Sync, so
	// this unlock can only come from the queued finalizer's doneUpdate path.
	requireDiskCacheUnlock(t, locker)
	require.False(t, cache.isUpdating(queuedPath))
	require.True(t, cache.writeFailures.failed.Load())
	_, err := os.Stat(queuedPath)
	require.ErrorIs(t, err, os.ErrNotExist)

	unblock()
	finishCtx, finishCancel := context.WithTimeout(context.Background(), diskCacheLifecycleTestTimeout)
	defer finishCancel()
	cache.Close(finishCtx)
	require.NoError(t, finishCtx.Err())
	require.False(t, cache.isUpdating(firstPath))
	require.False(t, cache.isUpdating(queuedPath))
	cache.async.mu.Lock()
	require.Empty(t, cache.async.mu.pending)
	cache.async.mu.Unlock()
	require.Empty(t, cache.async.slots)
	select {
	case <-cache.async.done:
	default:
		t.Fatal("successful Close did not join the async finalizer generation")
	}
	for _, diskPath := range []string{firstPath, queuedPath} {
		_, err := os.Stat(diskPath)
		require.ErrorIs(t, err, os.ErrNotExist)
	}
	tempFiles, err := filepath.Glob(filepath.Join(cache.path, "*"+cacheFileTempSuffix))
	require.NoError(t, err)
	require.Empty(t, tempFiles)
	require.True(t, cache.writeFailures.failed.Load())
}

func TestDiskCacheCloseOwnsAsyncLoaderGeneration(t *testing.T) {
	dir := t.TempDir()
	diskPath := filepath.Join(dir, "fullfoo"+cacheFileSuffix)
	require.NoError(t, os.WriteFile(diskPath, []byte("old"), 0o644))

	loaderReachedEviction := make(chan struct{})
	releaseLoader := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(releaseLoader) })
	t.Cleanup(unblock)
	var capacityCalls atomic.Int32
	var signalLoader sync.Once
	capacity := func() int64 {
		if capacityCalls.Add(1) > 1 {
			signalLoader.Do(func() { close(loaderReachedEviction) })
			<-releaseLoader
			return 0
		}
		return 1 << 20
	}

	oldCache, err := NewDiskCache(
		context.Background(),
		dir,
		capacity,
		nil,
		true,
		nil,
		"",
	)
	require.NoError(t, err)
	t.Cleanup(func() {
		unblock()
		cleanupCtx, cleanupCancel := context.WithTimeout(
			context.Background(),
			diskCacheLifecycleTestTimeout,
		)
		defer cleanupCancel()
		oldCache.Close(cleanupCtx)
	})
	select {
	case <-loaderReachedEviction:
	case <-time.After(diskCacheLifecycleTestTimeout):
		t.Fatal("async loader did not reach eviction")
	}

	expiredCtx, expiredCancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer expiredCancel()
	oldCache.Close(expiredCtx)
	require.ErrorIs(t, expiredCtx.Err(), context.DeadlineExceeded)
	select {
	case <-oldCache.load.done:
		t.Fatal("Close returned before the old loader generation stopped")
	default:
	}

	unblock()
	finishCtx, finishCancel := context.WithTimeout(context.Background(), diskCacheLifecycleTestTimeout)
	defer finishCancel()
	oldCache.Close(finishCtx)
	require.NoError(t, finishCtx.Err())
	select {
	case <-oldCache.load.done:
	default:
		t.Fatal("successful Close did not join the old loader generation")
	}

	require.NoError(t, os.WriteFile(diskPath, []byte("new"), 0o644))
	newCache, err := NewDiskCache(
		context.Background(),
		dir,
		fscache.ConstCapacity(1<<20),
		nil,
		false,
		nil,
		"",
	)
	require.NoError(t, err)
	t.Cleanup(func() { newCache.Close(context.Background()) })
	require.True(t, newCache.cache.Contains(diskPath))

	// Late calls on the retired cache must leave the replacement file alone.
	require.ErrorIs(t, oldCache.DeletePaths(t.Context(), []string{"foo"}), os.ErrClosed)
	target := make(chan int64, 1)
	oldCache.Evict(t.Context(), target)
	require.Len(t, target, 1)
	require.Zero(t, <-target)
	data, err := os.ReadFile(diskPath)
	require.NoError(t, err)
	require.Equal(t, []byte("new"), data)
}

func TestDiskCacheLoadCacheKeepsForegroundDirectory(t *testing.T) {
	cache := newLifecycleTestDiskCache(t)
	foregroundDir := filepath.Dir(cache.pathForFile("foo/bar"))

	writerReachedTempFileCreate := make(chan struct{})
	releaseWriter := make(chan struct{})
	unblockWriter := sync.OnceFunc(func() { close(releaseWriter) })
	cache.beforeCacheTempFileCreate = func() {
		close(writerReachedTempFileCreate)
		<-releaseWriter
	}
	writerDone := make(chan struct{})
	writerResult := make(chan struct {
		file *os.File
		err  error
	}, 1)
	go func() {
		defer close(writerDone)
		file, err := cache.createCacheTempFile(foregroundDir)
		writerResult <- struct {
			file *os.File
			err  error
		}{file: file, err: err}
	}()
	t.Cleanup(func() {
		unblockWriter()
		<-writerDone
	})
	select {
	case <-writerReachedTempFileCreate:
	case <-time.After(diskCacheLifecycleTestTimeout):
		t.Fatal("foreground cache write did not reach temporary file creation")
	}

	loaderReachedDirectoryCleanup := make(chan struct{})
	cache.beforeLoadDirectoryCleanup = func(path string) {
		if path == foregroundDir {
			close(loaderReachedDirectoryCleanup)
		}
	}
	loadDone := make(chan struct{})
	go func() {
		cache.loadCache(context.Background())
		close(loadDone)
	}()
	t.Cleanup(func() {
		unblockWriter()
		<-loadDone
	})
	select {
	case <-loaderReachedDirectoryCleanup:
	case <-time.After(diskCacheLifecycleTestTimeout):
		t.Fatal("disk-cache loader did not process the foreground directory")
	}

	unblockWriter()
	result := <-writerResult
	if result.file != nil {
		t.Cleanup(func() { _ = result.file.Close() })
	}
	require.NoError(t, result.err)
	require.NoError(t, result.file.Close())
	<-loadDone
	require.DirExists(t, foregroundDir)

	cache.beforeLoadDirectoryCleanup = nil
	staleDir := filepath.Join(cache.path, "stale")
	require.NoError(t, os.MkdirAll(staleDir, 0o755))
	cache.loadCache(context.Background())
	_, err := os.Stat(staleDir)
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestDiskCacheCloseCancelsActiveFileFinalizeBeforePublish(t *testing.T) {
	cache := newLifecycleTestDiskCache(t)
	syncStarted, unblock := installBlockedDiskCacheFileSync(cache)
	t.Cleanup(unblock)

	require.NoError(t, cache.setFile(
		context.Background(),
		"active",
		func(context.Context) (io.ReadCloser, error) {
			return io.NopCloser(strings.NewReader("payload")), nil
		},
		true, fscache.ReadVersion{},
	))
	select {
	case <-syncStarted:
	case <-time.After(diskCacheLifecycleTestTimeout):
		t.Fatal("async full-file finalizer did not start")
	}

	closeCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	cache.Close(closeCtx)
	require.ErrorIs(t, closeCtx.Err(), context.DeadlineExceeded)
	unblock()

	finishCtx, finishCancel := context.WithTimeout(context.Background(), diskCacheLifecycleTestTimeout)
	defer finishCancel()
	cache.Close(finishCtx)
	require.NoError(t, finishCtx.Err())
	diskPath := cache.pathForFile("active")
	require.False(t, cache.isUpdating(diskPath))
	_, err := os.Stat(diskPath)
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestDiskCacheCloseWinsAtFilePublicationBoundary(t *testing.T) {
	cache := newLifecycleTestDiskCache(t)
	publicationReached := make(chan struct{})
	releasePublication := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(releasePublication) })
	t.Cleanup(unblock)
	cache.beforeFilePublication = func() {
		close(publicationReached)
		<-releasePublication
	}

	require.NoError(t, cache.setFile(
		context.Background(),
		"boundary",
		func(context.Context) (io.ReadCloser, error) {
			return io.NopCloser(strings.NewReader("payload")), nil
		},
		true, fscache.ReadVersion{},
	))
	select {
	case <-publicationReached:
	case <-time.After(diskCacheLifecycleTestTimeout):
		t.Fatal("async finalizer did not reach the publication boundary")
	}

	closeCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	cache.Close(closeCtx)
	require.ErrorIs(t, closeCtx.Err(), context.DeadlineExceeded)
	unblock()

	finishCtx, finishCancel := context.WithTimeout(context.Background(), diskCacheLifecycleTestTimeout)
	defer finishCancel()
	cache.Close(finishCtx)
	require.NoError(t, finishCtx.Err())
	diskPath := cache.pathForFile("boundary")
	require.False(t, cache.isUpdating(diskPath))
	_, err := os.Stat(diskPath)
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestDiskCachePublicationClaimWinsBeforeClose(t *testing.T) {
	cache := newLifecycleTestDiskCache(t)
	// This test owns the publication/Close linearization boundary. Keep the
	// unrelated persistence syscall out of that ownership contract; the real
	// file.Sync path is covered by the dedicated error and finalize tests.
	cache.fileSync = func(*os.File) error { return nil }
	diskPath := cache.pathForFile("claimed")
	require.True(t, cache.tryReserveAsyncFileFinalize(diskPath))
	var releaseReservationOnce sync.Once
	releaseReservation := func() {
		releaseReservationOnce.Do(func() {
			cache.releaseAsyncFileFinalizeReservation(diskPath)
		})
	}
	// Own the reservation immediately. The worker below takes this ownership
	// over only after all setup succeeds, and the once keeps failure cleanup
	// from racing with worker cleanup.
	t.Cleanup(releaseReservation)
	doneUpdate, ok := cache.tryStartUpdateWithCleanup(
		diskPath,
		func() error { return cache.removeUnindexedFile(diskPath) },
	)
	require.True(t, ok)
	var doneUpdateOnce sync.Once
	var doneUpdateErr error
	finishUpdate := func() error {
		doneUpdateOnce.Do(func() {
			doneUpdateErr = doneUpdate()
		})
		return doneUpdateErr
	}
	// Register ownership cleanup in reservation -> update -> temp order.
	// Cleanup runs in reverse registration order, so every failure path releases
	// resources in temp -> update -> reservation order, matching the successful
	// finalizer path.
	t.Cleanup(func() { _ = finishUpdate() })
	tempFile, err := os.CreateTemp(cache.path, "claimed-*"+cacheFileTempSuffix)
	require.NoError(t, err)
	var cleanupTempOnce sync.Once
	var cleanupTempErr error
	cleanupTemp := func() error {
		cleanupTempOnce.Do(func() {
			cleanupTempErr = cleanupDiskCacheTempFile(tempFile)
		})
		return cleanupTempErr
	}
	t.Cleanup(func() { _ = cleanupTemp() })
	_, err = tempFile.WriteString("payload")
	require.NoError(t, err)

	claimReached := make(chan struct{})
	releaseClaim := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(releaseClaim) })
	finalizeDone := make(chan error, 1)
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		finalizeErr := cache.finalizeFile(
			cache.async.ctx,
			diskPath,
			tempFile,
			func() bool {
				claimed := cache.claimAsyncPublication(diskPath)
				close(claimReached)
				<-releaseClaim
				return claimed
			},
		)
		cleanupErr := errors.Join(cleanupTemp(), finishUpdate())
		releaseReservation()
		finalizeDone <- errors.Join(finalizeErr, cleanupErr)
	}()
	// Always release the barrier before waiting for the worker. If the test
	// fails before the normal release, this cleanup still lets the worker finish
	// before the fallback temp/update/reservation cleanups run.
	t.Cleanup(func() {
		unblock()
		select {
		case <-workerDone:
		case <-time.After(diskCacheLifecycleTestTimeout):
			t.Fatal("publication finalizer did not finish during test cleanup")
		}
	})
	claimObserved := false
	claimWaitTimedOut := false
	select {
	case <-claimReached:
		claimObserved = true
	case err := <-finalizeDone:
		require.NoError(t, err, "publication finalizer exited before the claim barrier")
		select {
		case <-claimReached:
			claimObserved = true
		default:
		}
	case <-time.After(diskCacheLifecycleTestTimeout):
		claimWaitTimedOut = true
		unblock()
		select {
		case err := <-finalizeDone:
			require.NoError(t, err)
			select {
			case <-claimReached:
				claimObserved = true
			default:
			}
		case <-time.After(diskCacheLifecycleTestTimeout):
			t.Fatal("async finalizer did not claim the publication generation")
		}
	}
	require.True(t, claimObserved, "async finalizer did not claim the publication generation")
	if claimWaitTimedOut {
		t.Fatal("async finalizer did not claim the publication generation within the guard")
	}

	closeCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	cache.Close(closeCtx)
	require.ErrorIs(t, closeCtx.Err(), context.DeadlineExceeded)
	unblock()
	select {
	case err := <-finalizeDone:
		require.NoError(t, err)
	case <-time.After(diskCacheLifecycleTestTimeout):
		t.Fatal("claimed publication did not complete")
	}

	finishCtx, finishCancel := context.WithTimeout(context.Background(), diskCacheLifecycleTestTimeout)
	defer finishCancel()
	cache.Close(finishCtx)
	require.NoError(t, finishCtx.Err())
	data, err := os.ReadFile(diskPath)
	require.NoError(t, err)
	require.Equal(t, []byte("payload"), data)
}

func TestDiskCacheCloseTracksReservedFileFinalize(t *testing.T) {
	cache := newLifecycleTestDiskCache(t)
	reader, writer := io.Pipe()
	readerOpened := make(chan struct{})
	closeWriter := sync.OnceFunc(func() { _ = writer.Close() })
	t.Cleanup(closeWriter)
	setFileDone := make(chan error, 1)
	go func() {
		setFileDone <- cache.setFile(
			context.Background(),
			"reserved",
			func(context.Context) (io.ReadCloser, error) {
				close(readerOpened)
				return reader, nil
			},
			true, fscache.ReadVersion{},
		)
	}()
	select {
	case <-readerOpened:
	case <-time.After(diskCacheLifecycleTestTimeout):
		closeWriter()
		<-setFileDone
		t.Fatal("async full-file source reader did not open")
	}

	const numClosers = 4
	closeResults := make(chan error, numClosers)
	for i := 0; i < numClosers; i++ {
		go func() {
			closeCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			cache.Close(closeCtx)
			closeResults <- closeCtx.Err()
		}()
	}
	for i := 0; i < numClosers; i++ {
		select {
		case err := <-closeResults:
			require.ErrorIs(t, err, context.DeadlineExceeded)
		case <-time.After(diskCacheLifecycleTestTimeout):
			t.Fatal("concurrent Close did not honor its deadline")
		}
	}

	_, err := writer.Write([]byte("payload"))
	require.NoError(t, err)
	closeWriter()
	select {
	case err := <-setFileDone:
		require.NoError(t, err)
	case <-time.After(diskCacheLifecycleTestTimeout):
		t.Fatal("async SetFile did not transfer canceled finalizer cleanup")
	}
	finishCtx, finishCancel := context.WithTimeout(context.Background(), diskCacheLifecycleTestTimeout)
	defer finishCancel()
	cache.Close(finishCtx)
	require.NoError(t, finishCtx.Err())
	_, err = os.Stat(cache.pathForFile("reserved"))
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestDiskCacheCloseDeadlineDoesNotWaitForQueuedCleanup(t *testing.T) {
	cache := newLifecycleTestDiskCache(t)
	diskPath := cache.pathForFile("queued")
	cleanupStarted := make(chan struct{})
	releaseCleanup := make(chan struct{})
	unblockCleanup := sync.OnceFunc(func() { close(releaseCleanup) })
	t.Cleanup(unblockCleanup)
	doneUpdate := cache.startUpdateWithCleanup(diskPath, func() error {
		close(cleanupStarted)
		<-releaseCleanup
		return nil
	})

	tempFile, err := os.CreateTemp(cache.path, "close-deadline-*")
	require.NoError(t, err)
	a := &cache.async
	a.mu.Lock()
	a.slots <- struct{}{}
	a.mu.idle = make(chan struct{})
	a.mu.pending[diskPath] = diskCacheAdmission{}
	a.mu.Unlock()
	a.jobs <- &diskCacheAsyncUpdate{
		diskPath: diskPath,
		finalize: &diskCacheAsyncFileFinalize{
			file:       tempFile,
			doneUpdate: doneUpdate,
		},
	}

	closeCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	closeReturned := make(chan struct{})
	go func() {
		cache.Close(closeCtx)
		close(closeReturned)
	}()

	select {
	case <-cleanupStarted:
	case <-time.After(diskCacheLifecycleTestTimeout):
		unblockCleanup()
		<-closeReturned
		t.Fatal("queued cleanup did not start during close")
	}
	select {
	case <-closeReturned:
		require.ErrorIs(t, closeCtx.Err(), context.DeadlineExceeded)
	case <-time.After(diskCacheLifecycleTestTimeout):
		unblockCleanup()
		<-closeReturned
		t.Fatal("Close exceeded its context deadline while queued cleanup was blocked")
	}
	require.True(t, cache.isUpdating(diskPath))

	unblockCleanup()
	finishCtx, finishCancel := context.WithTimeout(context.Background(), diskCacheLifecycleTestTimeout)
	defer finishCancel()
	cache.Close(finishCtx)
	require.NoError(t, finishCtx.Err())
	require.False(t, cache.isUpdating(diskPath))
	require.Empty(t, cache.async.slots)
	cache.async.mu.Lock()
	require.Empty(t, cache.async.mu.pending)
	cache.async.mu.Unlock()
	_, err = os.Stat(tempFile.Name())
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestDiskCacheAsyncUpdateMemoryIsBounded(t *testing.T) {
	cache := newLifecycleTestDiskCache(t)
	// This tests admission and memory release, not filesystem durability.
	// Keep the flush barrier independent of host fsync latency.
	cache.fileSync = func(*os.File) error { return nil }
	cache.async.mu.Lock()
	cache.async.mu.maxPendingBytes = 1
	cache.async.mu.Unlock()

	release := cache.startUpdate(rangeFilePath(cache.rangeDirectory("foo"), IOEntry{Offset: 0, Size: 1}))
	t.Cleanup(release)
	require.NoError(t, cache.Update(context.Background(), &IOVector{
		FilePath: "foo",
		Entries:  []IOEntry{{Offset: 0, Size: 1, Data: []byte("x")}},
	}, true))
	require.NoError(t, cache.Update(context.Background(), &IOVector{
		FilePath: "bar",
		Entries:  []IOEntry{{Offset: 0, Size: 1, Data: []byte("y")}},
	}, true))

	func() {
		cache.async.mu.Lock()
		defer cache.async.mu.Unlock()
		require.Equal(t, int64(1), cache.async.mu.pendingBytes)
		require.Len(t, cache.async.mu.pending, 1)
		require.Equal(t, int64(1), cache.async.mu.dropped)
	}()

	release()
	flushCtx, cancel := context.WithTimeout(context.Background(), diskCacheLifecycleTestTimeout)
	defer cancel()
	cache.Flush(flushCtx)
	require.NoError(t, flushCtx.Err())
	cache.async.mu.Lock()
	defer cache.async.mu.Unlock()
	require.Zero(t, cache.async.mu.pendingBytes)
}

func TestDiskCacheAsyncUpdateRejectsCanceledCaller(t *testing.T) {
	cache := newLifecycleTestDiskCache(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := cache.Update(ctx, &IOVector{
		FilePath: "foo",
		Entries:  []IOEntry{{Offset: 0, Size: 1, Data: []byte("x")}},
	}, true)
	require.ErrorIs(t, err, context.Canceled)
	cache.async.mu.Lock()
	require.Empty(t, cache.async.mu.pending)
	require.Zero(t, cache.async.mu.pendingBytes)
	cache.async.mu.Unlock()
}

func TestDiskCacheCloseCancelsQueuedUpdateWaits(t *testing.T) {
	cache := newLifecycleTestDiskCache(t)
	release := cache.startUpdate(rangeFilePath(cache.rangeDirectory("foo"), IOEntry{Offset: 0, Size: 1}))
	require.NoError(t, cache.Update(context.Background(), &IOVector{
		FilePath: "foo",
		Entries:  []IOEntry{{Offset: 0, Size: 1, Data: []byte("x")}},
	}, true))

	closeCtx, cancel := context.WithTimeout(context.Background(), diskCacheLifecycleTestTimeout)
	defer cancel()
	cache.Close(closeCtx)
	require.NoError(t, closeCtx.Err())
	cache.async.mu.Lock()
	require.True(t, cache.async.mu.closed)
	require.Zero(t, cache.async.mu.pendingBytes)
	require.Empty(t, cache.async.mu.pending)
	cache.async.mu.Unlock()
	release()
}

func TestDiskCacheWriteErrorsAndAlternatingRecoveryAreRateLimited(t *testing.T) {
	cache := newLifecycleTestDiskCache(t)
	core, logs := observer.New(zap.DebugLevel)
	cache.writeFailures.logger = logutil.NewRateLimitedLoggerWithConfig(
		zap.New(core),
		logutil.RateLimitedLoggerConfig{MaxKeys: 1},
	)

	require.NoError(t, os.RemoveAll(cache.path))
	require.NoError(t, os.WriteFile(cache.path, []byte("not-a-directory"), 0o644))
	for i := 0; i < 10; i++ {
		require.NoError(t, cache.Update(context.Background(), &IOVector{
			FilePath: "broken",
			Entries:  []IOEntry{{Offset: int64(i), Size: 1, Data: []byte("x")}},
		}, false))
	}
	require.Equal(t, 1, logs.FilterMessage("write disk cache error").Len())
	require.True(t, cache.writeFailures.failed.Load())

	require.NoError(t, os.Remove(cache.path))
	require.NoError(t, os.MkdirAll(cache.path, 0o755))
	require.NoError(t, cache.Update(context.Background(), &IOVector{
		FilePath: "recovered",
		Entries:  []IOEntry{{Offset: 0, Size: 1, Data: []byte("x")}},
	}, false))
	require.Equal(t, 1, logs.FilterMessage("disk cache write recovered").Len())
	require.False(t, cache.writeFailures.failed.Load())

	for i := 0; i < 10; i++ {
		require.NoError(t, os.RemoveAll(cache.path))
		require.NoError(t, os.WriteFile(cache.path, []byte("not-a-directory"), 0o644))
		require.NoError(t, cache.Update(context.Background(), &IOVector{
			FilePath: "broken-again",
			Entries:  []IOEntry{{Offset: int64(i), Size: 1, Data: []byte("x")}},
		}, false))

		require.NoError(t, os.Remove(cache.path))
		require.NoError(t, os.MkdirAll(cache.path, 0o755))
		require.NoError(t, cache.Update(context.Background(), &IOVector{
			FilePath: "recovered-again",
			Entries:  []IOEntry{{Offset: int64(i), Size: 1, Data: []byte("x")}},
		}, false))
	}
	require.Equal(t, 1, logs.FilterMessage("write disk cache error").Len())
	require.Equal(t, 1, logs.FilterMessage("disk cache write recovered").Len())
	require.False(t, cache.writeFailures.failed.Load())
}

func TestDiskCacheCacheHitDoesNotClaimWriteRecovery(t *testing.T) {
	cache := newLifecycleTestDiskCache(t)
	cache.writeFailures.logger = logutil.NewRateLimitedLoggerWithConfig(
		zap.NewNop(),
		logutil.RateLimitedLoggerConfig{MaxKeys: 1},
	)
	ctx := context.Background()
	require.NoError(t, cache.SetFile(ctx, "cached", func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(strings.NewReader("cached")), nil
	}))

	cache.fileSync = func(*os.File) error { return os.ErrPermission }
	require.NoError(t, cache.SetFile(ctx, "broken", func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(strings.NewReader("broken")), nil
	}))
	require.True(t, cache.writeFailures.failed.Load())

	readerOpened := false
	require.NoError(t, cache.SetFile(ctx, "cached", func(context.Context) (io.ReadCloser, error) {
		readerOpened = true
		return io.NopCloser(strings.NewReader("duplicate")), nil
	}))
	require.False(t, readerOpened)
	require.True(t, cache.writeFailures.failed.Load())

	cache.fileSync = func(file *os.File) error { return file.Sync() }
	require.NoError(t, cache.SetFile(ctx, "recovered", func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(strings.NewReader("recovered")), nil
	}))
	require.False(t, cache.writeFailures.failed.Load())
}

func TestDeleteDrainsAdmittedDiskCacheWrites(t *testing.T) {
	ctx := t.Context()
	cache := newLifecycleTestDiskCache(t)
	started, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	stopFirst := sync.OnceFunc(func() { close(started); <-release })
	cache.fileSync = func(*os.File) error { stopFirst(); return nil }
	fill := func(path string) {
		require.NoError(t, cache.setFile(ctx, path, func(context.Context) (io.ReadCloser, error) {
			return io.NopCloser(strings.NewReader(path)), nil
		}, true, fscache.ReadVersion{}))
	}
	fill("other")
	<-started
	fill("victim")
	entry := IOEntry{Offset: 2, Size: 1, Data: []byte("A")}
	require.NoError(t, cache.Update(ctx, &IOVector{FilePath: "svc:victim", Entries: []IOEntry{entry}}, true))
	rangePath := rangeFilePath(cache.rangeDirectory("victim"), entry)
	fullPath := cache.pathForFile("victim")

	// Deleting a different path can complete while the worker is blocked.
	require.NoError(t, cache.DeletePaths(ctx, []string{"absent"}))
	waitForDelete := func() {
		require.Eventually(t, func() bool {
			cache.async.mu.Lock()
			defer cache.async.mu.Unlock()
			return cache.async.mu.pending[rangePath].done != nil && cache.async.mu.pending[fullPath].done != nil
		}, diskCacheLifecycleTestTimeout, time.Millisecond)
	}
	deleteCtx, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, cache.DeletePaths(deleteCtx, []string{"other"}), context.Canceled)
	done := make(chan error, 1)
	go func() { done <- cache.DeletePaths(ctx, []string{"svc:victim"}) }()
	waitForDelete()
	unblock()
	require.NoError(t, <-done)
	cache.Flush(ctx)
	require.NoFileExists(t, fullPath)
	require.NoFileExists(t, rangePath)
	require.FileExists(t, cache.pathForFile("other"))
}

func TestDiskCacheWriterToSourceErrorAndExpiredAdmission(t *testing.T) {
	cache := newLifecycleTestDiskCache(t)
	for _, async := range []bool{false, true} {
		open := func(ctx context.Context) (io.ReadCloser, error) {
			// The replay source promises two bytes but can only supply one.
			return io.NopCloser(&replayDataReader{ctx: ctx, entries: []IOEntry{{Data: []byte("x")}}, remaining: 2}), nil
		}
		require.ErrorIs(t, cache.setFile(t.Context(), "partial", open, async, fscache.ReadVersion{}), io.ErrUnexpectedEOF)
		expired, cancel := context.WithDeadline(t.Context(), time.Unix(1, 0))
		err := cache.setFile(expired, "expired", func(context.Context) (io.ReadCloser, error) {
			t.Fatal("expired request opened the source")
			return nil, nil
		}, async, fscache.ReadVersion{})
		cancel()
		require.ErrorIs(t, err, context.DeadlineExceeded)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	err := cache.setFile(ctx, "canceled-before-handoff", func(context.Context) (io.ReadCloser, error) {
		cancel()
		return io.NopCloser(strings.NewReader("data")), nil
	}, true, fscache.ReadVersion{})
	require.ErrorIs(t, err, context.Canceled)
	cache.Flush(t.Context())
	files, err := os.ReadDir(cache.path)
	require.NoError(t, err)
	require.Empty(t, files)
}

func TestDiskCacheEvictionReportsActualTarget(t *testing.T) {
	// Keep the process-wide allocator outside the synctest bubble.
	_ = DefaultCacheDataAllocator()
	synctest.Test(t, func(t *testing.T) {
		var vary atomic.Bool
		var samples atomic.Int32
		capacity := func() int64 {
			if vary.Load() && samples.Add(1) == 1 {
				return 0
			}
			return 1 << 20
		}
		cache, err := NewDiskCache(context.Background(), t.TempDir(), capacity, nil, false, nil, "")
		require.NoError(t, err)
		t.Cleanup(func() { cache.Close(context.Background()) })
		require.NoError(t, cache.SetFile(context.Background(), "victim", func(context.Context) (io.ReadCloser, error) {
			return io.NopCloser(strings.NewReader("old")), nil
		}))
		path := cache.pathForFile("victim")
		require.FileExists(t, path)
		vary.Store(true)

		notification := make(chan int64)
		evicted := make(chan struct{})
		go func() { cache.Evict(context.Background(), notification); close(evicted) }()
		synctest.Wait() // Evict is blocked sending the notification.
		closeCtx, cancel := context.WithCancel(context.Background())
		defer cancel()
		closed := make(chan struct{})
		go func() { cache.Close(closeCtx); close(closed) }()
		synctest.Wait()
		returned := false
		select {
		case <-closed:
			returned = true
		default:
			cancel() // Release a broken Close before failing the test.
		}
		target := <-notification
		<-evicted
		<-closed
		require.True(t, returned, "Close waited on an unread eviction notification")
		require.Zero(t, target)
		require.NoFileExists(t, path, "reported zero target but eviction kept the file")
	})
}

func TestDiskCacheQuotaEvictionDrainsBeforeClose(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), diskCacheLifecycleTestTimeout)
	defer cancel()
	cache := newLifecycleTestDiskCache(t)
	require.NoError(t, cache.SetFile(ctx, "victim", func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(strings.NewReader("old")), nil
	}))
	entered, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	capacity := cache.capacityFunc
	cache.capacityFunc = func() int64 { close(entered); <-resume; return capacity() }
	quota := errors.New("disk quota exceeded")
	result := make(chan error, 1)
	exited := make(chan struct{})
	defer func() { release(); <-exited }()
	go func() {
		defer close(exited)
		result <- cache.setFile(ctx, "failed", func(context.Context) (io.ReadCloser, error) {
			return nil, quota
		}, true, fscache.ReadVersion{})
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("quota eviction did not start")
	}

	// Seal admission while the old eviction can still unlink the victim.
	expired, expire := context.WithCancel(ctx)
	expire()
	cache.Close(expired)
	cache.async.mu.Lock()
	_, admitted := cache.async.mu.pending[cache.pathForFile("failed")]
	cache.async.mu.Unlock()
	require.True(t, admitted, "Close lost ownership of an unfinished eviction")
	wait := &waitStartedContext{Context: ctx, started: make(chan struct{})}
	closed := make(chan struct{})
	go func() { cache.Close(wait); close(closed) }()
	select {
	case <-wait.started:
	case <-ctx.Done():
		t.Fatal("Close did not reach the drain")
	}
	release()
	select {
	case <-closed:
	case <-ctx.Done():
		t.Fatal("Close did not join quota eviction")
	}
	require.NoError(t, ctx.Err())
	require.NoFileExists(t, cache.pathForFile("victim"))
	require.ErrorIs(t, <-result, quota)
}

func TestDiskCacheDeleteAfterPublicationClaim(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), diskCacheLifecycleTestTimeout)
	defer stop()
	cache := newLifecycleTestDiskCache(t)
	path := cache.pathForFile("obj")
	claimed, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	finished := make(chan error, 1)
	go func() {
		_, err := cache.writeFileWithFinalizeMode(ctx, path, func(context.Context) (io.ReadCloser, error) {
			return io.NopCloser(strings.NewReader("old")), nil
		}, false, func() bool {
			close(claimed)
			<-resume
			return true
		}, false, fscache.ReadVersion{})
		finished <- err
	}()
	select {
	case <-claimed:
	case <-ctx.Done():
		t.Fatal("writer did not reach publication")
	}
	request, cancel := context.WithCancel(ctx)
	cancel()
	for range 2 {
		require.ErrorIs(t, cache.deletePathsAfterStorage(request, []string{"obj"}), context.Canceled)
	}
	release()
	require.NoError(t, <-finished)
	require.NoFileExists(t, path)
	require.False(t, cache.cache.Contains(path))
}

func TestDiskCacheStagingAccountsForActiveCopies(t *testing.T) {
	cache := newLifecycleTestDiskCache(t)
	ctx, stop := context.WithTimeout(t.Context(), diskCacheLifecycleTestTimeout)
	defer stop()
	data := bytes.Repeat([]byte("x"), int(cache.cache.Capacity()))
	half := len(data) / 2
	staged := func() int64 {
		cache.async.mu.Lock()
		defer cache.async.mu.Unlock()
		return cache.async.mu.stagedBytes
	}
	require.NoError(t, cache.SetFile(ctx, "old", func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(data)), nil
	}))
	require.FileExists(t, cache.pathForFile("old"))

	// Hold a foreground copy one byte short of a block boundary. Its last
	// partially written block still counts against the on-disk budget.
	partial, cancel := context.WithCancel(ctx)
	copied := make(chan struct{})
	finished := make(chan struct{})
	result := make(chan error, 1)
	defer func() { cancel(); <-finished }()
	go func() {
		defer close(finished)
		result <- cache.setFile(partial, "first", func(context.Context) (io.ReadCloser, error) {
			reader := io.MultiReader(bytes.NewReader(data[:half-2]), strings.NewReader("y"), readerFunc(func(p []byte) (int, error) {
				close(copied)
				<-partial.Done()
				p[0] = 'z'
				return 1, nil
			}))
			return io.NopCloser(struct{ io.Reader }{reader}), nil
		}, true, fscache.ReadVersion{})
	}()
	select {
	case <-copied:
	case <-ctx.Done():
		t.Fatal("foreground copy did not reach its last read")
	}
	require.EqualValues(t, half, staged())
	require.NoFileExists(t, cache.pathForFile("old"))

	// A WriterTo fills the remaining space, outgrows it, then encounters a
	// real source error. Release its partial file before draining the source.
	err := cache.setFile(ctx, "second", func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(io.MultiReader(bytes.NewReader(data[:half]), strings.NewReader("!"), strings.NewReader("tail"),
			readerFunc(func([]byte) (int, error) {
				require.EqualValues(t, half, staged())
				return 0, io.ErrUnexpectedEOF
			}))), nil
	}, true, fscache.ReadVersion{})
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.NoFileExists(t, cache.pathForFile("second"))
	cancel()
	require.ErrorIs(t, <-result, context.Canceled)
	require.Zero(t, staged())
	files, err := os.ReadDir(cache.path)
	require.NoError(t, err)
	require.Empty(t, files)
}
