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
	"io/fs"
	"os"
	pathpkg "path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/matrixorigin/matrixone/pkg/fileservice/lrucache"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	metric "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/stretchr/testify/require"
)

// Lifecycle tests use explicit phase barriers. This timeout is only a hang
// guard for a broken transition, so leave enough room for a loaded race/CI
// worker to schedule the goroutine that owns the release edge.
const diskCacheLifecycleTestTimeout = 5 * time.Second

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
	markStarted := sync.OnceFunc(func() { close(started) })
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	cache.fileSync = func(*os.File) error {
		markStarted()
		<-release
		return nil
	}
	return started, unblock
}

func TestDiskCacheWritebackBudget(t *testing.T) {
	ctx := context.Background()
	page := int64(os.Getpagesize())
	budget := &cacheWriteBudget{limit: page}
	owner := newLifecycleTestDiskCache(t)
	owner.writeBudget = budget
	started, unblock := installBlockedDiskCacheFileSync(owner)
	defer unblock()
	require.NoError(t, owner.setFile(ctx, "pending", func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(strings.NewReader("pending")), nil
	}, true))
	waitClosed(t, started, "pending writeback")
	require.Equal(t, page, budget.used.Load())

	// A second cache shares the budget. Disk cache admission must neither
	// wait for the blocked publisher nor fail the foreground storage read.
	fs, storage, data := newPrefetchRangeFS(t, page, int(2*page))
	fs.diskCache.writeBudget = budget
	fs.diskCache.memoryPrefetchMax = 1
	require.Equal(t, data[:page], readRangeOf(t, fs, 0, 0, page))
	require.Empty(t, fs.diskCache.objectFiles("object"))
	require.Equal(t, page, budget.used.Load())

	unblock()
	owner.Flush(ctx)
	require.Zero(t, budget.used.Load())
	// A fill larger than the entire budget can proceed by flushing batches.
	require.Equal(t, data, readRangeOf(t, fs, 0, 0, 2*page))
	require.NotEmpty(t, fs.diskCache.objectFiles("object"))
	require.Zero(t, budget.used.Load())
	reads := storage.reads.Load()
	require.Equal(t, data, readRangeOf(t, fs, 0, 0, 2*page))
	require.Equal(t, reads, storage.reads.Load(), "a completed fill is usable")
}

func TestDiskCacheWritebackBudgetCleanup(t *testing.T) {
	ctx := context.Background()
	cache := newLifecycleTestDiskCache(t)
	cache.writeBudget = &cacheWriteBudget{limit: int64(os.Getpagesize())}
	cache.fileSync = func(*os.File) error { return os.ErrPermission }
	require.NoError(t, cache.SetFile(ctx, "failed", func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(strings.NewReader("data")), nil
	}))
	require.Zero(t, cache.writeBudget.used.Load())
	require.Empty(t, cache.objectFiles("failed"))

	// A discarded fill may still have a reader of its temporary file. On
	// unlink, the kernel cannot reclaim its dirty pages until the final file
	// descriptor closes. Keep the charge until that reader releases it.
	f, err := os.CreateTemp(t.TempDir(), "cache")
	require.NoError(t, err)
	defer f.Close()
	writer := &cacheFileWriter{file: f, budget: cache.writeBudget}
	download := newObjectDownload(f.Name(), nil)
	defer download.retire()
	r, ok := download.acquire()
	require.True(t, ok)
	release := sync.OnceFunc(download.release)
	defer release()
	data := []byte("data")
	_, err = writer.Write(data)
	require.NoError(t, err)
	require.Equal(t, int64(os.Getpagesize()), cache.writeBudget.used.Load())
	require.NoError(t, writer.cleanup(download))
	download.retire()
	require.Equal(t, int64(os.Getpagesize()), cache.writeBudget.used.Load())
	got := make([]byte, len(data))
	_, err = r.ReadAt(got, 0)
	require.NoError(t, err)
	require.Equal(t, data, got)
	release()
	require.Zero(t, cache.writeBudget.used.Load())

	for _, tc := range []struct {
		name    string
		syncErr error
	}{
		{name: "linked file synced"},
		{name: "linked file still dirty", syncErr: os.ErrPermission},
	} {
		t.Run(tc.name, func(t *testing.T) {
			page := int64(os.Getpagesize())
			budget := &cacheWriteBudget{limit: page}
			f, err := os.CreateTemp(t.TempDir(), "cache")
			require.NoError(t, err)
			defer f.Close()
			var syncCalls int
			w := &cacheFileWriter{file: f, budget: budget, fileSync: func(file *os.File) error {
				syncCalls++
				_, err := file.Stat()
				require.NoError(t, err, "sync the still-open writer")
				if tc.syncErr != nil {
					return tc.syncErr
				}
				return file.Sync()
			}}
			download := newObjectDownload(f.Name(), nil)
			defer download.retire()
			_, ok := download.acquire()
			require.True(t, ok)
			release := sync.OnceFunc(download.release)
			defer release()
			_, err = w.Write([]byte("data"))
			require.NoError(t, err)
			require.ErrorIs(t, w.cleanupWithRemove(download, func(string) error { return os.ErrPermission }), os.ErrPermission)
			require.Equal(t, 1, syncCalls)
			require.FileExists(t, f.Name())
			download.retire()
			release()
			if tc.syncErr == nil {
				require.Zero(t, budget.used.Load())
			} else {
				require.Equal(t, page, budget.used.Load(), "closing the handles does not discard a linked dirty file")
				require.False(t, budget.take(page))
			}
		})
	}
}

func (w *blockingDiskCacheWriter) Write(p []byte) (int, error) {
	w.once.Do(func() { close(w.started) })
	<-w.release
	return len(p), nil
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

			diskPath := cache.wholePath("foo", 2)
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
			t.Cleanup(func() {
				releaseWriter()
				<-readDone
				vector.Release()
			})
			go func() {
				defer close(readDone)
				readErr = cache.Read(ctx, vector)
			}()

			select {
			case <-writer.started:
			case <-time.After(diskCacheLifecycleTestTimeout):
				t.Fatal("disk-cache reader did not open the full-file cache entry")
			}
			test.evict(ctx, cache, diskPath)
			require.False(t, cache.cache.Contains(diskPath))
			cache.Flush(ctx)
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
			require.False(t, vector.Entries[1].done, "the range left the index")
			cache.Flush(ctx)
			require.False(t, cache.cache.Contains(diskPath))
			_, err = os.Stat(diskPath)
			require.ErrorIs(t, err, os.ErrNotExist)
		})
	}
}

// A Close that misses its deadline while whole fills are blocked returns, and a later
// Close joins the publisher generation; no blocked fill publishes its file or leaves a
// temporary file. The fills are blocked queued behind busy workers, in file.Sync, at the
// publication boundary, or reading their source.
func TestDiskCacheCloseDrainsQueuedFileFinalize(t *testing.T) {
	open := func(value string) func(context.Context) (io.ReadCloser, error) {
		return func(context.Context) (io.ReadCloser, error) {
			return io.NopCloser(strings.NewReader(value)), nil
		}
	}
	setFile := func(t *testing.T, cache *DiskCache, name string) {
		require.NoError(t, cache.setFile(context.Background(), name, open(name), true))
	}
	await := func(t *testing.T, c <-chan struct{}, what string) {
		select {
		case <-c:
		case <-time.After(diskCacheLifecycleTestTimeout):
			t.Fatal(what)
		}
	}
	tests := []struct {
		name string
		// start blocks the whole fills of the returned names until release.
		start func(t *testing.T, cache *DiskCache) (names []string, release func())
		// timedOut checks cache after the Close that missed its deadline.
		timedOut func(t *testing.T, cache *DiskCache)
	}{
		{
			name: "queued",
			start: func(t *testing.T, cache *DiskCache) ([]string, func()) {
				var inSync atomic.Int32
				release := make(chan struct{})
				cache.fileSync = func(*os.File) error {
					inSync.Add(1)
					<-release
					return nil
				}
				var names []string
				for i := 0; i < publisherWorkers; i++ {
					names = append(names, fmt.Sprintf("first-%d", i))
					setFile(t, cache, names[i])
				}
				require.Eventually(t, func() bool { return inSync.Load() == publisherWorkers },
					diskCacheLifecycleTestTimeout, time.Millisecond, "the first full-file finalizers did not start")
				setFile(t, cache, "queued")
				// Canceling a queued finalizer does not clear a previous write failure.
				cache.writeFailures.failed.Store(true)
				return append(names, "queued"), sync.OnceFunc(func() { close(release) })
			},
			timedOut: func(t *testing.T, cache *DiskCache) {
				require.Eventually(t, func() bool {
					cache.pub.mu.Lock()
					defer cache.pub.mu.Unlock()
					return cache.pub.mu.pending == publisherWorkers
				}, diskCacheLifecycleTestTimeout, time.Millisecond, "the queued finalizer was not released")
				require.Empty(t, cache.objectFiles("queued"))
				require.True(t, cache.writeFailures.failed.Load())
			},
		},
		{
			name: "sync",
			start: func(t *testing.T, cache *DiskCache) ([]string, func()) {
				syncStarted, unblock := installBlockedDiskCacheFileSync(cache)
				setFile(t, cache, "active")
				await(t, syncStarted, "async full-file finalizer did not start")
				return []string{"active"}, unblock
			},
		},
		{
			name: "publication",
			start: func(t *testing.T, cache *DiskCache) ([]string, func()) {
				cache.fileSync = func(*os.File) error { return nil }
				reached, release := make(chan struct{}), make(chan struct{})
				cache.hooks.beforeFilePublication = func() {
					close(reached)
					<-release
				}
				setFile(t, cache, "boundary")
				await(t, reached, "async finalizer did not reach the publication boundary")
				return []string{"boundary"}, sync.OnceFunc(func() { close(release) })
			},
		},
		{
			name: "source",
			start: func(t *testing.T, cache *DiskCache) ([]string, func()) {
				reader, writer := io.Pipe()
				opened := make(chan struct{})
				done := make(chan error, 1)
				go func() {
					done <- cache.setFile(context.Background(), "reserved", func(context.Context) (io.ReadCloser, error) {
						close(opened)
						return reader, nil
					}, true)
				}()
				await(t, opened, "async full-file source reader did not open")
				return []string{"reserved"}, sync.OnceFunc(func() {
					_, err := writer.Write([]byte("payload"))
					require.NoError(t, err)
					require.NoError(t, writer.Close())
					select {
					case err := <-done:
						require.NoError(t, err)
					case <-time.After(diskCacheLifecycleTestTimeout):
						t.Fatal("async SetFile did not transfer canceled finalizer cleanup")
					}
				})
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cache := newLifecycleTestDiskCache(t)
			names, release := tc.start(t, cache)
			t.Cleanup(release)

			const closers = 4
			closed := make(chan error, closers)
			for range closers {
				go func() {
					closeCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
					defer cancel()
					cache.Close(closeCtx)
					closed <- closeCtx.Err()
				}()
			}
			for range closers {
				select {
				case err := <-closed:
					require.ErrorIs(t, err, context.DeadlineExceeded)
				case <-time.After(diskCacheLifecycleTestTimeout):
					t.Fatal("Close did not honor its deadline")
				}
			}
			if tc.timedOut != nil {
				tc.timedOut(t, cache)
			}

			release()
			finishCtx, finishCancel := context.WithTimeout(context.Background(), diskCacheLifecycleTestTimeout)
			defer finishCancel()
			cache.Close(finishCtx)
			require.NoError(t, finishCtx.Err())
			requireNoPublications(t, cache)
			select {
			case <-cache.pub.done:
			default:
				t.Fatal("successful Close did not join the async finalizer generation")
			}
			for _, name := range names {
				require.Empty(t, cache.objectFiles(name), name)
			}
			requireNoTempFiles(t, cache)
			if tc.name == "queued" {
				require.True(t, cache.writeFailures.failed.Load())
			}
		})
	}
}

func TestDiskCacheCloseOwnsAsyncLoaderGeneration(t *testing.T) {
	dir := t.TempDir()
	diskPath := filepath.Join(dir, diskCacheShard("foo"), rangeFilePrefix+"0-3"+rangeFileSeparator+"foo"+cacheFileSuffix)
	require.NoError(t, os.MkdirAll(filepath.Dir(diskPath), 0o755))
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
	data, err := os.ReadFile(diskPath)
	require.NoError(t, err)
	require.Equal(t, []byte("new"), data)
}

func TestDiskCacheLoadCacheKeepsForegroundDirectory(t *testing.T) {
	cache := newLifecycleTestDiskCache(t)
	foregroundDir := filepath.Dir(cache.objectKey("foo"))

	writerReachedTempFileCreate := make(chan struct{})
	releaseWriter := make(chan struct{})
	unblockWriter := sync.OnceFunc(func() { close(releaseWriter) })
	cache.hooks.beforeCacheTempFileCreate = func() {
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
	cache.hooks.beforeLoadDirectoryCleanup = func(path string) {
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

	cache.hooks.beforeLoadDirectoryCleanup = nil
	staleDir := filepath.Join(cache.path, "stale")
	require.NoError(t, os.MkdirAll(staleDir, 0o755))
	cache.loadCache(context.Background())
	_, err := os.Stat(staleDir)
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestDiskCachePublicationClaimWinsBeforeClose(t *testing.T) {
	cache := newLifecycleTestDiskCache(t)
	// This test owns the publication/Close linearization boundary. Keep the
	// unrelated persistence syscall out of that ownership contract; the real
	// file.Sync path is covered by the dedicated error and finalize tests.
	cache.fileSync = func(*os.File) error { return nil }
	diskPath := cache.objectKey("claimed")
	require.True(t, cache.pub.begin())
	var releaseReservationOnce sync.Once
	releaseReservation := func() {
		releaseReservationOnce.Do(func() {
			cache.pub.end()
		})
	}
	// Own the reservation immediately. The worker below takes this ownership
	// over only after all setup succeeds, and the once keeps failure cleanup
	// from racing with worker cleanup.
	t.Cleanup(releaseReservation)
	require.NoError(t, os.MkdirAll(filepath.Dir(diskPath), 0o755))
	tempFile, err := os.CreateTemp(filepath.Dir(diskPath), "claimed-*"+cacheFileTempSuffix)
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
		finalizeErr := cache.finalizeFileTo(
			cache.pub.ctx,
			diskPath,
			&cacheFileWriter{file: tempFile, budget: cache.writeBudget},
			func() bool {
				claimed := cache.pub.claim()
				close(claimReached)
				<-releaseClaim
				return claimed
			},
			diskFillTarget{d: cache, diskPath: diskPath},
			new(fence),
			cache.objectKey("object"),
		)
		cleanupErr := cleanupTemp()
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

func TestDiskCacheCloseDeadlineDoesNotWaitForQueuedCleanup(t *testing.T) {
	cache := newLifecycleTestDiskCache(t)
	diskPath := cache.objectKey("queued")
	cleanupStarted := make(chan struct{})
	releaseCleanup := make(chan struct{})
	unblockCleanup := sync.OnceFunc(func() { close(releaseCleanup) })
	t.Cleanup(unblockCleanup)
	tempFile, err := os.CreateTemp(cache.path, "close-deadline-*")
	require.NoError(t, err)
	p := &cache.pub
	require.True(t, p.begin())
	p.jobs <- &publication{
		diskPath: diskPath,
		publish:  func(context.Context) (bool, error) { return false, nil },
		release: func() error {
			close(cleanupStarted)
			<-releaseCleanup
			return cleanupDiskCacheTempFile(tempFile)
		},
	}
	metric.FSDiskCachePublisherQueued.Inc()
	p.submitters.Done()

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

	unblockCleanup()
	finishCtx, finishCancel := context.WithTimeout(context.Background(), diskCacheLifecycleTestTimeout)
	defer finishCancel()
	cache.Close(finishCtx)
	require.NoError(t, finishCtx.Err())
	requireNoPublications(t, cache)
	_, err = os.Stat(tempFile.Name())
	require.ErrorIs(t, err, os.ErrNotExist)
}

// requireNoPublications requires that cache has no publication begun.
func requireNoPublications(t *testing.T, cache *DiskCache) {
	t.Helper()
	cache.pub.mu.Lock()
	defer cache.pub.mu.Unlock()
	require.Zero(t, cache.pub.mu.pending)
}

// shrinkPublisher makes the publisher of cache publish one publication at a time from a
// queue of size, before its first submission.
func shrinkPublisher(cache *DiskCache, size int) {
	cache.pub.workers = 1
	cache.pub.jobs = make(chan *publication, size)
}

// requireSubmitterWaits requires that the submission done reports has not returned while
// the publisher queue of cache is full.
func requireSubmitterWaits(t *testing.T, cache *DiskCache, done <-chan error) {
	t.Helper()
	require.Equal(t, cap(cache.pub.jobs), len(cache.pub.jobs), "the queue is full")
	select {
	case err := <-done:
		t.Fatalf("a submission returned while the publisher queue is full: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
}

// requireNoTempFiles requires that no temporary file is left in the directory of cache.
func requireNoTempFiles(t *testing.T, cache *DiskCache) {
	t.Helper()
	var temps []string
	require.NoError(t, filepath.WalkDir(cache.path, func(path string, _ os.DirEntry, err error) error {
		if strings.HasSuffix(path, cacheFileTempSuffix) || strings.HasSuffix(path, cacheDirTempSuffix) {
			temps = append(temps, path)
		}
		return err
	}))
	require.Empty(t, temps)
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

// A read of a range file the load has found but not yet indexed, after a delete of its
// object, neither gets the file's bytes nor indexes the file.
func TestDiskCacheReadSkipsUnloadedRangeFileOfDeletedObject(t *testing.T) {
	ctx := context.Background()
	cache := newLifecycleTestDiskCache(t)
	entry := IOEntry{Offset: 100, Size: 4}
	rangePath := cache.pathForIOEntry("obj", entry)
	require.NoError(t, os.MkdirAll(filepath.Dir(rangePath), 0o755))
	require.NoError(t, os.WriteFile(rangePath, []byte{0x11, 0x11, 0x11, 0x11}, 0o644))

	reached, release := make(chan struct{}), make(chan struct{})
	cache.hooks.beforeLoadFile = func(diskPath string) {
		if diskPath == rangePath {
			close(reached)
			<-release
		}
	}
	loadDone := make(chan struct{})
	go func() {
		cache.loadCache(ctx)
		close(loadDone)
	}()
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
		<-loadDone
	}()
	select {
	case <-reached:
	case <-time.After(diskCacheLifecycleTestTimeout):
		t.Fatal("the load did not reach the range file")
	}
	require.NoError(t, cache.DeletePaths(ctx, []string{"obj"}))

	vector := &IOVector{FilePath: "obj", Entries: []IOEntry{entry}}
	require.NoError(t, cache.Read(ctx, vector))
	require.False(t, vector.Entries[0].done)
	require.False(t, cache.cache.Contains(rangePath))
	require.Empty(t, cache.ranges.of(cache.objectKey("obj")))

	close(release)
	<-loadDone
	cache.Flush(ctx)
	_, err := os.Stat(rangePath)
	require.ErrorIs(t, err, os.ErrNotExist)
}

// holdPublisher gives the publisher of d one worker, which stops at the first file or
// entry directory it publishes until release is called; held is closed once it stops.
func holdPublisher(t *testing.T, d *DiskCache) (held <-chan struct{}, release func()) {
	t.Helper()
	d.pub.workers = 1
	h, r := make(chan struct{}), make(chan struct{})
	var once sync.Once
	d.hooks.beforeFilePublication = func() {
		once.Do(func() {
			close(h)
			<-r
		})
	}
	release = sync.OnceFunc(func() { close(r) })
	t.Cleanup(release)
	return h, release
}

// holdObject holds a publication of "object" by the disk cache of fs, that of a read of
// size bytes at offset, and returns its release, which waits for the read.
func holdObject(t *testing.T, fs *S3FS, offset, size int64) func() {
	t.Helper()
	held, release := holdPublisher(t, fs.diskCache)
	read := make(chan error, 1)
	go func() {
		vec := &IOVector{FilePath: "object", Policy: SkipMemoryCache | SkipFullFilePreloads,
			Entries: []IOEntry{{Offset: offset, Size: size}}}
		defer vec.Release()
		read <- fs.Read(context.Background(), vec)
	}()
	<-held
	return func() {
		release()
		require.NoError(t, <-read)
	}
}

// cacheRange reads the range [offset, offset+size) of "object" into the disk cache of fs
// and returns its cache file.
func cacheRange(t *testing.T, fs *S3FS, offset, size int64) string {
	t.Helper()
	readRangeOf(t, fs, 0, offset, size)
	path := fs.diskCache.pathForIOEntry("object", IOEntry{Offset: offset, Size: size})
	require.True(t, fs.diskCache.cache.Contains(path))
	return path
}

// A read waits for no publication: one of the bytes whose publication is held reads them
// from object storage, and the control, once they are published, from the cache.
func TestReadDoesNotWaitForPublication(t *testing.T) {
	ctx := context.Background()
	fs, storage, data := newPrefetchRangeFS(t, 0, 64<<10)
	read := func() []byte {
		vec := &IOVector{FilePath: "object", Policy: SkipMemoryCache, Entries: []IOEntry{{Offset: 100, Size: 10}}}
		defer vec.Release()
		require.NoError(t, fs.Read(ctx, vec))
		return slices.Clone(vec.Entries[0].Data)
	}
	release := holdObject(t, fs, 100, 10)
	done := make(chan []byte, 1)
	go func() { done <- read() }()
	select {
	case got := <-done:
		require.Equal(t, data[100:110], got)
	case <-time.After(5 * time.Second):
		release()
		t.Fatal("a read waited for a publication")
	}
	release()
	fs.diskCache.Flush(ctx)
	reads := storage.reads.Load()
	require.Equal(t, data[100:110], read())
	require.Equal(t, reads, storage.reads.Load(), "the control reads the published range")
}

// An evicted range file is removed by the publisher, after the publications of its object
// taken before; once the publisher is idle the file is gone. The control holds no
// publication. The load of the cache directory ends first: it would index the file it
// finds.
func TestEvictionRemovesFileOnPublisher(t *testing.T) {
	for _, held := range []bool{true, false} {
		t.Run(map[bool]string{true: "held", false: "control"}[held], func(t *testing.T) {
			ctx := context.Background()
			fs, _, _ := newPrefetchRangeFS(t, 0, 64<<10)
			d := fs.diskCache
			<-d.load.done
			path := cacheRange(t, fs, 100, 10)
			release := func() {}
			if held {
				release = holdObject(t, fs, 20000, 10)
			}
			d.cache.Delete(ctx, path)
			require.False(t, d.cache.Contains(path))
			if held {
				require.FileExists(t, path, "the removal waits for the publisher")
			}
			release()
			d.Flush(ctx)
			require.NoFileExists(t, path)
			require.False(t, d.cache.Contains(path))
		})
	}
}

// Reads of a file the cache does not hold while it loads its files, with the publisher
// busy, queue one job to index it, however many read it; once the job runs the file is
// indexed. The control reads it once. Once the cache has loaded, such a file was evicted
// or deleted: the reads read object storage, and no job indexes it.
func TestReadsOfUnindexedFileQueueOneJob(t *testing.T) {
	for _, tc := range []struct {
		name    string
		reads   int
		loading bool
	}{
		{name: "many", reads: 100, loading: true},
		{name: "control", reads: 1, loading: true},
		{name: "loaded", reads: 100},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			fs, storage, data := newPrefetchRangeFS(t, 0, 64<<10)
			d := fs.diskCache
			<-d.load.done
			d.loadDeletes.setLoading(tc.loading)
			defer d.loadDeletes.setLoading(false)
			path := d.pathForIOEntry("object", IOEntry{Offset: 200, Size: 10})
			require.NoError(t, os.MkdirAll(filepath.Dir(path), 0755))
			require.NoError(t, os.WriteFile(path, data[200:210], 0644))
			release := holdObject(t, fs, 20000, 10)
			before := storage.reads.Load()
			for range tc.reads {
				require.Equal(t, data[200:210], readRangeOfNoWait(t, fs, 200, 10))
			}
			d.pub.mu.Lock()
			queued := d.pub.mu.queued.Len()
			d.pub.mu.Unlock()
			if !tc.loading {
				require.Greater(t, storage.reads.Load(), before, "the reads read object storage")
				require.Zero(t, queued, "no job indexes the file")
				release()
				return
			}
			require.Equal(t, before, storage.reads.Load(), "the reads read the file")
			require.Equal(t, 1, queued)
			release()
			d.Flush(ctx)
			require.True(t, d.cache.Contains(path))
		})
	}
}

// readRangeOfNoWait reads size bytes at offset of "object" through fs.
func readRangeOfNoWait(t *testing.T, fs *S3FS, offset, size int64) []byte {
	t.Helper()
	vec := &IOVector{FilePath: "object", Policy: SkipFullFilePreloads | SkipMemoryCache,
		Entries: []IOEntry{{Offset: offset, Size: size}}}
	defer vec.Release()
	require.NoError(t, fs.Read(context.Background(), vec))
	return slices.Clone(vec.Entries[0].Data)
}

// A cached range found short by a read is removed by the publisher, after the publications
// of its object taken before, and the range is cached again; the control removes it once
// the publisher is idle.
func TestBrokenRangeIsRemovedOnPublisher(t *testing.T) {
	for _, held := range []bool{true, false} {
		t.Run(map[bool]string{true: "held", false: "control"}[held], func(t *testing.T) {
			ctx := context.Background()
			fs, storage, data := newPrefetchRangeFS(t, 4096, 64<<10)
			d := fs.diskCache
			require.Equal(t, data[5000:5002], readRangeOf(t, fs, 0, 5000, 2))
			rs := d.ranges.of(d.objectKey("object"))
			require.Len(t, rs, 1)
			path := rs[0].diskPath
			require.NoError(t, os.Truncate(path, 100))
			d.files.closeAll()
			release := func() {}
			if held {
				release = holdObject(t, fs, 40000, 10)
			}
			vec := &IOVector{FilePath: "object", Policy: SkipMemoryCache | SkipFullFilePreloads,
				Entries: []IOEntry{{Offset: 6000, Size: 10}}}
			require.NoError(t, fs.Read(ctx, vec))
			require.Equal(t, data[6000:6010], vec.Entries[0].Data)
			vec.Release()
			if held {
				info, err := os.Stat(path)
				require.NoError(t, err)
				require.Equal(t, int64(100), info.Size(), "the removal waits for the publisher")
			}
			release()
			waitObjectsEnd(d, "object")
			d.Flush(ctx)
			require.Equal(t, data[6100:6110], readRangeOf(t, fs, 0, 6100, 10))
			reads := storage.reads.Load()
			require.Equal(t, data[6200:6210], readRangeOf(t, fs, 0, 6200, 10))
			require.Equal(t, reads, storage.reads.Load(), "the range is cached again")
		})
	}
}

// waitQueued waits until n publications wait in the queue of the publisher of d.
func waitQueued(t *testing.T, d *DiskCache, n int) {
	t.Helper()
	require.Eventually(t, func() bool { return len(d.pub.jobs) == n }, diskCacheLifecycleTestTimeout, time.Millisecond)
}

// deleteReleasing runs del while a publisher is held, releases the publisher once del
// returns or a moment passed, and returns the error of del.
func deleteReleasing(release func(), del func() error) error {
	deleted := make(chan error, 1)
	go func() { deleted <- del() }()
	select {
	case err := <-deleted:
		release()
		return err
	case <-time.After(50 * time.Millisecond):
	}
	release()
	return <-deleted
}

// A publication of an object queued before a delete of the object is never published
// after the delete returns: the delete removes it once it is published, or it is not.
func TestPublicationQueuedBeforeDeleteIsNotPublishedAfterIt(t *testing.T) {
	ctx := context.Background()
	cachingWrite := func(fs *S3FS, name string) {
		require.NoError(t, fs.Write(ctx, IOVector{FilePath: name, Policy: SkipMemoryCache,
			Entries: []IOEntry{{Size: 4096, Data: make([]byte, 4096)}}}))
	}
	t.Run("whole object", func(t *testing.T) {
		fs, _, _ := newIndexObjectFS(t, true)
		d := fs.diskCache
		held, release := holdPublisher(t, d)
		cachingWrite(fs, "other")
		<-held
		cachingWrite(fs, "target")
		waitQueued(t, d, 1)
		require.NoError(t, deleteReleasing(release, func() error { return fs.Delete(ctx, "target") }))
		d.Flush(ctx)
		require.Empty(t, d.ranges.of(d.objectKey("target")))
	})
	t.Run("whole object prefetch", func(t *testing.T) {
		for _, del := range []bool{true, false} {
			fs, _, _ := newPrefetchRangeFS(t, 0, 64<<10)
			d := fs.diskCache
			held, release := holdPublisher(t, d)
			require.NoError(t, fs.PrefetchObject(ctx, ObjectPrefetch{FilePath: "object", Size: 64 << 10}))
			<-held
			if del {
				require.NoError(t, deleteReleasing(release, func() error { return fs.Delete(ctx, "object") }))
			}
			release()
			d.Flush(ctx)
			_, err := os.Stat(d.wholePath("object", 64<<10))
			require.Equal(t, del, os.IsNotExist(err), "delete %v: %v", del, err)
		}
	})
	t.Run("range", func(t *testing.T) {
		fs, _, _ := newIndexObjectFS(t, true)
		d := fs.diskCache
		held, release := holdPublisher(t, d)
		cachingWrite(fs, "other")
		<-held
		vec := &IOVector{FilePath: "object", Policy: SkipMemoryCache, Entries: []IOEntry{{Offset: 100, Size: 10}}}
		require.NoError(t, fs.Read(ctx, vec))
		vec.Release()
		waitQueued(t, d, 1)
		require.NoError(t, deleteReleasing(release, func() error { return fs.Delete(ctx, "object") }))
		d.Flush(ctx)
		require.Empty(t, d.ranges.of(d.objectKey("object")))
	})
	putOther := func(c *IndexFileCache) chan error {
		put := make(chan error, 1)
		go func() {
			_, err := c.Put(ctx, "other", []IndexCacheFile{{Name: "f", Open: func(context.Context) (io.ReadCloser, error) {
				return io.NopCloser(strings.NewReader("other")), nil
			}}})
			put <- err
		}()
		return put
	}
	t.Run("index object", func(t *testing.T) {
		fs, _, _ := newIndexObjectFS(t, true)
		c := fs.indexFileCache
		held, release := holdPublisher(t, c.disk)
		other := putOther(c)
		<-held
		require.NoError(t, fs.PrefetchFile(WithFileServicePolicy(ctx, IndexFileObject), "object"))
		waitQueued(t, c.disk, 1)
		require.NoError(t, deleteReleasing(release, func() error { return fs.Delete(ctx, "object") }))
		require.NoError(t, <-other)
		flushPublishers(fs)
		_, cached := fs.indexObjectCached("object")
		require.False(t, cached)
		requireNoTempFiles(t, c.disk)
	})
	t.Run("index entry", func(t *testing.T) {
		fs, _, _ := newIndexObjectFS(t, true)
		c := fs.indexFileCache
		held, release := holdPublisher(t, c.disk)
		other := putOther(c)
		<-held
		put := make(chan error, 1)
		go func() {
			_, err := c.Put(ctx, "entry", []IndexCacheFile{{Name: "f", Open: func(context.Context) (io.ReadCloser, error) {
				return io.NopCloser(strings.NewReader("entry")), nil
			}}})
			put <- err
		}()
		waitQueued(t, c.disk, 1)
		require.NoError(t, deleteReleasing(release, func() error { return c.Delete(ctx, "entry") }))
		require.NoError(t, <-other)
		require.NoError(t, <-put)
		c.disk.Flush(ctx)
		dir, err := c.disk.pathForDir("entry")
		require.NoError(t, err)
		require.False(t, c.disk.cache.Contains(dir))
		_, err = os.Stat(dir)
		require.True(t, os.IsNotExist(err), "%v", err)
	})
}

// firstReadGateStorage blocks the first read until open is closed, or its context ends;
// started is closed once it blocks.
type firstReadGateStorage struct {
	ObjectStorage
	once    sync.Once
	started chan struct{}
	open    chan struct{}
}

func (s *firstReadGateStorage) Read(ctx context.Context, key string, min, max *int64) (io.ReadCloser, error) {
	first := false
	s.once.Do(func() { first = true })
	if first {
		close(s.started)
		select {
		case <-s.open:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return s.ObjectStorage.Read(ctx, key, min, max)
}

// A delete of an object while a fill of it waits to open its source, has read its bytes,
// waits for its publication or publishes leaves no range of the old version: the next reads after the object is rewritten get
// the new version.
func TestDeleteDuringFillReadsNewVersion(t *testing.T) {
	const size = 64 << 10
	ctx := context.Background()
	for _, state := range []string{"running", "read", "queued", "publishing"} {
		t.Run(state, func(t *testing.T) {
			fs, _, v1 := newPrefetchRangeFS(t, 0, size)
			d := fs.diskCache
			d.memoryPrefetchMax = 1 << 10
			read := func(offset, n int64) ([]byte, error) {
				vec := &IOVector{FilePath: "object", Policy: ColumnPrefetch | SkipFullFilePreloads | SkipMemoryCache,
					Entries: []IOEntry{{Offset: offset, Size: n}}}
				defer vec.Release()
				err := fs.Read(ctx, vec)
				return append([]byte(nil), vec.Entries[0].Data...), err
			}
			release := func() {}
			switch state {
			case "running":
				gate := &firstReadGateStorage{ObjectStorage: fs.server.raw, started: make(chan struct{}), open: make(chan struct{})}
				fs.server.raw = gate
				release = sync.OnceFunc(func() { close(gate.open) })
				t.Cleanup(release)
				go func() { _, _ = read(0, size/4) }()
				<-gate.started
			case "read":
				held := &heldStorage{ObjectStorage: fs.server.raw, read: make(chan struct{}), released: make(chan struct{})}
				fs.server.raw = held
				release = sync.OnceFunc(func() { close(held.released) })
				t.Cleanup(release)
				go fs.prefetchObject(ctx, ObjectPrefetch{FilePath: "object", Size: size / 4, Ranges: []PrefetchRange{{Offset: 0, Size: size / 4}}})
				<-held.read
			case "queued":
				var held <-chan struct{}
				held, release = holdPublisher(t, d)
				require.NoError(t, fs.Write(ctx, IOVector{FilePath: "other", Policy: SkipMemoryCache,
					Entries: []IOEntry{{Size: 4096, Data: make([]byte, 4096)}}}))
				<-held
				go func() { _, _ = read(0, size/4) }()
				waitQueued(t, d, 1)
			case "publishing":
				var held <-chan struct{}
				held, release = holdPublisher(t, d)
				go func() { _, _ = read(0, size/4) }()
				<-held
			}
			require.NoError(t, deleteReleasing(release, func() error { return fs.Delete(ctx, "object") }))
			v2 := make([]byte, size)
			for i := range v2 {
				v2[i] = v1[i] + 1
			}
			require.NoError(t, fs.Write(ctx, IOVector{FilePath: "object", Entries: []IOEntry{{Size: size, Data: v2}},
				Policy: SkipDiskCache | SkipMemoryCache}))
			waitObjectsEnd(d, "object")
			d.Flush(ctx)
			for _, r := range [][2]int64{{0, size / 4}, {0, size}, {size / 8, size / 4}} {
				data, err := read(r[0], r[1])
				require.NoError(t, err)
				require.Equal(t, v2[r[0]:r[0]+r[1]], data, "%s: [%d, +%d)", state, r[0], r[1])
			}
		})
	}
}

// heldReadStorage blocks the first read until open is closed, whatever its context;
// started is closed once it blocks.
type heldReadStorage struct {
	ObjectStorage
	once    sync.Once
	started chan struct{}
	open    chan struct{}
}

func (s *heldReadStorage) Read(ctx context.Context, key string, min, max *int64) (io.ReadCloser, error) {
	first := false
	s.once.Do(func() { first = true })
	if first {
		close(s.started)
		<-s.open
	}
	return s.ObjectStorage.Read(ctx, key, min, max)
}

// A delete returns without waiting for a fill of the object held in storage or for room
// in a full publisher queue, and the cached ranges of the object are removed after it:
// once the object is rewritten, a read of a cached range returns the new version.
func TestCanceledDeleteRemovesCachedRanges(t *testing.T) {
	for _, c := range []string{"fill", "queue", "control"} {
		t.Run(c, func(t *testing.T) {
			ctx := context.Background()
			fs, _, v1 := newIndexObjectFS(t, false)
			d := fs.diskCache
			if c == "queue" {
				d.pub.workers, d.pub.jobs = 1, make(chan *publication, 1)
			}
			path := cacheRange(t, fs, 100, 10)
			release := func() {}
			switch c {
			case "fill":
				gate := &heldReadStorage{ObjectStorage: fs.server.raw, started: make(chan struct{}), open: make(chan struct{})}
				fs.server.raw = gate
				release = sync.OnceFunc(func() { close(gate.open) })
				t.Cleanup(release)
				go func() {
					vec := &IOVector{FilePath: "object", Policy: ColumnPrefetch | SkipFullFilePreloads | SkipMemoryCache,
						Entries: []IOEntry{{Offset: 4096, Size: 4096}}}
					_ = fs.Read(ctx, vec)
					vec.Release()
				}()
				<-gate.started
			case "queue":
				var held <-chan struct{}
				held, release = holdPublisher(t, d)
				for _, name := range []string{"a", "b"} {
					require.NoError(t, fs.Write(ctx, IOVector{FilePath: name, Policy: SkipMemoryCache,
						Entries: []IOEntry{{Size: 4096, Data: make([]byte, 4096)}}}))
					if name == "a" {
						<-held
					}
				}
				waitQueued(t, d, 1)
			}
			deleted := make(chan error, 1)
			go func() { deleted <- fs.Delete(ctx, "object") }()
			select {
			case err := <-deleted:
				require.NoError(t, err)
			case <-time.After(diskCacheLifecycleTestTimeout):
				t.Fatal("the delete waited")
			}
			require.Empty(t, d.ranges.of(d.objectKey("object")), "no read finds a range of the deleted object")
			release()
			v2 := slices.Clone(v1)
			for i := range v2 {
				v2[i]++
			}
			require.NoError(t, fs.Write(ctx, IOVector{FilePath: "object", Entries: []IOEntry{{Size: int64(len(v2)), Data: v2}},
				Policy: SkipDiskCache | SkipMemoryCache}))
			waitObjectsEnd(d, "object")
			flushPublishers(fs)
			require.Equal(t, v2[102:108], readRangeOf(t, fs, 0, 102, 6))
			require.False(t, d.cache.Contains(path))
		})
	}
}

// A range whose file cannot be removed, by a delete or by an eviction, or whose directory
// denies its removal, stays in the cache and no read uses it: once the object is
// rewritten, a read of the range and one of bytes within it return the new version, and a
// later delete removes the file. The control removes the file at once.
func TestUnremovableRangeIsNotRead(t *testing.T) {
	for _, c := range []string{"delete", "eviction", "permission", "control"} {
		t.Run(c, func(t *testing.T) {
			if c == "permission" && !permissionsEnforced(t) {
				t.Skip("filesystem permissions are not enforced")
			}
			ctx := context.Background()
			fs, _, v1 := newPrefetchRangeFS(t, 0, 64<<10)
			d := fs.diskCache
			<-d.load.done
			path := cacheRange(t, fs, 100, 10)
			if c == "permission" {
				require.NoError(t, os.Chmod(filepath.Dir(path), 0o555))
				t.Cleanup(func() { _ = os.Chmod(filepath.Dir(path), 0o755) })
			} else if c != "control" {
				// A non-empty directory in place of the file cannot be removed as a file.
				require.NoError(t, os.Remove(path))
				require.NoError(t, os.Mkdir(path, 0755))
				require.NoError(t, os.WriteFile(filepath.Join(path, "child"), []byte("x"), 0644))
			}
			if c == "eviction" {
				d.cache.Delete(ctx, path)
				d.Flush(ctx)
				require.True(t, d.cache.Contains(path), "the range stays in the cache")
			}
			require.NoError(t, fs.Delete(ctx, "object"))
			d.Flush(ctx)
			if c != "control" {
				require.True(t, d.cache.Contains(path), "the range stays in the cache")
				if c == "permission" {
					require.NoError(t, os.Chmod(filepath.Dir(path), 0o755))
				}
				// The file not removed holds the bytes of the old version.
				require.NoError(t, os.RemoveAll(path))
				require.NoError(t, os.WriteFile(path, v1[100:110], 0644))
			}
			v2 := slices.Clone(v1)
			for i := range v2 {
				v2[i]++
			}
			require.NoError(t, fs.Write(ctx, IOVector{FilePath: "object", Entries: []IOEntry{{Size: int64(len(v2)), Data: v2}},
				Policy: SkipDiskCache | SkipMemoryCache}))
			require.Equal(t, v2[102:108], readRangeOf(t, fs, 0, 102, 6))
			require.Equal(t, v2[100:110], readRangeOf(t, fs, 0, 100, 10))
			require.NoError(t, fs.Delete(ctx, "object"))
			d.Flush(ctx)
			require.False(t, d.cache.Contains(path))
			_, err := os.Stat(path)
			require.True(t, os.IsNotExist(err), "%v", err)
		})
	}
}

// A delete returns at once while the publisher's queue is full; the removal of its ranges
// runs after the publication of b queued before it, once the publisher drains.
func TestDeleteWithFullPublisherQueue(t *testing.T) {
	ctx := context.Background()
	fs, _, _ := newIndexObjectFS(t, true)
	d := fs.diskCache
	d.pub.jobs = make(chan *publication, 1)
	held, release := holdPublisher(t, d)
	write := func(name string) error {
		return fs.Write(ctx, IOVector{FilePath: name, Policy: SkipMemoryCache,
			Entries: []IOEntry{{Size: 4096, Data: make([]byte, 4096)}}})
	}
	require.NoError(t, write("a"))
	<-held
	require.NoError(t, write("b"))
	waitQueued(t, d, 1)
	written := make(chan error, 1)
	go func() { written <- write("c") }()
	deleted := make(chan error, 1)
	go func() { deleted <- fs.Delete(ctx, "b") }()
	select {
	case err := <-deleted:
		require.NoError(t, err)
	case <-time.After(diskCacheLifecycleTestTimeout):
		t.Fatal("the delete waited for the publisher")
	}
	release()
	require.NoError(t, <-written)
	d.Flush(ctx)
	require.Empty(t, d.ranges.of(d.objectKey("b")))
}

// A delete of more objects than the publisher queues removals for, while the publisher is
// held, waits for room: the removals queued stay within the bound. Once the publisher is
// released the delete returns; when its context ends or the cache closes first, it
// returns then. Every removal runs: the object deleted last, whose publication is held
// before the delete, ends with no range.
func TestDeleteRemovalsAreBounded(t *testing.T) {
	for _, c := range []string{"released", "canceled", "close"} {
		t.Run(c, func(t *testing.T) {
			fs, _, _ := newPrefetchRangeFS(t, 0, 64<<10)
			d := fs.diskCache
			<-d.load.done
			// One worker, so the publication held holds the publisher.
			d.pub.workers = 1
			path := cacheRange(t, fs, 100, 10)
			release := holdObject(t, fs, 20000, 10)
			paths := make([]string, 0, publisherQueueSize+64)
			for i := range cap(paths) - 1 {
				paths = append(paths, fmt.Sprintf("x%d", i))
			}
			paths = append(paths, "object")
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			deleted := make(chan error, 1)
			go func() { deleted <- fs.Delete(ctx, paths...) }()
			queued := func() int {
				d.pub.mu.Lock()
				defer d.pub.mu.Unlock()
				return d.pub.mu.queued.Len()
			}
			require.Eventually(t, func() bool { return queued() >= publisherQueueSize },
				diskCacheLifecycleTestTimeout, time.Millisecond)
			select {
			case <-deleted:
				t.Fatalf("the delete queued %d removals", queued())
			case <-time.After(50 * time.Millisecond):
			}
			require.LessOrEqual(t, queued(), publisherQueueSize)
			returned := func() {
				select {
				case err := <-deleted:
					require.NoError(t, err)
				case <-time.After(diskCacheLifecycleTestTimeout):
					t.Fatal("the delete waited")
				}
			}
			switch c {
			case "released":
				release()
				returned()
				d.Flush(context.Background())
				require.Zero(t, queued())
			case "canceled":
				cancel()
				returned()
				release()
				d.Flush(context.Background())
				require.Zero(t, queued())
			case "close":
				closed := make(chan struct{})
				go func() {
					defer close(closed)
					fs.Close(context.Background())
				}()
				returned()
				release()
				<-closed
			}
			require.Eventually(t, func() bool {
				_, err := os.Stat(path)
				return os.IsNotExist(err) && len(d.ranges.of(d.objectKey("object"))) == 0
			}, diskCacheLifecycleTestTimeout, time.Millisecond)
		})
	}
}

// Once the removal queue fills, cancellation must coalesce the remaining
// removals into one sweep. Deleted objects must be unreadable before the
// publisher resumes and physically removed after it drains.
func TestCanceledDeleteRemovalsStayBounded(t *testing.T) {
	for _, c := range []string{"disk", "index"} {
		t.Run(c, func(t *testing.T) {
			ctx := context.Background()
			fs, _, data := newIndexObjectFS(t, true)
			d := fs.diskCache
			if c == "index" {
				d = fs.indexFileCache.disk
			}
			// One worker, so the publication held holds the publisher.
			d.pub.workers = 1
			names := []string{"c0", "c1", "c2", "c3"}
			var paths []string
			for _, name := range names {
				if c == "disk" {
					require.NoError(t, fs.Write(ctx, IOVector{FilePath: name, Policy: SkipMemoryCache,
						Entries: []IOEntry{{Size: 4096, Data: data[:4096]}}}))
					d.Flush(ctx)
					rs := d.ranges.of(d.objectKey(name))
					require.NotEmpty(t, rs)
					for _, r := range rs {
						paths = append(paths, r.diskPath)
					}
					continue
				}
				cacheIndexObject(t, fs, name, data[:4096])
				path, err := d.pathForDir(IndexObjectEntry(name))
				require.NoError(t, err)
				require.DirExists(t, path)
				paths = append(paths, path)
			}
			held, release := holdPublisher(t, d)
			published := make(chan error, 1)
			go func() {
				if c == "disk" {
					published <- fs.Write(ctx, IOVector{FilePath: "held", Policy: SkipMemoryCache,
						Entries: []IOEntry{{Size: 4096, Data: data[:4096]}}})
					return
				}
				_, err := fs.indexFileCache.Put(ctx, IndexObjectEntry("held"), []IndexCacheFile{{
					Name: IndexObjectFile,
					Open: func(context.Context) (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(data[:4096])), nil },
				}})
				published <- err
			}()
			<-held
			queued := func() int {
				d.pub.mu.Lock()
				defer d.pub.mu.Unlock()
				return d.pub.mu.queued.Len()
			}
			const filler = 4 * publisherQueueSize
			batch := make([]string, filler, filler+len(names))
			for i := range batch {
				batch[i] = fmt.Sprintf("x%d", i)
			}
			// Put the cached objects last so their removal depends on the sweep.
			batch = append(batch, names...)
			deleteCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			deleted := make(chan error, 1)
			go func() { deleted <- fs.Delete(deleteCtx, batch...) }()

			require.Eventually(t, func() bool {
				d.pub.mu.Lock()
				defer d.pub.mu.Unlock()
				return d.pub.mu.room != nil
			}, diskCacheLifecycleTestTimeout, time.Millisecond, "delete did not wait for queue space")
			require.Equal(t, publisherQueueSize, queued())
			cancel()
			select {
			case err := <-deleted:
				require.NoError(t, err)
			case <-time.After(diskCacheLifecycleTestTimeout):
				t.Fatal("delete did not return after cancellation")
			}
			d.pub.mu.Lock()
			_, sweep := d.pub.mu.waiting[sweepJob]
			d.pub.mu.Unlock()
			require.True(t, sweep)
			require.Equal(t, publisherQueueSize+1, queued())
			for _, name := range names {
				if c == "disk" {
					vec := &IOVector{FilePath: name, Policy: SkipFullFilePreloads, Entries: []IOEntry{{Size: 4096}}}
					require.NoError(t, d.Read(ctx, vec))
					require.False(t, vec.Entries[0].done, "a deleted object is read from the cache")
					vec.Release()
					continue
				}
				_, ok := fs.indexObjectCached(name)
				require.False(t, ok, "a deleted object is read from the cache")
			}
			release()
			require.NoError(t, <-published)
			require.Eventually(t, func() bool {
				d.Flush(ctx)
				if queued() != 0 {
					return false
				}
				for _, path := range paths {
					if _, err := os.Stat(path); !os.IsNotExist(err) {
						return false
					}
				}
				return true
			}, diskCacheLifecycleTestTimeout, time.Millisecond)
			for _, path := range paths {
				require.False(t, d.cache.Contains(path))
			}
		})
	}
}

// A delete returns while the publisher holds a publication and its removals wait in the
// queue: a read after it finds no cached byte of the object. Once the publisher is
// released, the removal runs and a write of the path is read back with its new bytes;
// Close runs a removal still queued when it closes.
func TestDeleteQueuesRemovalsAndWriteClears(t *testing.T) {
	for _, c := range []string{"released", "close"} {
		t.Run(c, func(t *testing.T) {
			ctx := context.Background()
			fs, _, v1 := newPrefetchRangeFS(t, 0, 64<<10)
			d := fs.diskCache
			// One worker, so the publication held holds the publisher.
			d.pub.workers = 1
			path := cacheRange(t, fs, 100, 10)
			held, release := holdPublisher(t, d)
			require.NoError(t, fs.Write(ctx, IOVector{FilePath: "other", Policy: SkipMemoryCache,
				Entries: []IOEntry{{Size: 4096, Data: make([]byte, 4096)}}}))
			<-held
			deleted := make(chan error, 1)
			go func() { deleted <- fs.Delete(ctx, "object") }()
			select {
			case err := <-deleted:
				require.NoError(t, err)
			case <-time.After(diskCacheLifecycleTestTimeout):
				t.Fatal("the delete waited for the publisher")
			}
			require.FileExists(t, path, "the removal waits in the queue")
			vec := &IOVector{FilePath: "object", Policy: SkipMemoryCache | SkipFullFilePreloads,
				Entries: []IOEntry{{Offset: 100, Size: 10}}}
			err := fs.Read(ctx, vec)
			vec.Release()
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "a read after the delete finds no cached byte: %v", err)
			if c == "close" {
				closed := make(chan struct{})
				go func() {
					defer close(closed)
					fs.Close(ctx)
				}()
				release()
				<-closed
				require.NoFileExists(t, path, "close runs the removal queued")
				return
			}
			release()
			v2 := slices.Clone(v1)
			for i := range v2 {
				v2[i]++
			}
			require.NoError(t, fs.Write(ctx, IOVector{FilePath: "object", Entries: []IOEntry{{Size: int64(len(v2)), Data: v2}},
				Policy: SkipMemoryCache}))
			flushPublishers(fs)
			require.NoFileExists(t, path)
			require.Equal(t, v2[100:110], readRangeOf(t, fs, 0, 100, 10))
		})
	}
}

// With the removal queue full, canceled deletes of index entries whose earlier deletes are
// still waiting to submit, and that have no publication in flight, share one sweep: the
// queue stays within its bound plus the sweep after every caller returned.
func TestCanceledDeletesBehindWaitingDeletesShareTheSweep(t *testing.T) {
	ctx := context.Background()
	fs, _, _ := newIndexObjectFS(t, true)
	c := fs.indexFileCache
	p := &c.disk.pub
	p.jobs = make(chan *publication, 1)
	held, release := holdPublisher(t, c.disk)
	defer release()
	put := func(name string) <-chan error {
		result := make(chan error, 1)
		go func() {
			_, err := c.Put(ctx, name, indexCacheEntry([]byte("data")))
			result <- err
		}()
		return result
	}
	firstPut := put("blocker")
	select {
	case <-held:
	case <-time.After(5 * time.Second):
		t.Fatal("publisher did not reach the gate")
	}
	secondPut := put("queued")
	require.Eventually(t, func() bool { return len(p.jobs) == 1 }, 5*time.Second, time.Millisecond)
	filler := make([]string, publisherQueueSize)
	for i := range filler {
		filler[i] = fmt.Sprintf("filler-%d", i)
	}
	require.NoError(t, fs.deleteIndexObjects(ctx, filler, nil))

	const n = 12
	waitCtx, cancelWait := context.WithCancel(ctx)
	defer cancelWait()
	waiters := make(chan error, n)
	for i := range n {
		name := fmt.Sprintf("target-%d", i)
		go func() { waiters <- c.Delete(waitCtx, name) }()
	}
	require.Eventually(t, func() bool {
		p.mu.Lock()
		defer p.mu.Unlock()
		for i := range n {
			path, err := c.disk.pathForDir(fmt.Sprintf("target-%d", i))
			if err != nil || len(p.mu.inJobs[path]) == 0 {
				return false
			}
		}
		return true
	}, 5*time.Second, time.Millisecond, "first deletes are waiting to submit")
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	for i := range n {
		require.ErrorIs(t, c.Delete(canceled, fmt.Sprintf("target-%d", i)), context.Canceled)
	}
	// Let every waiting delete return while the publisher is still held. The
	// retained queue must stay bounded after its callers have gone away.
	cancelWait()
	for range n {
		require.ErrorIs(t, <-waiters, context.Canceled)
	}
	p.mu.Lock()
	queued := p.mu.queued.Len()
	p.mu.Unlock()
	// Clean up before asserting so failures never leave a gated publisher behind.
	release()
	require.NoError(t, <-firstPut)
	require.NoError(t, <-secondPut)
	p.flush(ctx)
	require.LessOrEqual(t, queued, publisherQueueSize+1,
		"without publications of these entries, canceled deletes must share one sweep")
}

func newWriteCacheFS(t *testing.T, capacity int64) *S3FS {
	t.Helper()
	ctx := context.Background()
	fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: "write-cache", Endpoint: "disk", Bucket: t.TempDir()},
		CacheConfig{DiskPath: ptrTo(t.TempDir()), DiskCapacity: ptrTo(toml.ByteSize(capacity))}, nil, false, false)
	require.NoError(t, err)
	require.NotNil(t, fs.diskCache)
	<-fs.diskCache.load.done
	t.Cleanup(func() { fs.Close(ctx) })
	return fs
}

func writeInMemory(ctx context.Context, fs *S3FS, path string, data []byte) error {
	return fs.Write(ctx, IOVector{FilePath: path, Entries: []IOEntry{{Offset: 0, Size: int64(len(data)), Data: data}}})
}

func writeStream(ctx context.Context, fs *S3FS, path string, data []byte) error {
	return fs.Write(ctx, IOVector{FilePath: path, Entries: []IOEntry{{Offset: 0, Size: int64(len(data)), ReaderForWrite: bytes.NewReader(data)}}})
}

func readSkippingMemory(ctx context.Context, fs *S3FS, path string, size int64) ([]byte, error) {
	v := &IOVector{FilePath: path, Policy: SkipMemoryCache, Entries: []IOEntry{{Offset: 0, Size: size}}}
	if err := fs.Read(ctx, v); err != nil {
		return nil, err
	}
	defer v.Release()
	return bytes.Clone(v.Entries[0].Data), nil
}

func waitClosed(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(10 * time.Second):
		t.Fatalf("timeout waiting for %s", what)
	}
}

// cacheTempBytes sums the sizes of the cache temporary files under dir.
func cacheTempBytes(dir string) (n int64) {
	_ = filepath.WalkDir(dir, func(p string, e fs.DirEntry, err error) error {
		if err == nil && !e.IsDir() && strings.HasSuffix(p, cacheFileTempSuffix) {
			if info, err := e.Info(); err == nil {
				n += info.Size()
			}
		}
		return nil
	})
	return
}

// A delete of an object while a write stages its cache file leaves no cache file of the
// object and no readable bytes.
func TestDeleteDropsAWriteStagedBeforeIt(t *testing.T) {
	for _, stall := range []bool{false, true} {
		t.Run(fmt.Sprintf("stall=%v", stall), func(t *testing.T) {
			ctx := context.Background()
			fs := newWriteCacheFS(t, 64<<20)
			old := bytes.Repeat([]byte("O"), 4096)
			entered, release := make(chan struct{}), make(chan struct{})
			var gated atomic.Bool
			if stall {
				fs.diskCache.hooks.beforeCacheTempFileCreate = func() {
					if gated.CompareAndSwap(false, true) {
						close(entered)
						<-release
					}
				}
			}
			done := make(chan error, 1)
			go func() { done <- writeInMemory(ctx, fs, "x", old) }()
			if stall {
				waitClosed(t, entered, "staging")
			} else {
				require.NoError(t, <-done)
				fs.diskCache.Flush(ctx)
			}
			require.NoError(t, fs.Delete(ctx, "x"))
			if !stall {
				fs.diskCache.Flush(ctx)
			}
			if stall {
				close(release)
				require.NoError(t, <-done)
			}
			fs.diskCache.Flush(ctx)
			files := fs.diskCache.objectFiles("x")
			_, err := readSkippingMemory(ctx, fs, "x", int64(len(old)))
			require.Empty(t, files, "a cache file of the deleted object exists after the publication finished")
			require.Error(t, err, "a read after the committed delete was served the deleted bytes")
		})
	}
}

// A write staged before a delete, released after the object is written again, leaves the
// new bytes readable.
func TestRewriteAfterDeleteReadsTheNewBytes(t *testing.T) {
	for _, tc := range []struct {
		name    string
		stall   bool
		newSize int
		// holdNew holds the new write's publication in the publisher until the stale
		// staging is submitted, and publishes it first.
		holdNew bool
	}{
		{name: "control_same_size", newSize: 4096},
		{name: "control_other_size", newSize: 8192},
		{name: "stale_same_size_new_published", stall: true, newSize: 4096},
		{name: "stale_other_size", stall: true, newSize: 8192},
		{name: "stale_same_size_new_queued", stall: true, newSize: 4096, holdNew: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			fs := newWriteCacheFS(t, 64<<20)
			old := bytes.Repeat([]byte("O"), 4096)
			fresh := bytes.Repeat([]byte("N"), tc.newSize)
			stagingIn, stagingGo := make(chan struct{}), make(chan struct{})
			var staged atomic.Bool
			pubIn := make(chan int, 4)
			pubGo := []chan struct{}{make(chan struct{}), make(chan struct{})}
			pubOut := make(chan struct{}, 4)
			var holding atomic.Bool
			var pubs atomic.Int32
			if tc.stall {
				fs.diskCache.hooks.beforeCacheTempFileCreate = func() {
					if staged.CompareAndSwap(false, true) {
						close(stagingIn)
						<-stagingGo
					}
				}
			}
			fs.diskCache.hooks.beforeFilePublication = func() {
				if !holding.Load() {
					return
				}
				i := int(pubs.Add(1)) - 1
				if i < 2 {
					pubIn <- i
					<-pubGo[i]
				}
			}
			fs.diskCache.hooks.afterFilePublication = func() {
				if holding.Load() {
					pubOut <- struct{}{}
				}
			}
			done := make(chan error, 1)
			go func() { done <- writeInMemory(ctx, fs, "x", old) }()
			if tc.stall {
				waitClosed(t, stagingIn, "staging")
			} else {
				require.NoError(t, <-done)
				fs.diskCache.Flush(ctx)
			}
			require.NoError(t, fs.Delete(ctx, "x"))
			if !tc.stall {
				fs.diskCache.Flush(ctx)
			}
			holding.Store(tc.holdNew)
			require.NoError(t, writeInMemory(ctx, fs, "x", fresh))
			if tc.holdNew {
				// The new write's publication is held before it renames.
				select {
				case i := <-pubIn:
					require.Equal(t, 0, i)
				case <-time.After(10 * time.Second):
					t.Fatal("new publication did not reach the publisher")
				}
			} else if !tc.stall {
				fs.diskCache.Flush(ctx)
			} else {
				// Flush would wait for the stalled staging; wait for the new file instead.
				require.Eventually(t, func() bool { return len(fs.diskCache.objectFiles("x")) == 1 }, 10*time.Second, time.Millisecond)
			}
			if tc.stall {
				close(stagingGo)
				require.NoError(t, <-done)
			}
			if tc.holdNew {
				select {
				case i := <-pubIn:
					require.Equal(t, 1, i)
				case <-time.After(3 * time.Second):
					t.Log("stale publication not submitted")
				}
				close(pubGo[0])
				waitClosed(t, closedOnReceive(pubOut), "new publication")
				close(pubGo[1])
			}
			fs.diskCache.Flush(ctx)
			got, err := readSkippingMemory(ctx, fs, "x", int64(len(fresh)))
			require.NoError(t, err)
			require.Equal(t, fresh, got, "read after delete+rewrite returned stale bytes")
			// A read of the first bytes of the new object.
			head, err := readSkippingMemory(ctx, fs, "x", 4096)
			require.NoError(t, err)
			require.Equal(t, fresh[:4096], head, "read of a prefix after delete+rewrite returned stale bytes")
		})
	}
}

func closedOnReceive(c chan struct{}) <-chan struct{} {
	out := make(chan struct{})
	go func() { <-c; close(out) }()
	return out
}

// The cache files writes stage while the publisher is busy fit the write copies: the
// capacity of the disk cache.
func TestWriteStagingFitsTheWriteCopies(t *testing.T) {
	for _, tc := range []struct {
		name   string
		writes int
		stream bool
	}{
		{name: "control_fits", writes: 2, stream: true},
		{name: "stream", writes: 32, stream: true},
		{name: "replay", writes: 32},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const capacity = 1 << 20
			const size = 256 << 10
			ctx := context.Background()
			fs := newWriteCacheFS(t, capacity)
			release := make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			defer unblock()
			fs.diskCache.hooks.beforeFilePublication = func() { <-release }
			var wg sync.WaitGroup
			for i := 0; i < tc.writes; i++ {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					data := bytes.Repeat([]byte{byte(i)}, size)
					if tc.stream {
						_ = writeStream(ctx, fs, fmt.Sprintf("w%d", i), data)
					} else {
						_ = writeInMemory(ctx, fs, fmt.Sprintf("w%d", i), data)
					}
				}(i)
			}
			wg.Wait()
			staged := cacheTempBytes(fs.diskCache.path)
			unblock()
			fs.diskCache.Flush(ctx)
			require.LessOrEqual(t, staged, int64(capacity), "staged cache bytes exceed the upload-copy byte budget")
		})
	}
}

// Deletes whose context ends with the removal queue full queue the sweep, not a removal of
// their own, for an object whose publication is submitted and not taken.
func TestRemovalsPastTheBoundCountOnlyTakenPublications(t *testing.T) {
	for _, tc := range []struct {
		name       string
		publishing bool
	}{
		{name: "control_not_publishing"},
		{name: "publishing_submitters", publishing: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const extra = 64
			ctx := context.Background()
			fs := newWriteCacheFS(t, 64<<20)
			d := fs.diskCache
			release := make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			defer unblock()
			var inHook atomic.Int32
			d.hooks.beforeFilePublication = func() { inHook.Add(1); <-release }
			data := []byte("d")
			// Stall every worker.
			for i := 0; i < publisherWorkers; i++ {
				require.NoError(t, writeInMemory(ctx, fs, fmt.Sprintf("busy%d", i), data))
			}
			require.Eventually(t, func() bool { return inHook.Load() == publisherWorkers }, 10*time.Second, time.Millisecond)
			// Fill the channel.
			for i := 0; i < publisherQueueSize; i++ {
				require.NoError(t, writeInMemory(ctx, fs, fmt.Sprintf("q%d", i), data))
			}
			require.Equal(t, publisherQueueSize, len(d.pub.jobs))
			// Submitters not admitted to the channel.
			var writers sync.WaitGroup
			if tc.publishing {
				for i := 0; i < extra; i++ {
					writers.Add(1)
					go func(i int) {
						defer writers.Done()
						_ = writeInMemory(ctx, fs, fmt.Sprintf("p%d", i), data)
					}(i)
				}
				require.Eventually(t, func() bool {
					d.pub.mu.Lock()
					defer d.pub.mu.Unlock()
					n := 0
					for i := 0; i < extra; i++ {
						n += len(d.pub.mu.inJobs[d.objectKey(fmt.Sprintf("p%d", i))])
					}
					return n == extra
				}, 10*time.Second, time.Millisecond)
			}
			// Fill the removal queue. A retirement retry queued meanwhile takes a slot; the
			// delete that then finds the queue full queues the sweep once its context ends.
			for i := 0; i < publisherQueueSize; i++ {
				fctx, cancel := context.WithTimeout(ctx, diskCacheLifecycleTestTimeout)
				require.NoError(t, fs.Delete(fctx, fmt.Sprintf("r%d", i)))
				cancel()
			}
			queuedLen := func() int {
				d.pub.mu.Lock()
				defer d.pub.mu.Unlock()
				return d.pub.mu.queued.Len()
			}
			// queued counts the queued removals of deletes and the sweep.
			queued := func() int {
				d.pub.mu.Lock()
				defer d.pub.mu.Unlock()
				n := 0
				for e := d.pub.mu.queued.Front(); e != nil; e = e.Next() {
					if q := e.Value.(*publication); q.sweep || q.job.kind == rangeDeleteJobKind {
						n++
					}
				}
				return n
			}
			require.GreaterOrEqual(t, queuedLen(), publisherQueueSize)
			// Deletes whose context ends while the queue is full.
			for i := 0; i < extra; i++ {
				name := fmt.Sprintf("p%d", i)
				if !tc.publishing {
					name = fmt.Sprintf("n%d", i)
				}
				dctx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
				_ = fs.Delete(dctx, name)
				cancel()
			}
			n := queued()
			unblock()
			writers.Wait()
			d.Flush(ctx)
			require.LessOrEqual(t, n, publisherQueueSize+1, "queued removals exceed the bound")
		})
	}
}

// heldReader returns data, then closes ready and waits for release before io.EOF.
type heldReader struct {
	data    []byte
	ready   chan struct{}
	release <-chan struct{}
}

func (r *heldReader) Read(p []byte) (int, error) {
	if len(r.data) > 0 {
		n := copy(p, r.data)
		r.data = r.data[n:]
		return n, nil
	}
	close(r.ready)
	<-r.release
	return 0, io.EOF
}

// A content fill that registers its download after a delete of its object, or that is
// stopped by it, gives no bytes to a read begun after the delete.
func TestDeleteStopsAContentFillAtAnyStep(t *testing.T) {
	for _, registerAfter := range []bool{false, true} {
		t.Run(fmt.Sprintf("register-after-delete=%v", registerAfter), func(t *testing.T) {
			ctx := context.Background()
			fs := newWriteCacheFS(t, 1<<20)
			data := bytes.Repeat([]byte("a"), 4096)
			require.NoError(t, fs.Write(ctx, IOVector{FilePath: "object", Policy: SkipDiskCache | SkipMemoryCache,
				Entries: []IOEntry{{Size: int64(len(data)), Data: data}}}))
			atCreate, continueCreate := make(chan struct{}), make(chan struct{})
			atRead, continueRead := make(chan struct{}), make(chan struct{})
			releaseCreate := sync.OnceFunc(func() { close(continueCreate) })
			releaseRead := sync.OnceFunc(func() { close(continueRead) })
			defer releaseCreate()
			defer releaseRead()
			if registerAfter {
				var once sync.Once
				fs.diskCache.hooks.beforeCacheTempFileCreate = func() { once.Do(func() { close(atCreate); <-continueCreate }) }
			}
			done := make(chan error, 1)
			go func() {
				done <- fs.diskCache.fillFileTo(ctx, "object", func(context.Context) (io.ReadCloser, error) {
					return io.NopCloser(&heldReader{data: data, ready: atRead, release: continueRead}), nil
				}, true, contentFill, nil, nil, nil)
			}()
			if registerAfter {
				waitClosed(t, atCreate, "file creation")
			} else {
				waitClosed(t, atRead, "fill data")
			}
			require.NoError(t, fs.Delete(ctx, "object"))
			releaseCreate()
			readCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			defer cancel()
			_, err := readSkippingMemory(readCtx, fs, "object", int64(len(data)))
			releaseRead()
			require.NoError(t, <-done)
			fs.diskCache.Flush(ctx)
			require.Error(t, err, "a read after the delete received the deleted bytes")
		})
	}
}

// A range renamed into place by a publication is not opened by a read until the
// publication indexes it, and a delete between the two keeps it unreadable.
func TestRangeIsUnreadableBetweenRenameAndIndexing(t *testing.T) {
	for _, del := range []bool{false, true} {
		t.Run(fmt.Sprintf("delete=%v", del), func(t *testing.T) {
			ctx := context.Background()
			fs := newWriteCacheFS(t, 1<<20)
			d := fs.diskCache
			data := bytes.Repeat([]byte("b"), 4096)
			require.NoError(t, fs.Write(ctx, IOVector{FilePath: "object", Policy: SkipDiskCache | SkipMemoryCache,
				Entries: []IOEntry{{Size: int64(len(data)), Data: data}}}))
			key := d.objectKey("object")
			path := d.pathForIOEntry("object", IOEntry{Size: int64(len(data))})
			f, err := d.createCacheTempFile(filepath.Dir(path))
			require.NoError(t, err)
			_, err = f.Write(data)
			require.NoError(t, err)
			require.NoError(t, f.Close())
			fc := d.pub.fence(key)
			defer d.pub.unfence(key, fc)
			target := diskFillTarget{d: d, diskPath: path}
			d.ranges.fence(path, key, fc)
			defer d.ranges.unfence(path)
			require.NoError(t, target.rename(f.Name()))
			read := func() bool {
				vec := &IOVector{FilePath: "object", Entries: []IOEntry{{Size: int64(len(data))}}}
				require.NoError(t, d.Read(ctx, vec))
				defer vec.Release()
				return vec.Entries[0].done
			}
			require.False(t, read(), "a renamed range not yet indexed was read")
			if del {
				require.NoError(t, fs.Delete(ctx, "object"))
			}
			target.index(ctx, int64(len(data)), fc)
			require.Equal(t, !del, read())
		})
	}
}

// A write begun before a delete and staged after the object is written again with
// another size leaves the new object's size recorded.
func TestDeleteKeepsTheRewrittenObjectSize(t *testing.T) {
	for _, hold := range []bool{false, true} {
		t.Run(fmt.Sprintf("first-write-held=%v", hold), func(t *testing.T) {
			ctx := context.Background()
			fs := newWriteCacheFS(t, 1<<20)
			d := fs.diskCache
			first := bytes.Repeat([]byte("a"), 4096)
			second := bytes.Repeat([]byte("b"), 8192)
			entered, release := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			var held atomic.Bool
			if hold {
				d.hooks.beforeCacheTempFileCreate = func() {
					if held.CompareAndSwap(false, true) {
						close(entered)
						<-release
					}
				}
			}
			done := make(chan error, 1)
			go func() { done <- writeInMemory(ctx, fs, "object", first) }()
			if hold {
				waitClosed(t, entered, "first file creation")
			} else {
				require.NoError(t, <-done)
				d.Flush(ctx)
			}
			require.NoError(t, fs.Delete(ctx, "object"))
			require.NoError(t, writeInMemory(ctx, fs, "object", second))
			require.Eventually(t, func() bool { return IsWholeObjectCached(fs, "object") }, 5*time.Second, time.Millisecond)
			if hold {
				unblock()
				require.NoError(t, <-done)
			}
			d.Flush(ctx)
			require.True(t, IsWholeObjectCached(fs, "object"), "the new whole file is no longer recognized")
		})
	}
}

func newMemoryCacheTestS3FS(t *testing.T) *S3FS {
	t.Helper()
	ctx := context.Background()
	fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: "s3", Endpoint: "disk", Bucket: t.TempDir()}, CacheConfig{
		MemoryCapacity: ptrTo[toml.ByteSize](1 << 20),
		DiskCapacity:   ptrTo[toml.ByteSize](0),
	}, nil, false, false)
	require.NoError(t, err)
	t.Cleanup(func() { fs.Close(ctx) })
	require.NotNil(t, fs.memCache)
	return fs
}

// putObject writes data at file in object storage, over what is there.
func putObject(t *testing.T, fs *S3FS, file string, data []byte) {
	t.Helper()
	ctx := context.Background()
	size := int64(len(data))
	_ = fs.rawStorage.Delete(ctx, fs.pathToKey(file))
	require.NoError(t, fs.rawStorage.Write(ctx, fs.pathToKey(file), bytes.NewReader(data), &size, nil))
}

func copyToCacheData(ctx context.Context, _ io.Reader, data []byte, allocator CacheDataAllocator) (fscache.Data, error) {
	cacheData := allocator.AllocateCacheData(ctx, len(data))
	copy(cacheData.Bytes(), data)
	return cacheData, nil
}

// memoryCached reports whether the memory cache of fs holds the entry [offset, offset+size)
// of filePath.
func memoryCached(t *testing.T, fs *S3FS, filePath string, offset, size int64) bool {
	t.Helper()
	vec := &IOVector{FilePath: filePath, Entries: []IOEntry{{Offset: offset, Size: size}}}
	defer vec.Release()
	require.NoError(t, readCache(context.Background(), fs.memCache, vec))
	return vec.Entries[0].done
}

// A read that begins while a delete is in progress reads object storage, and the delete
// completes once the reads that began before it end, clearing what they cached.
func TestDeleteReadsFromStorageUntilReadsBegunBeforeItEnd(t *testing.T) {
	ctx := context.Background()
	fs := newMemoryCacheTestS3FS(t)
	putObject(t, fs, "object", bytes.Repeat([]byte("a"), 4096))

	// p caches its entry in memory once released.
	pStarted, pRelease := make(chan struct{}), make(chan struct{})
	var pOnce sync.Once
	p := &IOVector{FilePath: "object", Entries: []IOEntry{{Offset: 100, Size: 10,
		ToCacheData: CacheDataConstructor{Format: rawCacheFormat, Decode: func(ctx context.Context, r io.Reader, data []byte, allocator CacheDataAllocator) (fscache.Data, error) {
			pOnce.Do(func() { close(pStarted) })
			<-pRelease
			return copyToCacheData(ctx, r, data, allocator)
		}}}}}
	pDone := make(chan error, 1)
	go func() { pDone <- fs.Read(ctx, p) }()
	// q stays in progress until released.
	q := &blockingDiskCacheWriter{started: make(chan struct{}), release: make(chan struct{})}
	releaseQ := sync.OnceFunc(func() { close(q.release) })
	qVec := &IOVector{FilePath: "object", Policy: SkipAllCache, Entries: []IOEntry{{Offset: 200, Size: 10, WriterForRead: q}}}
	qDone := make(chan error, 1)
	go func() { qDone <- fs.Read(ctx, qVec) }()
	releaseP := sync.OnceFunc(func() { close(pRelease) })
	t.Cleanup(func() {
		releaseP()
		releaseQ()
	})
	for _, started := range []chan struct{}{pStarted, q.started} {
		select {
		case <-started:
		case <-time.After(diskCacheLifecycleTestTimeout):
			t.Fatal("a read did not start")
		}
	}

	deleted := make(chan error, 1)
	go func() { deleted <- fs.Delete(ctx, "object") }()
	select {
	case err := <-deleted:
		require.NoError(t, err)
	case <-time.After(diskCacheLifecycleTestTimeout):
		t.Fatal("the delete waited for the reads in progress")
	}
	putObject(t, fs, "object", bytes.Repeat([]byte("b"), 4096))

	releaseP()
	require.NoError(t, <-pDone)
	require.Equal(t, bytes.Repeat([]byte("a"), 10), p.Entries[0].Data, "a read begun before the delete gets the earlier bytes")
	p.Release()

	// q is still in progress: a read now reads object storage, not the earlier bytes p cached.
	r := &IOVector{FilePath: "object", Entries: []IOEntry{{Offset: 100, Size: 10}}}
	require.NoError(t, fs.Read(ctx, r))
	require.Equal(t, bytes.Repeat([]byte("b"), 10), r.Entries[0].Data)
	r.Release()

	releaseQ()
	require.NoError(t, <-qDone)
	qVec.Release()
	require.Eventually(t, func() bool { return !memoryCached(t, fs, "object", 100, 10) },
		diskCacheLifecycleTestTimeout, time.Millisecond, "the completed delete cleared what p cached")
	r = &IOVector{FilePath: "object", Entries: []IOEntry{{Offset: 100, Size: 10}}}
	require.NoError(t, fs.Read(ctx, r))
	require.Equal(t, bytes.Repeat([]byte("b"), 10), r.Entries[0].Data)
	r.Release()
}

// A delete clears the memory cache of every spelling of the object's path.
func TestDeleteClearsMemoryCacheOfEverySpelling(t *testing.T) {
	ctx := context.Background()
	fs := newMemoryCacheTestS3FS(t)
	putObject(t, fs, "dir/object", bytes.Repeat([]byte("a"), 4096))
	for _, spelling := range []string{"dir/./object", "dir//object", "/dir/object"} {
		vec := &IOVector{FilePath: spelling, Entries: []IOEntry{{Offset: 0, Size: 10, ToCacheData: CacheDataConstructor{Format: rawCacheFormat, Decode: copyToCacheData}}}}
		require.NoError(t, fs.Read(ctx, vec))
		vec.Release()
	}
	require.NoError(t, fs.Delete(ctx, "dir/object"))
	for _, spelling := range []string{"dir/object", "dir/./object", "dir//object", "/dir/object"} {
		require.Eventually(t, func() bool { return !memoryCached(t, fs, spelling, 0, 10) },
			diskCacheLifecycleTestTimeout, time.Millisecond, spelling)
	}
}

// A delete's completion clears the paths it was given even after the caller reuses the
// slice that held them.
func TestDeleteCompletionKeepsCallerPaths(t *testing.T) {
	ctx := context.Background()
	fs := newMemoryCacheTestS3FS(t)
	putObject(t, fs, "object", []byte("old"))
	read := fs.ghosts.enter("object")
	left := sync.OnceFunc(read.leave)
	t.Cleanup(left)
	paths := []string{"object"}
	require.NoError(t, fs.Delete(ctx, paths...))
	paths[0] = "other"
	// The read counted in before the delete caches what it read.
	late := &IOVector{FilePath: "object", Entries: []IOEntry{{Offset: 0, Size: 3,
		CachedData: fs.memCache.AllocateCacheData(ctx, 3)}}}
	copy(late.Entries[0].CachedData.Bytes(), "old")
	require.NoError(t, fs.memCache.Update(ctx, late, false))
	late.Release()
	left()
	require.Eventually(t, func() bool { return !fs.ghosts.exist("object") },
		diskCacheLifecycleTestTimeout, time.Millisecond)
	require.False(t, memoryCached(t, fs, "object", 0, 3), "the completion cleared another path")
}

// A range file the loaded cache does not index is not read: it was evicted or deleted,
// and its bytes may be of an earlier object at the path.
func TestDiskCacheDoesNotReadAnUnindexedRangeFile(t *testing.T) {
	ctx := context.Background()
	cache := newLifecycleTestDiskCache(t)
	diskPath := cache.wholePath("foo", 2)
	require.NoError(t, os.MkdirAll(filepath.Dir(diskPath), 0o755))
	require.NoError(t, os.WriteFile(diskPath, []byte("ab"), 0o644))
	require.False(t, cache.cache.Contains(diskPath))

	vec := &IOVector{FilePath: "foo", Entries: []IOEntry{{Offset: 0, Size: 2}}}
	defer vec.Release()
	require.NoError(t, cache.Read(ctx, vec))
	require.False(t, vec.Entries[0].done)
	cache.Flush(ctx)
	require.False(t, cache.cache.Contains(diskPath))
}

// An object stays deleting until each of its deletes is removed.
func TestDeleteGhostsCountEachDelete(t *testing.T) {
	var g deleteGhosts
	require.False(t, g.exist("a"))
	g.add("a")
	g.add("a")
	require.True(t, g.exist("a"))
	require.False(t, g.exist("b"))
	g.remove("a")
	require.True(t, g.exist("a"))
	g.remove("a")
	require.False(t, g.exist("a"))
	require.Zero(t, g.total.Load())
}

// A completion runs once the reads counted in before it leave; reads counted in after it
// do not hold it, and completions requested during a grace period wait for the next one.
func TestDeleteGhostsGracePeriod(t *testing.T) {
	var g deleteGhosts
	done := func() (func(), chan struct{}) {
		ch := make(chan struct{})
		return sync.OnceFunc(func() { close(ch) }), ch
	}
	ended := func(ch chan struct{}) bool {
		select {
		case <-ch:
			return true
		case <-time.After(20 * time.Millisecond):
			return false
		}
	}

	first, firstDone := done()
	read := g.enter("a")
	g.afterReads("a", "first", first)
	require.False(t, ended(firstDone), "a read counted in before holds the completion")
	later := g.enter("a")
	second, secondDone := done()
	g.afterReads("a", "second", second)
	read.leave()
	require.Eventually(t, func() bool { return ended(firstDone) }, diskCacheLifecycleTestTimeout, time.Millisecond)
	require.False(t, ended(secondDone), "the read counted in after the first completion holds the second")
	later.leave()
	require.Eventually(t, func() bool { return ended(secondDone) }, diskCacheLifecycleTestTimeout, time.Millisecond)

	idle, idleDone := done()
	g.afterReads("a", "idle", idle)
	require.Eventually(t, func() bool { return ended(idleDone) }, diskCacheLifecycleTestTimeout, time.Millisecond,
		"with no read in progress the completion runs at once")

	// A read of another object of the same shard does not hold the completion.
	other := "b"
	for i := 0; g.shard(other) != g.shard("a"); i++ {
		other = fmt.Sprintf("b%d", i)
	}
	read = g.enter(other)
	unrelated, unrelatedDone := done()
	g.afterReads("a", "unrelated", unrelated)
	require.True(t, ended(unrelatedDone), "a read of another object holds the completion")
	read.leave()
	require.Empty(t, g.shard("a").reads, "the shard keeps no state once its reads and deletes end")

	// Deletes of one path behind a read in progress wait as one completion with a count.
	read = g.enter("a")
	var runs atomic.Int32
	for range 256 {
		g.afterReads("a", "a", func() { runs.Add(1) })
	}
	r := g.shard("a").reads["a"]
	require.Len(t, append(r.drained, r.waiting...), 2)
	read.leave()
	require.Eventually(t, func() bool { return runs.Load() == 256 }, diskCacheLifecycleTestTimeout, time.Millisecond)
}

// A publication begun while its object is being deleted starts tripped, and one begun
// before is tripped by the delete.
func TestPublisherFencesOfObjectBeingDeletedStartTripped(t *testing.T) {
	cache := newLifecycleTestDiskCache(t)
	before := cache.pub.fence("object")
	cache.pub.beginDelete("object")
	require.True(t, before.tripped.Load())
	during := cache.pub.fence("object")
	require.True(t, during.tripped.Load())
	other := cache.pub.fence("other")
	require.False(t, other.tripped.Load())
	cache.pub.endDelete("object")
	after := cache.pub.fence("object")
	require.False(t, after.tripped.Load())
	for _, f := range []*fence{before, during, after} {
		cache.pub.unfence("object", f)
	}
	cache.pub.unfence("other", other)
}

// The objects deleted while the cache loads are forgotten when the load ends.
func TestLoadDeletesForgottenAfterLoad(t *testing.T) {
	var o loadDeletes
	o.setLoading(true)
	o.deleted("object")
	require.True(t, o.has("object"))
	require.True(t, o.isLoading())
	o.setLoading(false)
	require.False(t, o.has("object"))
	require.False(t, o.isLoading())
	o.deleted("object")
	require.False(t, o.has("object"))
}

// A decode of caller bytes begun while its object is being deleted caches nothing, even
// when the delete completes before the decode saves; the direct memory lookup misses the
// object meanwhile.
func TestDecodeAndMemoryLookupDuringDelete(t *testing.T) {
	for _, completeFirst := range []bool{false, true} {
		t.Run(map[bool]string{false: "decode_first", true: "delete_first"}[completeFirst], func(t *testing.T) {
			ctx := context.Background()
			fs := newMemoryCacheTestS3FS(t)
			putObject(t, fs, "object", []byte("old"))
			cached := &IOVector{FilePath: "object", Entries: []IOEntry{{Offset: 0, Size: 3, ToCacheData: CacheDataConstructor{Format: rawCacheFormat, Decode: copyToCacheData}}}}
			require.NoError(t, fs.Read(ctx, cached))
			cached.Release()
			// A read in progress holds the delete's completion.
			read := fs.ghosts.enter("object")
			left := sync.OnceFunc(read.leave)
			t.Cleanup(left)
			require.NoError(t, fs.Delete(ctx, "object"))
			putObject(t, fs, "object", []byte("new"))
			lookup := &IOVector{FilePath: "object", Entries: []IOEntry{{Offset: 0, Size: 3}}}
			require.False(t, TryReadMemoryCache(ctx, fs, lookup), "the direct lookup misses an object being deleted")
			lookup.Release()

			started, resume := make(chan struct{}), make(chan struct{})
			vec := &IOVector{FilePath: "object", Entries: []IOEntry{{Offset: 0, Size: 3,
				ToCacheData: CacheDataConstructor{Format: rawCacheFormat, Decode: func(ctx context.Context, r io.Reader, data []byte, alloc CacheDataAllocator) (fscache.Data, error) {
					close(started)
					<-resume
					return copyToCacheData(ctx, r, data, alloc)
				}}}}}
			done := make(chan error, 1)
			go func() { done <- fs.DecodeFromBytes(ctx, vec, []byte("old")) }()
			waitClosed(t, started, "decode")
			if completeFirst {
				left()
				require.Eventually(t, func() bool { return !fs.ghosts.exist("object") },
					diskCacheLifecycleTestTimeout, time.Millisecond)
			}
			close(resume)
			require.NoError(t, <-done)
			vec.Release()
			left()
			require.Eventually(t, func() bool { return !fs.ghosts.exist("object") },
				diskCacheLifecycleTestTimeout, time.Millisecond)
			require.False(t, memoryCached(t, fs, "object", 0, 3), "bytes decoded during the delete were cached")
		})
	}
}

// cleanObjectPath is path.Clean for every path but the empty one.
func TestCleanObjectPath(t *testing.T) {
	for _, file := range []string{
		"a", "a/b", "dir/table_1/object", "a/.b", ".a", "a.", "a/b.c",
		"/a", "a/", "a//b", "a/./b", "a/../b", "./a", "../a", ".", "..", "a/.", "a/..", "/",
	} {
		require.Equal(t, pathpkg.Clean(file), cleanObjectPath(file), file)
	}
	require.Equal(t, "", cleanObjectPath(""))
}

// A delete while the cache loads, during the indexing of a range a read found unindexed,
// waits for the indexing and removes the range: no read gets its earlier bytes. The control
// indexes before the delete.
func TestReindexDuringLoadAndDelete(t *testing.T) {
	for _, during := range []bool{true, false} {
		t.Run(map[bool]string{true: "delete_during_indexing", false: "control"}[during], func(t *testing.T) {
			ctx := context.Background()
			s := newWriteCacheFS(t, 1<<20)
			d := s.diskCache
			putObject(t, s, "object", []byte("old"))
			d.loadDeletes.setLoading(true)
			defer d.loadDeletes.setLoading(false)
			path := d.pathForIOEntry("object", IOEntry{Offset: 0, Size: 3})
			require.NoError(t, os.MkdirAll(filepath.Dir(path), 0755))
			require.NoError(t, os.WriteFile(path, []byte("old"), 0644))
			started, resume, indexed := make(chan struct{}), make(chan struct{}), make(chan struct{})
			release := sync.OnceFunc(func() { close(resume) })
			t.Cleanup(release)
			d.cache = lrucache.NewWithPrepareEvict(func() int64 { return 1 << 20 },
				func(_ context.Context, p string, _ struct{}, _ int64, _ uint64) {
					close(started)
					<-resume
					d.ranges.add(d.path, p)
					close(indexed)
				}, nil, nil, nil)
			f, err := os.Open(path)
			require.NoError(t, err)
			defer f.Close()
			ok, err := d.reindexRead(ctx, path, d.objectKey("object"), f)
			require.NoError(t, err)
			require.True(t, ok)
			waitClosed(t, started, "indexing")
			if !during {
				release()
				waitClosed(t, indexed, "indexed")
			}
			deleted := make(chan error, 1)
			go func() { deleted <- s.Delete(ctx, "object") }()
			// The delete may return before the indexing ends; one that waits for it is
			// released after a while.
			select {
			case err := <-deleted:
				require.NoError(t, err)
				release()
			case <-time.After(200 * time.Millisecond):
				release()
				require.NoError(t, <-deleted)
			}
			waitClosed(t, indexed, "indexed")
			v := &IOVector{FilePath: "object", Policy: SkipFullFilePreloads | SkipMemoryCache, Entries: []IOEntry{{Offset: 0, Size: 3}}}
			err = s.Read(ctx, v)
			v.Release()
			require.Error(t, err, "a read after the delete got the earlier range")
		})
	}
}

// A read of an object being deleted returns its context's error, as other reads do.
func TestReadOfObjectBeingDeletedHonorsContext(t *testing.T) {
	fs := newMemoryCacheTestS3FS(t)
	putObject(t, fs, "object", []byte("data"))
	fs.ghosts.add("object")
	defer fs.ghosts.remove("object")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	v := &IOVector{FilePath: "object", Entries: []IOEntry{{Offset: 0, Size: 4, done: true}}}
	require.ErrorIs(t, fs.Read(ctx, v), context.Canceled)
}

// With no memory cache, an exact or column read in progress when its object is deleted
// and written again caches nothing a later read gets: the delete completes after it, and
// the disk-cache publication it makes of the bytes a fill gave it is dropped. The control
// has no read in progress.
func TestDiskOnlyReadInProgressAcrossDeleteAndRewrite(t *testing.T) {
	for _, tc := range []struct {
		name   string
		during bool
		policy Policy
	}{
		{name: "exact_read_during_delete", during: true, policy: ExactRead | SkipFullFilePreloads},
		{name: "column_read_during_delete", during: true, policy: ColumnPrefetch | SkipFullFilePreloads},
		{name: "control", policy: ExactRead | SkipFullFilePreloads},
	} {
		during := tc.during
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: "disk-only", Endpoint: "disk", Bucket: t.TempDir()},
				CacheConfig{
					MemoryCapacity: ptrTo[toml.ByteSize](0),
					DiskPath:       ptrTo(t.TempDir()),
					DiskCapacity:   ptrTo[toml.ByteSize](64 << 20),
				}, nil, false, false)
			require.NoError(t, err)
			t.Cleanup(func() { fs.Close(ctx) })
			require.Nil(t, fs.memCache)
			require.NotNil(t, fs.diskCache)
			<-fs.diskCache.load.done
			old, fresh := bytes.Repeat([]byte("o"), 4096), bytes.Repeat([]byte("n"), 4096)
			putObject(t, fs, "object", old)

			started, resume := make(chan struct{}), make(chan struct{})
			release := sync.OnceFunc(func() { close(resume) })
			t.Cleanup(release)
			read := func() *IOVector {
				return &IOVector{FilePath: "object", Policy: tc.policy, Entries: []IOEntry{{Offset: 0, Size: 4096,
					ToCacheData: CacheDataConstructor{Format: rawCacheFormat, Decode: func(ctx context.Context, r io.Reader, data []byte, alloc CacheDataAllocator) (fscache.Data, error) {
						if during {
							select {
							case <-started:
							default:
								close(started)
								<-resume
							}
						}
						return copyToCacheData(ctx, r, data, alloc)
					}}}}}
			}
			done := make(chan error, 1)
			if during {
				v := read()
				go func() {
					err := fs.Read(ctx, v)
					v.Release()
					done <- err
				}()
				waitClosed(t, started, "read")
			}
			require.NoError(t, fs.Delete(ctx, "object"))
			putObject(t, fs, "object", fresh)
			if during {
				release()
				require.NoError(t, <-done)
			}
			fs.diskCache.Flush(ctx)
			require.Eventually(t, func() bool { return !fs.ghosts.exist("object") },
				diskCacheLifecycleTestTimeout, time.Millisecond)
			fs.diskCache.Flush(ctx)
			v := &IOVector{FilePath: "object", Entries: []IOEntry{{Offset: 0, Size: 4096}}}
			require.NoError(t, fs.Read(ctx, v))
			require.Equal(t, fresh, v.Entries[0].Data, "a later read got the deleted bytes")
			v.Release()
		})
	}
}

// A read after deletion must not wait for an already stopped prefetch. Holding
// its goroutine before runWhole models a fill that has not resumed to retire.
func TestDeleteReadDoesNotJoinStoppedPrefetch(t *testing.T) {
	for _, stopped := range []bool{false, true} {
		name := "control_prefetch_retired"
		if stopped {
			name = "stopped_prefetch_still_registered"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			fs := newWriteCacheFS(t, 1<<20)
			d := fs.diskCache
			old := bytes.Repeat([]byte("o"), 4096)
			fresh := bytes.Repeat([]byte("n"), 4096)
			putObject(t, fs, "object", old)
			started := make(chan *cacheFill, 1)
			release, returned := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			t.Cleanup(unblock)
			d.prefetchObjects.mu.Lock()
			run := d.prefetchObjects.runWhole
			d.prefetchObjects.runWhole = func(ctx context.Context, q *cacheFill) {
				started <- q
				<-release
				defer close(returned)
				run(ctx, q)
			}
			d.prefetchObjects.mu.Unlock()
			require.NoError(t, fs.PrefetchObject(ctx, ObjectPrefetch{FilePath: "object", Size: int64(len(old))}))
			var fill *cacheFill
			select {
			case fill = <-started:
			case <-time.After(5 * time.Second):
				t.Fatal("prefetch did not start")
			}
			require.NoError(t, fs.Delete(ctx, "object"))
			require.True(t, fill.dropped.Load())
			require.False(t, fs.ghosts.exist("object"))
			putObject(t, fs, "object", fresh)
			if !stopped {
				unblock()
				waitClosed(t, returned, "stopped prefetch return")
				require.Eventually(t, func() bool { return !d.fillsUnderWay("object") }, 5*time.Second, time.Millisecond)
			}
			readCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			v := &IOVector{FilePath: "object", Policy: ExactRead | SkipFullFilePreloads, Entries: []IOEntry{{Size: int64(len(fresh))}}}
			done := make(chan error, 1)
			go func() { done <- fs.Read(readCtx, v) }()
			var readErr error
			var returnedRead, joined bool
			require.Eventually(t, func() bool {
				select {
				case readErr = <-done:
					returnedRead = true
					return true
				default:
				}
				d.prefetchObjects.mu.Lock()
				joined = fill.joiners > 0
				d.prefetchObjects.mu.Unlock()
				return joined
			}, 5*time.Second, time.Millisecond, "read neither returned nor joined the fill")
			if joined {
				// At this point q.ready is still open and the read's context is live;
				// only its cancellation or the stopped fill retiring can release it.
				select {
				case <-fill.ready:
					t.Fatal("the stopped fill unexpectedly became ready")
				default:
				}
				cancel()
				readErr = <-done
			}
			unblock()
			waitClosed(t, returned, "prefetch return")
			if returnedRead && readErr == nil {
				require.Equal(t, fresh, v.Entries[0].Data)
			}
			v.Release()
			require.False(t, joined, "a new read joined the canceled prefetch after the delete completed; canceling the read returned %v", readErr)
			require.True(t, returnedRead)
			require.NoError(t, readErr)
		})
	}
}

// A whole prefetch stopped by a delete must not restore the earlier object's
// size after a rewrite. The control lets the prefetch finish before the delete.
func TestDeleteStoppedWholePrefetchCannotRestoreOldSize(t *testing.T) {
	for _, delayed := range []bool{false, true} {
		name := "control_prefetch_finishes_before_delete"
		if delayed {
			name = "prefetch_resumes_after_delete"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			fs := newWriteCacheFS(t, 1<<20)
			d := fs.diskCache
			old := bytes.Repeat([]byte("o"), 4096)
			fresh := bytes.Repeat([]byte("n"), 8192)
			putObject(t, fs, "object", old)

			started, release, returned := make(chan struct{}), make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			t.Cleanup(unblock)
			f := &d.prefetchObjects
			f.mu.Lock()
			run := f.runWhole
			f.runWhole = func(ctx context.Context, q *cacheFill) {
				close(started)
				<-release
				defer close(returned)
				run(ctx, q)
			}
			f.mu.Unlock()
			require.NoError(t, fs.PrefetchObject(ctx, ObjectPrefetch{FilePath: "object", Size: int64(len(old))}))
			waitClosed(t, started, "whole prefetch")
			if !delayed {
				unblock()
				waitClosed(t, returned, "prefetch return")
				require.Eventually(t, func() bool { return !d.fillsUnderWay("object") }, 5*time.Second, time.Millisecond)
				d.Flush(ctx)
			}
			require.NoError(t, fs.Delete(ctx, "object"))
			require.False(t, fs.ghosts.exist("object"))
			// Delete retires the cache synchronously but unlinks bytes on
			// the publisher. The partial read below must exercise fresh
			// admission, not the intentional uncached retirement path.
			d.Flush(ctx)
			require.False(t, d.retirements.has(d.objectKey("object")))
			putObject(t, fs, "object", fresh)
			partial := &IOVector{FilePath: "object", Policy: ExactRead | SkipFullFilePreloads | SkipDiskCacheReads, Entries: []IOEntry{{Size: int64(len(old))}}}
			defer partial.Release()
			require.NoError(t, fs.Read(ctx, partial))
			require.Equal(t, fresh[:len(old)], partial.Entries[0].Data)
			d.Flush(ctx)
			require.NotEmpty(t, d.ranges.of(d.objectKey("object")))
			if delayed {
				unblock()
				waitClosed(t, returned, "stopped prefetch return")
			}
			actualSize, err := fs.rawStorage.Stat(ctx, fs.pathToKey("object"))
			require.NoError(t, err)
			require.Equal(t, int64(len(fresh)), actualSize)
			knownSize, known := d.prefetched.size(d.objectKey("object"))
			t.Logf("known size: %d, present: %v; cached ranges: %v", knownSize, known, d.ranges.of(d.objectKey("object")))
			require.False(t, IsWholeObjectCached(fs, "object"), "a stopped prefetch restored the old size and made a partial new object appear complete")
		})
	}
}

// A file-backed range fill that runs past the object's end and is stopped by a delete
// records no size once it ends. The control lets the fill end before the delete.
func TestDeleteStoppedRangeFillCannotRestoreOldSize(t *testing.T) {
	for _, delayed := range []bool{false, true} {
		name := "control_fill_ends_before_delete"
		if delayed {
			name = "fill_ends_after_delete"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			fs, _, _ := newPrefetchRangeFS(t, 4096, 10000)
			d := fs.diskCache
			d.memoryPrefetchMax = 4096
			g := &eofGateStorage{ObjectStorage: fs.server.raw, from: 4096, atEOF: make(chan struct{}), release: make(chan struct{})}
			unblock := sync.OnceFunc(func() { close(g.release) })
			t.Cleanup(unblock)
			fs.server.raw, fs.streams = g, g
			read := make(chan struct{})
			go func() {
				defer close(read)
				vec := &IOVector{FilePath: "object", Policy: SkipFullFilePreloads | SkipMemoryCache,
					Entries: []IOEntry{{Offset: 5000, Size: 4990}}}
				_ = fs.Read(ctx, vec)
				vec.Release()
			}()
			waitClosed(t, g.atEOF, "the fill's read at the object's end")
			if !delayed {
				unblock()
				waitClosed(t, read, "read return")
				waitObjectsEnd(d, "object")
			}
			require.NoError(t, fs.Delete(ctx, "object"))
			putObject(t, fs, "object", bytes.Repeat([]byte("n"), 20000))
			unblock()
			waitClosed(t, read, "read return")
			waitObjectsEnd(d, "object")
			flushPublishers(fs)
			size, known := d.prefetched.size(d.objectKey("object"))
			require.False(t, known && size == 10000, "a stopped range fill recorded the deleted object's size")
		})
	}
}

// eofGateStorage holds a read starting at from at the end of its bytes, before it returns
// io.EOF, until release is closed.
type eofGateStorage struct {
	ObjectStorage
	from    int64
	atEOF   chan struct{}
	release chan struct{}
	once    sync.Once
}

func (s *eofGateStorage) Read(ctx context.Context, key string, min, max *int64) (io.ReadCloser, error) {
	r, err := s.ObjectStorage.Read(ctx, key, min, max)
	if err != nil || min == nil || *min != s.from {
		return r, err
	}
	return &eofGateReader{ReadCloser: r, s: s}, nil
}

type eofGateReader struct {
	io.ReadCloser
	s *eofGateStorage
}

func (r *eofGateReader) Read(p []byte) (int, error) {
	n, err := r.ReadCloser.Read(p)
	if err == io.EOF {
		r.s.once.Do(func() { close(r.s.atEOF) })
		<-r.s.release
	}
	return n, err
}

// A delete fences an object's index-file Put even when the separate range disk
// cache is disabled. The control enables both caches with identical operations.
func TestDeleteIndexObjectPutIsFencedWithoutRangeDiskCache(t *testing.T) {
	for _, diskEnabled := range []bool{true, false} {
		name := "control_both_disk_caches"
		if !diskEnabled {
			name = "index_cache_only"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			capacity := int64(0)
			if diskEnabled {
				capacity = 1 << 20
			}
			config := indexCacheConfig(t, capacity, 1<<20)
			config.MemoryCapacity = ptrTo[toml.ByteSize](0)
			fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: "shared", Endpoint: "disk", Bucket: t.TempDir()}, config, nil, false, false)
			require.NoError(t, err)
			t.Cleanup(func() { fs.Close(ctx) })
			require.NotNil(t, fs.indexFileCache)
			require.Equal(t, diskEnabled, fs.diskCache != nil)
			<-fs.indexFileCache.disk.load.done
			putObject(t, fs, "object", []byte("old"))
			gate := &gatedStorageDelete{ObjectStorage: fs.server.raw, entered: make(chan struct{}), release: make(chan struct{})}
			fs.server.raw = gate
			unblock := sync.OnceFunc(func() { close(gate.release) })
			t.Cleanup(unblock)
			deleted := make(chan error, 1)
			go func() { deleted <- fs.Delete(ctx, "object") }()
			waitClosed(t, gate.entered, "storage delete")
			require.True(t, fs.ghosts.exist("object"))
			written, err := fs.indexFileCache.Put(ctx, IndexObjectEntry("object"), []IndexCacheFile{{
				Name: IndexObjectFile,
				Open: func(context.Context) (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader([]byte("old"))), nil },
			}})
			require.NoError(t, err)
			open := func() ([]byte, error) {
				files, err := fs.indexFileCache.Open(ctx, IndexObjectEntry("object"), IndexObjectFile)
				if err != nil {
					return nil, err
				}
				defer files[0].Close()
				return io.ReadAll(files[0])
			}
			before, beforeErr := open()
			unblock()
			require.NoError(t, <-deleted)
			require.False(t, fs.ghosts.exist("object"))
			after, afterErr := open()
			t.Logf("Put written=%v; while marked: %q, error %v; after completion: %q, error %v", written, before, beforeErr, after, afterErr)
			require.False(t, written, "an index-object Put published while its object was marked")
			require.Error(t, beforeErr, "the index-file cache can open the publication while marked")
			require.Error(t, afterErr, "the index-file cache can open the earlier bytes after completion")
		})
	}
}

// gatedStorageDelete stops a real Delete after it has marked its object, but
// before the underlying storage removes it. Reads can still use storage.
type gatedStorageDelete struct {
	ObjectStorage
	entered chan struct{}
	release chan struct{}
}

func (s *gatedStorageDelete) Delete(ctx context.Context, keys ...string) error {
	close(s.entered)
	select {
	case <-s.release:
		return s.ObjectStorage.Delete(ctx, keys...)
	case <-ctx.Done():
		return ctx.Err()
	}
}

func holdDeleteInStorage(t *testing.T, fs *S3FS, file string) {
	t.Helper()
	gate := &gatedStorageDelete{ObjectStorage: fs.server.raw, entered: make(chan struct{}), release: make(chan struct{})}
	fs.server.raw = gate
	done := make(chan error, 1)
	go func() { done <- fs.Delete(context.Background(), file) }()
	t.Cleanup(func() {
		close(gate.release)
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("delete cleanup: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("delete cleanup did not finish")
		}
	})
	select {
	case <-gate.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("delete did not reach storage")
	}
	require.True(t, fs.ghosts.exist(file))
}

func TestDeleteMarkedReadPreservesExactRanges(t *testing.T) {
	for _, policy := range []struct {
		name string
		flag Policy
	}{{"exact", ExactRead}, {"column", ColumnPrefetch}} {
		for _, marked := range []bool{false, true} {
			name := policy.name + "/control"
			if marked {
				name = policy.name + "/marked"
			}
			t.Run(name, func(t *testing.T) {
				fs, storage, data := newPrefetchRangeFS(t, 0, 1024)
				if marked {
					holdDeleteInStorage(t, fs, "object")
				}
				v := &IOVector{FilePath: "object", Policy: policy.flag | SkipAllCache,
					Entries: []IOEntry{{Offset: 0, Size: 16}, {Offset: 1008, Size: 16}}}
				defer v.Release()
				require.NoError(t, fs.Read(context.Background(), v))
				require.Equal(t, data[:16], v.Entries[0].Data)
				require.Equal(t, data[1008:], v.Entries[1].Data)
				storage.mu.Lock()
				starts := append([]int64(nil), storage.starts...)
				storage.mu.Unlock()
				require.Equal(t, []int64{0, 1008}, starts, "the policy must not read the gap")
				require.Equal(t, int64(32), storage.bytes.Load(), "the policy must read exactly the requested bytes")
			})
		}
	}
}

func TestDeleteMarkedDecodeDoesNotShare(t *testing.T) {
	for _, sharing := range []bool{false, true} {
		name := "control_without_sharing"
		if sharing {
			name = "sharing_enabled"
		}
		t.Run(name, func(t *testing.T) {
			fs := newMemoryCacheTestS3FS(t)
			putObject(t, fs, "object", []byte("abc"))
			holdDeleteInStorage(t, fs, "object")
			var calls atomic.Int32
			newVector := func() *IOVector {
				v := &IOVector{FilePath: "object", Policy: SkipFullFilePreloads, Entries: []IOEntry{{
					Size: 3, CachedDataSize: 3,
					ToCacheData: CacheDataConstructor{Format: rawCacheFormat, Decode: func(ctx context.Context, r io.Reader, data []byte, allocator CacheDataAllocator) (fscache.Data, error) {
						calls.Add(1)
						return copyToCacheData(ctx, r, data, allocator)
					}},
				}}}
				if sharing {
					v.Entries[0].DecodeSharing = DecodeSharing{Codec: "review-copy"}
				}
				return v
			}
			first, second := newVector(), newVector()
			defer first.Release()
			defer second.Release()
			require.NoError(t, fs.DecodeFromBytes(context.Background(), first, []byte("abc")))
			require.NoError(t, fs.DecodeFromBytes(context.Background(), second, []byte("abc")))
			require.Equal(t, []byte("abc"), second.Entries[0].CachedData.Bytes())
			require.Equal(t, int32(2), calls.Load(), "each decode of a marked object must decode its caller's bytes")
			require.Nil(t, second.Entries[0].decodeLease, "a marked decode must not retain a shared result")
		})
	}
}

func TestDeleteMarkedReadDoesNotEvictMemory(t *testing.T) {
	for _, marked := range []bool{false, true} {
		name := "control"
		if marked {
			name = "marked"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			const size = 4096
			capacity := toml.ByteSize(DefaultCacheDataAllocator().BackingSize(size))
			fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: "s3", Endpoint: "disk", Bucket: t.TempDir()}, CacheConfig{
				MemoryCapacity: &capacity, DiskCapacity: ptrTo[toml.ByteSize](0),
			}, nil, false, false)
			require.NoError(t, err)
			t.Cleanup(func() { fs.Close(ctx) })
			putObject(t, fs, "object", make([]byte, size))
			resident := fs.memCache.AllocateCacheData(ctx, size)
			seed := &IOVector{FilePath: "other", Entries: []IOEntry{{Size: size, CachedData: resident}}}
			require.NoError(t, fs.memCache.Update(ctx, seed, false))
			seed.Release()
			require.True(t, memoryCached(t, fs, "other", 0, size))
			if marked {
				holdDeleteInStorage(t, fs, "object")
			}
			v := &IOVector{FilePath: "object", Policy: SkipAllCache,
				Entries: []IOEntry{{Size: size, ToCacheData: CacheDataConstructor{Format: rawCacheFormat, Decode: copyToCacheData}}}}
			defer v.Release()
			require.NoError(t, fs.Read(ctx, v))
			require.True(t, memoryCached(t, fs, "other", 0, size), "an uncached, no-evict read evicted an unrelated object")
		})
	}
}

func TestDeletePartialCacheHitBeforeCountDoesNotRepopulateAfterDelete(t *testing.T) {
	for _, partialHit := range []bool{false, true} {
		name := "control_caller_cache_miss"
		if partialHit {
			name = "caller_cache_hit_before_delete"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			atMemoryGet, releaseMemoryGet := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(releaseMemoryGet) })
			callbacks := CacheCallbacks{PostGet: []CacheCallbackFunc{func(key fscache.CacheKey, _ fscache.Data) {
				if key.Path == "object" && key.Offset == 3 {
					close(atMemoryGet)
					<-releaseMemoryGet
				}
			}}}
			fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: "s3", Endpoint: "disk", Bucket: t.TempDir()}, CacheConfig{
				MemoryCapacity: ptrTo[toml.ByteSize](1 << 20), DiskCapacity: ptrTo[toml.ByteSize](0), CacheCallbacks: callbacks,
			}, nil, false, false)
			require.NoError(t, err)
			t.Cleanup(func() { fs.Close(ctx) })
			putObject(t, fs, "object", []byte("oldoldold"))
			seed := &IOVector{FilePath: "object", Entries: []IOEntry{{Offset: 3, Size: 3, CachedData: fs.memCache.CopyToCacheData(ctx, []byte("old"))}}}
			require.NoError(t, fs.memCache.Update(ctx, seed, false))
			seed.Release()
			custom := NewMemCache(fscache.ConstCapacity(1<<20), nil, nil, "")
			t.Cleanup(func() { custom.Close(ctx) })
			if partialHit {
				customSeed := &IOVector{FilePath: "object", Entries: []IOEntry{{Size: 3, CachedData: custom.CopyToCacheData(ctx, []byte("old"))}}}
				require.NoError(t, custom.Update(ctx, customSeed, false))
				customSeed.Release()
			}
			v := &IOVector{FilePath: "object", Caches: []IOVectorCache{custom}, Entries: []IOEntry{
				{Offset: 0, Size: 3, ToCacheData: CacheDataConstructor{Format: rawCacheFormat, Decode: copyToCacheData}},
				{Offset: 3, Size: 3, ToCacheData: CacheDataConstructor{Format: rawCacheFormat, Decode: copyToCacheData}},
				{Offset: 6, Size: 3, ToCacheData: CacheDataConstructor{Format: rawCacheFormat, Decode: copyToCacheData}},
			}}
			readDone, finished := make(chan error, 1), make(chan struct{})
			go func() { readDone <- fs.Read(ctx, v); close(finished) }()
			t.Cleanup(func() { unblock(); <-finished; v.Release() })
			select {
			case <-atMemoryGet:
			case <-time.After(5 * time.Second):
				t.Fatal("read did not reach the partial memory hit")
			}
			// Reaching this service's PostGet proves the earlier caller-cache
			// lookup returned before deletion started.
			require.NoError(t, fs.Delete(ctx, "object"))
			t.Logf("mark retained after Delete returned: %v", fs.ghosts.exist("object"))
			putObject(t, fs, "object", []byte("NEWNEWNEW"))
			unblock()
			require.NoError(t, <-readDone)
			require.Eventually(t, func() bool { return !fs.ghosts.exist("object") }, 5*time.Second, time.Millisecond)
			fresh := &IOVector{FilePath: "object", Entries: []IOEntry{{Size: 3, ToCacheData: CacheDataConstructor{Format: rawCacheFormat, Decode: copyToCacheData}}}}
			defer fresh.Release()
			require.NoError(t, fs.Read(ctx, fresh))
			require.Equal(t, []byte("NEW"), fresh.Entries[0].CachedData.Bytes(), "the earlier read repopulated this service's memory cache after delete completion")
		})
	}
}

func TestDeleteCompletionWaitsForReadReturn(t *testing.T) {
	for _, blockFinalizer := range []bool{false, true} {
		name := "control"
		if blockFinalizer {
			name = "blocked_finalizer"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			entered, release := make(chan struct{}), make(chan struct{})
			var releaseOnce sync.Once
			unblock := func() { releaseOnce.Do(func() { close(release) }) }
			callbacks := CacheCallbacks{PostSet: []CacheCallbackFunc{func(fscache.CacheKey, fscache.Data) {
				close(entered)
				<-release
			}}}
			fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: "s3", Endpoint: "disk", Bucket: t.TempDir()}, CacheConfig{
				MemoryCapacity: ptrTo[toml.ByteSize](1 << 20), DiskCapacity: ptrTo[toml.ByteSize](0), CacheCallbacks: callbacks,
			}, nil, false, false)
			require.NoError(t, err)
			t.Cleanup(func() { unblock(); fs.Close(ctx) })
			putObject(t, fs, "object", []byte("abc"))
			v := &IOVector{FilePath: "object", Policy: SkipFullFilePreloads, Entries: []IOEntry{{Size: 3, CachedDataSize: 3,
				ToCacheData: CacheDataConstructor{Format: rawCacheFormat, Decode: copyToCacheData}, DecodeSharing: DecodeSharing{Codec: "review-finalizer"}}}}
			readDone := make(chan error, 1)
			go func() { readDone <- fs.Read(ctx, v) }()
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("read did not reach memory callback")
			}
			require.NoError(t, fs.Delete(ctx, "object"))
			require.True(t, fs.ghosts.exist("object"), "the callback is part of the counted read")
			if blockFinalizer {
				fs.decodedReads.mu.Lock()
			}
			unblock()
			if blockFinalizer {
				// The read must acquire decodedReads.mu in its deferred finalizer. A
				// cleared mark here means completion ran while Read was still blocked.
				deadline := time.Now().Add(5 * time.Second)
				for fs.ghosts.exist("object") && time.Now().Before(deadline) {
					time.Sleep(time.Millisecond)
				}
				completedEarly := !fs.ghosts.exist("object")
				select {
				case <-readDone:
					fs.decodedReads.mu.Unlock()
					t.Fatal("read returned while its finalizer lock was held")
				default:
				}
				fs.decodedReads.mu.Unlock()
				require.NoError(t, <-readDone)
				v.Release()
				require.False(t, completedEarly, "delete completed while the counted read was still in its finalizer")
				return
			}
			require.NoError(t, <-readDone)
			v.Release()
			require.Eventually(t, func() bool { return !fs.ghosts.exist("object") }, 5*time.Second, time.Millisecond)
		})
	}
}

// prefetchValueGate pauses PrefetchObject at its policy lookup, after
// its delete-mark check and before it can register a fill.
type prefetchValueGate struct {
	context.Context
	entered chan struct{}
	release chan struct{}
	first   atomic.Bool
}

func (c *prefetchValueGate) Value(key any) any {
	if c.first.CompareAndSwap(false, true) {
		close(c.entered)
		<-c.release
	}
	return c.Context.Value(key)
}

func TestDeletePrefetchBegunBeforeAddsNoFill(t *testing.T) {
	for _, delayed := range []bool{false, true} {
		name := "control_prefetch_before_delete"
		if delayed {
			name = "prefetch_registers_after_delete"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			fs := newWriteCacheFS(t, 1<<20)
			d := fs.diskCache
			old := bytes.Repeat([]byte("o"), 4096)
			fresh := bytes.Repeat([]byte("n"), 8192)
			putObject(t, fs, "object", old)

			gate := &prefetchValueGate{Context: ctx, entered: make(chan struct{}), release: make(chan struct{})}
			unblock := sync.OnceFunc(func() { close(gate.release) })
			done, finished := make(chan error, 1), make(chan struct{})
			go func() {
				done <- fs.PrefetchObject(gate, ObjectPrefetch{FilePath: "object", Size: int64(len(old))})
				close(finished)
			}()
			t.Cleanup(func() { unblock(); <-finished })
			waitClosed(t, gate.entered, "prefetch after its delete-mark check")
			if !delayed {
				unblock()
				require.NoError(t, <-done)
				waitFillsIdle(t, d)
				flushPublishers(fs)
			}
			require.NoError(t, fs.Delete(ctx, "object"))
			require.False(t, fs.ghosts.exist("object"))
			flushPublishers(fs)
			putObject(t, fs, "object", fresh)
			if delayed {
				unblock()
				require.NoError(t, <-done)
				waitFillsIdle(t, d)
				flushPublishers(fs)
			}
			partial := &IOVector{FilePath: "object", Policy: ExactRead | SkipFullFilePreloads | SkipMemoryCache | SkipDiskCacheReads,
				Entries: []IOEntry{{Size: int64(len(old))}}}
			defer partial.Release()
			require.NoError(t, fs.Read(ctx, partial))
			require.Equal(t, fresh[:len(old)], partial.Entries[0].Data)
			flushPublishers(fs)
			size, known := d.prefetched.size(d.objectKey("object"))
			t.Logf("known size: %d, present: %v", size, known)
			require.False(t, IsWholeObjectCached(fs, "object"), "a pre-delete prefetch restored the old size and made a partial new object appear whole")
		})
	}
}

func TestDeleteCachedWholeTargetRecordsNoSize(t *testing.T) {
	for _, delayed := range []bool{false, true} {
		name := "control_target_returns_before_delete"
		if delayed {
			name = "target_returns_after_delete"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			fs := newWriteCacheFS(t, 1<<20)
			d := fs.diskCache
			old := bytes.Repeat([]byte("o"), 4096)
			fresh := bytes.Repeat([]byte("n"), 8192)
			require.NoError(t, writeInMemory(ctx, fs, "object", old))
			flushPublishers(fs)
			key := d.objectKey("object")
			path := d.pathForIOEntry("object", IOEntry{Size: int64(len(old))})
			size, known := d.prefetched.size(key)
			require.True(t, known)
			require.Equal(t, int64(len(old)), size)
			require.True(t, d.cache.Contains(path))

			// Keep the asynchronous removal behind another job of this object,
			// so its stale physical file remains until the target's Stat.
			removalStarted, removalRelease := make(chan struct{}), make(chan struct{})
			allowRemoval := sync.OnceFunc(func() { close(removalRelease) })
			t.Cleanup(allowRemoval)
			require.True(t, d.pub.queue(key, queuedJob{kind: "held", path: key}, func() error {
				close(removalStarted)
				<-removalRelease
				return nil
			}))
			waitClosed(t, removalStarted, "earlier publisher job")

			// An index whose Get calls back holds the target after its lookup,
			// before it stats the file.
			entered, release := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			var first atomic.Bool
			original := d.cache
			index := lrucache.NewWithPrepareEvict[string, struct{}](d.capacityFunc, nil,
				func(_ context.Context, got string, _ struct{}, _ int64) {
					if got == path && first.CompareAndSwap(false, true) {
						close(entered)
						<-release
					}
				}, nil, nil)
			index.Set(ctx, path, struct{}{}, int64(len(old)))
			d.cache = index
			restore := sync.OnceFunc(func() { d.cache = original })
			t.Cleanup(restore)
			done, finished := make(chan error, 1), make(chan struct{})
			go func() { done <- fs.PrefetchFile(ctx, "object"); close(finished) }()
			t.Cleanup(func() { unblock(); <-finished })
			waitClosed(t, entered, "whole target's cached-file lookup")
			if !delayed {
				unblock()
				require.NoError(t, <-done)
			}
			require.NoError(t, fs.Delete(ctx, "object"))
			require.False(t, fs.ghosts.exist("object"))
			putObject(t, fs, "object", fresh)
			if delayed {
				unblock()
				require.NoError(t, <-done)
			}
			restore()
			allowRemoval()
			flushPublishers(fs)
			partial := &IOVector{FilePath: "object", Policy: ExactRead | SkipFullFilePreloads | SkipMemoryCache | SkipDiskCacheReads,
				Entries: []IOEntry{{Size: int64(len(old))}}}
			defer partial.Release()
			require.NoError(t, fs.Read(ctx, partial))
			require.Equal(t, fresh[:len(old)], partial.Entries[0].Data)
			flushPublishers(fs)
			size, known = d.prefetched.size(key)
			t.Logf("known size: %d, present: %v", size, known)
			require.False(t, IsWholeObjectCached(fs, "object"), "a pre-delete whole target restored the old size and made a partial new object appear whole")
		})
	}
}

// cacheLookupErrGate holds DecodeFromBytes at its second context check, after it has
// observed its object's delete mark.
type cacheLookupErrGate struct {
	context.Context
	calls   atomic.Int32
	entered chan struct{}
	release chan struct{}
}

func (c *cacheLookupErrGate) Err() error {
	if c.calls.Add(1) == 2 {
		close(c.entered)
		<-c.release
	}
	return c.Context.Err()
}

// objectReadCount reports whether the one read under test is still counted.
func objectReadCount(fs *S3FS, key string) int {
	sh := fs.ghosts.shard(key)
	sh.readsMu.Lock()
	defer sh.readsMu.Unlock()
	if reads := sh.reads[key]; reads != nil {
		return reads.reads[0] + reads.reads[1]
	}
	return 0
}

func TestDeleteMarkedDecodeReadsNoCache(t *testing.T) {
	for _, complete := range []bool{false, true} {
		name := "control_mark_remains"
		if complete {
			name = "mark_clears_before_cache_lookup"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			fs := newMemoryCacheTestS3FS(t)
			putObject(t, fs, "object", []byte("abc"))

			// Hold a real read that is already counted when Delete switches epochs.
			priorStarted, priorRelease := make(chan struct{}), make(chan struct{})
			leave := sync.OnceFunc(func() { close(priorRelease) })
			prior := &IOVector{FilePath: "object", Entries: []IOEntry{{Size: 3,
				ToCacheData: CacheDataConstructor{Format: rawCacheFormat, Decode: func(ctx context.Context, r io.Reader, data []byte, a CacheDataAllocator) (fscache.Data, error) {
					close(priorStarted)
					<-priorRelease
					return copyToCacheData(ctx, r, data, a)
				}},
			}}}
			priorDone, priorFinished := make(chan error, 1), make(chan struct{})
			go func() { priorDone <- fs.Read(ctx, prior); close(priorFinished) }()
			t.Cleanup(func() { leave(); <-priorFinished; prior.Release() })
			waitClosed(t, priorStarted, "pre-delete counted read")
			require.NoError(t, fs.Delete(ctx, "object"))
			require.True(t, fs.ghosts.exist("object"))

			gate := &cacheLookupErrGate{Context: ctx, entered: make(chan struct{}), release: make(chan struct{})}
			unblock := sync.OnceFunc(func() { close(gate.release) })
			var conversions atomic.Int32
			v := &IOVector{FilePath: "object", Entries: []IOEntry{{Size: 3,
				ToCacheData: CacheDataConstructor{Format: rawCacheFormat, Decode: func(ctx context.Context, r io.Reader, data []byte, allocator CacheDataAllocator) (fscache.Data, error) {
					conversions.Add(1)
					return copyToCacheData(ctx, r, data, allocator)
				}},
			}}}
			done, finished := make(chan error, 1), make(chan struct{})
			go func() {
				done <- fs.DecodeFromBytes(gate, v, []byte("abc"))
				close(finished)
			}()
			t.Cleanup(func() { unblock(); <-finished; v.Release() })
			waitClosed(t, gate.entered, "marked decode")

			if complete {
				leave()
				require.NoError(t, <-priorDone)
				require.Eventually(t, func() bool { return !fs.ghosts.exist("object") }, 5*time.Second, time.Millisecond)
				// Recreate the same immutable bytes and cache them through Read.
				putObject(t, fs, "object", []byte("abc"))
				warm := &IOVector{FilePath: "object", Entries: []IOEntry{{Size: 3, ToCacheData: CacheDataConstructor{Format: rawCacheFormat, Decode: copyToCacheData}}}}
				require.NoError(t, fs.Read(ctx, warm))
				warm.Release()
			} else {
				// Earlier counted reads may populate memory while the mark is held.
				seed := &IOVector{FilePath: "object", Entries: []IOEntry{{Size: 3, CachedData: fs.memCache.CopyToCacheData(ctx, []byte("abc"))}}}
				require.NoError(t, fs.memCache.Update(ctx, seed, false))
				seed.Release()
			}
			require.True(t, memoryCached(t, fs, "object", 0, 3))
			unblock()
			select {
			case err := <-done:
				require.NoError(t, err)
			case <-time.After(5 * time.Second):
				t.Fatal("decode did not finish")
			}
			require.Equal(t, []byte("abc"), v.Entries[0].CachedData.Bytes())
			require.Equal(t, int32(1), conversions.Load(), "a decode that saw the mark must decode its supplied bytes")
			require.False(t, v.Entries[0].WasFromCache())
		})
	}
}

type heldReleaseData struct {
	fscache.DataOwnership
	reservation    fscache.DataCacheReservation
	updateEntered  chan struct{}
	updateRelease  chan struct{}
	releaseEntered chan struct{}
	releaseBlocked chan struct{}
}

func (d *heldReleaseData) Capacity() int64 {
	if d.updateEntered != nil {
		close(d.updateEntered)
		<-d.updateRelease
	}
	return d.DataOwnership.Capacity()
}

func (d *heldReleaseData) CacheReservationBytes() int64 {
	return d.reservation.CacheReservationBytes()
}

func (d *heldReleaseData) ClaimCacheReservation() int64 {
	return d.reservation.ClaimCacheReservation()
}

func (d *heldReleaseData) Release() {
	close(d.releaseEntered)
	<-d.releaseBlocked
	d.DataOwnership.Release()
}

func TestDeleteDecodeErrorCleanupHoldsCompletion(t *testing.T) {
	for _, blockCleanup := range []bool{false, true} {
		name := "control_cleanup_finishes"
		if blockCleanup {
			name = "cleanup_still_running"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			fs := newMemoryCacheTestS3FS(t)
			putObject(t, fs, "object", []byte("abc"))
			updateEntered, updateBlocked := make(chan struct{}), make(chan struct{})
			allowSet := sync.OnceFunc(func() { close(updateBlocked) })
			releaseEntered, releaseBlocked := make(chan struct{}), make(chan struct{})
			allowCleanup := sync.OnceFunc(func() { close(releaseBlocked) })
			v := &IOVector{FilePath: "object", Entries: []IOEntry{{Size: 3,
				ToCacheData: CacheDataConstructor{Format: rawCacheFormat, Decode: func(ctx context.Context, _ io.Reader, data []byte, a CacheDataAllocator) (fscache.Data, error) {
					allocated := a.AllocateCacheData(ctx, len(data))
					owned := allocated.(fscache.DataOwnership)
					copy(owned.Bytes(), data)
					// The decode holds here while the delete arrives and the read is
					// canceled; the canceled decode then releases its result.
					close(updateEntered)
					<-updateBlocked
					return &heldReleaseData{DataOwnership: owned, reservation: allocated.(fscache.DataCacheReservation),
						releaseEntered: releaseEntered, releaseBlocked: releaseBlocked}, nil
				}},
			}}}
			done, finished := make(chan error, 1), make(chan struct{})
			go func() { done <- fs.DecodeFromBytes(ctx, v, []byte("abc")); close(finished) }()
			t.Cleanup(func() { allowSet(); allowCleanup(); <-finished })
			waitClosed(t, updateEntered, "decode")
			require.NoError(t, fs.Delete(context.Background(), "object"))
			require.True(t, fs.ghosts.exist("object"), "the blocked decode is part of the read")
			cancel()
			allowSet()
			waitClosed(t, releaseEntered, "error cleanup")
			if blockCleanup {
				select {
				case <-finished:
					t.Fatal("read returned while result release was blocked")
				default:
				}
				count := objectReadCount(fs, "object")
				if count == 0 {
					// Confirm the prematurely released count actually lets completion run.
					require.Eventually(t, func() bool { return !fs.ghosts.exist("object") }, 5*time.Second, time.Millisecond)
				}
				require.Equal(t, 1, count, "DecodeFromBytes must stay counted through error cleanup")
				require.True(t, fs.ghosts.exist("object"))
			}
			allowCleanup()
			require.ErrorIs(t, <-done, context.Canceled)
			require.Eventually(t, func() bool { return !fs.ghosts.exist("object") }, 5*time.Second, time.Millisecond)
		})
	}
}

type heldCloseStreamStorage struct {
	ObjectStorage
	secondEntered chan struct{}
	secondRelease chan struct{}
	closeEntered  chan struct{}
	closeRelease  chan struct{}
}

func (s *heldCloseStreamStorage) Read(ctx context.Context, key string, min, max *int64) (io.ReadCloser, error) {
	if *min == 1 {
		close(s.secondEntered)
		<-s.secondRelease
		return nil, errors.New("injected second stream failure")
	}
	r, err := s.ObjectStorage.Read(ctx, key, min, max)
	if err != nil {
		return nil, err
	}
	return &heldCloseStreamBody{ReadCloser: r, entered: s.closeEntered, release: s.closeRelease}, nil
}

type heldCloseStreamBody struct {
	io.ReadCloser
	entered chan struct{}
	release chan struct{}
}

func (r *heldCloseStreamBody) Close() error {
	close(r.entered)
	<-r.release
	return r.ReadCloser.Close()
}

func TestDeleteReadErrorCleanupHoldsCompletion(t *testing.T) {
	for _, blockCleanup := range []bool{false, true} {
		name := "control_stream_closes"
		if blockCleanup {
			name = "stream_close_still_running"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			fs := newMemoryCacheTestS3FS(t)
			putObject(t, fs, "object", []byte("abc"))
			streams := &heldCloseStreamStorage{ObjectStorage: fs.streams, secondEntered: make(chan struct{}),
				secondRelease: make(chan struct{}), closeEntered: make(chan struct{}), closeRelease: make(chan struct{})}
			fs.streams = streams
			allowSecond := sync.OnceFunc(func() { close(streams.secondRelease) })
			allowClose := sync.OnceFunc(func() { close(streams.closeRelease) })
			var first, second io.ReadCloser
			v := &IOVector{FilePath: "object", Policy: SkipAllCache, Entries: []IOEntry{
				{Offset: 0, Size: 1, ReadCloserForRead: &first},
				{Offset: 1, Size: 1, ReadCloserForRead: &second},
			}}
			done, finished := make(chan error, 1), make(chan struct{})
			go func() { done <- fs.Read(ctx, v); close(finished) }()
			t.Cleanup(func() { allowSecond(); allowClose(); <-finished; v.Release() })
			waitClosed(t, streams.secondEntered, "second stream open")
			require.NoError(t, fs.Delete(ctx, "object"))
			require.True(t, fs.ghosts.exist("object"))
			allowSecond()
			waitClosed(t, streams.closeEntered, "first stream cleanup")
			if blockCleanup {
				select {
				case <-finished:
					t.Fatal("read returned while stream close was blocked")
				default:
				}
				count := objectReadCount(fs, "object")
				if count == 0 {
					require.Eventually(t, func() bool { return !fs.ghosts.exist("object") }, 5*time.Second, time.Millisecond)
				}
				require.Equal(t, 1, count, "Read must stay counted through stream cleanup")
				require.True(t, fs.ghosts.exist("object"))
			}
			allowClose()
			require.ErrorContains(t, <-done, "injected second stream failure")
			require.Eventually(t, func() bool { return !fs.ghosts.exist("object") }, 5*time.Second, time.Millisecond)
		})
	}
}

func TestDeleteMarkedDecodeAllocatesOutsideCache(t *testing.T) {
	for _, policy := range []struct {
		name string
		bits Policy
	}{{"skip_memory", SkipMemoryCache}} {
		for _, marked := range []bool{false, true} {
			name := policy.name + "/control_unmarked"
			if marked {
				name = policy.name + "/marked"
			}
			t.Run(name, func(t *testing.T) {
				ctx := context.Background()
				const size = 4096
				capacity := toml.ByteSize(DefaultCacheDataAllocator().BackingSize(size))
				fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: "s3", Endpoint: "disk", Bucket: t.TempDir()}, CacheConfig{
					MemoryCapacity: &capacity, DiskCapacity: ptrTo[toml.ByteSize](0),
				}, nil, false, false)
				require.NoError(t, err)
				t.Cleanup(func() { fs.Close(ctx) })
				putObject(t, fs, "object", make([]byte, size))
				seed := &IOVector{FilePath: "other", Entries: []IOEntry{{Size: size, CachedData: fs.memCache.AllocateCacheData(ctx, size)}}}
				require.NoError(t, fs.memCache.Update(ctx, seed, false))
				seed.Release()
				require.True(t, memoryCached(t, fs, "other", 0, size))
				if marked {
					holdDeleteInStorage(t, fs, "object")
				}
				v := &IOVector{FilePath: "object", Policy: policy.bits, Entries: []IOEntry{{Size: size, ToCacheData: CacheDataConstructor{Format: rawCacheFormat, Decode: copyToCacheData}}}}
				defer v.Release()
				require.NoError(t, fs.DecodeFromBytes(ctx, v, make([]byte, size)))
				require.True(t, memoryCached(t, fs, "other", 0, size), "byte decode evicted an unrelated object despite its memory policy")
			})
		}
	}
}

// A PrefetchFile held after its check for a delete records no size once the delete
// returns. The control lets the prefetch end before the delete.
func TestDeletePrefetchFileBegunBeforeRecordsNoSize(t *testing.T) {
	for _, delayed := range []bool{false, true} {
		name := "control_prefetch_finishes_before_delete"
		if delayed {
			name = "prefetch_resumes_after_delete"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			fs := newWriteCacheFS(t, 1<<20)
			old := bytes.Repeat([]byte("o"), 4096)
			putObject(t, fs, "object", old)

			gate := &prefetchValueGate{Context: ctx, entered: make(chan struct{}), release: make(chan struct{})}
			unblock := sync.OnceFunc(func() { close(gate.release) })
			done := make(chan error, 1)
			finished := make(chan struct{})
			go func() {
				defer close(finished)
				done <- fs.PrefetchFile(gate, "object")
			}()
			t.Cleanup(func() { unblock(); <-finished })
			waitClosed(t, gate.entered, "PrefetchFile after its mark check")
			if !delayed {
				unblock()
				require.NoError(t, <-done)
				flushPublishers(fs)
				_, known := fs.diskCache.prefetched.size(fs.diskCache.objectKey("object"))
				require.True(t, known, "control must have cached the object size")
			}
			require.NoError(t, fs.Delete(ctx, "object"))
			require.False(t, fs.ghosts.exist("object"))
			putObject(t, fs, "object", old)
			if delayed {
				unblock()
				require.NoError(t, <-done)
				flushPublishers(fs)
			}
			size, known := fs.diskCache.prefetched.size(fs.diskCache.objectKey("object"))
			require.False(t, known, "pre-delete prefetch recorded object size %d after delete returned", size)
		})
	}
}

// IsWholeObjectCached reports a miss while the object is being deleted. The control asks
// after the delete returns.
func TestDeleteWholeObjectHintMissesWhileDeleting(t *testing.T) {
	for _, during := range []bool{false, true} {
		name := "control_delete_finishes_before_hint"
		if during {
			name = "hint_while_delete_is_marked"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			fs := newWriteCacheFS(t, 1<<20)
			require.NoError(t, writeInMemory(ctx, fs, "object", bytes.Repeat([]byte("o"), 4096)))
			flushPublishers(fs)
			require.True(t, IsWholeObjectCached(fs, "object"))

			gate := &gatedStorageDelete{ObjectStorage: fs.server.raw, entered: make(chan struct{}), release: make(chan struct{})}
			fs.server.raw = gate
			unblock := sync.OnceFunc(func() { close(gate.release) })
			done := make(chan error, 1)
			finished := make(chan struct{})
			go func() { defer close(finished); done <- fs.Delete(ctx, "object") }()
			t.Cleanup(func() { unblock(); <-finished })
			waitClosed(t, gate.entered, "marked delete at storage")
			require.True(t, fs.ghosts.exist("object"))
			if !during {
				unblock()
				require.NoError(t, <-done)
			}
			hit := IsWholeObjectCached(fs, "object")
			unblock()
			if during {
				require.NoError(t, <-done)
			}
			require.False(t, hit, "whole-object hint reported cached while delete was marked")
		})
	}
}

// A whole fill a delete stopped does not count as caching the object while it ends, so the
// object written again is prefetched. The control lets the fill end before the check.
func TestDeleteStoppedWholeFillDoesNotCountAsCaching(t *testing.T) {
	for _, stopped := range []bool{false, true} {
		t.Run(map[bool]string{false: "control_fill_ended", true: "stopped_fill_running"}[stopped], func(t *testing.T) {
			ctx := context.Background()
			fs := newWriteCacheFS(t, 1<<20)
			d := fs.diskCache
			old := bytes.Repeat([]byte("o"), 4096)
			putObject(t, fs, "object", old)
			b := &blockingStorage{ObjectStorage: fs.server.raw, started: make(chan struct{}), release: make(chan struct{})}
			unblock := sync.OnceFunc(func() { close(b.release) })
			t.Cleanup(unblock)
			fs.server.raw, fs.streams = b, b
			require.NoError(t, fs.PrefetchObject(ctx, ObjectPrefetch{FilePath: "object", Size: int64(len(old))}))
			waitClosed(t, b.started, "whole download")
			require.Eventually(t, func() bool { return d.wholeFill(d.objectKey("object"), false) != nil }, 5*time.Second, time.Millisecond)
			require.NoError(t, fs.Delete(ctx, "object"))
			putObject(t, fs, "object", bytes.Repeat([]byte("n"), 8192))
			if !stopped {
				unblock()
				require.Eventually(t, func() bool { return !d.fillsUnderWay("object") }, 5*time.Second, time.Millisecond)
			}
			require.Nil(t, d.wholeFill(d.objectKey("object"), false), "a fill a delete stopped still counts as caching the object")
			require.False(t, fs.haveObject(ObjectPrefetch{FilePath: "object", Size: 8192}))
		})
	}
}

// A prefetch whose fence a delete tripped changes no fill: it does not merge into the
// running fill of the object. The control, with no fence, merges into it.
func TestDeleteTrippedPrefetchChangesNoFill(t *testing.T) {
	for _, tripped := range []bool{false, true} {
		t.Run(map[bool]string{false: "control_no_fence", true: "fence_tripped"}[tripped], func(t *testing.T) {
			ctx := context.Background()
			fs := newWriteCacheFS(t, 1<<20)
			d := fs.diskCache
			putObject(t, fs, "object", bytes.Repeat([]byte("o"), 4096))
			started, release := make(chan *cacheFill, 1), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			t.Cleanup(unblock)
			f := &d.prefetchObjects
			f.mu.Lock()
			run := f.runWhole
			f.runWhole = func(ctx context.Context, q *cacheFill) {
				started <- q
				<-release
				run(ctx, q)
			}
			f.mu.Unlock()
			req := ObjectPrefetch{FilePath: "object", Size: 4096}
			require.NoError(t, fs.PrefetchObject(ctx, req))
			var fill *cacheFill
			select {
			case fill = <-started:
			case <-time.After(5 * time.Second):
				t.Fatal("prefetch did not start")
			}
			var fc *fence
			if tripped {
				fc = new(fence)
				fc.tripped.Store(true)
			}
			d.addFills(req, false, fs.source("object"), fc)
			f.mu.Lock()
			kept := fill.kept
			f.mu.Unlock()
			require.Equal(t, !tripped, kept)
		})
	}
}

// A range fill that learns the object's size records it while it is registered, so a
// delete after the fill leaves the registry finds no size recorded later. The control lets
// the fill end before the delete.
func TestDeleteRangeFillLeavingRegistryRecordsNoSize(t *testing.T) {
	for _, delayed := range []bool{false, true} {
		name := "control_fill_finishes_before_delete"
		if delayed {
			name = "delete_before_fill_records_size"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			fs, _, _ := newPrefetchRangeFS(t, 4096, 10000)
			d := fs.diskCache
			d.memoryPrefetchMax = 4096
			gate := &eofGateStorage{ObjectStorage: fs.server.raw, from: 4096, atEOF: make(chan struct{}), release: make(chan struct{})}
			fs.server.raw = gate
			releaseEOF := sync.OnceFunc(func() { close(gate.release) })
			t.Cleanup(releaseEOF)
			require.NoError(t, fs.PrefetchObject(ctx, ObjectPrefetch{FilePath: "object", Size: 10000,
				Ranges: []PrefetchRange{{Offset: 4096, Size: 8192}}}))
			waitClosed(t, gate.atEOF, "range fill at EOF")
			f := &d.prefetchObjects
			key := d.objectKey("object")
			f.mu.Lock()
			fills := append([]*cacheFill(nil), f.m[key]...)
			f.mu.Unlock()
			require.Len(t, fills, 1)
			p := fills[0]
			p.mu.Lock()
			unlock := sync.OnceFunc(p.mu.Unlock)
			t.Cleanup(unlock)
			releaseEOF()
			require.Eventually(t, func() bool {
				f.mu.Lock()
				defer f.mu.Unlock()
				return len(f.m[key]) == 0
			}, 10*time.Second, time.Millisecond, "fill must unregister before the delete")
			if !delayed {
				unlock()
				waitClosed(t, p.endedCh, "fill end")
				size, ok := d.prefetched.size(key)
				require.True(t, ok)
				require.Equal(t, int64(10000), size)
			}
			require.NoError(t, fs.Delete(ctx, "object"))
			_, ok := d.prefetched.size(key)
			require.False(t, ok, "delete should forget the size")
			fresh := bytes.Repeat([]byte("n"), 20000)
			putObject(t, fs, "object", fresh)
			if delayed {
				unlock()
				waitClosed(t, p.endedCh, "fill end after delete")
			}
			// A newly cached prefix must not make the longer object look whole.
			v := &IOVector{FilePath: "object", Policy: ExactRead | SkipFullFilePreloads | SkipMemoryCache | SkipDiskCacheReads,
				Entries: []IOEntry{{Size: 10000}}}
			defer v.Release()
			require.NoError(t, fs.Read(ctx, v))
			require.Equal(t, fresh[:10000], v.Entries[0].Data)
			flushPublishers(fs)
			size, known := d.prefetched.size(key)
			t.Logf("size after old fill: %d, known: %v", size, known)
			require.False(t, known, "pre-delete fill restored the deleted object's size")
			require.False(t, IsWholeObjectCached(fs, "object"), "a prefix of the new object appears whole")
		})
	}
}

// The index-file cache's direct Open and HoldCached miss the entry of an object being
// deleted. The control opens after the delete returns.
func TestDeleteDirectIndexAccessMissesWhileDeleting(t *testing.T) {
	for _, overlap := range []bool{false, true} {
		name := "control_delete_completes_before_open"
		if overlap {
			name = "open_while_marked"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			fs, _, old := newIndexObjectFS(t, true)
			cache := fs.indexFileCache
			name := IndexObjectEntry("object")
			written, err := cache.Put(ctx, name, indexCacheEntry(old))
			require.NoError(t, err)
			require.True(t, written)
			gate := &gatedStorageDelete{ObjectStorage: fs.server.raw, entered: make(chan struct{}), release: make(chan struct{})}
			fs.server.raw = gate
			unblock := sync.OnceFunc(func() { close(gate.release) })
			done, finished := make(chan error, 1), make(chan struct{})
			go func() { defer close(finished); done <- fs.Delete(ctx, "object") }()
			t.Cleanup(func() { unblock(); <-finished })
			waitClosed(t, gate.entered, "storage delete")
			require.True(t, fs.ghosts.exist("object"))
			if !overlap {
				unblock()
				require.NoError(t, <-done)
			}
			hold := cache.HoldCached(name)
			files, openErr := cache.Open(ctx, name, IndexObjectFile)
			closeFiles(files)
			if hold != nil {
				hold.Release()
			}
			if overlap {
				unblock()
				require.NoError(t, <-done)
			}
			if openErr == nil {
				t.Error("direct index open must miss while its object is marked")
			}
			if hold != nil {
				t.Error("direct index hold must miss while its object is marked")
			}
		})
	}
}

func TestDeleteSharedIndexCacheMissesForEachService(t *testing.T) {
	ctx := context.Background()
	newService := func(t *testing.T, indexPath, bucket string) (*S3FS, func()) {
		config := indexCacheConfig(t, 8<<20, 1<<20)
		config.IndexFileDiskPath = &indexPath
		config.MemoryCapacity = ptrTo[toml.ByteSize](0)
		fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: defines.SharedFileServiceName, Endpoint: "disk", Bucket: bucket}, config, nil, false, false)
		require.NoError(t, err)
		closeFS := sync.OnceFunc(func() { fs.Close(ctx) })
		t.Cleanup(closeFS)
		waitClosed(t, fs.indexFileCache.disk.load.done, "index cache load")
		return fs, closeFS
	}
	hit := func(c *IndexFileCache, name string) bool {
		hold := c.HoldCached(name)
		if hold != nil {
			hold.Release()
		}
		files, err := c.Open(ctx, name, IndexObjectFile)
		closeFiles(files)
		return hold != nil && err == nil
	}
	readByIndex := func(t *testing.T, fs *S3FS) string {
		v := &IOVector{FilePath: "object", Policy: IndexFileObject | SkipMemoryCache, Entries: []IOEntry{{Size: 3}}}
		require.NoError(t, fs.Read(ctx, v))
		defer v.Release()
		return string(v.Entries[0].Data)
	}
	for _, scenario := range []string{"control_no_delete", "delete_by_first", "delete_by_second", "close_deleting_service", "close_all_and_reopen"} {
		t.Run(scenario, func(t *testing.T) {
			indexPath, bucket := filepath.Join(t.TempDir(), "index"), t.TempDir()
			first, closeFirst := newService(t, indexPath, bucket)
			second, closeSecond := newService(t, indexPath, bucket)
			cache := first.indexFileCache
			require.Same(t, cache, second.indexFileCache)
			putObject(t, first, "object", []byte("new"))
			for _, name := range []string{"object", "other"} {
				written, err := cache.Put(ctx, IndexObjectEntry(name), indexCacheEntry([]byte("old")))
				require.NoError(t, err)
				require.True(t, written)
			}
			if scenario == "control_no_delete" {
				require.True(t, hit(cache, "obj/object"))
				require.Equal(t, "old", readByIndex(t, second))
				return
			}
			deleter, other := first, second
			if scenario == "delete_by_second" {
				deleter, other = second, first
			}
			gate := &gatedStorageDelete{ObjectStorage: deleter.server.raw, entered: make(chan struct{}), release: make(chan struct{})}
			deleter.server.raw = gate
			unblock := sync.OnceFunc(func() { close(gate.release) })
			done, finished := make(chan error, 1), make(chan struct{})
			go func() { defer close(finished); done <- deleter.Delete(ctx, "object") }()
			t.Cleanup(func() { unblock(); <-finished })
			waitClosed(t, gate.entered, "storage delete")
			switch scenario {
			case "close_deleting_service":
				closeFirst()
			case "close_all_and_reopen":
				closeFirst()
				closeSecond()
				third, _ := newService(t, indexPath, bucket)
				cache, other = third.indexFileCache, third
			}
			for _, name := range []string{"obj/object", "./obj/object", "obj/../obj/object"} {
				if hit(cache, name) {
					t.Errorf("%s must miss while a service sharing the cache deletes its object", name)
				}
			}
			require.True(t, hit(cache, "obj/other"), "control: an entry no service deletes is served")
			if got := readByIndex(t, other); got != "new" {
				t.Errorf("a read through a service sharing the cache returned %q during the delete", got)
			}
			unblock()
			require.NoError(t, <-done)
			require.False(t, hit(cache, "obj/object"))
		})
	}
}

// Two services of one process with the same disk path share the disk cache's directory,
// each through its own disk cache: a file one deletes or evicts is a miss for the other,
// read and cached again; a file only one indexes outlives the other's delete until a
// service caches that name again.
func TestSharedDiskCacheDirectory(t *testing.T) {
	ctx := context.Background()
	const size = 64 << 10
	newPair := func(t *testing.T, capacity int64) (*S3FS, *S3FS) {
		diskPath, bucket := filepath.Join(t.TempDir(), "disk-cache"), t.TempDir()
		newService := func() *S3FS {
			c, zero := toml.ByteSize(capacity), toml.ByteSize(0)
			fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: defines.SharedFileServiceName, Endpoint: "disk", Bucket: bucket},
				CacheConfig{DiskPath: &diskPath, DiskCapacity: &c, MemoryCapacity: &zero}, nil, false, false)
			require.NoError(t, err)
			t.Cleanup(func() { fs.Close(ctx) })
			waitClosed(t, fs.diskCache.load.done, "disk cache load")
			return fs
		}
		return newService(), newService()
	}
	read := func(t *testing.T, fs *S3FS, name string) string {
		v := &IOVector{FilePath: name, Policy: SkipMemoryCache, Entries: []IOEntry{{Size: size}}}
		require.NoError(t, fs.Read(ctx, v))
		defer v.Release()
		return string(v.Entries[0].Data[:1])
	}
	settle := func(fss ...*S3FS) {
		for _, fs := range fss {
			waitFillsIdle(t, fs.diskCache)
			fs.diskCache.pub.flush(ctx)
		}
	}
	t.Run("delete_by_either", func(t *testing.T) {
		for _, byFirst := range []bool{true, false} {
			a, b := newPair(t, 64<<20)
			putObject(t, a, "obj", bytes.Repeat([]byte("1"), size))
			require.Equal(t, "1", read(t, a, "obj"))
			require.Equal(t, "1", read(t, b, "obj"))
			settle(a, b)
			deleter := a
			if !byFirst {
				deleter = b
			}
			require.NoError(t, deleter.Delete(ctx, "obj"))
			settle(a, b)
			putObject(t, a, "obj", bytes.Repeat([]byte("2"), size))
			require.Equal(t, "2", read(t, a, "obj"), "deleted by the first: %v", byFirst)
			require.Equal(t, "2", read(t, b, "obj"), "deleted by the first: %v", byFirst)
		}
	})
	t.Run("evict_by_other", func(t *testing.T) {
		a, b := newPair(t, 4*size)
		for i := range 12 {
			putObject(t, a, fmt.Sprintf("o%d", i), bytes.Repeat([]byte{byte('a' + i)}, size))
		}
		for i := range 3 {
			require.Equal(t, string(rune('a'+i)), read(t, b, fmt.Sprintf("o%d", i)))
		}
		settle(b)
		for i := 3; i < 12; i++ {
			require.Equal(t, string(rune('a'+i)), read(t, a, fmt.Sprintf("o%d", i)))
		}
		settle(a)
		for i := range 3 {
			require.Equal(t, string(rune('a'+i)), read(t, b, fmt.Sprintf("o%d", i)))
		}
	})
	t.Run("file_only_the_other_indexes", func(t *testing.T) {
		a, b := newPair(t, 64<<20)
		putObject(t, a, "obj", bytes.Repeat([]byte("1"), size))
		require.Equal(t, "1", read(t, a, "obj"))
		settle(a)
		require.NoError(t, b.Delete(ctx, "obj"))
		settle(b)
		putObject(t, a, "obj", bytes.Repeat([]byte("2"), size))
		require.Equal(t, "2", read(t, a, "obj"), "shared retirement prevents the other service serving stale bytes")
		require.Equal(t, "2", read(t, b, "obj"), "the deleter reads the new bytes")
		settle(b)
		require.Equal(t, "2", read(t, a, "obj"), "the deleter's fill replaces the file of that name")
	})
	t.Run("files_kept_open_only_when_alone", func(t *testing.T) {
		a, b := newPair(t, 64<<20)
		putObject(t, a, "obj", bytes.Repeat([]byte("1"), size))
		kept := func() int {
			a.diskCache.files.mu.Lock()
			defer a.diskCache.files.mu.Unlock()
			return len(a.diskCache.files.m)
		}
		require.Equal(t, "1", read(t, a, "obj"))
		settle(a)
		for range 3 {
			require.Equal(t, "1", read(t, a, "obj"))
		}
		require.Zero(t, kept(), "no file is kept open while another disk cache uses the directory")
		b.Close(ctx)
		for range 3 {
			require.Equal(t, "1", read(t, a, "obj"))
		}
		require.Equal(t, 1, kept(), "control: alone again, the file is kept open")
	})
}

// A cache closed while it loads leaves no file its loader evicted: the loader's removals
// are queued before its publisher is sealed. Control: the cache closes after its load.
func TestCloseDuringLoadRemovesEvictedFiles(t *testing.T) {
	ctx := context.Background()
	const size = 16 << 10
	shard := diskCacheShard("seed")
	var names []string
	for i := 0; len(names) < 4; i++ {
		if name := fmt.Sprintf("object-%d", i); diskCacheShard(name) == shard {
			names = append(names, name)
		}
	}
	put := func(t *testing.T, d *DiskCache, name string, c byte) {
		require.NoError(t, d.Update(ctx, &IOVector{FilePath: name,
			Entries: []IOEntry{{Size: size, Data: bytes.Repeat([]byte{c}, size)}}}, false))
		d.pub.flush(ctx)
	}
	onDisk := func(t *testing.T, dir string) (n int64) {
		require.NoError(t, filepath.WalkDir(dir, func(path string, e fs.DirEntry, err error) error {
			if err == nil && !e.IsDir() && strings.HasSuffix(e.Name(), cacheFileSuffix) {
				info, err := e.Info()
				require.NoError(t, err)
				n += info.Size()
			}
			return err
		}))
		return n
	}
	for _, duringLoad := range []bool{false, true} {
		t.Run(fmt.Sprintf("during_load_%v", duringLoad), func(t *testing.T) {
			dir := t.TempDir()
			a, err := newDiskCache(ctx, dir, fscache.ConstCapacity(size), nil, false, nil, "", "", diskCacheOptions{})
			require.NoError(t, err)
			t.Cleanup(func() { a.Close(ctx) })
			put(t, a, names[0], 'a')
			for round := 1; round < len(names); round++ {
				var started, gated atomic.Bool
				entered, resume := make(chan struct{}, 64), make(chan struct{})
				release := sync.OnceFunc(func() { close(resume) })
				capacity := func() int64 {
					if started.Swap(true) && duringLoad && !gated.Load() {
						entered <- struct{}{}
						<-resume
					}
					return size
				}
				b, err := newDiskCache(ctx, dir, capacity, nil, true, nil, "", "", diskCacheOptions{})
				require.NoError(t, err)
				t.Cleanup(func() { release(); b.Close(ctx) })
				if duringLoad {
					waitClosed(t, entered, "loader at the capacity gate")
					gated.Store(true)
				} else {
					waitClosed(t, b.load.done, "cache load")
				}
				put(t, b, names[round], 'b')
				closed := make(chan struct{})
				go func() { b.Close(ctx); close(closed) }()
				if duringLoad {
					time.Sleep(20 * time.Millisecond)
					release()
				}
				waitClosed(t, closed, "cache close")
			}
			require.LessOrEqual(t, onDisk(t, dir), int64(size), "one live cache and no work pending: its capacity bounds the directory")
		})
	}
}

// openGateContext stops openFilePool.open after its os.Open, before it keeps the file or
// notes the path missing, at its second event-logger lookup.
type openGateContext struct {
	context.Context
	lookups atomic.Int32
	opened  chan struct{}
	resume  chan struct{}
}

func (c *openGateContext) Value(key any) any {
	if key == EventLoggerKey && c.lookups.Add(1) == 2 {
		close(c.opened)
		<-c.resume
	}
	return c.Context.Value(key)
}

// An open of a disk cache's file that spans a whole period of another disk cache of the
// process using the directory keeps no file and notes no path missing: the other one may
// have changed the file meanwhile. Control: the other one still uses the directory.
func TestOpenSpanningSharedDirectoryPeriod(t *testing.T) {
	ctx := context.Background()
	newCache := func(t *testing.T, dir string) *DiskCache {
		d, err := newDiskCache(ctx, dir, fscache.ConstCapacity(16<<20), nil, false, nil, "", "", diskCacheOptions{openFilesMax: 8})
		require.NoError(t, err)
		t.Cleanup(func() { d.Close(ctx) })
		return d
	}
	put := func(t *testing.T, d *DiskCache, data string) {
		require.NoError(t, d.Update(ctx, &IOVector{FilePath: "object",
			Entries: []IOEntry{{Size: int64(len(data)), Data: []byte(data)}}}, false))
		d.pub.flush(ctx)
	}
	for _, found := range []bool{true, false} {
		for _, peerLeaves := range []bool{false, true} {
			t.Run(fmt.Sprintf("file_found_%v/peer_leaves_%v", found, peerLeaves), func(t *testing.T) {
				dir := t.TempDir()
				a := newCache(t, dir)
				put(t, a, "old")
				if !found {
					remover := newCache(t, dir)
					require.NoError(t, remover.DeletePaths(ctx, []string{"object"}))
					remover.pub.flush(ctx)
					remover.Close(ctx)
				}
				path := a.pathForIOEntry("object", IOEntry{Size: 3})
				gate := &openGateContext{Context: ctx, opened: make(chan struct{}), resume: make(chan struct{})}
				resume := sync.OnceFunc(func() { close(gate.resume) })
				t.Cleanup(resume)
				done := make(chan openedDiskCacheFile, 1)
				go func() { f, _ := a.files.open(gate, path); done <- f }()
				waitClosed(t, gate.opened, "open after os.Open")
				peer := newCache(t, dir)
				if found {
					require.NoError(t, peer.DeletePaths(ctx, []string{"object"}))
					peer.pub.flush(ctx)
				}
				put(t, peer, "new")
				if peerLeaves {
					peer.Close(ctx)
				}
				resume()
				if f := <-done; f.file != nil {
					a.files.close(f)
				}
				_, ok := readTestEntry(t, ctx, a, "object", 3)
				require.False(t, ok, "shared retirement remains blocked until exclusive cleanup")
				// Exercise the descriptor-pool contract independently of admission.
				opened, ok := a.files.open(ctx, path)
				require.True(t, ok, "an open after the peer rewrite finds its new file")
				defer a.files.close(opened)
				got := make([]byte, 3)
				_, err := io.ReadFull(opened.file, got)
				require.NoError(t, err)
				require.Equal(t, "new", string(got))
			})
		}
	}
}

func TestDeleteByPeerKeepsItsFillsOutOfSharedIndexCache(t *testing.T) {
	ctx := context.Background()
	newService := func(t *testing.T, indexPath, bucket string) *S3FS {
		config := indexCacheConfig(t, 8<<20, 1<<20)
		config.IndexFileDiskPath = &indexPath
		config.MemoryCapacity = ptrTo[toml.ByteSize](0)
		fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: defines.SharedFileServiceName, Endpoint: "disk", Bucket: bucket}, config, nil, false, false)
		require.NoError(t, err)
		t.Cleanup(func() { fs.Close(ctx) })
		waitClosed(t, fs.indexFileCache.disk.load.done, "index cache load")
		return fs
	}
	read := func(fs *S3FS) (string, error) {
		v := &IOVector{FilePath: "object", Policy: IndexFileObject | SkipMemoryCache, Entries: []IOEntry{{Size: 3}}}
		if err := fs.Read(ctx, v); err != nil {
			return "", err
		}
		defer v.Release()
		return string(v.Entries[0].Data), nil
	}
	for _, scenario := range []string{"fill_by_deleter", "fill_by_peer"} {
		t.Run(scenario, func(t *testing.T) {
			indexPath, bucket := filepath.Join(t.TempDir(), "index"), t.TempDir()
			deleter := newService(t, indexPath, bucket)
			peer := newService(t, indexPath, bucket)
			putObject(t, deleter, "object", []byte("old"))
			filler := deleter
			if scenario == "fill_by_peer" {
				filler = peer
			}
			g := &gatedStorage{ObjectStorage: filler.server.raw, gateAt: 3, release: make(chan struct{})}
			filler.server.raw = g
			var wg sync.WaitGroup
			wg.Add(2)
			go func() { defer wg.Done(); _, _ = read(filler) }()
			require.Eventually(t, func() bool { return g.opens.Load() == 1 }, 5*time.Second, time.Millisecond)
			require.NoError(t, deleter.Delete(ctx, "object"))
			go func() { defer wg.Done(); _, _ = read(filler) }()
			close(g.release)
			wg.Wait()
			deleter.indexFileCache.disk.pub.flush(ctx)
			for i, fs := range []*S3FS{deleter, peer} {
				if got, err := read(fs); !moerr.IsMoErrCode(err, moerr.ErrFileNotFound) {
					t.Errorf("service %d: deleted object read %q, %v after the delete", i, got, err)
				}
			}
		})
	}
}
