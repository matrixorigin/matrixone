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
	"errors"
	"io"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/stretchr/testify/require"
)

// downloading starts a whole-object fill of "obj" whose source is a pipe the test writes.
func downloading(t *testing.T, rangeLatency time.Duration) (*DiskCache, *io.PipeWriter, chan error) {
	ctx := context.Background()
	cache, err := NewDiskCache(ctx, t.TempDir(), fscache.ConstCapacity(1<<20), nil, false, nil, "")
	require.NoError(t, err)
	if rangeLatency > 0 {
		cache.downloads.rangeCost = rangeReadCostModel{latency: rangeLatency.Seconds(), bytesPerS: 1 << 40}
	}
	t.Cleanup(func() { cache.Close(ctx) })
	pr, pw := io.Pipe()
	filled := make(chan error, 1)
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		filled <- cache.SetFile(ctx, "obj", func(context.Context) (io.ReadCloser, error) { return pr, nil })
	}()
	t.Cleanup(func() {
		_ = pw.Close()
		select {
		case <-finished:
		case <-time.After(diskCacheLifecycleTestTimeout):
			t.Error("download did not stop during cleanup")
		}
	})
	require.Eventually(t, func() bool { return cache.download(cache.pathForFile("obj")) != nil },
		diskCacheLifecycleTestTimeout, time.Millisecond)
	return cache, pw, filled
}

func readRange(ctx context.Context, cache *DiskCache, offset, size int64) chan *IOVector {
	done := make(chan *IOVector, 1)
	go func() {
		vec := &IOVector{FilePath: "obj", Entries: []IOEntry{{Offset: offset, Size: size}}}
		_ = cache.Read(ctx, vec)
		done <- vec
	}()
	return done
}

func waitVector(t *testing.T, done chan *IOVector) *IOVector {
	select {
	case vec := <-done:
		return vec
	case <-time.After(diskCacheLifecycleTestTimeout):
		t.Fatal("read did not return")
		return nil
	}
}

func TestDownloadingCleanupWaitsForFill(t *testing.T) {
	// Keep the process-wide allocator outside the virtual-time bubble.
	_ = DefaultCacheDataAllocator()
	synctest.Test(t, func(t *testing.T) {
		publishing := make(chan struct{})
		release := make(chan struct{})
		cleanupStarted := make(chan struct{})
		cleanupFinished := make(chan struct{})
		checked := make(chan struct{})
		signalStarted := sync.OnceFunc(func() { close(cleanupStarted) })
		var filled <-chan error
		// This runs after the fixture's cleanup and keeps the test alive until
		// the observer has checked whether cleanup finished too early.
		t.Cleanup(func() {
			close(cleanupFinished)
			signalStarted()
			<-checked
			if filled != nil {
				select {
				case err := <-filled:
					require.NoError(t, err)
				default:
					t.Error("download did not finish during cleanup")
				}
			}
		})
		go func() {
			defer close(checked)
			<-cleanupStarted
			synctest.Wait()
			select {
			case <-cleanupFinished:
				t.Error("cleanup returned while the download was still publishing")
			default:
			}
			close(release)
		}()
		cache, pw, result := downloading(t, 0)
		filled = result
		cache.beforeFilePublication = func() {
			close(publishing)
			<-release
		}
		// Registered after the fixture, so the observer sees cleanup start first.
		t.Cleanup(signalStarted)
		require.NoError(t, pw.Close())
		select {
		case <-publishing:
		case err := <-filled:
			filled = nil
			t.Fatalf("download exited before publication: %v", err)
		}
	})
}

// A read of an object being downloaded returns its bytes once they are written, without
// waiting for the rest of the object.
func TestDiskCacheReadWaitsForDownloadedBytes(t *testing.T) {
	cache, pw, filled := downloading(t, time.Hour)
	_, err := pw.Write([]byte("hello"))
	require.NoError(t, err)

	vec := waitVector(t, readRange(context.Background(), cache, 1, 3))
	require.True(t, vec.Entries[0].done, "bytes already written")
	require.Equal(t, []byte("ell"), vec.Entries[0].Data)

	later := readRange(context.Background(), cache, 6, 5)
	select {
	case <-later:
		t.Fatal("read returned before its bytes were written")
	case <-time.After(20 * time.Millisecond):
	}
	_, err = pw.Write([]byte(" world"))
	require.NoError(t, err)
	vec = waitVector(t, later)
	require.True(t, vec.Entries[0].done)
	require.Equal(t, []byte("world"), vec.Entries[0].Data)

	_, err = pw.Write([]byte("!"))
	require.NoError(t, err)
	require.NoError(t, pw.Close())
	require.NoError(t, <-filled)
	require.Nil(t, cache.download(cache.pathForFile("obj")), "a finished download is forgotten")
}

func TestDiskCacheReadAtMostUsesOnlyAvailableDownload(t *testing.T) {
	cache, pw, filled := downloading(t, time.Hour)
	_, err := pw.Write([]byte("hello"))
	require.NoError(t, err)
	download := cache.download(cache.pathForFile("obj"))
	require.Eventually(t, func() bool { written, _ := download.estimate(5); return written == 5 },
		diskCacheLifecycleTestTimeout, time.Millisecond)

	var reader io.ReadCloser
	v := &IOVector{FilePath: "obj", Entries: []IOEntry{ReadAtMostEntry(1, 3, &reader)}}
	require.NoError(t, cache.Read(t.Context(), v))
	require.True(t, v.Entries[0].done)
	got, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.Equal(t, "ell", string(got))
	require.NoError(t, reader.Close())
	v.Release()

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	v = &IOVector{FilePath: "obj", Entries: []IOEntry{ReadAtMostEntry(0, 1<<40, &reader)}}
	defer v.Release()
	require.NoError(t, cache.Read(ctx, v))
	require.Nil(t, ctx.Err(), "must not wait for a maximum-sized range")
	require.False(t, v.Entries[0].done)
	require.True(t, v.downloadDeclined)
	require.NoError(t, pw.Close())
	require.NoError(t, <-filled)
}

// A read whose bytes the download never writes is not served from it.
func TestDiskCacheReadFallsBackWhenDownloadFails(t *testing.T) {
	cache, pw, filled := downloading(t, time.Hour)
	_, err := pw.Write([]byte("hello"))
	require.NoError(t, err)

	pending := readRange(context.Background(), cache, 6, 5)
	require.NoError(t, pw.CloseWithError(errors.New("source failed")))
	vec := waitVector(t, pending)
	require.False(t, vec.Entries[0].done)
	require.Error(t, <-filled)
}

// A read waiting for a download stops when its context is done.
func TestDiskCacheReadOfDownloadStopsOnCancel(t *testing.T) {
	cache, _, _ := downloading(t, time.Hour)
	ctx, cancel := context.WithCancel(context.Background())
	pending := readRange(ctx, cache, 6, 5)
	cancel()
	require.False(t, waitVector(t, pending).Entries[0].done)
}

// A download that ends with the object shorter than a read leaves the read unserved.
func TestDiskCacheReadBeyondDownloadedObject(t *testing.T) {
	cache, pw, filled := downloading(t, time.Hour)
	pending := readRange(context.Background(), cache, 2, 10)
	_, err := pw.Write([]byte("hello"))
	require.NoError(t, err)
	require.NoError(t, pw.Close())
	require.False(t, waitVector(t, pending).Entries[0].done)
	require.NoError(t, <-filled)
}

// A reader holding the download's file reads the written bytes after the file is
// published, and after a failed download's file is removed.
func TestObjectDownloadReadableAfterPublishOrRemoval(t *testing.T) {
	for _, fail := range []bool{false, true} {
		cache, pw, filled := downloading(t, 0)
		download := cache.download(cache.pathForFile("obj"))
		_, err := pw.Write([]byte("hello"))
		require.NoError(t, err)
		require.Eventually(t, func() bool { written, _ := download.estimate(5); return written == 5 },
			diskCacheLifecycleTestTimeout, time.Millisecond)
		f, ok := download.acquire()
		require.True(t, ok)
		if fail {
			require.NoError(t, pw.CloseWithError(errors.New("source failed")))
			require.Error(t, <-filled)
		} else {
			require.NoError(t, pw.Close())
			require.NoError(t, <-filled)
		}
		b := make([]byte, 5)
		_, err = f.ReadAt(b, 0)
		require.NoError(t, err, "failed %v", fail)
		require.Equal(t, []byte("hello"), b)
		download.release()
		_, ok = download.acquire()
		require.False(t, ok, "the file is closed once the last reader is done")
	}
}

// A read whose bytes the download writes later than a range read fetches them goes to a
// range read at once, and a read of bytes already written still reads the download.
func TestDiskCacheReadDeclinesDownloadFarBehind(t *testing.T) {
	cache, pw, filled := downloading(t, time.Nanosecond)
	_, err := pw.Write([]byte("hello"))
	require.NoError(t, err)
	download := cache.download(cache.pathForFile("obj"))
	require.Eventually(t, func() bool { written, _ := download.estimate(5); return written == 5 },
		diskCacheLifecycleTestTimeout, time.Millisecond)

	vec := &IOVector{FilePath: "obj", Entries: []IOEntry{{Offset: 1, Size: 3}, {Offset: 100 << 20, Size: 3}}}
	require.NoError(t, cache.Read(context.Background(), vec))
	require.True(t, vec.Entries[0].done, "bytes already written")
	require.Equal(t, []byte("ell"), vec.Entries[0].Data)
	require.False(t, vec.Entries[1].done)
	require.True(t, vec.downloadDeclined)

	require.NoError(t, pw.Close())
	require.NoError(t, <-filled)
}

func TestDiskDownloadMaxExtraWaitConfig(t *testing.T) {
	config := func(extra *toml.Duration) CacheConfig {
		path := t.TempDir()
		capacity := toml.ByteSize(1 << 20)
		return CacheConfig{DiskPath: &path, DiskCapacity: &capacity, DiskDownloadMaxExtraWait: extra}
	}
	for _, extra := range []*toml.Duration{nil, {Duration: 7 * time.Millisecond}} {
		cfg := config(extra)
		fs := &S3FS{name: "test"}
		require.NoError(t, fs.initCaches(t.Context(), cfg))
		t.Cleanup(func() { fs.diskCache.Close(context.Background()) })
		want := DefaultDiskDownloadMaxExtraWait
		if extra != nil {
			want = extra.Duration
		}
		require.Equal(t, want, fs.diskCache.downloadMaxExtraWait)
	}
}

// A read whose bytes are most of what the download still writes before them waits for
// the download even without a margin, instead of fetching those bytes again.
func TestDiskCacheReadWaitsWhenItWouldDuplicateTheDownload(t *testing.T) {
	cache, pw, filled := downloading(t, time.Nanosecond)
	cache.downloads.rate.mu.Lock()
	cache.downloads.rate.bytesPerS = 1
	cache.downloads.rate.mu.Unlock()
	cache.downloadMaxExtraWait = 0
	_, err := pw.Write([]byte("hello"))
	require.NoError(t, err)
	download := cache.download(cache.pathForFile("obj"))
	require.Eventually(t, func() bool { written, _ := download.estimate(5); return written == 5 },
		diskCacheLifecycleTestTimeout, time.Millisecond)

	pending := readRange(context.Background(), cache, 5, 20)
	select {
	case <-pending:
		t.Fatal("a read most of the download's next bytes did not wait for them")
	case <-time.After(20 * time.Millisecond):
	}
	_, err = pw.Write([]byte("0123456789abcdefghij"))
	require.NoError(t, err)
	vec := waitVector(t, pending)
	require.True(t, vec.Entries[0].done)
	require.Equal(t, []byte("0123456789abcdefghij"), vec.Entries[0].Data)
	require.False(t, vec.downloadDeclined)
	require.NoError(t, pw.Close())
	require.NoError(t, <-filled)
}
