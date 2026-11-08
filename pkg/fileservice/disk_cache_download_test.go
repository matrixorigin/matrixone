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
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/stretchr/testify/require"
)

// downloading starts a whole-object fill of "obj" whose source is a pipe the test writes.
func downloading(t *testing.T) (*DiskCache, *io.PipeWriter, chan error) {
	ctx := context.Background()
	cache, err := NewDiskCache(ctx, t.TempDir(), fscache.ConstCapacity(1<<20), nil, false, nil, "")
	require.NoError(t, err)
	t.Cleanup(func() { cache.Close(ctx) })
	pr, pw := io.Pipe()
	t.Cleanup(func() { _ = pw.Close() })
	filled := make(chan error, 1)
	go func() {
		filled <- cache.SetFile(ctx, "obj", func(context.Context) (io.ReadCloser, error) { return pr, nil })
	}()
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

// rangeReadsCost makes every range read take latency for the test.
func rangeReadsCost(t *testing.T, latency time.Duration) {
	latency0, bytesPerS0 := rangeReadCosts.latency, rangeReadCosts.bytesPerS
	t.Cleanup(func() { rangeReadCosts.latency, rangeReadCosts.bytesPerS = latency0, bytesPerS0 })
	rangeReadCosts.latency, rangeReadCosts.bytesPerS = latency.Seconds(), 1<<40
}

// A read of an object being downloaded returns its bytes once they are written, without
// waiting for the rest of the object.
func TestDiskCacheReadWaitsForDownloadedBytes(t *testing.T) {
	rangeReadsCost(t, time.Hour)
	cache, pw, filled := downloading(t)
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

// A read whose bytes the download never writes is not served from it.
func TestDiskCacheReadFallsBackWhenDownloadFails(t *testing.T) {
	rangeReadsCost(t, time.Hour)
	cache, pw, filled := downloading(t)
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
	rangeReadsCost(t, time.Hour)
	cache, _, _ := downloading(t)
	ctx, cancel := context.WithCancel(context.Background())
	pending := readRange(ctx, cache, 6, 5)
	cancel()
	require.False(t, waitVector(t, pending).Entries[0].done)
}

// A download that ends with the object shorter than a read leaves the read unserved.
func TestDiskCacheReadBeyondDownloadedObject(t *testing.T) {
	rangeReadsCost(t, time.Hour)
	cache, pw, filled := downloading(t)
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
		cache, pw, filled := downloading(t)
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
	rangeReadsCost(t, time.Nanosecond)
	cache, pw, filled := downloading(t)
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
	rangeReadsCost(t, time.Nanosecond)
	rate0 := downloadRates.rate()
	downloadRates.mu.Lock()
	downloadRates.bytesPerS = 1
	downloadRates.mu.Unlock()
	t.Cleanup(func() { downloadRates.mu.Lock(); downloadRates.bytesPerS = rate0; downloadRates.mu.Unlock() })
	cache, pw, filled := downloading(t)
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
