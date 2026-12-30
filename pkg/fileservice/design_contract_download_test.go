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
	"testing/synctest"
	"time"

	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/stretchr/testify/require"
)

// Black-box checks of docs/design/20261106-fileservice-cache-ownership.md, "An object
// being downloaded is fetched once", through S3FS.Read with an object storage whose
// whole-object downloads stall after gateAt bytes until released.

type gatedStorage struct {
	ObjectStorage
	gateAt     int64
	release    chan struct{}
	opens      atomic.Int64
	ranges     atomic.Int64
	rangeBytes atomic.Int64
	readers    sync.WaitGroup
}

func (s *gatedStorage) Read(ctx context.Context, key string, min, max *int64) (io.ReadCloser, error) {
	r, err := s.ObjectStorage.Read(ctx, key, min, max)
	if err != nil {
		return nil, err
	}
	s.opens.Add(1)
	if min != nil && *min > 0 {
		s.ranges.Add(1)
		if max != nil {
			s.rangeBytes.Add(*max - *min)
		}
		return r, nil
	}
	return &gatedReader{r: r, gateAt: s.gateAt, release: s.release, done: ctx.Done(), ctx: ctx}, nil
}

type gatedReader struct {
	r       io.ReadCloser
	gateAt  int64
	read    int64
	release chan struct{}
	done    <-chan struct{}
	ctx     context.Context
}

// Read stops at gateAt until release, or until the request's context ends, as an HTTP
// response body does.
func (g *gatedReader) Read(p []byte) (int, error) {
	if g.read >= g.gateAt {
		select {
		case <-g.release:
		case <-g.done:
			return 0, g.ctx.Err()
		}
	} else if rest := g.gateAt - g.read; int64(len(p)) > rest {
		p = p[:rest]
	}
	n, err := g.r.Read(p)
	g.read += int64(n)
	return n, err
}

func (g *gatedReader) Close() error { return g.r.Close() }

func newDownloadContractFS(t *testing.T) (*S3FS, *gatedStorage, []byte) {
	ctx := context.Background()
	fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: "s3", Endpoint: "disk", Bucket: t.TempDir()}, CacheConfig{
		DiskPath: ptrTo(t.TempDir()), DiskCapacity: ptrTo[toml.ByteSize](64 << 20),
		MemoryCapacity: ptrTo[toml.ByteSize](0),
	}, nil, false, false)
	require.NoError(t, err)
	data := make([]byte, 8<<20)
	for i := range data {
		data[i] = byte(i*7 + i/1021)
	}
	require.NoError(t, fs.Write(ctx, IOVector{FilePath: "object", Entries: []IOEntry{{Size: int64(len(data)), Data: data}}, Policy: SkipDiskCache | SkipMemoryCache}))
	storage := &gatedStorage{ObjectStorage: fs.server.raw, gateAt: 1 << 20, release: make(chan struct{})}
	fs.server.raw = storage
	t.Cleanup(func() {
		select {
		case <-storage.release:
		default:
			close(storage.release)
		}
		storage.readers.Wait()
		fs.Close(ctx)
	})
	return fs, storage, data
}

type downloadContractRead struct {
	data []byte
	err  error
}

func (s *gatedStorage) readAsync(fs *S3FS, offset, size int64) <-chan downloadContractRead {
	done := make(chan downloadContractRead, 1)
	s.readers.Add(1)
	go func() {
		defer s.readers.Done()
		vec := IOVector{FilePath: "object", Entries: []IOEntry{{Offset: offset, Size: size}}}
		err := fs.Read(context.Background(), &vec)
		result := downloadContractRead{err: err}
		if err == nil {
			// Give the test a copy and release the read buffer even if the
			// test has already timed out and will never receive the result.
			result.data = bytes.Clone(vec.Entries[0].Data)
			vec.Release()
		} else {
			vec.ReleaseReadResultOnError()
		}
		done <- result
	}()
	return done
}

func requireReturns(t *testing.T, done <-chan downloadContractRead) []byte {
	t.Helper()
	select {
	case result := <-done:
		require.NoError(t, result.err)
		return result.data
	case <-time.After(diskCacheLifecycleTestTimeout):
		t.Fatal("read did not return")
		return nil
	}
}

// The read that starts a download returns once its own bytes are written, other reads of
// written bytes take them from the download, a read of bytes not yet written waits for
// them without reading its range, and the object is fetched from storage once.
func TestDesignDownloadFetchedOnce(t *testing.T) {
	for _, gateAt := range []int64{1 << 20, 128 << 10} {
		fs, storage, data := newDownloadContractFS(t)
		storage.gateAt = gateAt

		leader := requireReturns(t, storage.readAsync(fs, 1024, 4))
		require.Equal(t, data[1024:1028], leader, "the first reader returned before the download finished")
		diskPath := fs.diskCache.objectKey("object")
		require.NotNil(t, fs.diskCache.download(diskPath), "the download continues in the background")

		written := requireReturns(t, storage.readAsync(fs, 4096, 13))
		require.Equal(t, data[4096:4109], written)
		ranges := storage.ranges.Load()

		done := storage.readAsync(fs, 6<<20, 17)
		select {
		case result := <-done:
			t.Fatalf("a read of bytes not yet written returned before they were: %v", result.err)
		case <-time.After(50 * time.Millisecond):
		}
		require.Equal(t, ranges, storage.ranges.Load(), "the read fetched no range")
		close(storage.release)
		pending := requireReturns(t, done)
		require.Equal(t, data[6<<20:6<<20+17], pending)

		fs.FlushCache(context.Background())
		require.Equal(t, int64(1), storage.opens.Load(), "the object was fetched from storage once")
		require.FileExists(t, fs.diskCache.wholePath("object", int64(len(data))))
	}
}

// A foreground read can use a published prefix of a live download. If the
// download makes no further progress, fetch only the missing ranges.
func TestStalledWholeDownloadRangeFallback(t *testing.T) {
	fs, storage, data := newDownloadContractFS(t)
	require.Equal(t, data[1024:1028], requireReturns(t, storage.readAsync(fs, 1024, 4)))
	require.NotNil(t, fs.diskCache.download(fs.diskCache.objectKey("object")))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	v := &IOVector{FilePath: "object", Entries: []IOEntry{
		{Offset: 6 << 20, Size: 17},
		{Offset: 4096, Size: 13},
		{Offset: 6<<20 + 17, Size: 4},
	}}
	defer v.Release()
	require.NoError(t, fs.Read(ctx, v))
	for _, e := range v.Entries {
		require.Equal(t, data[e.Offset:e.Offset+e.Size], e.Data)
	}
	require.Same(t, fs.diskCache, v.Entries[1].fromCache)
	require.Equal(t, int64(1), storage.ranges.Load())
	require.Equal(t, int64(2), storage.opens.Load())
	require.Equal(t, int64(21), storage.rangeBytes.Load())
	require.False(t, v.downloadTimedOut)
	close(storage.release)
	fs.FlushCache(t.Context())
	require.FileExists(t, fs.diskCache.wholePath("object", int64(len(data))))
}

// Exact reads split sparse ranges into separate storage groups. Neither
// group should join the stalled download again.
func TestStalledWholeDownloadSparseFallback(t *testing.T) {
	fs, storage, data := newDownloadContractFS(t)
	require.Equal(t, data[1024:1028], requireReturns(t, storage.readAsync(fs, 1024, 4)))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	v := &IOVector{FilePath: "object", Policy: ExactRead, Entries: []IOEntry{
		{Offset: 2 << 20, Size: 12},
		{Offset: 6 << 20, Size: 17},
	}}
	defer v.Release()
	require.NoError(t, fs.Read(ctx, v))
	for _, e := range v.Entries {
		require.Equal(t, data[e.Offset:e.Offset+e.Size], e.Data)
	}
	require.Equal(t, int64(2), storage.ranges.Load())
	require.Equal(t, int64(29), storage.rangeBytes.Load())
}

// A prefetch can stop before even its first byte. The foreground read
// should still get its own range, leaving the prefetch free to finish.
func TestStalledWholeDownloadPrefetchFallback(t *testing.T) {
	fs, storage, data := newPrefetchRangeFS(t, 0, 300<<10)
	download, release := stalledWholeDownload(t, fs)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	v := &IOVector{FilePath: "object", Entries: []IOEntry{{Offset: 4096, Size: 4096}}}
	defer v.Release()
	require.NoError(t, fs.Read(ctx, v))
	require.Equal(t, data[4096:8192], v.Entries[0].Data)
	require.EqualValues(t, 1, storage.reads.Load())
	require.EqualValues(t, 4096, storage.bytes.Load())
	require.Same(t, download, fs.diskCache.download(fs.diskCache.objectKey("object")))
	release()
}

// The first reader owns the download handle. A timeout must release that
// handle and leave the admitted background fill free to publish.
func TestWholeDownloadLeaderFallback(t *testing.T) {
	fs, storage, data := newDownloadContractFS(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	v := &IOVector{FilePath: "object", Entries: []IOEntry{
		{Offset: 4096, Size: 13},
		{Offset: 6 << 20, Size: 17},
	}}
	defer v.Release()
	require.NoError(t, fs.Read(ctx, v))
	for _, e := range v.Entries {
		require.Equal(t, data[e.Offset:e.Offset+e.Size], e.Data)
	}
	require.EqualValues(t, 1, storage.ranges.Load())
	require.EqualValues(t, 17, storage.rangeBytes.Load())
	o := fs.diskCache.download(fs.diskCache.objectKey("object"))
	require.NotNil(t, o)
	checkDownloadReadersReleased(t, o)
	close(storage.release)
	fs.FlushCache(t.Context())
	require.FileExists(t, fs.diskCache.wholePath("object", int64(len(data))))
	probeWaitIdle(t, fs)
}

// Model an ordinary range read that missed the disk cache before the
// whole-object fill became visible. Its first join is inside readFills.
func TestWholeDownloadLateJoinFallback(t *testing.T) {
	fs, storage, data := newDownloadContractFS(t)
	v := &IOVector{FilePath: "object", Policy: SkipFullFilePreloads | ExactRead, Entries: []IOEntry{
		{Offset: 2 << 20, Size: 12},
		{Offset: 6 << 20, Size: 17},
	}}
	defer v.Release()
	require.NoError(t, fs.diskCache.Read(t.Context(), v))
	require.Equal(t, data[1024:1028], requireReturns(t, storage.readAsync(fs, 1024, 4)))
	p := fs.diskCache.wholeFill(fs.diskCache.objectKey("object"), false)
	require.NotNil(t, p)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.NoError(t, fs.readStorage(ctx, v, true, true, false))
	for _, e := range v.Entries {
		require.Equal(t, data[e.Offset:e.Offset+e.Size], e.Data)
	}
	require.EqualValues(t, 2, storage.ranges.Load())
	require.EqualValues(t, 29, storage.rangeBytes.Load())
	checkDownloadReadersReleased(t, p.joinableDownload())
	p.mu.Lock()
	holds := p.holds
	p.mu.Unlock()
	require.Zero(t, holds)
	close(storage.release)
	fs.FlushCache(t.Context())
	require.FileExists(t, fs.diskCache.wholePath("object", int64(len(data))))
}

func checkDownloadReadersReleased(t *testing.T, o *objectDownload) {
	t.Helper()
	require.NotNil(t, o)
	o.mu.Lock()
	waiters, readers := len(o.waiters), o.readers
	o.mu.Unlock()
	o.idle.mu.Lock()
	idle := o.idle.waiting
	o.idle.mu.Unlock()
	require.Zero(t, waiters)
	require.Zero(t, readers)
	require.Zero(t, idle)
}

func TestWholeDownloadLeaderNoRoom(t *testing.T) {
	for _, tc := range []struct {
		name   string
		offset int64
		ranges int64
	}{
		{"missing", 6 << 20, 1},
		{"already captured", 4096, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, storage, data := newDownloadContractFS(t)
			for fs.server.takeFill(0) {
				defer fs.server.endFill()
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			v := &IOVector{FilePath: "object", Entries: []IOEntry{{Offset: tc.offset, Size: 17}}}
			defer v.Release()
			require.NoError(t, fs.Read(ctx, v))
			require.Equal(t, data[tc.offset:tc.offset+17], v.Entries[0].Data)
			require.Equal(t, tc.ranges, storage.ranges.Load())
			// No one releases the gate. Only stopping the owned worker can
			// unregister the download and return its request room.
			require.Eventually(t, func() bool {
				running, _ := fs.server.counts()
				return running[foregroundRequest] == 0 && !fs.diskCache.fillsUnderWay("object")
			}, 5*time.Second, time.Millisecond)
			require.Equal(t, fs.server.backgroundMax, fillsRunning(fs.server))
		})
	}
}

// Without a background slot the initiating read owns the download until
// it finishes or stalls. Keep writing past the original byte deadline.
func TestWholeDownloadLeaderNoRoomProgress(t *testing.T) {
	for _, tc := range []struct {
		name   string
		offset int64
		stall  bool
	}{
		{"already captured", 4096, false},
		{"missing", 6 << 20, false},
		{"progress then stall", 6 << 20, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fs, storage, data := newDownloadContractFS(t)
				for fs.server.takeFill(0) {
					defer fs.server.endFill()
				}
				latency := time.Duration(rangeReadCosts.get().latency * float64(time.Second))
				budget := max(time.Second, latency+200*time.Millisecond)
				done := storage.readAsync(fs, tc.offset, 17)
				// Advance by less than one idle budget per buffer, but more
				// than two in total. Drain each write before the next tick.
				tick := time.NewTicker(budget * 3 / 5)
				defer tick.Stop()
				for range 4 {
					<-tick.C
					synctest.Wait()
					select {
					case result := <-done:
						t.Fatalf("read returned while the download was progressing: %v", result.err)
					case storage.release <- struct{}{}:
					}
				}
				want := data[tc.offset : tc.offset+17]
				if tc.stall {
					synctest.Wait()
					last := time.Now()
					require.Equal(t, want, requireReturns(t, done))
					require.Equal(t, budget, time.Since(last))
					require.EqualValues(t, 17, storage.rangeBytes.Load())
					synctest.Wait()
					require.False(t, fs.diskCache.fillsUnderWay("object"))
					return
				}
				close(storage.release)
				require.Equal(t, want, requireReturns(t, done))
				fs.FlushCache(t.Context())
				require.FileExists(t, fs.diskCache.wholePath("object", int64(len(data))))
				require.Equal(t, want, requireReturns(t, storage.readAsync(fs, tc.offset, 17)))
				require.EqualValues(t, 1, storage.opens.Load())
				require.Equal(t, fs.server.backgroundMax, fillsRunning(fs.server))
			})
		})
	}
}

func TestWholeDownloadLeaderReadToEnd(t *testing.T) {
	fs, storage, data := newDownloadContractFS(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	offset := int64(len(data) - 37)
	v := &IOVector{FilePath: "object", Entries: []IOEntry{{Offset: offset, Size: -1}}}
	defer v.Release()
	require.NoError(t, fs.Read(ctx, v))
	require.Equal(t, data[offset:], v.Entries[0].Data)
	require.EqualValues(t, 37, v.Entries[0].Size)
	require.EqualValues(t, 1, storage.ranges.Load())
	require.Nil(t, v.downloadWait)
	require.False(t, v.downloadTimedOut)
	close(storage.release)
	probeWaitIdle(t, fs)
}
