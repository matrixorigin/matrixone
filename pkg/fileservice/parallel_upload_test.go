// Copyright 2025 Matrix Origin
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
	"errors"
	"io"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNormalizeParallelOption(t *testing.T) {
	cases := []struct {
		name         string
		opt          *ParallelMultipartOption
		expectSize   int64
		expectConc   int
		expectExpire bool
	}{
		{
			name:       "default values",
			opt:        nil,
			expectSize: defaultParallelMultipartPartSize,
			expectConc: runtime.NumCPU(),
		},
		{
			name: "clamp below min",
			opt: &ParallelMultipartOption{
				PartSize: minMultipartPartSize - 1,
			},
			expectSize: minMultipartPartSize,
			expectConc: runtime.NumCPU(),
		},
		{
			name: "clamp above max",
			opt: &ParallelMultipartOption{
				PartSize: maxMultipartPartSize + 1,
			},
			expectSize: maxMultipartPartSize,
			expectConc: runtime.NumCPU(),
		},
		{
			name: "custom values",
			opt: &ParallelMultipartOption{
				PartSize:    16 << 20,
				Concurrency: 3,
			},
			expectSize: 16 << 20,
			expectConc: 3,
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			res := normalizeParallelOption(c.opt)
			if res.PartSize != c.expectSize {
				t.Fatalf("part size mismatch, got %d expect %d", res.PartSize, c.expectSize)
			}
			if res.Concurrency != c.expectConc {
				t.Fatalf("concurrency mismatch, got %d expect %d", res.Concurrency, c.expectConc)
			}
		})
	}
}

// partStorage is object storage that records the writes of an object in parts, and
// counts in outside the requests made without the room of a server.
type partStorage struct {
	ObjectStorage
	exists  bool
	outside atomic.Int64

	mu      sync.Mutex
	puts    map[string][]byte
	creates []*time.Time
	parts   map[int32][]byte
	done    []byte
	cur     atomic.Int64
	most    atomic.Int64
}

func newPartStorage() *partStorage {
	return &partStorage{puts: map[string][]byte{}, parts: map[int32][]byte{}}
}

func (p *partStorage) Exists(context.Context, string) (bool, error) { return p.exists, nil }

// served counts a request made under ctx without the room of a server.
func (p *partStorage) served(ctx context.Context) {
	r, _ := ctx.Value(requestKey{}).(*requestRoom)
	if r == nil {
		p.outside.Add(1)
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.held {
		p.outside.Add(1)
	}
}

func (p *partStorage) Write(ctx context.Context, key string, r io.Reader, _ *int64, _ *time.Time) error {
	p.served(ctx)
	data, err := io.ReadAll(r)
	p.mu.Lock()
	defer p.mu.Unlock()
	p.puts[key] = data
	return err
}

func (p *partStorage) createMultipart(ctx context.Context, _ string, expire *time.Time) (string, error) {
	p.served(ctx)
	p.mu.Lock()
	defer p.mu.Unlock()
	p.creates = append(p.creates, expire)
	return "upload", nil
}

func (p *partStorage) uploadPart(ctx context.Context, _, _ string, num int32, body io.ReaderAt, size int64) (string, error) {
	p.served(ctx)
	data, err := io.ReadAll(io.NewSectionReader(body, 0, size))
	if err != nil {
		return "", err
	}
	n := p.cur.Add(1)
	defer p.cur.Add(-1)
	for most := p.most.Load(); n > most && !p.most.CompareAndSwap(most, n); most = p.most.Load() {
	}
	time.Sleep(10 * time.Millisecond)
	p.mu.Lock()
	defer p.mu.Unlock()
	p.parts[num] = data
	return "etag", nil
}

func (p *partStorage) completeMultipart(ctx context.Context, _, _ string, parts []multipartPart) error {
	p.served(ctx)
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, part := range parts {
		p.done = append(p.done, p.parts[part.num]...)
	}
	return nil
}

func (p *partStorage) abortMultipart(context.Context, string, string) error { return nil }

// newPartFS returns an S3FS on storage whose server has room free for room requests,
// the rest held until the test ends.
func newPartFS(t *testing.T, storage ObjectStorage, mode ParallelMode, room int) *S3FS {
	prev := writePartSize
	writePartSize = minMultipartPartSize
	t.Cleanup(func() { writePartSize = prev })
	fs := &S3FS{name: "s3", server: newObjectStorageServer(storage, minRequestRoom), rawStorage: storage, ioMerger: NewIOMerger(), parallelMode: mode}
	limitRoom(t, fs.server, room, max(room/2, 1))
	return fs
}

// A write that ends within its first part is one put; a longer one is a multipart upload
// whose parts are uploaded at once only in parallel mode, and at most as many at once as
// the server has room for. Every request holds the room of the server.
func TestS3FSWriteInParts(t *testing.T) {
	small := []byte("hello")
	large := bytes.Repeat([]byte("abcdefg"), int(3*minMultipartPartSize/7)+2)
	shortTail := append(bytes.Repeat([]byte("x"), int(2*minMultipartPartSize)), "tail"...)
	for _, c := range []struct {
		name  string
		mode  ParallelMode
		room  int
		data  []byte
		input string
		parts int
		most  int64
	}{
		{"small", ParallelForce, 8, small, "data", 0, 0},
		{"small known size reader", ParallelForce, 8, small, "reader", 0, 0},
		{"small unknown size", ParallelForce, 8, small, "unknown", 0, 0},
		{"large parallel", ParallelForce, 8, large, "data", 4, 4},
		{"large unknown size", ParallelAuto, 8, large, "unknown", 4, 4},
		{"pipe with short tail", ParallelForce, 8, shortTail, "pipe", 3, 3},
		{"large serial", ParallelOff, 8, large, "data", 4, 1},
		{"large parallel in one room", ParallelForce, 1, large, "data", 4, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			storage := newPartStorage()
			fs := newPartFS(t, storage, c.mode, c.room)
			entry := IOEntry{Size: int64(len(c.data)), Data: c.data}
			switch c.input {
			case "reader":
				entry = IOEntry{Size: int64(len(c.data)), ReaderForWrite: bytes.NewReader(c.data)}
			case "unknown":
				entry = IOEntry{Size: -1, ReaderForWrite: bytes.NewReader(c.data)}
			case "pipe":
				pr, pw := io.Pipe()
				t.Cleanup(func() { _ = pr.Close() })
				go func() {
					for i := 0; i < len(c.data); i += 1 << 20 {
						_, _ = pw.Write(c.data[i:min(i+1<<20, len(c.data))])
					}
					_ = pw.Close()
				}()
				entry = IOEntry{Size: -1, ReaderForWrite: pr}
			}
			expire := time.Now().Add(time.Hour)
			require.NoError(t, fs.Write(context.Background(), IOVector{FilePath: "obj", ExpireAt: expire, Entries: []IOEntry{entry}}))
			require.Zero(t, storage.outside.Load())
			if c.parts == 0 {
				require.Equal(t, c.data, storage.puts["obj"])
				require.Empty(t, storage.creates)
				return
			}
			require.Empty(t, storage.puts)
			require.Equal(t, c.parts, len(storage.parts))
			require.True(t, bytes.Equal(c.data, storage.done))
			require.Len(t, storage.parts[int32(c.parts)], len(c.data)-(c.parts-1)*int(minMultipartPartSize))
			require.LessOrEqual(t, storage.most.Load(), c.most)
			if c.most == 1 {
				require.Equal(t, int64(1), storage.most.Load())
			}
			require.True(t, storage.creates[0].Equal(expire), "expire is passed")
		})
	}
}

var errUploadPartFailed = errors.New("upload part failed")

// abortedPartStorage is part storage whose upload of a part waits for proceed and then
// fails, and that records whether an upload it created is still active.
type abortedPartStorage struct {
	*partStorage
	started chan struct{}
	proceed chan struct{}
	active  atomic.Bool
}

func (s *abortedPartStorage) createMultipart(ctx context.Context, key string, expiry *time.Time) (string, error) {
	s.active.Store(true)
	return s.partStorage.createMultipart(ctx, key, expiry)
}

func (s *abortedPartStorage) uploadPart(context.Context, string, string, int32, io.ReaderAt, int64) (string, error) {
	close(s.started)
	<-s.proceed
	return "", errUploadPartFailed
}

func (s *abortedPartStorage) abortMultipart(ctx context.Context, _, _ string) error {
	s.served(ctx)
	s.active.Store(false)
	return nil
}

func TestFailedUploadIsAbortedAfterClose(t *testing.T) {
	for _, closeService := range []bool{false, true} {
		name := "server_open"
		if closeService {
			name = "close_during_part"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := context.Background()
				storage := &abortedPartStorage{
					partStorage: newPartStorage(), started: make(chan struct{}), proceed: make(chan struct{}),
				}
				fs := newPartFS(t, storage, ParallelOff, 1)
				defer fs.Close(ctx)
				release := sync.OnceFunc(func() { close(storage.proceed) })
				defer release()
				data := bytes.Repeat([]byte{'x'}, int(minMultipartPartSize)+1)
				done := make(chan error, 1)
				go func() {
					done <- fs.Write(ctx, IOVector{
						FilePath: "object", Entries: []IOEntry{{Size: int64(len(data)), Data: data}},
					})
				}()
				<-storage.started
				require.True(t, storage.active.Load())
				if closeService {
					fs.Close(ctx)
				}
				release()
				require.ErrorIs(t, <-done, errUploadPartFailed)
				require.False(t, storage.active.Load(), "the upload is aborted")
				var outside int64
				if closeService {
					outside = 1
				}
				require.Equal(t, outside, storage.outside.Load(), "only the abort after close runs without room")
			})
		})
	}
}

// A part read from the caller's reader into memory or a file fails the write with the
// reader's error, and nothing is written.
func TestWritePartKeepsReaderError(t *testing.T) {
	for _, tc := range []struct {
		name   string
		budget int64
	}{
		{name: "baseline_file_backed", budget: 1},
		{name: "memory_backed", budget: 2 * minMultipartPartSize},
	} {
		t.Run(tc.name, func(t *testing.T) {
			storage := newPartStorage()
			fs := newPartFS(t, storage, ParallelOff, 1)
			fs.server.memoryLimit = tc.budget
			r := io.MultiReader(bytes.NewBufferString("partial"), readerFunc(func([]byte) (int, error) {
				return 0, io.ErrUnexpectedEOF
			}))
			err := fs.Write(context.Background(), IOVector{FilePath: "object",
				Entries: []IOEntry{{Size: -1, ReaderForWrite: r}},
			})
			require.ErrorIs(t, err, io.ErrUnexpectedEOF, "put data %q", storage.puts["object"])
			require.Empty(t, storage.puts)
			require.Zero(t, fs.server.memoryInUse()[foregroundRequest])
		})
	}
}

type writeSourceFunc func([]byte) (int, error)

func (f writeSourceFunc) Read(b []byte) (int, error) { return f(b) }

func TestAbandonedDiskWriteRemovesStagingFile(t *testing.T) {
	for _, tc := range []struct {
		name   string
		goexit bool
	}{
		{"reader_error", false},
		{"reader_goexit", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			bucket := t.TempDir()
			fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: "s3", Endpoint: "disk", Bucket: bucket},
				CacheConfig{}, nil, true, false)
			require.NoError(t, err)
			t.Cleanup(func() { fs.Close(ctx) })

			sourceErr := errors.New("reader failed")
			started := false
			source := writeSourceFunc(func([]byte) (int, error) {
				started = true
				if tc.goexit {
					runtime.Goexit()
				}
				return 0, sourceErr
			})
			done := make(chan struct{})
			var writeErr error
			go func() {
				defer close(done)
				writeErr = fs.Write(ctx, IOVector{FilePath: "object", Policy: SkipAllCache,
					Entries: []IOEntry{{Size: -1, ReaderForWrite: source}}})
			}()
			<-done
			require.True(t, started)
			if !tc.goexit {
				require.ErrorIs(t, writeErr, sourceErr)
			}
			files, err := os.ReadDir(bucket)
			require.NoError(t, err)
			for _, file := range files {
				require.False(t, strings.HasSuffix(file.Name(), ".mofstemp"),
					"abandoned write left staging file %q in the object directory", file.Name())
			}
		})
	}
}

func TestAbandonedWritePartReleasesMemory(t *testing.T) {
	for _, tc := range []struct {
		name   string
		goexit bool
	}{
		{"reader_error", false},
		{"reader_goexit", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			const budget = 64 << 10
			fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: "s3", Endpoint: "disk", Bucket: t.TempDir()},
				CacheConfig{}, nil, true, false)
			require.NoError(t, err)
			t.Cleanup(func() { fs.Close(ctx) })
			fs.server.memoryLimit = budget
			fs.server.raw = newProbeParts(newBlackBoxStorage(fs.server.raw, func(string, int64) bool { return false }))

			sourceErr := errors.New("part reader failed")
			var chargeDuringRead [2]int64
			source := writeSourceFunc(func([]byte) (int, error) {
				chargeDuringRead = fs.server.memoryInUse()
				if tc.goexit {
					runtime.Goexit()
				}
				return 0, sourceErr
			})
			done := make(chan struct{})
			var writeErr error
			go func() {
				defer close(done)
				writeErr = fs.Write(ctx, IOVector{FilePath: "object", Policy: SkipAllCache,
					Entries: []IOEntry{{Size: 8, ReaderForWrite: source}}})
			}()
			<-done
			require.Equal(t, [2]int64{budget, 0}, chargeDuringRead)
			if !tc.goexit {
				require.ErrorIs(t, writeErr, sourceErr)
			}
			require.Zero(t, heldRoom(fs.server))
			require.Equal(t, [2]int64{}, fs.server.memoryInUse(), "the ended write still owns the entire memory budget")
		})
	}
}

type abortRecordingParts struct {
	probeParts
	created chan struct{}
	aborted chan struct{}
}

func (s *abortRecordingParts) createMultipart(ctx context.Context, key string, expire *time.Time) (string, error) {
	close(s.created)
	return s.probeParts.createMultipart(ctx, key, expire)
}

func (s *abortRecordingParts) abortMultipart(ctx context.Context, key, uploadID string) error {
	close(s.aborted)
	return s.probeParts.abortMultipart(ctx, key, uploadID)
}

func TestAbandonedMultipartUploadIsAborted(t *testing.T) {
	for _, tc := range []struct {
		name   string
		goexit bool
	}{
		{"reader_error", false},
		{"reader_goexit", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: "s3", Endpoint: "disk", Bucket: t.TempDir()},
				CacheConfig{}, nil, true, false)
			require.NoError(t, err)
			t.Cleanup(func() { fs.Close(ctx) })
			fs.server.memoryLimit = 1
			storage := &abortRecordingParts{
				probeParts: probeParts{newBlackBoxStorage(fs.server.raw, func(string, int64) bool { return false })},
				created:    make(chan struct{}),
				aborted:    make(chan struct{}),
			}
			fs.server.raw = storage
			sourceErr := errors.New("multipart source failed after the first part")
			remaining := writePartSize
			source := writeSourceFunc(func(p []byte) (int, error) {
				if remaining > 0 {
					n := min(int64(len(p)), remaining)
					clear(p[:n])
					remaining -= n
					return int(n), nil
				}
				if tc.goexit {
					runtime.Goexit()
				}
				return 0, sourceErr
			})
			done := make(chan struct{})
			var writeErr error
			go func() {
				defer close(done)
				writeErr = fs.Write(ctx, IOVector{FilePath: "object", Policy: SkipAllCache,
					Entries: []IOEntry{{Size: -1, ReaderForWrite: source}}})
			}()
			<-done
			select {
			case <-storage.created:
			default:
				t.Fatal("the upload never reached multipart creation")
			}
			if !tc.goexit {
				require.ErrorIs(t, writeErr, sourceErr)
			}
			select {
			case <-storage.aborted:
			default:
				t.Error("the write goroutine exited with a live multipart upload")
			}
		})
	}
}

func TestStreamingWriteCacheCopyFitsMemoryBudget(t *testing.T) {
	const payloadSize = 16 << 20
	const budget = 64 << 10
	for _, tc := range []struct {
		name   string
		policy Policy
	}{
		{"skip_disk_cache_write", SkipDiskCacheWrites},
		{"cache_write_enabled", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			fs, _, _ := newPrefetchRangeFS(t, 0, 64)
			fs.server.raw = fs.rawStorage // Exercise the disk backend's concrete staging path.
			fs.server.memoryLimit = budget
			flushPublishers(fs)
			reachedEOF, finish := make(chan struct{}), make(chan struct{})
			release := sync.OnceFunc(func() { close(finish) })
			defer release()
			remaining := int64(payloadSize)
			source := writeSourceFunc(func(p []byte) (int, error) {
				if remaining == 0 {
					close(reachedEOF)
					<-finish
					return 0, io.EOF
				}
				n := min(int64(len(p)), remaining)
				clear(p[:n])
				remaining -= n
				return int(n), nil
			})
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			done := make(chan error, 1)
			go func() {
				done <- fs.Write(ctx, IOVector{FilePath: "stream", Policy: tc.policy | SkipMemoryCache,
					Entries: []IOEntry{{Size: -1, ReaderForWrite: source}}})
			}()
			select {
			case <-reachedEOF:
			case err := <-done:
				t.Fatalf("write ended before consuming the stream: %v", err)
			case <-time.After(5 * time.Second):
				t.Fatal("write never reached the end of the stream")
			}
			runtime.ReadMemStats(&after)
			used := fs.server.memoryInUse()
			release()
			require.NoError(t, <-done)
			// Allow several MiB for staging scratch space and unrelated process allocations.
			allocated := after.TotalAlloc - before.TotalAlloc
			require.Less(t, allocated, uint64(payloadSize/2),
				"a %d-byte write allocated %d heap bytes before publication with a %d-byte budget and charges %v", payloadSize, allocated, budget, used)
			if tc.policy == 0 {
				flushPublishers(fs)
				g := newBlackBoxStorage(fs.server.raw, func(string, int64) bool { return false })
				fs.server.raw = g
				vec := &IOVector{FilePath: "stream", Policy: SkipMemoryCache,
					Entries: []IOEntry{{Offset: payloadSize - 8, Size: 8}}}
				require.NoError(t, fs.Read(ctx, vec))
				require.Equal(t, make([]byte, 8), vec.Entries[0].Data)
				vec.Release()
				_, _, opens := g.counts(fs.pathToKey("stream"))
				require.Zero(t, opens, "the disk cache serves the written bytes")
			}
		})
	}
}

func TestAbortWhileWriteSourceIsBlocked(t *testing.T) {
	for _, tc := range []struct {
		name       string
		holdSource bool
	}{
		{name: "source_finishes_before_part_fails"},
		{name: "source_blocked_when_part_fails", holdSource: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := context.Background()
				fs, err := NewS3FS(ctx, ObjectStorageArguments{
					Name: "s3", Endpoint: "disk", Bucket: t.TempDir(),
				}, CacheConfig{}, nil, true, false)
				require.NoError(t, err)
				defer fs.Close(ctx)
				fs.server.memoryLimit = 1
				storage := &abortedPartStorage{
					partStorage: newPartStorage(), started: make(chan struct{}), proceed: make(chan struct{}),
				}
				storage.partStorage.ObjectStorage = newBlackBoxStorage(fs.server.raw, func(string, int64) bool { return false })
				fs.server.raw = storage
				sourceEntered, sourceGate := make(chan struct{}), make(chan struct{})
				releaseSource := sync.OnceFunc(func() { close(sourceGate) })
				failPart := sync.OnceFunc(func() { close(storage.proceed) })
				defer releaseSource()
				defer failPart()
				remaining := writePartSize
				source := writeSourceFunc(func(p []byte) (int, error) {
					if remaining > 0 {
						n := int(min(int64(len(p)), remaining))
						clear(p[:n])
						remaining -= int64(n)
						return n, nil
					}
					close(sourceEntered)
					<-sourceGate
					return 0, io.EOF
				})
				done := make(chan error, 1)
				go func() {
					done <- fs.Write(ctx, IOVector{FilePath: "object", Policy: SkipAllCache,
						Entries: []IOEntry{{Size: -1, ReaderForWrite: source}}})
				}()
				<-storage.started
				<-sourceEntered
				require.True(t, storage.active.Load())
				fs.Close(ctx)
				if !tc.holdSource {
					releaseSource()
				}
				failPart()
				synctest.Wait()
				require.Zero(t, heldRoom(fs.server), "the part request has ended")
				assert.False(t, storage.active.Load(), "the failed multipart upload must be aborted even while its caller is producing the next part")
				releaseSource()
				require.ErrorIs(t, <-done, errUploadPartFailed)
				require.False(t, storage.active.Load())
				require.EqualValues(t, 1, storage.outside.Load(), "exactly one abort runs after Close")
			})
		})
	}
}

type retryAbortStorage struct {
	*abortedPartStorage
	attempts int
}

func (s *retryAbortStorage) abortMultipart(ctx context.Context, key, id string) error {
	transient := errors.New("temporary abort failure")
	_, err := DoWithRetryContext(ctx, "abort multipart upload", func() (bool, error) {
		s.attempts++
		if s.attempts == 1 {
			return false, transient
		}
		return true, s.abortedPartStorage.abortMultipart(ctx, key, id)
	}, 2, func(err error) bool { return errors.Is(err, transient) })
	return err
}

func TestAbortRetryAfterClose(t *testing.T) {
	for _, tc := range []struct {
		name         string
		closeService bool
	}{
		{name: "server_open"},
		{name: "server_closed", closeService: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := context.Background()
				fs, err := NewS3FS(ctx, ObjectStorageArguments{
					Name: "s3", Endpoint: "disk", Bucket: t.TempDir(),
				}, CacheConfig{}, nil, true, false)
				require.NoError(t, err)
				defer fs.Close(ctx)
				storage := &retryAbortStorage{abortedPartStorage: &abortedPartStorage{
					partStorage: newPartStorage(), started: make(chan struct{}), proceed: make(chan struct{}),
				}}
				storage.partStorage.ObjectStorage = newBlackBoxStorage(fs.server.raw, func(string, int64) bool { return false })
				fs.server.raw = storage
				failPart := sync.OnceFunc(func() { close(storage.proceed) })
				defer failPart()
				data := make([]byte, writePartSize+1)
				done := make(chan error, 1)
				go func() {
					done <- fs.Write(ctx, IOVector{FilePath: "object", Policy: SkipAllCache,
						Entries: []IOEntry{{Size: int64(len(data)), Data: data}}})
				}()
				<-storage.started
				require.True(t, storage.active.Load())
				if tc.closeService {
					fs.Close(ctx)
				}
				failPart()
				err = <-done
				require.ErrorIs(t, err, errUploadPartFailed)
				assert.Equal(t, 2, storage.attempts, "the abort must retry its transient failure, write error: %v", err)
				assert.False(t, storage.active.Load(), "the failed write left an active multipart upload")
				require.Zero(t, heldRoom(fs.server))
			})
		})
	}
}

func TestStreamingWriteSurvivesUnavailableDiskCache(t *testing.T) {
	for _, tc := range []struct {
		name        string
		unavailable bool
	}{
		{name: "writable_cache"},
		{name: "cache_directory_unavailable", unavailable: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, _, data := newPrefetchRangeFS(t, 0, 256)
			cacheDir := fs.diskCache.path
			<-fs.diskCache.load.done
			if tc.unavailable {
				// An ordinary file at the cache root makes staging fail without relying on
				// permissions. The object-storage bucket is in a separate directory.
				require.NoError(t, os.Rename(cacheDir, cacheDir+".saved"))
				t.Cleanup(func() {
					require.NoError(t, os.Remove(cacheDir))
					require.NoError(t, os.Rename(cacheDir+".saved", cacheDir))
				})
				require.NoError(t, os.WriteFile(cacheDir, nil, 0600))
			}
			storage := newBlackBoxStorage(fs.rawStorage, func(string, int64) bool { return false })
			fs.server.raw = storage
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			writeErr := fs.Write(ctx, IOVector{FilePath: "stream", Policy: SkipMemoryCache,
				Entries: []IOEntry{{Size: -1, ReaderForWrite: bytes.NewReader(data)}}})
			exists, statErr := storage.Exists(ctx, fs.pathToKey("stream"))
			require.NoError(t, statErr)
			require.NoError(t, writeErr, "writing the object should succeed (present in storage: %t)", exists)
			require.True(t, exists)
			read := &IOVector{FilePath: "stream", Policy: SkipAllCache, Entries: []IOEntry{{Size: int64(len(data))}}}
			defer read.Release()
			require.NoError(t, fs.Read(ctx, read))
			require.Equal(t, data, read.Entries[0].Data)
		})
	}
}
