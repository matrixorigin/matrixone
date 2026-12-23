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
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/stretchr/testify/require"
)

type blockingSparseStorage struct {
	ObjectStorage
	firstStarted  chan struct{}
	secondStarted chan struct{}

	far int64
}

type countingSparseStorage struct {
	ObjectStorage
	reads, closes atomic.Int64
}

type failingSparseStorage struct {
	ObjectStorage
	firstStarted chan struct{}
	firstDone    chan struct{}
	far          int64
	err          error
}

func (s *failingSparseStorage) Read(ctx context.Context, key string, min, max *int64) (io.ReadCloser, error) {
	if min != nil && *min == 0 {
		close(s.firstStarted)
		<-ctx.Done()
		close(s.firstDone)
		return nil, ctx.Err()
	}
	if min != nil && *min == s.far {
		select {
		case <-s.firstStarted:
			return nil, s.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return s.ObjectStorage.Read(ctx, key, min, max)
}

func (s *countingSparseStorage) Read(ctx context.Context, key string, min, max *int64) (io.ReadCloser, error) {
	s.reads.Add(1)
	r, err := s.ObjectStorage.Read(ctx, key, min, max)
	if err != nil {
		return nil, err
	}
	return &readCloser{r: r, closeFunc: func() error {
		s.closes.Add(1)
		return r.Close()
	}}, nil
}

func (s *blockingSparseStorage) Read(ctx context.Context, key string, min, max *int64) (io.ReadCloser, error) {
	if min != nil {
		switch *min {
		case 0:
			close(s.firstStarted)
			select {
			case <-s.secondStarted:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		case s.far:
			close(s.secondStarted)
			select {
			case <-s.firstStarted:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	}
	return s.ObjectStorage.Read(ctx, key, min, max)
}

func TestS3FSSparseRangesStartTogether(t *testing.T) {
	const far = 9 << 20
	ctx := t.Context()
	fs, err := NewS3FS(ctx, ObjectStorageArguments{
		Name: "s3", Endpoint: "disk", Bucket: t.TempDir(),
	}, CacheConfig{
		DiskPath: ptrTo(t.TempDir()), DiskCapacity: ptrTo[toml.ByteSize](32 << 20),
		MemoryCapacity: ptrTo[toml.ByteSize](0),
	}, nil, false, true)
	require.NoError(t, err)
	defer fs.Close(t.Context())
	data := make([]byte, far+1)
	data[0], data[far] = 'a', 'b'
	require.NoError(t, fs.Write(ctx, IOVector{
		FilePath: "object", Entries: []IOEntry{{Size: int64(len(data)), Data: data}},
		Policy: SkipDiskCache | SkipMemoryCache,
	}))
	storage := &blockingSparseStorage{
		ObjectStorage: fs.storage, firstStarted: make(chan struct{}),
		secondStarted: make(chan struct{}), far: far,
	}
	fs.storage = storage
	vector := &IOVector{FilePath: "object", Policy: SkipAllCache,
		Entries: []IOEntry{{Offset: 0, Size: 1}, {Offset: far, Size: 1}}}
	defer vector.Release()
	readCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	require.NoError(t, fs.Read(readCtx, vector))
	for _, started := range []chan struct{}{storage.firstStarted, storage.secondStarted} {
		select {
		case <-started:
		default:
			t.Fatal("expected two separate sparse reads")
		}
	}
	require.Equal(t, []byte{'a'}, vector.Entries[0].Data)
	require.Equal(t, []byte{'b'}, vector.Entries[1].Data)
	require.Zero(t, fs.sparseReads.pool.extra.Load())
}

func TestS3FSSparsePrefetchDoesNotPrecedeDirectWriter(t *testing.T) {
	const far = 9 << 20
	ctx := t.Context()
	fs, err := NewS3FS(ctx, ObjectStorageArguments{
		Name: "s3", Endpoint: "disk", Bucket: t.TempDir(),
	}, CacheConfig{
		DiskPath: ptrTo(t.TempDir()), DiskCapacity: ptrTo[toml.ByteSize](32 << 20),
		MemoryCapacity: ptrTo[toml.ByteSize](0),
	}, nil, false, true)
	require.NoError(t, err)
	defer fs.Close(ctx)
	data := make([]byte, 2*far+1)
	require.NoError(t, fs.Write(ctx, IOVector{
		FilePath: "object", Entries: []IOEntry{{Size: int64(len(data)), Data: data}},
		Policy: SkipDiskCache | SkipMemoryCache,
	}))
	storage := &countingSparseStorage{ObjectStorage: fs.storage}
	fs.storage = storage
	vector := &IOVector{FilePath: "object", Policy: SkipAllCache,
		Entries: []IOEntry{
			{Offset: 0, Size: rangeReadSmall + 1, WriterForRead: writerFunc(func([]byte) (int, error) {
				return 0, io.ErrClosedPipe
			})},
			{Offset: far, Size: 1},
			{Offset: 2 * far, Size: 1},
		}}
	defer vector.Release()
	require.ErrorIs(t, fs.Read(ctx, vector), io.ErrClosedPipe)
	require.EqualValues(t, 1, storage.reads.Load(), "a failed direct writer must not trigger later sparse GETs")
	require.EqualValues(t, 1, storage.closes.Load())
	require.Empty(t, vector.Entries[1].Data)
	require.Empty(t, vector.Entries[2].Data)
}

func TestS3FSSparsePrefetchCancelsSiblingOnError(t *testing.T) {
	const far = 9 << 20
	ctx := t.Context()
	fs, err := NewS3FS(ctx, ObjectStorageArguments{
		Name: "s3", Endpoint: "disk", Bucket: t.TempDir(),
	}, CacheConfig{
		DiskPath: ptrTo(t.TempDir()), DiskCapacity: ptrTo[toml.ByteSize](32 << 20),
		MemoryCapacity: ptrTo[toml.ByteSize](0),
	}, nil, false, true)
	require.NoError(t, err)
	defer fs.Close(t.Context())
	data := make([]byte, far+1)
	require.NoError(t, fs.Write(ctx, IOVector{
		FilePath: "object", Entries: []IOEntry{{Size: int64(len(data)), Data: data}},
		Policy: SkipDiskCache | SkipMemoryCache,
	}))
	injected := errors.New("second range failed")
	storage := &failingSparseStorage{
		ObjectStorage: fs.storage, firstStarted: make(chan struct{}),
		firstDone: make(chan struct{}), far: far, err: injected,
	}
	fs.storage = storage
	vector := &IOVector{FilePath: "object", Policy: SkipAllCache,
		Entries: []IOEntry{{Offset: 0, Size: 1}, {Offset: far, Size: 1}}}
	defer vector.Release()
	readCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	err = fs.Read(readCtx, vector)
	require.NoError(t, readCtx.Err(), "sibling must be cancelled by the range failure")
	require.ErrorIs(t, err, injected)
	require.Zero(t, fs.sparseReads.pool.extra.Load())
	select {
	case <-storage.firstDone:
	default:
		t.Fatal("sparse read returned before its blocked sibling exited")
	}
}

func sparseBudgetFS(t *testing.T, connections int, concurrency int64) *S3FS {
	t.Helper()
	fs, err := NewS3FS(t.Context(), ObjectStorageArguments{
		Name: "s3", Endpoint: "http://127.0.0.1:1", Bucket: "bucket", Region: "us-east-1",
		KeyID: "id", KeySecret: "secret", IsMinio: true, NoBucketValidation: true,
		MaxConnsPerHost: connections, Concurrency: concurrency,
	}, DisabledCacheConfig, nil, true, true)
	require.NoError(t, err)
	t.Cleanup(func() { fs.Close(context.Background()) })
	// Stub only the SDK. Keep NewS3FS's real semaphore and pool selection.
	trace := fs.storage.(*objectStorageHTTPTrace)
	metrics := trace.upstream.(*objectStorageMetrics)
	metrics.upstream.(*objectStorageSemaphore).upstream = &generatedRangeObjectStorage{}
	return fs
}

// Observe the first wave of reads before allowing any window to finish.
// Counting total GETs would not distinguish parallel from serial batches.
func sparseFirstWave(t *testing.T, fs *S3FS, windows int) int {
	t.Helper()
	var started int
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		store := &progressStorage{open: func(ctx context.Context, _ int64) io.Reader {
			select {
			case <-release:
			case <-ctx.Done():
			}
			return strings.NewReader("x")
		}}
		old := fs.storage
		fs.storage = store
		defer func() { fs.storage = old }()
		v := &IOVector{FilePath: "object", Policy: SkipAllCache}
		defer v.Release()
		for i := range windows {
			v.Entries = append(v.Entries, IOEntry{Offset: int64(i) * (9 << 20), Size: 1})
		}
		done := startDeclinedRead(t.Context(), fs, v)
		synctest.Wait()
		started = int(store.opens.Load())
		close(release)
		require.NoError(t, <-done)
		require.EqualValues(t, windows, store.opens.Load())
		require.Equal(t, store.opens.Load(), store.closes.Load())
		for _, e := range v.Entries {
			require.Equal(t, []byte("x"), e.Data)
		}
	})
	return started
}

func TestS3FSSparseBudgetLimits(t *testing.T) {
	for _, tc := range []struct {
		name        string
		connections int
		concurrency int64
		want        int
	}{
		{"small pool", 8, 0, 1},
		{"small service", 100, 8, 1},
		{"one slot", 1, 1, 1},
		{"burst near capacity", 24, 0, 1},
		{"one short", 31, 100, 1},
		{"exact fit", 32, 32, 5},
		{"default", 0, 0, 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs := sparseBudgetFS(t, tc.connections, tc.concurrency)
			require.Equal(t, tc.want, sparseFirstWave(t, fs, 5))
		})
	}
}

func TestS3FSSparseBudgetPressure(t *testing.T) {
	shared := sparseBudgetFS(t, 0, 8)
	peer := sparseBudgetFS(t, 0, 8)
	dedicated := sparseBudgetFS(t, 8, 8)
	other := sparseBudgetFS(t, 8, 8)
	for _, tc := range []struct {
		holder, same, isolated *S3FS
	}{
		{shared, peer, dedicated},
		{dedicated, dedicated, other},
	} {
		// Three open streams leave too little headroom for a two-window batch.
		func() {
			for i := range 3 {
				r, err := tc.holder.storage.Read(t.Context(), "active", ptrTo[int64](0), ptrTo[int64](1))
				require.NoError(t, err)
				defer func() { require.NoError(t, r.Close()) }()
				if i == 2 {
					require.Equal(t, 1, sparseFirstWave(t, tc.same, 2))
					require.Equal(t, 2, sparseFirstWave(t, tc.isolated, 2))
					_, err = io.ReadAll(r)
					require.NoError(t, err)
				}
			}
			// EOF releases the permit, even before Close.
			require.EqualValues(t, 2, tc.holder.sparseReads.pool.active.Load())
			require.Equal(t, 2, sparseFirstWave(t, tc.same, 2))
		}()
		require.Zero(t, tc.holder.sparseReads.pool.active.Load(), "Close after EOF must not release twice")
	}
}

func TestS3FSSparseBudgetCancelAndReuse(t *testing.T) {
	fs := sparseBudgetFS(t, 0, 8)
	peer := sparseBudgetFS(t, 0, 8)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	block := &blockingReadObjectStorage{
		ObjectStorage: fs.storage, readStarted: make(chan struct{}), releaseRead: make(chan struct{}),
	}
	fs.storage = block
	v := &IOVector{FilePath: "blocked", Policy: SkipAllCache, Entries: []IOEntry{{Size: 1}, {Offset: 9 << 20, Size: 1}}}
	defer v.Release()
	done := startDeclinedRead(ctx, fs, v)
	defer func() {
		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
		require.Zero(t, fs.sparseReads.pool.extra.Load())
		require.Equal(t, 2, sparseFirstWave(t, peer, 2))
	}()
	select {
	case <-block.readStarted:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// The blocked window has not even reached the storage semaphore yet.
	// Its reservation alone must keep the other service on the serial path.
	require.Equal(t, 1, sparseFirstWave(t, peer, 2))
}

func TestS3FSSparseBudgetConcurrent(t *testing.T) {
	b := newSparseReadBudget(objectStorageAWS, 40, 1024)
	start := make(chan struct{})
	accepted := make(chan bool, 32)
	for range cap(accepted) {
		go func() {
			<-start
			accepted <- b.tryReserve(2)
		}()
	}
	close(start)
	var count int
	for range cap(accepted) {
		if <-accepted {
			count++
		}
	}
	require.Positive(t, count)
	require.LessOrEqual(t, count, 5)
	require.EqualValues(t, count, b.pool.extra.Load())
	for range count {
		b.release(2)
	}
	require.Zero(t, b.pool.extra.Load())
}

// While one parallel window stalls, other requests can occupy the pool.
// Recheck admission on replay, but replace even the successful window.
func TestS3FSSparseBudgetRetry(t *testing.T) {
	for _, busy := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			budget := newSparseReadBudget(objectStorageMinio, 8, 8)
			var near, far atomic.Int32
			var retryExtra int64
			store := &progressStorage{open: func(ctx context.Context, start int64) io.Reader {
				if start == 0 {
					if near.Add(1) == 1 {
						return strings.NewReader("a")
					}
					retryExtra = budget.pool.extra.Load()
					return strings.NewReader("b")
				}
				if far.Add(1) == 1 {
					return stalledBody(ctx)
				}
				return strings.NewReader("ok")
			}}
			sem := newObjectStorageSemaphore(store, 8)
			sem.active = &budget.pool.active
			fs := &S3FS{name: "s3", rawStorage: &MinioSDK{}, storage: sem,
				sparseReads: budget, ioMerger: NewIOMerger()}
			v := &IOVector{FilePath: "object", Policy: SkipAllCache,
				Entries: []IOEntry{{Size: 1}, {Offset: 9 << 20, Size: 2}}}
			defer v.Release()
			done := startDeclinedRead(t.Context(), fs, v)
			synctest.Wait()
			firstExtra := budget.pool.extra.Load()
			wantRetry := int64(1)
			if busy {
				wantRetry = 0
				for range 3 {
					require.NoError(t, sem.acquireContext(t.Context()))
					defer sem.release()
				}
			}
			require.NoError(t, <-done)
			require.EqualValues(t, 1, firstExtra)
			require.Equal(t, wantRetry, retryExtra)
			require.Zero(t, budget.pool.extra.Load())
			require.EqualValues(t, 4, store.opens.Load())
			require.Equal(t, store.opens.Load(), store.closes.Load())
			require.Equal(t, "b", string(v.Entries[0].Data))
			require.Equal(t, "ok", string(v.Entries[1].Data))
		})
	}
}
