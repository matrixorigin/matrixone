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
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/stretchr/testify/require"
)

type progressStorage struct {
	ObjectStorage
	open          func(context.Context, int64) io.Reader
	opens, closes atomic.Int32
}

func (s *progressStorage) Read(ctx context.Context, _ string, start, end *int64) (io.ReadCloser, error) {
	s.opens.Add(1)
	return &readCloser{r: s.open(ctx, *start), closeFunc: func() error {
		s.closes.Add(1)
		return nil
	}}, nil
}

func progressFS(s *progressStorage) (*S3FS, *objectStorageSemaphore) {
	sem := newObjectStorageSemaphore(s, 2)
	return &S3FS{name: "s3", rawStorage: &QCloudSDK{}, storage: sem, storageSlots: sem, ioMerger: NewIOMerger()}, sem
}

func TestS3FSReadMoreStreamsThanPermits(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	fs, err := NewS3FS(ctx, ObjectStorageArguments{
		Name: "s3", Endpoint: "disk", Bucket: t.TempDir(), Concurrency: 2,
	}, DisabledCacheConfig, nil, false, true)
	require.NoError(t, err)
	defer fs.Close(ctx)
	require.NoError(t, fs.Write(ctx, IOVector{
		FilePath: "obj", Entries: []IOEntry{{Size: 6, Data: []byte("abcdef")}},
	}))

	// The caller cannot close a reader until the whole vector returns.
	var a, b, c io.ReadCloser
	v := IOVector{FilePath: "obj", Policy: SkipAllCache, Entries: []IOEntry{
		{Size: 2, ReadCloserForRead: &a},
		{Offset: 2, Size: 2, ReadCloserForRead: &b, ToCacheData: CacheOriginalData},
		{Offset: 4, Size: 2, ReadCloserForRead: &c},
	}}
	if err := fs.Read(ctx, &v); err != nil {
		v.ReleaseReadResultOnError()
		t.Fatal(err)
	}
	defer v.Release()
	require.Nil(t, v.Entries[1].CachedData)
	for _, i := range []int{2, 1, 0} {
		r := *v.Entries[i].ReadCloserForRead
		require.NotNil(t, r)
		data, err := io.ReadAll(r)
		require.NoError(t, r.Close())
		require.NoError(t, err)
		require.Equal(t, "abcdef"[2*i:2*i+2], string(data))
	}
	require.Equal(t, "cd", string(v.Entries[1].CachedData.Bytes()))
	require.Zero(t, fs.sparseReads.pool.active.Load())
}

// HTTP/1.1 cannot reuse the first GET's connection until its response body
// has been consumed or closed. The caller only gets its readers after Read.
func TestS3FSReadMoreStreamsThanConnections(t *testing.T) {
	var gets atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gets.Add(1)
		http.ServeContent(w, r, "object", time.Time{}, strings.NewReader("abcdef"))
	}))
	defer srv.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	fs, err := NewS3FS(ctx, ObjectStorageArguments{
		Name: "s3", Endpoint: srv.URL, Bucket: "bucket", Region: "us-east-1",
		NoBucketValidation: true, KeyID: "id", KeySecret: "secret",
		Concurrency: 2, MaxConnsPerHost: 1,
	}, DisabledCacheConfig, nil, true, true)
	require.NoError(t, err)
	defer fs.Close(ctx)

	var first, last io.ReadCloser
	v := IOVector{FilePath: "object", Policy: SkipAllCache, Entries: []IOEntry{
		{Size: 2, ReadCloserForRead: &first, ToCacheData: CacheOriginalData},
		{Offset: 2, Size: 2},
		{Offset: 4, Size: 2, ReadCloserForRead: &last},
	}}
	if err := fs.Read(ctx, &v); err != nil {
		v.ReleaseReadResultOnError()
		t.Fatal(err)
	}
	defer v.Release()
	require.EqualValues(t, 3, gets.Load())
	require.EqualValues(t, 1, fs.sparseReads.pool.active.Load(), "last stream stays live")
	require.Nil(t, v.Entries[0].CachedData)
	require.Equal(t, "cd", string(v.Entries[1].Data))
	for _, i := range []int{2, 0} {
		r := *v.Entries[i].ReadCloserForRead
		require.NotNil(t, r)
		data, err := io.ReadAll(r)
		require.NoError(t, r.Close())
		require.NoError(t, err)
		require.Equal(t, "abcdef"[2*i:2*i+2], string(data))
	}
	require.Equal(t, "ab", string(v.Entries[0].CachedData.Bytes()))
	require.Zero(t, fs.sparseReads.pool.active.Load())
}

// The last GET is a stream even though the final entry is buffered. The
// first GET already covers that entry. A replay would require scratch space.
func TestS3FSLastGETRemainsLive(t *testing.T) {
	var gets atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gets.Add(1)
		http.ServeContent(w, r, "object", time.Time{}, strings.NewReader("abcdef"))
	}))
	defer srv.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	fs, err := NewS3FS(ctx, ObjectStorageArguments{
		Name: "s3", Endpoint: srv.URL, Bucket: "bucket", Region: "us-east-1",
		NoBucketValidation: true, KeyID: "id", KeySecret: "secret",
		Concurrency: 1, MaxConnsPerHost: 1,
	}, DisabledCacheConfig, nil, true, true)
	require.NoError(t, err)
	defer fs.Close(ctx)
	t.Setenv("TMPDIR", t.TempDir()+"/missing")
	var stream io.ReadCloser
	v := IOVector{FilePath: "object", Policy: SkipAllCache, Entries: []IOEntry{
		{Size: 2},
		{Offset: 4, Size: -1, ReadCloserForRead: &stream},
		{Offset: 2, Size: 2},
	}}
	if err := fs.Read(ctx, &v); err != nil {
		v.ReleaseReadResultOnError()
		t.Fatal(err)
	}
	defer v.Release()
	defer stream.Close()
	require.EqualValues(t, 2, gets.Load())
	require.Len(t, fs.storageSlots.semaphore, 1)
	require.Equal(t, "ab", string(v.Entries[0].Data))
	require.Equal(t, "cd", string(v.Entries[2].Data))
	body, err := io.ReadAll(stream)
	require.NoError(t, err)
	require.Equal(t, "ef", string(body))
}

// Use the actual SDK transport with a small limit. A peer can hold a
// connection without acquiring a storage permit, as signed HTTP reads do.
func TestS3FSSharedStreamPressure(t *testing.T) {
	serve := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.ServeContent(w, r, "object", time.Time{}, strings.NewReader("abcdef"))
	})
	srv, other := httptest.NewServer(serve), httptest.NewServer(serve)
	defer srv.Close()
	defer other.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	fs, err := NewS3FS(ctx, ObjectStorageArguments{
		Name: "s3", Endpoint: srv.URL, Bucket: "bucket", Region: "us-east-1",
		NoBucketValidation: true, KeyID: "id", KeySecret: "secret",
		Concurrency: 3, MaxConnsPerHost: 2,
	}, DisabledCacheConfig, nil, true, true)
	require.NoError(t, err)
	defer fs.Close(ctx)
	client := fs.rawStorage.(*AwsSDKv2).client.Options().HTTPClient
	hold := func(endpoint string) io.ReadCloser {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
		require.NoError(t, err)
		resp, err := client.Do(req)
		require.NoError(t, err)
		return resp.Body
	}
	check := func(wantLive int) {
		t.Helper()
		var a, b io.ReadCloser
		v := IOVector{FilePath: "object", Policy: SkipAllCache, Entries: []IOEntry{
			{Size: 1, ReadCloserForRead: &a},
			{Offset: 1, Size: 1, ReadCloserForRead: &b},
		}}
		if err := fs.Read(ctx, &v); err != nil {
			v.ReleaseReadResultOnError()
			t.Fatal(err)
		}
		defer v.Release()
		defer a.Close()
		defer b.Close()
		require.Len(t, fs.storageSlots.semaphore, wantLive)
		for i, r := range []io.Reader{b, a} {
			data, err := io.ReadAll(r)
			require.NoError(t, err)
			require.Equal(t, []string{"b", "a"}[i], string(data))
		}
	}
	foreign := hold(other.URL)
	defer foreign.Close()
	check(2) // An unrelated origin has its own connection limit.
	peer := hold(srv.URL)
	defer peer.Close()
	check(1) // One connection left on this origin.
	_, err = io.Copy(io.Discard, peer)
	require.NoError(t, err)
	check(2) // EOF returns the connection before Close.
	require.NoError(t, peer.Close())
	next := hold(srv.URL)
	defer next.Close()
	check(1) // Closing an already drained body did not release twice.
	require.NoError(t, next.Close())
	check(2) // Early Close also returns capacity.
}

func TestS3FSStreamPressurePreservesSourceErrors(t *testing.T) {
	s := &progressStorage{open: func(_ context.Context, offset int64) io.Reader {
		if offset == 0 {
			return strings.NewReader("a")
		}
		return io.MultiReader(strings.NewReader("b"), iotest.ErrReader(io.ErrClosedPipe))
	}}
	fs, sem := progressFS(s)
	var first, second io.ReadCloser
	v := IOVector{FilePath: "obj", Policy: SkipAllCache, Entries: []IOEntry{
		{Size: 1, ReadCloserForRead: &first},
		{Offset: 1, Size: -1, ReadCloserForRead: &second},
		{Offset: 2, Size: 1},
	}}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.ErrorIs(t, fs.Read(ctx, &v), io.ErrClosedPipe)
	require.NotNil(t, first)
	require.Nil(t, second)
	require.EqualValues(t, 2, s.opens.Load())
	v.ReleaseReadResultOnError()
	require.Equal(t, s.opens.Load(), s.closes.Load())
	require.Empty(t, sem.semaphore)
}

func TestS3StreamReplaysShareFile(t *testing.T) {
	ctx := t.Context()
	var replays s3StreamReplays
	save := func(value string, size int64) io.ReadCloser {
		t.Helper()
		src := io.NopCloser(strings.NewReader(value))
		replay, err := replays.save(ctx, src, size)
		require.NoError(t, err)
		return replay
	}
	a := save("first", -1)
	file := replays.file
	b := save("second", rangeReadSmall+1)
	require.Same(t, file, replays.file)

	// A subsequent partial write must not become part of the prior section.
	bad := io.MultiReader(strings.NewReader("partial"), iotest.ErrReader(io.ErrClosedPipe))
	r, err := replays.save(ctx, io.NopCloser(bad), -1)
	require.ErrorIs(t, err, io.ErrClosedPipe)
	require.Nil(t, r)
	replays.close()
	require.EqualValues(t, 2, file.refs.Load())

	var wg sync.WaitGroup
	for reader, want := range map[io.ReadCloser]string{a: "first", b: "second"} {
		wg.Go(func() {
			data, err := io.ReadAll(reader)
			if err != nil || string(data) != want {
				t.Errorf("read %q, want %q, err %v", data, want, err)
			}
			if err := reader.Close(); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	require.Zero(t, file.refs.Load())
	_, err = file.Stat()
	require.ErrorIs(t, err, os.ErrClosed)
}

func TestS3StreamReplaySmallRange(t *testing.T) {
	var replays s3StreamReplays
	payload := bytes.Repeat([]byte("a"), rangeReadSmall)
	reader, err := replays.save(t.Context(), io.NopCloser(bytes.NewReader(payload)), rangeReadSmall)
	require.NoError(t, err)
	require.Nil(t, replays.file)
	data, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.Equal(t, payload, data)
	require.NoError(t, reader.Close())

	// Preserve an error returned with the last byte of a bounded source.
	bad := readerFunc(func(p []byte) (int, error) { return copy(p, "abc"), io.ErrClosedPipe })
	reader, err = replays.save(t.Context(), io.NopCloser(bad), 3)
	require.ErrorIs(t, err, io.ErrClosedPipe)
	require.Nil(t, reader)
}

func stalledBody(ctx context.Context) io.Reader {
	return io.MultiReader(strings.NewReader("x"), readerFunc(func([]byte) (int, error) {
		<-ctx.Done()
		return 0, ctx.Err()
	}))
}

func TestS3FSBufferedReadStall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// One window finishes, the other stops part way through its response.
		// Both must come from the new attempt, including the sparse window.
		const far = 9 << 20
		var near, distant atomic.Int32
		s := &progressStorage{open: func(ctx context.Context, start int64) io.Reader {
			if start == 0 {
				if near.Add(1) == 1 {
					return strings.NewReader("old")
				}
				return strings.NewReader("new")
			}
			if distant.Add(1) == 1 {
				return stalledBody(ctx)
			}
			return strings.NewReader("ok")
		}}
		fs, sem := progressFS(s)
		v := &IOVector{FilePath: "object", Policy: SkipFullFilePreloads,
			Entries: []IOEntry{{Size: 1}, {Offset: 2, Size: 1}, {Offset: far, Size: 2}}}
		defer v.Release()
		key := fs.readMergeKey(v)
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- fs.Read(ctx, v) }()
		synctest.Wait()
		finish, generation := fs.ioMerger.merge(key)
		require.Nil(t, finish)
		require.Len(t, sem.semaphore, 1)
		require.NoError(t, <-done)
		require.NoError(t, ctx.Err())
		select {
		case <-generation:
		default:
			t.Fatal("merge waiter still blocked")
		}
		require.Empty(t, sem.semaphore)
		require.EqualValues(t, 4, s.opens.Load())
		require.Equal(t, s.opens.Load(), s.closes.Load())
		require.Equal(t, "n", string(v.Entries[0].Data))
		require.Equal(t, "w", string(v.Entries[1].Data))
		require.Equal(t, "ok", string(v.Entries[2].Data))
	})
}

func TestS3FSBufferedReadBudget(t *testing.T) {
	for _, tc := range []struct {
		name     string
		deadline time.Duration
		attempts int32
		want     error
	}{
		{"repeated stall", time.Minute, 2, errBufferedReadStalled},
		{"caller deadline", time.Second, 1, context.DeadlineExceeded},
		{"deadline during retry", readWriteTimeout + time.Second, 2, context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := &progressStorage{open: func(ctx context.Context, _ int64) io.Reader { return stalledBody(ctx) }}
				fs, sem := progressFS(s)
				cache := new(publicationVectorCache)
				v := &IOVector{FilePath: "object", Policy: SkipFullFilePreloads,
					Entries: []IOEntry{{Size: 2}}, Caches: []IOVectorCache{cache}}
				defer v.Release()
				ctx, cancel := context.WithTimeout(t.Context(), tc.deadline)
				defer cancel()
				err := fs.Read(ctx, v)
				require.ErrorIs(t, err, tc.want)
				if tc.want == errBufferedReadStalled {
					require.NoError(t, ctx.Err())
				}
				require.Equal(t, tc.attempts, s.opens.Load())
				require.Equal(t, s.opens.Load(), s.closes.Load())
				require.Empty(t, sem.semaphore)
				require.False(t, fs.ioMerger.IsMerging(fs.readMergeKey(v)))
				require.Empty(t, v.Entries[0].Data)
				require.False(t, v.Entries[0].done)
				require.Zero(t, cache.updates.Load())
			})
		})
	}
}

func TestS3FSBufferedReadProgress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		chunk := bytes.Repeat([]byte{'a'}, 64<<10)
		s := &progressStorage{open: func(ctx context.Context, _ int64) io.Reader {
			time.Sleep(readWriteTimeout + time.Second) // admission and headers
			next := func() io.Reader {
				return io.MultiReader(readerFunc(func([]byte) (int, error) {
					select {
					case <-ctx.Done():
						return 0, ctx.Err()
					case <-time.After(readWriteTimeout * 3 / 4):
						return 0, io.EOF
					}
				}), bytes.NewReader(chunk))
			}
			return io.MultiReader(next(), next(), next())
		}}
		fs, sem := progressFS(s)
		v := &IOVector{FilePath: "object", Policy: SkipFullFilePreloads, Entries: []IOEntry{{Size: int64(len(chunk) * 3)}}}
		defer v.Release()
		require.NoError(t, fs.Read(t.Context(), v))
		require.Equal(t, bytes.Repeat(chunk, 3), v.Entries[0].Data)
		require.EqualValues(t, 1, s.opens.Load())
		require.Equal(t, s.opens.Load(), s.closes.Load())
		require.Empty(t, sem.semaphore)
	})
}

func TestS3FSBufferedReadTrickle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &progressStorage{open: func(ctx context.Context, _ int64) io.Reader {
			return readerFunc(func(p []byte) (int, error) {
				select {
				case <-ctx.Done():
					return 0, ctx.Err()
				case <-time.After(3 * time.Second):
					return copy(p, "x"), nil
				}
			})
		}}
		fs, sem := progressFS(s)
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		v := &IOVector{FilePath: "object", Policy: SkipFullFilePreloads, Entries: []IOEntry{{Size: 1024}}}
		defer v.Release()
		start := time.Now()
		require.ErrorIs(t, fs.Read(ctx, v), errBufferedReadStalled)
		require.Equal(t, 2*readWriteTimeout, time.Since(start))
		require.Empty(t, v.Entries[0].Data)
		require.EqualValues(t, 2, s.closes.Load())
		require.Empty(t, sem.semaphore)
	})
}

// A failed read can leave the caller's scratch in Data. A later reader must
// go back to storage instead of finding those bytes in the range cache.
func TestS3FSBufferedReadFailureSkipsCache(t *testing.T) {
	ctx := t.Context()
	fs, err := NewS3FS(ctx, ObjectStorageArguments{
		Name: "s3", Endpoint: "disk", Bucket: t.TempDir(),
	}, CacheConfig{
		DiskPath: ptrTo(t.TempDir()), DiskCapacity: ptrTo[toml.ByteSize](32 << 20),
		MemoryCapacity: ptrTo[toml.ByteSize](0),
	}, nil, false, true)
	require.NoError(t, err)
	defer fs.Close(ctx)
	fs.asyncUpdate = false
	s := &progressStorage{open: func(context.Context, int64) io.Reader { return iotest.ErrReader(io.ErrUnexpectedEOF) }}
	fs.storage = s
	v := &IOVector{FilePath: "object", Policy: SkipFullFilePreloads, Entries: []IOEntry{{Size: 2, Data: []byte("xx")}}}
	defer v.Release()
	require.ErrorIs(t, fs.Read(ctx, v), io.ErrUnexpectedEOF)
	s.open = func(context.Context, int64) io.Reader { return strings.NewReader("ok") }
	for i := 0; i < 2; i++ {
		next := &IOVector{FilePath: "object", Policy: SkipFullFilePreloads, Entries: []IOEntry{{Size: 2}}}
		defer next.Release()
		require.NoError(t, fs.Read(ctx, next))
		require.Equal(t, "ok", string(next.Entries[0].Data))
	}
	require.EqualValues(t, 2, s.opens.Load())
}
