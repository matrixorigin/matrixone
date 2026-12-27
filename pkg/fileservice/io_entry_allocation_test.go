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
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type limitedReadAllocator struct {
	successes int
	calls     int
	releases  int
}

func (a *limitedReadAllocator) Allocate(size uint64, _ malloc.Hints) ([]byte, malloc.Deallocator, error) {
	a.calls++
	if a.calls > a.successes {
		return nil, nil, syscall.ENOMEM
	}
	return make([]byte, size), malloc.FuncDeallocator(func() { a.releases++ }), nil
}

func TestIOEntryReadBufferAllocation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "input")
	require.NoError(t, os.WriteFile(path, []byte("x"), 0o600))

	t.Run("existing_buffer", func(t *testing.T) {
		file, err := os.Open(path)
		require.NoError(t, err)
		defer file.Close()

		allocator := new(limitedReadAllocator)
		ctx := context.WithValue(context.Background(), ioEntryAllocatorKey{}, allocator)
		entry := IOEntry{Size: 1, Data: make([]byte, 0, 1)}
		require.NoError(t, entry.ReadFromOSFile(ctx, file, nil))
		require.Equal(t, []byte("x"), entry.Data)
		require.True(t, entry.done)
		require.Zero(t, allocator.calls)
	})

	t.Run("needs_buffer", func(t *testing.T) {
		file, err := os.Open(path)
		require.NoError(t, err)
		defer file.Close()

		allocator := new(limitedReadAllocator)
		ctx := context.WithValue(context.Background(), ioEntryAllocatorKey{}, allocator)
		entry := IOEntry{Size: 1}
		require.ErrorIs(t, entry.ReadFromOSFile(ctx, file, nil), syscall.ENOMEM)
		require.Equal(t, 1, allocator.calls)
		require.False(t, entry.done)
		require.Nil(t, entry.Data)
		require.Nil(t, entry.resources)
		offset, err := file.Seek(0, io.SeekCurrent)
		require.NoError(t, err)
		require.Zero(t, offset)
	})
}

func TestS3FSReadDiskCacheAllocationFailure(t *testing.T) {
	ctx := t.Context()
	fs, err := NewS3FS(ctx, ObjectStorageArguments{
		Name:     "s3",
		Endpoint: "disk",
		Bucket:   t.TempDir(),
	}, CacheConfig{
		DiskPath:     ptrTo(t.TempDir()),
		DiskCapacity: ptrTo[toml.ByteSize](1 << 20),
	}, nil, false, false)
	require.NoError(t, err)
	t.Cleanup(func() { fs.Close(ctx) })

	for _, tc := range []struct {
		name      string
		cached    bool
		truncated bool
		exhausted bool
	}{
		{name: "persistent_enomem", cached: true, exhausted: true},
		{name: "cache_miss"},
		{name: "short_cache_read", cached: true, truncated: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := tc.name
			require.NoError(t, fs.Write(ctx, IOVector{
				FilePath: path,
				Entries:  []IOEntry{{Size: 1, Data: []byte("x")}},
				Policy:   SkipAllCache,
			}))
			if tc.cached {
				require.NoError(t, fs.PrefetchFile(ctx, path))
				fs.diskCache.Flush(ctx)
			}
			if tc.truncated {
				require.NoError(t, os.Truncate(fs.diskCache.pathForFile(path), 0))
			}

			readAllocator := &limitedReadAllocator{successes: 1}
			copyAllocator := &limitedReadAllocator{successes: 1}
			if tc.exhausted {
				readAllocator.successes = 0
				copyAllocator.successes = 0
			}
			cacheAllocator := &bytesAllocator{allocator: copyAllocator}
			vector := &IOVector{
				FilePath: path,
				Policy:   SkipMemoryCache | SkipDiskCacheWrites | SkipFullFilePreloads,
				Entries: []IOEntry{{
					Size: 1,
					ToCacheData: CacheDataConstructor{Decode: func(ctx context.Context, r io.Reader, data []byte, _ CacheDataAllocator) (fscache.Data, error) {
						return CacheOriginalData.Decode(ctx, r, data, cacheAllocator)
					}},
				}},
			}
			t.Cleanup(vector.Release)
			counters := new(perfcounter.CounterSet)
			readCtx := perfcounter.WithCounterSet(context.WithValue(ctx, ioEntryAllocatorKey{}, readAllocator), counters)
			err := fs.Read(readCtx, vector)
			entry := &vector.Entries[0]

			if tc.exhausted {
				require.ErrorIs(t, err, syscall.ENOMEM)
				require.False(t, entry.done)
				require.Nil(t, entry.Data)
				require.Nil(t, entry.CachedData)
				require.Nil(t, entry.resources)
				require.Equal(t, 1, readAllocator.calls)
				require.Zero(t, copyAllocator.calls)
				require.Zero(t, counters.FileService.S3.Get.Load())
				return
			}

			require.NoError(t, err)
			require.NotNil(t, entry.CachedData)
			require.Equal(t, []byte("x"), entry.CachedData.Bytes())
			require.Equal(t, 1, copyAllocator.calls)
			require.EqualValues(t, 1, counters.FileService.S3.Get.Load())
			if tc.truncated {
				require.Equal(t, 1, readAllocator.calls)
				require.Equal(t, 1, readAllocator.releases)
			} else {
				require.Zero(t, readAllocator.calls)
			}
		})
	}

	for _, tc := range []struct {
		name string
		data []byte
	}{
		{name: "partial_hit_retry_owned_buffer"},
		{name: "partial_hit_retry_caller_buffer", data: make([]byte, 1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := tc.name
			require.NoError(t, fs.Write(ctx, IOVector{
				FilePath: path,
				Entries:  []IOEntry{{Size: 2, Data: []byte("xy")}},
				Policy:   SkipAllCache,
			}))
			require.NoError(t, fs.PrefetchFile(ctx, path))
			fs.diskCache.Flush(ctx)

			ownedBuffers := 0
			if tc.data == nil {
				ownedBuffers = 1
			}
			firstRead := &limitedReadAllocator{successes: ownedBuffers}
			var reader io.ReadCloser
			vector := &IOVector{
				FilePath: path,
				Policy:   SkipMemoryCache | SkipDiskCacheWrites | SkipFullFilePreloads,
				Entries: []IOEntry{
					{Size: 1, Data: tc.data, ReadCloserForRead: &reader},
					{Offset: 1, Size: 1},
				},
			}
			t.Cleanup(vector.ReleaseReadResultOnError)
			firstCtx := context.WithValue(ctx, ioEntryAllocatorKey{}, firstRead)
			require.ErrorIs(t, fs.Read(firstCtx, vector), syscall.ENOMEM)
			entry := &vector.Entries[0]
			require.True(t, entry.done)
			require.Equal(t, []byte("x"), entry.Data)
			require.NotNil(t, reader)
			require.False(t, vector.Entries[1].done)
			require.Equal(t, ownedBuffers+1, firstRead.calls)
			firstReader := reader.(*bytesReadCloser)

			vector.ReleaseReadResultOnError()
			require.False(t, entry.done)
			require.Nil(t, entry.resources)
			require.Equal(t, ownedBuffers, firstRead.releases)
			if tc.data == nil {
				require.Nil(t, entry.Data)
				require.Nil(t, reader)
				require.Nil(t, firstReader.reader.Load(), "detach before freeing the disk buffer")
			} else {
				require.Same(t, &tc.data[0], &entry.Data[0])
				require.Same(t, firstReader, reader)
				require.NotNil(t, firstReader.reader.Load())
				require.NoError(t, reader.Close())
			}

			retry := &limitedReadAllocator{successes: ownedBuffers + 1}
			retryCtx := context.WithValue(ctx, ioEntryAllocatorKey{}, retry)
			require.NoError(t, fs.Read(retryCtx, vector))
			require.Equal(t, ownedBuffers+1, retry.calls)
			require.NotNil(t, reader)
			got, err := io.ReadAll(reader)
			require.NoError(t, err)
			require.Equal(t, []byte("x"), got)
			require.NoError(t, reader.Close())
			require.Equal(t, []byte("y"), vector.Entries[1].Data)
			vector.ReleaseReadResultOnError()
			require.Equal(t, ownedBuffers, firstRead.releases)
			require.Equal(t, ownedBuffers+1, retry.releases)
		})
	}
}

func TestLocalFSReadBufferAllocationRollback(t *testing.T) {
	ctx := context.Background()
	fs, err := NewLocalFS(ctx, "local", t.TempDir(), DisabledCacheConfig, nil)
	require.NoError(t, err)
	t.Cleanup(func() { fs.Close(ctx) })

	const path = "input"
	require.NoError(t, fs.Write(ctx, IOVector{
		FilePath: path,
		Entries:  []IOEntry{{Size: 2, Data: []byte("xy")}},
	}))

	allocator := &limitedReadAllocator{successes: 1}
	vector := &IOVector{
		FilePath: path,
		Entries:  []IOEntry{{Size: 1}, {Offset: 1, Size: 1}},
	}
	t.Cleanup(func() {
		vector.Release()
		assert.Equal(t, 1, allocator.releases)
	})

	readCtx := context.WithValue(ctx, ioEntryAllocatorKey{}, allocator)
	require.ErrorIs(t, fs.Read(readCtx, vector), syscall.ENOMEM)
	require.Equal(t, 2, allocator.calls)
	require.Equal(t, 1, allocator.releases)
	require.Nil(t, vector.Entries[0].Data)
	require.Nil(t, vector.Entries[0].resources)
	require.False(t, vector.Entries[1].done)
}

func TestLocalFSReadPublishesReusedDataOnSuccess(t *testing.T) {
	ctx := context.Background()
	fs, err := NewLocalFS(ctx, "local", t.TempDir(), DisabledCacheConfig, nil)
	require.NoError(t, err)
	t.Cleanup(func() { fs.Close(ctx) })

	const path = "input"
	require.NoError(t, fs.Write(ctx, IOVector{
		FilePath: path,
		Entries:  []IOEntry{{Size: 2, Data: []byte("xy")}},
	}))

	conversionErr := errors.New("cache conversion failed")
	for _, tc := range []struct {
		name    string
		size    int64
		convert func(context.Context, io.Reader, []byte, CacheDataAllocator) (fscache.Data, error)
		wantErr error
	}{
		{name: "success", size: 2},
		{name: "short_read", size: 3, wantErr: io.ErrUnexpectedEOF},
		{
			name: "conversion_error",
			size: 2,
			convert: func(context.Context, io.Reader, []byte, CacheDataAllocator) (fscache.Data, error) {
				return nil, conversionErr
			},
			wantErr: conversionErr,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reserved := []byte("abc")[:1]
			vector := &IOVector{
				FilePath: path,
				Entries:  []IOEntry{{Size: tc.size, Data: reserved, ToCacheData: CacheDataConstructor{Decode: tc.convert}}},
			}
			t.Cleanup(vector.Release)

			allocator := new(limitedReadAllocator)
			readCtx := context.WithValue(ctx, ioEntryAllocatorKey{}, allocator)
			err := fs.Read(readCtx, vector)
			entry := &vector.Entries[0]
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				require.Len(t, entry.Data, len(reserved))
				require.False(t, entry.done)
				require.Nil(t, entry.CachedData)
			} else {
				require.NoError(t, err)
				require.Equal(t, []byte("xy"), entry.Data)
			}
			require.Same(t, &reserved[0], &entry.Data[0])
			require.Zero(t, allocator.calls)
		})
	}
}

func TestStreamConversionOnClose(t *testing.T) {
	for _, tc := range []struct {
		name      string
		size      int64
		readAll   bool
		wantValue bool
		wantErr   error
	}{
		{"close after a prefix", 3, false, false, nil},
		{"unknown length prefix", -1, false, false, nil},
		{"confirmed EOF", -1, true, true, nil},
		{"short source", 4, true, false, io.ErrUnexpectedEOF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var rc io.ReadCloser
			e := IOEntry{Size: tc.size, ReadCloserForRead: &rc, ToCacheData: CacheOriginalData}
			e.setReadCloser(t.Context(), io.NopCloser(strings.NewReader("abc")), DefaultCacheDataAllocator())
			if tc.readAll {
				_, err := io.Copy(io.Discard, rc)
				require.ErrorIs(t, err, tc.wantErr)
			} else {
				_, err := io.ReadFull(rc, make([]byte, 1))
				require.NoError(t, err)
			}
			require.ErrorIs(t, rc.Close(), tc.wantErr)
			value := e.CachedData
			require.ErrorIs(t, rc.Close(), tc.wantErr)
			require.Equal(t, value, e.CachedData)
			if tc.wantValue {
				require.NotNil(t, value)
				defer value.Release()
				require.Equal(t, "abc", string(value.Bytes()))
			} else {
				require.Nil(t, value)
			}
		})
	}

	t.Run("close unblocks an active read", func(t *testing.T) {
		r, w := io.Pipe()
		defer w.Close()
		started := make(chan struct{})
		done := make(chan error, 1)
		var rc io.ReadCloser
		e := IOEntry{Size: -1, ReadCloserForRead: &rc, ToCacheData: CacheOriginalData}
		e.setReadCloser(t.Context(), &readCloser{r: readerFunc(func(b []byte) (int, error) {
			close(started)
			return r.Read(b)
		}), closeFunc: r.Close}, DefaultCacheDataAllocator())
		go func() {
			_, err := rc.Read(make([]byte, 1))
			done <- err
		}()
		<-started
		require.ErrorIs(t, rc.Close(), io.ErrClosedPipe)
		require.ErrorIs(t, <-done, io.ErrClosedPipe)
		require.Nil(t, e.CachedData)
	})
}

func TestIOEntryRawOutputAfterFailedBatch(t *testing.T) {
	// The first disk hit owns a replacement buffer. The second read falls
	// short after allocating its own. Neither may lose the raw destination.
	a := &limitedReadAllocator{successes: 4}
	ctx := context.WithValue(t.Context(), ioEntryAllocatorKey{}, a)
	v := IOVector{Entries: []IOEntry{
		{Size: 2, Data: []byte{}, ToCacheData: CacheOriginalData},
		{Size: 2, Data: []byte("?"), ToCacheData: CacheOriginalData},
	}}
	defer v.Release()
	read := func(index int, data string) error {
		return v.Entries[index].readFrom(ctx, strings.NewReader(data), DefaultCacheDataAllocator())
	}
	require.NoError(t, read(0, "ab"))
	require.ErrorIs(t, read(1, "c"), io.ErrUnexpectedEOF)
	v.ReleaseReadResultOnError()
	require.Equal(t, 2, a.releases)
	require.Equal(t, []byte{}, v.Entries[0].Data)
	require.Zero(t, cap(v.Entries[0].Data))
	require.Equal(t, []byte("?"), v.Entries[1].Data)

	for idx, want := range []string{"ef", "gh"} {
		require.NoError(t, read(idx, want))
		require.Equal(t, []byte(want), v.Entries[idx].Data)
		require.Equal(t, []byte(want), v.Entries[idx].CachedData.Bytes())
	}
}

// A retry can switch from a borrowed range to an allocated disk hit.
// Only the value-only entry may be satisfied by the memory cache.
func TestS3FSRawOutputAcrossCacheRetries(t *testing.T) {
	ctx := t.Context()
	fs, err := NewS3FS(ctx, ObjectStorageArguments{
		Name: "s3", Endpoint: "disk", Bucket: t.TempDir(),
	}, CacheConfig{
		MemoryCapacity: ptrTo[toml.ByteSize](1 << 20),
		DiskPath:       ptrTo(t.TempDir()),
		DiskCapacity:   ptrTo[toml.ByteSize](1 << 20),
	}, nil, false, true)
	require.NoError(t, err)
	defer fs.Close(ctx)
	require.NoError(t, fs.Write(ctx, IOVector{
		FilePath: "obj", Policy: SkipAllCache,
		Entries: []IOEntry{{Size: 9, Data: []byte("abcdefghi")}},
	}))
	request := func() IOVector {
		return IOVector{FilePath: "obj", Policy: SkipFullFilePreloads, Entries: []IOEntry{
			{Size: 4, Data: make([]byte, 1), ToCacheData: CacheOriginalData},
			{Offset: 4, Size: 4, ToCacheData: CacheOriginalData},
		}}
	}
	v := request()
	defer v.Release()
	fault := errors.New("writer failed")
	var calls int
	v.Entries = append(v.Entries, IOEntry{Offset: 8, Size: 1, WriterForRead: writerFunc(func(p []byte) (int, error) {
		calls++
		if calls <= 2 {
			return 0, fault
		}
		return len(p), nil
	})})

	require.ErrorIs(t, fs.Read(ctx, &v), fault)
	require.Equal(t, []byte("abcd"), v.Entries[0].Data)
	v.ReleaseReadResultOnError()
	require.NotNil(t, v.Entries[0].Data)
	require.Nil(t, v.Entries[1].Data)

	warm := request()
	require.NoError(t, fs.Read(ctx, &warm))
	warm.Release()
	fs.diskCache.Flush(ctx)
	require.ErrorIs(t, fs.Read(ctx, &v), fault)
	require.Same(t, fs.diskCache, v.Entries[0].fromCache)
	require.NotNil(t, v.Entries[0].resources)
	require.Same(t, fs.memCache, v.Entries[1].fromCache)
	v.ReleaseReadResultOnError()

	require.NoError(t, fs.Read(ctx, &v))
	require.Equal(t, []byte("abcd"), v.Entries[0].Data)
	require.Equal(t, []byte("abcd"), v.Entries[0].CachedData.Bytes())
	require.Nil(t, v.Entries[1].Data)
	require.Equal(t, []byte("efgh"), v.Entries[1].CachedData.Bytes())
}

func TestFailedReadReleasesStreamAndConversion(t *testing.T) {
	var stream io.ReadCloser
	previous := &readCloser{closeFunc: func() error {
		t.Error("closed a stream not installed by this read")
		return nil
	}}
	var untouched io.ReadCloser = previous
	v := IOVector{Entries: []IOEntry{
		{Size: 3, ReadCloserForRead: &stream, ToCacheData: CacheOriginalData},
		{Size: 1, ReadCloserForRead: &untouched},
	}}
	closes := 0
	v.Entries[0].setReadCloser(t.Context(), &readCloser{
		r: strings.NewReader("abc"),
		closeFunc: func() error {
			closes++
			return nil
		},
	}, DefaultCacheDataAllocator())
	// The caller consumed the first entry before cleaning up the failed
	// batch. Closing the stream now completes its pending conversion.
	data, err := io.ReadAll(stream)
	require.NoError(t, err)
	require.Equal(t, []byte("abc"), data)
	v.ReleaseReadResultOnError()
	require.Nil(t, stream)
	require.Nil(t, v.Entries[0].CachedData)
	require.Same(t, previous, untouched)
	v.ReleaseReadResultOnError()
	require.Equal(t, 1, closes)
}

func TestFailedDiskReadOwnsOnlyItsPublishedReader(t *testing.T) {
	allocator := &limitedReadAllocator{successes: 2}
	ctx := context.WithValue(t.Context(), ioEntryAllocatorKey{}, allocator)
	var out io.ReadCloser
	v := IOVector{Entries: []IOEntry{{Size: 3, ReadCloserForRead: &out}}}
	entry := &v.Entries[0]
	require.NoError(t, entry.readFrom(ctx, strings.NewReader("abc"), nil))
	original := out.(*bytesReadCloser)
	replacement := newBytesReadCloser([]byte("xyz"))
	defer replacement.Close()
	out = replacement

	// Even when the slot changes, detach the original reader before
	// deallocating its backing buffer. Leave the new reader alone.
	v.ReleaseReadResultOnError()
	v.ReleaseReadResultOnError()
	require.Nil(t, original.reader.Load())
	require.Same(t, replacement, out)
	require.Equal(t, 1, allocator.releases)

	// A short read fails before publishing any reader.
	require.ErrorIs(t, entry.readFrom(ctx, strings.NewReader("a"), nil), io.ErrUnexpectedEOF)
	v.ReleaseReadResultOnError()
	require.Same(t, replacement, out)
	require.Equal(t, 2, allocator.releases)
	got, err := io.ReadAll(out)
	require.NoError(t, err)
	require.Equal(t, "xyz", string(got))
}

func TestIOEntryRollbackDoesNotReleaseReplacement(t *testing.T) {
	allocator := &limitedReadAllocator{successes: 2}
	ctx := context.WithValue(t.Context(), ioEntryAllocatorKey{}, allocator)
	v := IOVector{Entries: []IOEntry{{Size: 1, Data: []byte{}}}}
	entry := &v.Entries[0]
	rollback, err := entry.prepareData(ctx)
	require.NoError(t, err)

	entry.Size = 3
	require.NoError(t, entry.readFrom(ctx, strings.NewReader("new"), nil))
	require.Equal(t, 1, allocator.releases)

	// A deferred cleanup for the first allocation no longer owns this entry.
	err = io.ErrUnexpectedEOF
	rollback(&err)
	require.Equal(t, "new", string(entry.Data))
	require.Equal(t, 1, allocator.releases)
	v.ReleaseReadResultOnError()
	v.ReleaseReadResultOnError()
	require.NotNil(t, entry.Data, "a retry still requests raw bytes")
	require.Zero(t, cap(entry.Data), "the released backing must not be reused")
	require.Nil(t, entry.resources)
	require.Equal(t, 2, allocator.releases)
}

func TestIOEntryStreamCleanupPreservesBufferRollback(t *testing.T) {
	allocator := &limitedReadAllocator{successes: 1}
	ctx := context.WithValue(t.Context(), ioEntryAllocatorKey{}, allocator)
	var out io.ReadCloser
	v := IOVector{Entries: []IOEntry{{Size: 3, ReadCloserForRead: &out}}}
	entry := &v.Entries[0]
	rollback, err := entry.prepareData(ctx)
	require.NoError(t, err)
	entry.publishBytesReader(entry.Data)
	copied := IOVector{Entries: []IOEntry{*entry}}

	v.ReleaseReadResultOnError()
	require.Nil(t, out)
	require.Zero(t, allocator.releases, "only the rollback owns the unfinished buffer")
	err = io.ErrUnexpectedEOF
	rollback(&err)
	require.Nil(t, entry.Data)
	require.Equal(t, 1, allocator.releases)
	copied.Release()
	require.Equal(t, 1, allocator.releases, "copies share a single buffer release")
}

func TestFailedReadDoesNotCloseReusedOutput(t *testing.T) {
	ctx := t.Context()
	fs, err := NewMemoryFS("memory", DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer fs.Close(ctx)
	require.NoError(t, fs.Write(ctx, IOVector{
		FilePath: "object", Entries: []IOEntry{{Size: 6, Data: []byte("abcdef")}},
	}))

	var out io.ReadCloser
	first := IOVector{FilePath: "object", Entries: []IOEntry{
		{Size: 3, ReadCloserForRead: &out},
		{Offset: 6, Size: 1},
	}}
	require.Error(t, fs.Read(ctx, &first))
	original := out
	require.NotNil(t, original)

	next := IOVector{FilePath: "object", Entries: []IOEntry{
		{Offset: 3, Size: 3, ReadCloserForRead: &out},
	}}
	require.NoError(t, fs.Read(ctx, &next))
	defer next.Release()
	current := out
	require.NotNil(t, current)
	defer current.Close()

	first.ReleaseReadResultOnError()
	first.ReleaseReadResultOnError()
	require.Same(t, current, out)
	_, err = original.Read(make([]byte, 1))
	require.ErrorIs(t, err, io.EOF)
	got, err := io.ReadAll(out)
	require.NoError(t, err)
	require.Equal(t, "def", string(got))
}

func TestFailedReadDoesNotCloseCopiedEntryReader(t *testing.T) {
	for _, backend := range []string{"MEM", "DISK", "DISK-ETL", "S3"} {
		t.Run(backend, func(t *testing.T) {
			ctx := t.Context()
			fs := newReadContractFS(t, backend, t.TempDir(), false)
			require.NoError(t, fs.Write(ctx, IOVector{
				FilePath: "object", Entries: []IOEntry{{Size: 6, Data: []byte("abcdef")}},
			}))

			var first, second io.ReadCloser
			v := IOVector{FilePath: "object", Entries: []IOEntry{
				{Size: 3, ReadCloserForRead: &first},
				{Offset: 3, Size: 1, WriterForRead: writerFunc(func([]byte) (int, error) {
					return 0, io.ErrClosedPipe
				})},
			}}
			require.ErrorIs(t, fs.Read(ctx, &v), io.ErrClosedPipe)
			require.NotNil(t, first)
			defer first.Close()

			// Reuse the range descriptor with an independent output slot.
			next := IOVector{FilePath: v.FilePath, Entries: []IOEntry{v.Entries[0]}}
			next.Entries[0].Offset = 3
			next.Entries[0].ReadCloserForRead = &second
			require.NoError(t, fs.Read(ctx, &next))
			defer next.Release()
			require.NotNil(t, second)
			defer second.Close()

			v.ReleaseReadResultOnError()
			require.Nil(t, first)
			got, err := io.ReadAll(second)
			require.NoError(t, err)
			require.Equal(t, "def", string(got))
		})
	}
}
