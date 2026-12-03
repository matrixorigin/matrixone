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
		require.Nil(t, entry.releaseData)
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
				require.Nil(t, entry.releaseData)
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

			vector.ReleaseReadResultOnError()
			require.False(t, entry.done)
			require.Nil(t, entry.releaseData)
			require.Equal(t, ownedBuffers, firstRead.releases)
			if tc.data == nil {
				require.Nil(t, entry.Data)
				require.Nil(t, reader)
			} else {
				require.Same(t, &tc.data[0], &entry.Data[0])
				require.NotNil(t, reader)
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
	require.Nil(t, vector.Entries[0].releaseData)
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
