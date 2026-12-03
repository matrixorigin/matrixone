// Copyright 2022 Matrix Origin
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
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"io/fs"
	mrand "math/rand"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	metric "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	promtest "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func countLoggedEvents(ctx context.Context, ev stringRef) int {
	logger, _ := ctx.Value(EventLoggerKey).(*eventLogger)
	if logger == nil {
		return 0
	}
	logger.mu.Lock()
	defer logger.mu.Unlock()

	var count int
	for _, event := range *logger.events {
		if event.ev == ev {
			count++
		}
	}
	return count
}

func holdDiskCacheUpdate(t *testing.T, cache *DiskCache, path string) func() {
	t.Helper()
	done, err := cache.startUpdateWithCleanupContext(t.Context(), path, nil)
	require.NoError(t, err)
	return func() { require.NoError(t, done()) }
}

func TestDiskCache(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	// counter
	numWritten := 0
	numEvict := 0
	ctx = OnDiskCacheWritten(ctx, func(path string, entry IOEntry) {
		numWritten++
	})
	ctx = OnDiskCacheWritten(ctx, nil) // for coverage
	ctx = OnDiskCacheEvict(ctx, func(path string) {
		numEvict++
	})
	ctx = OnDiskCacheEvict(ctx, nil) // for coverage

	// DiskCacheCallback context
	_, set := ctx.Deadline()
	assert.False(t, set)
	if err := ctx.Err(); err != nil {
		t.Fatal(err)
	}

	// new
	cache, err := NewDiskCache(ctx, dir, fscache.ConstCapacity(1<<20), nil, false, nil, "")
	assert.Nil(t, err)
	defer cache.Close(ctx)

	// update
	testUpdate := func(cache *DiskCache) {
		vec := &IOVector{
			FilePath: "foo",
			Entries: []IOEntry{
				{
					Offset: 0,
					Size:   1,
					Data:   []byte("a"),
				},
				// no data
				{
					Offset: 98,
					Size:   0,
				},
				// size unknown
				{
					Offset: 9999,
					Size:   -1,
					Data:   []byte("abc"),
				},
			},
		}
		err = cache.Update(ctx, vec, false)
		assert.Nil(t, err)
	}
	testUpdate(cache)

	assert.Equal(t, 1, numWritten)

	// update again
	testUpdate(cache)

	assert.Equal(t, 1, numWritten)

	// read
	testRead := func(cache *DiskCache) {
		buf := new(bytes.Buffer)
		var r io.ReadCloser
		vec := &IOVector{
			FilePath: "foo",
			Entries: []IOEntry{
				// written data
				{
					Offset:            0,
					Size:              1,
					WriterForRead:     buf,
					ReadCloserForRead: &r,
				},
				// not exists
				{
					Offset: 1,
					Size:   1,
				},
				// bad offset
				{
					Offset: 999,
					Size:   1,
				},
			},
		}
		err = cache.Read(ctx, vec)
		assert.Nil(t, err)
		assert.NotNil(t, r)
		defer r.Close()
		assert.True(t, vec.Entries[0].done)
		assert.Equal(t, []byte("a"), vec.Entries[0].Data)
		assert.Equal(t, []byte("a"), buf.Bytes())
		bs, err := io.ReadAll(r)
		assert.Nil(t, err)
		assert.Equal(t, []byte("a"), bs)
		assert.False(t, vec.Entries[1].done)
		assert.False(t, vec.Entries[2].done)
		vec.Release()
	}
	testRead(cache)

	// read again
	testRead(cache)

	// new cache instance and read
	cache, err = NewDiskCache(ctx, dir, fscache.ConstCapacity(1<<20), nil, false, nil, "")
	assert.Nil(t, err)
	defer cache.Close(ctx)

	testRead(cache)

	assert.Equal(t, 1, numWritten)

	// new cache instance and update
	cache, err = NewDiskCache(ctx, dir, fscache.ConstCapacity(1<<20), nil, false, nil, "")
	assert.Nil(t, err)
	defer cache.Close(ctx)

	testUpdate(cache)

	assert.Equal(t, 1, numWritten)

	// delete file
	err = cache.DeletePaths(ctx, []string{"foo"})
	assert.Nil(t, err)
}

func TestDiskCacheWriteAgain(t *testing.T) {

	dir := t.TempDir()
	ctx := context.Background()
	var counterSet perfcounter.CounterSet
	ctx = perfcounter.WithCounterSet(ctx, &counterSet)

	numEvict := 0
	ctx = OnDiskCacheEvict(ctx, func(path string) {
		numEvict++
	})
	ctx = OnDiskCacheEvict(ctx, nil) // for coverage

	cache, err := NewDiskCache(ctx, dir, fscache.ConstCapacity(4096), nil, false, nil, "")
	assert.Nil(t, err)
	defer cache.Close(ctx)

	// update
	err = cache.Update(ctx, &IOVector{
		FilePath: "foo",
		Entries: []IOEntry{
			{
				Size: 3,
				Data: []byte("foo"),
			},
		},
	}, false)
	assert.Nil(t, err)

	// update another entry
	err = cache.Update(ctx, &IOVector{
		FilePath: "foo",
		Entries: []IOEntry{
			{
				Size:   3,
				Data:   []byte("foo"),
				Offset: 99,
			},
		},
	}, false)
	assert.Nil(t, err)

	// update again, should write cache file again
	err = cache.Update(ctx, &IOVector{
		FilePath: "foo",
		Entries: []IOEntry{
			{
				Size: 3,
				Data: []byte("foo"),
			},
		},
	}, false)
	assert.Nil(t, err)

	vec := &IOVector{
		FilePath: "foo",
		Entries: []IOEntry{
			{
				Size: 3,
			},
		},
	}
	err = cache.Read(ctx, vec)
	assert.Nil(t, err)
	assert.Equal(t, int64(1), counterSet.FileService.Cache.Disk.Hit.Load())
	vec.Release()

}

func TestIOEntryReadErrorClearsAllocatedDataOwner(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "truncated")
	require.NoError(t, os.WriteFile(path, []byte("ab"), 0o644))

	file, err := os.Open(path)
	require.NoError(t, err)
	defer file.Close()

	for _, data := range [][]byte{nil, {0}} {
		_, err := file.Seek(0, io.SeekStart)
		require.NoError(t, err)
		entry := IOEntry{Size: 3, Data: data}
		require.ErrorIs(t, entry.ReadFromOSFile(ctx, file, DefaultCacheDataAllocator()), io.ErrUnexpectedEOF)
		require.Equal(t, data, entry.Data, "a cache miss must preserve the caller's raw destination for fallback")
		require.Nil(t, entry.releaseData)
	}
}

func TestIOEntryAllocatedDataErrorCleanupIsIdempotent(t *testing.T) {
	entry := IOEntry{Size: 3}
	finally, err := entry.prepareData(context.Background())
	require.NoError(t, err)
	err = io.ErrUnexpectedEOF

	finally(&err)
	finally(&err)

	require.Nil(t, entry.Data)
	require.Nil(t, entry.releaseData)
}

func TestIOEntryCacheConversionErrorClearsAllocatedReader(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "data")
	require.NoError(t, os.WriteFile(path, []byte("foo"), 0o644))

	file, err := os.Open(path)
	require.NoError(t, err)
	defer file.Close()

	var reader io.ReadCloser
	entry := IOEntry{
		Size:              3,
		ReadCloserForRead: &reader,
		ToCacheData: CacheDataConstructor{Decode: func(context.Context, io.Reader, []byte, CacheDataAllocator) (fscache.Data, error) {
			return nil, fmt.Errorf("cache conversion failed")
		}},
	}
	err = entry.ReadFromOSFile(ctx, file, DefaultCacheDataAllocator())
	require.EqualError(t, err, "cache conversion failed")
	require.Nil(t, reader)
	require.Nil(t, entry.Data)
	require.Nil(t, entry.releaseData)
}

func TestDiskCacheReusesRangeFileFromStart(t *testing.T) {
	ctx := context.Background()
	cache, err := NewDiskCache(ctx, t.TempDir(), fscache.ConstCapacity(1<<20), nil, false, nil, "")
	require.NoError(t, err)
	defer cache.Close(ctx)

	err = cache.Update(ctx, &IOVector{
		FilePath: "foo",
		Entries: []IOEntry{{
			Offset: 99,
			Size:   3,
			Data:   []byte("foo"),
		}},
	}, false)
	require.NoError(t, err)

	vector := &IOVector{
		FilePath: "foo",
		Entries: []IOEntry{
			{Offset: 99, Size: 3},
			{Offset: 99, Size: 3},
		},
	}
	defer vector.Release()

	require.NoError(t, cache.Read(ctx, vector))
	for i := range vector.Entries {
		require.True(t, vector.Entries[i].done)
		require.Equal(t, []byte("foo"), vector.Entries[i].Data)
	}
}

func TestDiskCacheFileCache(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	cache, err := NewDiskCache(ctx, dir, fscache.ConstCapacity(1<<20), nil, false, nil, "")
	assert.Nil(t, err)
	defer cache.Close(ctx)

	vector := IOVector{
		FilePath: "foo",
		Entries: []IOEntry{
			{
				Offset: 0,
				Size:   3,
				Data:   []byte("foo"),
			},
			{
				Offset: 3,
				Size:   3,
				Data:   []byte("bar"),
			},
		},
	}

	data, err := io.ReadAll(newIOEntriesReader(ctx, vector.Entries))
	assert.Nil(t, err)
	err = cache.SetFile(ctx, vector.FilePath, func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(data)), nil
	})
	assert.Nil(t, err)

	readVector := &IOVector{
		FilePath: "foo",
		Entries: []IOEntry{
			{
				Offset: 0,
				Size:   2,
			},
			{
				Offset: 2,
				Size:   2,
			},
			{
				Offset: 4,
				Size:   2,
			},
		},
	}
	err = cache.Read(ctx, readVector)
	assert.Nil(t, err)
	assert.Equal(t, []byte("fo"), readVector.Entries[0].Data)
	assert.Equal(t, []byte("ob"), readVector.Entries[1].Data)
	assert.Equal(t, []byte("ar"), readVector.Entries[2].Data)
	readVector.Release()

}

func TestDiskCacheSetFileRepairsStaleIndex(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	cache, err := NewDiskCache(ctx, dir, fscache.ConstCapacity(1<<20), nil, false, nil, "")
	require.NoError(t, err)
	defer cache.Close(ctx)

	err = cache.SetFile(ctx, "foo", func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader([]byte("foo"))), nil
	})
	require.NoError(t, err)

	diskPath := cache.pathForFile("foo")
	require.NoError(t, os.Remove(diskPath))
	require.True(t, cache.cache.Contains(diskPath))

	err = cache.SetFile(ctx, "foo", func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader([]byte("bar"))), nil
	})
	require.NoError(t, err)

	readVector := &IOVector{
		FilePath: "foo",
		Entries: []IOEntry{
			{
				Offset: 0,
				Size:   3,
			},
		},
	}
	err = cache.Read(ctx, readVector)
	require.NoError(t, err)
	require.True(t, readVector.Entries[0].done)
	require.Equal(t, []byte("bar"), readVector.Entries[0].Data)
	readVector.Release()
}

func TestDiskCacheCanonicalizesFullFileKeys(t *testing.T) {
	ctx := context.Background()
	for _, filePath := range []string{"shared:/foo", "/foo"} {
		t.Run(filePath, func(t *testing.T) {
			cache, err := NewDiskCache(ctx, t.TempDir(), fscache.ConstCapacity(1<<20), nil, false, nil, "")
			require.NoError(t, err)
			defer cache.Close(ctx)

			err = cache.SetFile(ctx, filePath, func(context.Context) (io.ReadCloser, error) {
				return io.NopCloser(bytes.NewReader([]byte("foo"))), nil
			})
			require.NoError(t, err)

			vector := &IOVector{
				FilePath: "foo",
				Entries:  []IOEntry{{Offset: 0, Size: 3}},
			}
			defer vector.Release()
			require.NoError(t, cache.Read(ctx, vector))
			require.True(t, vector.Entries[0].done)
			require.Equal(t, []byte("foo"), vector.Entries[0].Data)

			require.NoError(t, cache.DeletePaths(ctx, []string{"foo"}))
			require.False(t, cache.cache.Contains(cache.pathForFile("foo")))
		})
	}
}

func TestDiskCacheRejectsInvalidFullFilePath(t *testing.T) {
	ctx := context.Background()
	cache, err := NewDiskCache(ctx, t.TempDir(), fscache.ConstCapacity(1<<20), nil, false, nil, "")
	require.NoError(t, err)
	defer cache.Close(ctx)

	openReaderCalled := false
	err = cache.SetFile(ctx, "foo#bar", func(context.Context) (io.ReadCloser, error) {
		openReaderCalled = true
		return io.NopCloser(bytes.NewReader([]byte("foo"))), nil
	})
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidPath), "unexpected error: %v", err)
	require.False(t, openReaderCalled)
}

func TestDiskCacheDeletePathsRejectsInvalidListAtomically(t *testing.T) {
	ctx := context.Background()
	cache, err := NewDiskCache(ctx, t.TempDir(), fscache.ConstCapacity(1<<20), nil, false, nil, "")
	require.NoError(t, err)
	defer cache.Close(ctx)

	err = cache.SetFile(ctx, "shared:/foo", func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader([]byte("foo"))), nil
	})
	require.NoError(t, err)

	err = cache.DeletePaths(ctx, []string{"foo", "foo#bar"})
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidPath), "unexpected error: %v", err)

	vector := &IOVector{
		FilePath: "foo",
		Entries:  []IOEntry{{Offset: 0, Size: 3}},
	}
	defer vector.Release()
	require.NoError(t, cache.Read(ctx, vector))
	require.True(t, vector.Entries[0].done)
	require.Equal(t, []byte("foo"), vector.Entries[0].Data)
}

func TestDiskCacheEvictDefersPathBeingUpdated(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	cache, err := NewDiskCache(ctx, dir, fscache.ConstCapacity(1<<20), nil, false, nil, "")
	require.NoError(t, err)
	defer cache.Close(ctx)

	err = cache.SetFile(ctx, "foo", func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader([]byte("foo"))), nil
	})
	require.NoError(t, err)

	diskPath := cache.pathForFile("foo")
	doneUpdate := holdDiskCacheUpdate(t, cache, diskPath)
	cache.cache.Delete(ctx, diskPath)

	_, err = os.Stat(diskPath)
	require.NoError(t, err)
	require.False(t, cache.cache.Contains(diskPath))

	doneUpdate()
	_, err = os.Stat(diskPath)
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestDiskCacheUpdateCleanupRemovesUnindexedFile(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	cache, err := NewDiskCache(ctx, dir, fscache.ConstCapacity(1<<20), nil, false, nil, "")
	require.NoError(t, err)
	defer cache.Close(ctx)

	err = cache.SetFile(ctx, "foo", func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader([]byte("foo"))), nil
	})
	require.NoError(t, err)

	diskPath := cache.pathForFile("foo")
	doneUpdate, err := cache.startUpdateWithCleanupContext(ctx, diskPath, func() error {
		return cache.removeUnindexedFile(diskPath)
	})
	require.NoError(t, err)
	cache.cache.Delete(ctx, diskPath)
	require.NoError(t, doneUpdate())

	_, err = os.Stat(diskPath)
	require.True(t, os.IsNotExist(err))
	require.False(t, cache.cache.Contains(diskPath))
}

func TestDiskCacheReadSkipsFullFileWhileUpdating(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	cache, err := NewDiskCache(ctx, dir, fscache.ConstCapacity(1<<20), nil, false, nil, "")
	require.NoError(t, err)
	defer cache.Close(ctx)

	diskPath := cache.pathForFile("foo")
	doneUpdate := holdDiskCacheUpdate(t, cache, diskPath)
	defer doneUpdate()

	readVector := &IOVector{
		FilePath: "foo",
		Entries: []IOEntry{
			{
				Offset: 1,
				Size:   2,
			},
		},
	}

	done := make(chan error, 1)
	go func() {
		done <- cache.Read(ctx, readVector)
	}()

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("disk cache read should not wait for an in-progress full-file update")
	}
	require.False(t, readVector.Entries[0].done)
	readVector.Release()
}

func TestDiskCacheReadWaitsForFullFileUpdateWithinShortWait(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	cache, err := NewDiskCache(ctx, dir, fscache.ConstCapacity(1<<20), nil, false, nil, "")
	require.NoError(t, err)
	defer cache.Close(ctx)

	err = cache.SetFile(ctx, "foo", func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader([]byte("abcdef"))), nil
	})
	require.NoError(t, err)

	diskPath := cache.pathForFile("foo")
	doneUpdate := holdDiskCacheUpdate(t, cache, diskPath)
	released := false
	release := func() {
		if !released {
			doneUpdate()
			released = true
		}
	}
	defer release()

	readCtx := WithEventLogger(ctx)
	readVector := &IOVector{
		FilePath: "foo",
		Entries: []IOEntry{
			{
				Offset: 1,
				Size:   3,
			},
		},
	}
	defer readVector.Release()

	done := make(chan error, 1)
	go func() {
		done <- cache.Read(readCtx, readVector)
	}()

	require.Eventually(t, func() bool {
		return countLoggedEvents(readCtx, str_disk_cache_wait_update_complete_begin) >= 2
	}, time.Second, time.Millisecond)

	release()

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("disk cache read should finish after the full-file update completes")
	}
	require.True(t, readVector.Entries[0].done)
	require.Equal(t, []byte("bcd"), readVector.Entries[0].Data)
	require.Equal(t, cache, readVector.Entries[0].fromCache)
}

func TestDiskCacheStaleRepairReplacesCacheEntrySize(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	cache, err := NewDiskCache(ctx, dir, fscache.ConstCapacity(8192+4096-1), nil, false, nil, "")
	require.NoError(t, err)
	defer cache.Close(ctx)

	err = cache.SetFile(ctx, "foo", func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader([]byte("foo"))), nil
	})
	require.NoError(t, err)

	fooPath := cache.pathForFile("foo")
	require.NoError(t, os.Remove(fooPath))
	require.True(t, cache.cache.Contains(fooPath))

	err = cache.SetFile(ctx, "foo", func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(bytes.Repeat([]byte("x"), 8192))), nil
	})
	require.NoError(t, err)
	require.True(t, cache.cache.Contains(fooPath))

	err = cache.SetFile(ctx, "bar", func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader([]byte("xy"))), nil
	})
	require.NoError(t, err)

	require.False(t, cache.cache.Contains(fooPath))
	require.True(t, cache.cache.Contains(cache.pathForFile("bar")))
}

func TestDiskCacheRemovesFileEvictedDuringWrite(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	cache, err := NewDiskCache(ctx, dir, fscache.ConstCapacity(4096), nil, false, nil, "")
	require.NoError(t, err)
	defer cache.Close(ctx)

	err = cache.SetFile(ctx, "foo", func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(bytes.Repeat([]byte("x"), 8192))), nil
	})
	require.NoError(t, err)

	fooPath := cache.pathForFile("foo")
	require.False(t, cache.cache.Contains(fooPath))
	_, err = os.Stat(fooPath)
	require.True(t, os.IsNotExist(err))
}

func TestDiskCacheDirSize(t *testing.T) {
	ctx := context.Background()
	var counter perfcounter.CounterSet
	ctx = perfcounter.WithCounterSet(ctx, &counter)

	dir := t.TempDir()
	capacity := 1 << 20
	cache, err := NewDiskCache(ctx, dir, fscache.ConstCapacity(int64(capacity)), nil, false, nil, "")
	assert.Nil(t, err)
	defer cache.Close(ctx)

	data := bytes.Repeat([]byte("a"), capacity/128)
	for i := 0; i < capacity/len(data)*2; i++ {
		err := cache.Update(ctx, &IOVector{
			FilePath: fmt.Sprintf("%v", i),
			Entries: []IOEntry{
				{
					Offset: 0,
					Size:   int64(len(data)),
					Data:   data,
				},
			},
		}, false)
		assert.Nil(t, err)
		size := dirSize(dir)
		assert.LessOrEqual(t, size, capacity)
	}
	// Evict counter removed
}

func dirSize(path string) (ret int) {
	if err := filepath.WalkDir(path, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		stat, err := d.Info()
		if err != nil {
			return err
		}
		ret += int(fileSize(stat))
		return nil
	}); err != nil {
		panic(err)
	}
	return
}

func benchmarkDiskCacheWriteThenRead(
	b *testing.B,
	size int64,
) {
	b.Helper()

	b.SetBytes(size)
	data := bytes.Repeat([]byte("a"), int(size))

	dir := b.TempDir()
	ctx := context.Background()

	cache, err := NewDiskCache(
		ctx,
		dir,
		fscache.ConstCapacity(10<<30),
		nil,
		false,
		nil,
		"",
	)
	if err != nil {
		b.Fatal(err)
	}
	defer cache.Close(ctx)

	b.ResetTimer()

	b.RunParallel(func(pb *testing.PB) {
		buf := make([]byte, 0, size)
		for pb.Next() {

			path := strconv.FormatInt(mrand.Int63(), 10)

			// update
			err := cache.Update(
				ctx,
				&IOVector{
					FilePath: path,
					Entries: []IOEntry{
						{
							Size: size,
							Data: data,
						},
					},
				},
				false,
			)
			if err != nil {
				b.Fatal(err)
			}

			// read
			vec := &IOVector{
				FilePath: path,
				Entries: []IOEntry{
					{
						Size: size,
						Data: buf,
					},
				},
			}
			err = cache.Read(
				ctx,
				vec,
			)
			if err != nil {
				b.Fatal(err)
			}
			if !bytes.Equal(vec.Entries[0].Data, data) {
				b.Fatal()
			}

		}
	})

}

func BenchmarkDiskCacheWriteThenRead(b *testing.B) {
	b.Run("4K", func(b *testing.B) {
		benchmarkDiskCacheWriteThenRead(b, 4096)
	})
	b.Run("1M", func(b *testing.B) {
		benchmarkDiskCacheWriteThenRead(b, 1<<20)
	})
	b.Run("16M", func(b *testing.B) {
		benchmarkDiskCacheWriteThenRead(b, 16<<20)
	})
}

func benchmarkDiskCacheReadRandomOffsetAtLargeFile(
	b *testing.B,
	fileSize int64,
	readSize int64,
) {
	b.Helper()

	b.SetBytes(readSize)
	data := make([]byte, fileSize)
	_, err := rand.Read(data)
	if err != nil {
		b.Fatal(err)
	}

	dir := b.TempDir()
	ctx := context.Background()

	cache, err := NewDiskCache(
		ctx,
		dir,
		fscache.ConstCapacity(8<<30),
		nil,
		false,
		nil,
		"",
	)
	if err != nil {
		b.Fatal(err)
	}
	defer cache.Close(ctx)

	err = cache.SetFile(ctx, "foo", func(ctx context.Context) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(data)), nil
	})
	if err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()

	b.RunParallel(func(pb *testing.PB) {
		buf := make([]byte, 0, readSize)
		for pb.Next() {

			// read
			offset := mrand.Intn(int(fileSize - readSize))
			vec := &IOVector{
				FilePath: "foo",
				Entries: []IOEntry{
					{
						Offset: int64(offset),
						Size:   readSize,
						Data:   buf,
					},
				},
			}
			err = cache.Read(
				ctx,
				vec,
			)
			if err != nil {
				b.Fatal(err)
			}
			if !bytes.Equal(vec.Entries[0].Data, data[offset:offset+int(readSize)]) {
				b.Fatal()
			}

		}
	})

}

func BenchmarkDiskCacheReadRandomOffsetAtLargeFile(b *testing.B) {
	b.Run("4K", func(b *testing.B) {
		benchmarkDiskCacheReadRandomOffsetAtLargeFile(b, 1<<30, 4096)
	})
	b.Run("1M", func(b *testing.B) {
		benchmarkDiskCacheReadRandomOffsetAtLargeFile(b, 1<<30, 1<<20)
	})
	b.Run("16M", func(b *testing.B) {
		benchmarkDiskCacheReadRandomOffsetAtLargeFile(b, 1<<30, 16<<20)
	})
}

func BenchmarkDiskCacheMultipleIOEntries(b *testing.B) {
	dir := b.TempDir()
	ctx := context.Background()

	cache, err := NewDiskCache(
		ctx,
		dir,
		fscache.ConstCapacity(8<<30),
		nil,
		false,
		nil,
		"",
	)
	if err != nil {
		b.Fatal(err)
	}
	defer cache.Close(ctx)

	err = cache.SetFile(ctx, "foo", func(ctx context.Context) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(bytes.Repeat([]byte("a"), 1<<20))), nil
	})
	if err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		var entries []IOEntry
		for i := 0; i < 64; i++ {
			entries = append(entries, IOEntry{
				Offset: 0,
				Size:   4096,
			})
		}
		var counter perfcounter.CounterSet
		ctx := perfcounter.WithCounterSet(ctx, &counter)
		vec := &IOVector{
			FilePath: "foo",
			Entries:  entries,
		}
		err := cache.Read(ctx, vec)
		if err != nil {
			b.Fatal(err)
		}
		// OpenFullFile counter removed
		vec.Release()
	}
}

func TestDiskCacheClearFiles(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	// write garbage temp file
	err := os.WriteFile(
		filepath.Join(dir, "a"+cacheFileTempSuffix),
		[]byte("foo"),
		0644,
	)
	assert.Nil(t, err)
	err = os.Chtimes(
		filepath.Join(dir, "a"+cacheFileTempSuffix),
		time.Now().Add(-time.Hour*24),
		time.Now().Add(-time.Hour*24),
	)
	assert.Nil(t, err)

	// write garbage file
	err = os.WriteFile(
		filepath.Join(dir, "foo"),
		[]byte("foo"),
		0644,
	)
	assert.Nil(t, err)

	files, err := filepath.Glob(filepath.Join(dir, "*"))
	assert.Nil(t, err)
	numFiles := len(files)

	_, err = NewDiskCache(ctx, dir, fscache.ConstCapacity(1<<20), nil, false, nil, "")
	assert.Nil(t, err)

	files, err = filepath.Glob(filepath.Join(dir, "*"))
	assert.Nil(t, err)
	if len(files) != numFiles-2 {
		t.Fatalf("got %v", files)
	}

}

func TestDiskCacheBadWrite(t *testing.T) {
	live := context.Background()

	dir := t.TempDir()
	cache, err := NewDiskCache(live, dir, fscache.ConstCapacity(1<<20), nil, false, nil, "")
	require.NoError(t, err)
	t.Cleanup(func() { cache.Close(live) })
	for _, tc := range []struct {
		name         string
		cancelSource bool
		err          error
		errorDelta   float64
	}{
		{"read failure", false, io.ErrUnexpectedEOF, 1},
		{"caller cancellation", true, context.Canceled, 0},

		{"independent deadline", true, context.DeadlineExceeded, 1},
		{"unattributed cancellation", false, context.Canceled, 1},
		{"mixed cancellation and read failure", true, errors.Join(context.Canceled, io.ErrUnexpectedEOF), 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := promtest.ToFloat64(metric.FSDiskCacheErrorCounter)
			ctx, cancel := context.WithCancel(live)
			defer cancel()
			written, err := cache.writeFile(ctx, filepath.Join(dir, "foo"), func(context.Context) (io.ReadCloser, error) {
				if tc.cancelSource {
					cancel()
				}
				return nil, tc.err
			})
			require.ErrorIs(t, err, tc.err)
			require.False(t, written)
			require.Equal(t, before+tc.errorDelta, promtest.ToFloat64(metric.FSDiskCacheErrorCounter))

			files, err := os.ReadDir(dir)
			require.NoError(t, err)
			require.Empty(t, files, "failed optional write must remove the temporary file")
		})
	}
	t.Run("caller cancellation with cleanup failure", func(t *testing.T) {
		path := filepath.Join(dir, "foo")
		before := promtest.ToFloat64(metric.FSDiskCacheErrorCounter)
		ctx, cancel := context.WithCancel(live)
		defer cancel()
		written, err := cache.writeFile(ctx, path, func(context.Context) (io.ReadCloser, error) {
			// A nonempty directory at the target path makes the cleanup's remove fail.
			require.NoError(t, os.Mkdir(path, 0o700))
			require.NoError(t, os.WriteFile(filepath.Join(path, "child"), nil, 0o600))
			cancel()
			return nil, context.Canceled
		})
		require.ErrorIs(t, err, context.Canceled)
		require.False(t, written)
		require.Equal(t, before+1, promtest.ToFloat64(metric.FSDiskCacheErrorCounter))
	})
	t.Run("caller cancellation with temporary file removal failure", func(t *testing.T) {
		path := filepath.Join(dir, "temp-removal-failure")
		var tempPath string
		before := promtest.ToFloat64(metric.FSDiskCacheErrorCounter)
		ctx, cancel := context.WithCancel(live)
		defer cancel()
		written, err := cache.writeFile(ctx, path, func(ctx context.Context) (io.ReadCloser, error) {
			paths, err := filepath.Glob(filepath.Join(dir, "*"+cacheFileTempSuffix))
			require.NoError(t, err)
			require.Len(t, paths, 1)
			tempPath = paths[0]
			// Replace the open temp file with a directory so os.Remove
			// fails deterministically, including when tests run as root.
			require.NoError(t, os.Remove(tempPath))
			require.NoError(t, os.Mkdir(tempPath, 0o700))
			t.Cleanup(func() { require.NoError(t, os.RemoveAll(tempPath)) })
			require.NoError(t, os.WriteFile(filepath.Join(tempPath, "child"), nil, 0o600))
			cancel()
			return nil, ctx.Err()
		})
		require.ErrorIs(t, err, context.Canceled)
		require.False(t, written)
		require.NoFileExists(t, path)
		require.DirExists(t, tempPath)
		done, ok := cache.tryStartUpdateWithCleanup(path, nil)
		require.True(t, ok, "failed write must release the update slot")
		done()
		require.Equal(t, before+1, promtest.ToFloat64(metric.FSDiskCacheErrorCounter))
	})
}

func TestDiskCacheGlobalSizeHint(t *testing.T) {
	ctx := context.Background()

	dir := t.TempDir()
	cache, err := NewDiskCache(
		context.Background(),
		dir,
		fscache.ConstCapacity(1<<20),
		nil,
		false,
		nil,
		"test",
	)
	assert.Nil(t, err)
	defer cache.Close(ctx)

	ch := make(chan int64, 1)
	cache.Evict(ctx, ch)
	n := <-ch
	if n > 1<<20 {
		t.Fatalf("got %v", n)
	}

	// shrink
	GlobalDiskCacheSizeHint.Store(1 << 10)
	defer GlobalDiskCacheSizeHint.Store(0)
	cache.Evict(ctx, ch)
	n = <-ch
	if n > 1<<10 {
		t.Fatalf("got %v", n)
	}

	// shrink
	GlobalDiskCacheSizeHint.Store(1 << 9)
	defer GlobalDiskCacheSizeHint.Store(0)
	ret := EvictDiskCaches(ctx)
	if ret["test"] > 1<<9 {
		t.Fatalf("got %v", ret)
	}

}

func TestDiskCacheSetFromFile(t *testing.T) {
	ctx := context.Background()
	cache, err := NewDiskCache(ctx, t.TempDir(), fscache.ConstCapacity(1<<30), nil, false, nil, "")
	require.Nil(t, err)
	defer cache.Close(ctx)

	path := filepath.Join(t.TempDir(), "foo")
	err = os.WriteFile(
		path,
		[]byte("foo"),
		0644,
	)
	require.Nil(t, err)

	written, err := cache.writeFile(
		ctx,
		cache.pathForFile("foo"),
		func(ctx context.Context) (io.ReadCloser, error) {
			return os.Open(path)
		},
	)
	require.Nil(t, err)
	require.True(t, written)
}

func TestDiskCacheQuotaExceeded(t *testing.T) {
	ctx := context.Background()
	cache, err := NewDiskCache(ctx, t.TempDir(), fscache.ConstCapacity(3), nil, false, nil, "")
	require.Nil(t, err)
	defer cache.Close(ctx)

	cache.writeFile(
		ctx,
		cache.pathForFile("bar"),
		func(ctx context.Context) (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader([]byte("foo"))), errorStr("disk quota exceeded")
		},
	)

}

func TestIsWholeObjectCachedOnlyCountsFullFiles(t *testing.T) {
	ctx := t.Context()
	cache, err := NewDiskCache(ctx, t.TempDir(), fscache.ConstCapacity(1<<20), nil, false, nil, "")
	require.NoError(t, err)
	t.Cleanup(func() { cache.Close(ctx) })

	const path = "test-object"
	fs := &S3FS{diskCache: cache}
	checkRead := func(offset, size int64, want string) {
		t.Helper()
		vector := &IOVector{
			FilePath: path,
			Entries:  []IOEntry{{Offset: offset, Size: size}},
		}
		defer vector.Release()
		require.NoError(t, cache.Read(ctx, vector))
		require.Equal(t, want != "", vector.Entries[0].done)
		require.Equal(t, want, string(vector.Entries[0].Data))
	}
	require.False(t, IsWholeObjectCached(fs, path))
	require.NoError(t, cache.Update(ctx, &IOVector{FilePath: path, Entries: []IOEntry{
		{Offset: 0, Size: 1, Data: []byte("a")},
	}}, false))
	require.False(t, IsWholeObjectCached(fs, path), "a cached range is insufficient")
	checkRead(0, 1, "a")
	checkRead(1, 2, "")

	require.NoError(t, cache.SetFile(ctx, path, func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewBufferString("abc")), nil
	}))
	require.True(t, IsWholeObjectCached(fs, path))
	checkRead(1, 2, "bc")

	require.NoError(t, cache.DeletePaths(ctx, []string{path}))
	require.False(t, IsWholeObjectCached(fs, path))
	checkRead(1, 2, "")
	checkRead(0, 1, "") // The exact range existed before the full file.
}

func TestDiskCacheReclaimsEmptyRangeDirectories(t *testing.T) {
	ctx := t.Context()
	capacity := int64(1 << 20)
	cache, err := NewDiskCache(ctx, t.TempDir(), func() int64 { return capacity }, nil, false, nil, "")
	require.NoError(t, err)
	defer cache.Close(ctx)
	for i := range 8 {
		require.NoError(t, cache.Update(ctx, &IOVector{
			FilePath: strconv.Itoa(i), Entries: []IOEntry{{Size: 1, Data: []byte("x")}},
		}, false))
	}

	activeDir := cache.rangeDirectory("0")
	sourceErr := errors.New("stop cache fill")
	// The sibling fill already owns a temporary file when its reader opens.
	// Evict the published ranges at that point, then fail the unindexed fill.
	_, err = cache.writeFile(ctx, rangeFilePath(activeDir, IOEntry{Offset: 1, Size: 1}), func(context.Context) (io.ReadCloser, error) {
		capacity = 0
		cache.Evict(ctx, nil)
		require.Zero(t, cache.cache.Used())
		for i := 1; i < 8; i++ {
			_, err := os.Stat(cache.rangeDirectory(strconv.Itoa(i)))
			require.ErrorIs(t, err, os.ErrNotExist)
		}
		files, err := os.ReadDir(activeDir)
		require.NoError(t, err)
		require.Len(t, files, 1, "the active fill's temp file must survive eviction")
		return nil, sourceErr
	})
	require.ErrorIs(t, err, sourceErr)
	_, err = os.Stat(activeDir)
	require.ErrorIs(t, err, os.ErrNotExist)
}

// The name begins with a digit so (size=1,path="23") and (size=12,path="3")
// would denote the same file if the range and object had no boundary.
func TestDiskCacheDeleteRangesAfterReopen(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	open := func() *DiskCache {
		c, err := NewDiskCache(ctx, dir, fscache.ConstCapacity(1<<20), nil, false, nil, "")
		require.NoError(t, err)
		return c
	}
	cache := open()
	for path, data := range map[string]string{"23": "a", "3": "abcdefghijkl"} {
		require.NoError(t, cache.Update(ctx, &IOVector{FilePath: path, Entries: []IOEntry{{
			Size: int64(len(data)), Data: []byte(data),
		}}}, false))
	}
	cache.Close(ctx)
	cache = open()
	defer cache.Close(ctx)
	require.NoError(t, cache.DeletePaths(ctx, []string{"qa:/23"}))
	for path, expected := range map[string]string{"23": "", "3": "abcdefghijkl"} {
		size := max(1, len(expected))
		vec := IOVector{FilePath: path, Entries: []IOEntry{{Size: int64(size)}}}
		require.NoError(t, cache.Read(ctx, &vec))
		require.Equal(t, expected, string(vec.Entries[0].Data))
		vec.Release()
	}
}

// Files found on disk at startup are older than a file indexed while the cache loads.
func TestDiskCacheLoadIndexesFilesAsOldest(t *testing.T) {
	ctx := context.Background()
	cache, err := NewDiskCache(ctx, t.TempDir(), fscache.ConstCapacity(12<<10), nil, false, nil, "")
	require.NoError(t, err)
	defer cache.Close(ctx)
	old := cache.pathForFile("old")
	require.NoError(t, os.MkdirAll(filepath.Dir(old), 0755))
	require.NoError(t, os.WriteFile(old, make([]byte, 8<<10), 0644))

	live := cache.pathForFile("live")
	cache.cache.Set(ctx, live, struct{}{}, 8<<10)
	cache.loadCache(ctx)
	require.True(t, cache.cache.Contains(live))
	require.False(t, cache.cache.Contains(old))
}
