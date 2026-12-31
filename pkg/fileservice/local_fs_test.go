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
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type localBlockingDataCache struct {
	memoryCacheBacking
	updateStarted chan struct{}
	releaseUpdate chan struct{}
	once          sync.Once
}

// Linux exposes real open descriptors. Other platforms still exercise repeated
// close and the recreated-directory regression below.
func requireNoLocalDirectoryHandles(t *testing.T, root string, closeFn func()) {
	t.Helper()
	if entries, err := os.ReadDir("/proc/self/fd"); err == nil {
		for _, entry := range entries {
			name, err := os.Readlink(filepath.Join("/proc/self/fd", entry.Name()))
			if err == nil && (name == root || strings.HasPrefix(name, root+string(os.PathSeparator))) {
				t.Fatalf("local file service retained descriptor %s", name)
			}
		}
	}
	closeFn()
	closeFn()
}

func TestLocalFSCanonicalizesEmptyRoot(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	t.Chdir(root)

	local, err := NewLocalFS(ctx, "local", "", DisabledCacheConfig, nil)
	require.NoError(t, err)
	t.Cleanup(func() { local.Close(ctx) })
	require.Equal(t, root, local.RootPath())
	require.NoError(t, local.Write(ctx, IOVector{
		FilePath: "nested/file",
		Entries:  []IOEntry{{Size: 1, Data: []byte{1}}},
		Policy:   SkipAllCache,
	}))
	_, err = os.Stat(filepath.Join(root, "nested", "file"))
	require.NoError(t, err)
	requireNoLocalDirectoryHandles(t, root, func() { local.Close(ctx) })
}

func TestLocalFSEmptyRootAcrossFilesystems(t *testing.T) {
	if _, err := os.Stat("/dev/shm"); err != nil {
		t.Skipf("/dev/shm is unavailable: %v", err)
	}

	destDir, err := os.MkdirTemp("/dev/shm", "matrixone-local-fs-*")
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, os.RemoveAll(destDir))
	})

	systemTempDir, err := os.MkdirTemp("/tmp", "matrixone-local-fs-*")
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, os.RemoveAll(systemTempDir))
	})
	destInfo, err := os.Stat(destDir)
	require.NoError(t, err)
	tempInfo, err := os.Stat(systemTempDir)
	require.NoError(t, err)
	if destInfo.Sys().(*syscall.Stat_t).Dev == tempInfo.Sys().(*syscall.Stat_t).Dev {
		t.Skip("test requires the destination and system temp directory on different filesystems")
	}

	t.Setenv("TMPDIR", systemTempDir)
	t.Chdir(destDir)

	ctx := context.Background()
	local, err := NewLocalFS(ctx, "local", "", DisabledCacheConfig, nil)
	require.NoError(t, err)
	t.Cleanup(func() { local.Close(ctx) })
	require.Equal(t, destDir, local.RootPath())

	require.NoError(t, local.Write(ctx, IOVector{
		FilePath: "transfer/page",
		Entries:  []IOEntry{{Size: 4, Data: []byte("page")}},
		Policy:   SkipAllCache,
	}))
	require.FileExists(t, filepath.Join(destDir, "transfer", "page"))

	writer, err := local.NewWriter(ctx, "stream/page")
	require.NoError(t, err)
	_, err = writer.Write([]byte("page"))
	require.NoError(t, err)
	require.NoError(t, writer.Close())
	require.FileExists(t, filepath.Join(destDir, "stream", "page"))
}

func (c *localBlockingDataCache) Set(ctx context.Context, key fscache.CacheKey, data fscache.Data, versions ...fscache.ReadVersion) (bool, error) {
	c.once.Do(func() { close(c.updateStarted) })
	select {
	case <-ctx.Done():
		return false, ctx.Err()
	case <-c.releaseUpdate:
	}
	return c.memoryCacheBacking.Set(ctx, key, data, versions...)
}

func TestLocalFSStatFileReturnsNonNotExistError(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(root, "file"), []byte("data"), 0644))
	fs, err := NewLocalFS(ctx, "local", root, DisabledCacheConfig, nil)
	require.NoError(t, err)

	_, err = fs.StatFile(ctx, "file/child")
	require.ErrorIs(t, err, syscall.ENOTDIR)
}

func TestLocalFSReadAccounting(t *testing.T) {
	ctx := t.Context()
	local, err := NewLocalFS(ctx, "local", t.TempDir(), CacheConfig{
		MemoryCapacity: ptrTo(toml.ByteSize(1 << 20)),
	}, nil)
	require.NoError(t, err)
	t.Cleanup(func() { local.Close(context.Background()) })
	require.NoError(t, local.Write(ctx, IOVector{
		FilePath: "data",
		Entries:  []IOEntry{{Size: 3, Data: []byte("abc")}},
		Policy:   SkipAllCache,
	}))
	read := func(hit bool) {
		t.Helper()
		stats := new(statistic.StatsInfo)
		counters := new(perfcounter.CounterSet)
		readCtx := statistic.ContextWithStatsInfo(perfcounter.WithCounterSet(ctx, counters), stats)
		v := IOVector{FilePath: "data", Entries: []IOEntry{
			{Size: 1, ToCacheData: CacheOriginalData},
			{Offset: 1, Size: 2, ToCacheData: CacheOriginalData},
		}}
		defer v.Release()
		require.NoError(t, local.Read(readCtx, &v))
		require.Equal(t, "a", string(v.Entries[0].CachedData.Bytes()))
		require.Equal(t, "bc", string(v.Entries[1].CachedData.Bytes()))
		require.EqualValues(t, 2, counters.FileService.Cache.Memory.Read.Load())
		if hit {
			require.EqualValues(t, 2, counters.FileService.Cache.Memory.Hit.Load())
			require.Zero(t, counters.FileService.DiskReadSize.Load())
			require.Zero(t, stats.IOAccessTimeConsumption)
		} else {
			require.Zero(t, counters.FileService.Cache.Memory.Hit.Load())
			require.EqualValues(t, 3, counters.FileService.DiskReadSize.Load())
			require.Positive(t, stats.IOAccessTimeConsumption)
		}
	}
	read(false)
	read(true)
	require.Error(t, local.Read(ctx, &IOVector{}))
}

func TestLocalFSMergeWaitHasBoundedFallback(t *testing.T) {
	ctx := context.Background()
	originalMaxWait := maxIOWaitDuration
	maxIOWaitDuration = 5 * time.Millisecond
	t.Cleanup(func() { maxIOWaitDuration = originalMaxWait })

	local, err := NewLocalFS(ctx, "local", t.TempDir(), DisabledCacheConfig, nil)
	require.NoError(t, err)
	require.NoError(t, local.Write(ctx, IOVector{
		FilePath: "foo",
		Entries:  []IOEntry{{Size: 3, Data: []byte("foo")}},
		Policy:   SkipAllCache,
	}))

	vector := &IOVector{
		FilePath: "foo",
		Entries:  []IOEntry{{Offset: 0, Size: 3}},
	}
	t.Cleanup(vector.Release)
	finishMerge, waitMerge := local.ioMerger.Merge(vector.ioMergeKey(), maxIOWaitDuration)
	require.NotNil(t, finishMerge)
	require.Nil(t, waitMerge)
	releaseMerge := sync.OnceFunc(finishMerge)
	t.Cleanup(releaseMerge)

	readDone := make(chan error, 1)
	go func() { readDone <- local.Read(context.Background(), vector) }()
	select {
	case err := <-readDone:
		require.NoError(t, err)
	case <-time.After(time.Second):
		releaseMerge()
		select {
		case <-readDone:
		case <-time.After(time.Second):
			t.Fatal("local follower did not terminate after merge release")
		}
		t.Fatal("local follower rejoined a timed-out merge generation")
	}
	require.Equal(t, []byte("foo"), vector.Entries[0].Data)
}

func TestLocalFSMergeCompletesAfterCacheUpdate(t *testing.T) {
	ctx := context.Background()
	local, err := NewLocalFS(ctx, "local", t.TempDir(), CacheConfig{
		MemoryCapacity: ptrTo(toml.ByteSize(1 << 20)),
	}, nil)
	require.NoError(t, err)
	require.NoError(t, local.Write(ctx, IOVector{
		FilePath: "foo",
		Entries:  []IOEntry{{Size: 3, Data: []byte("foo")}},
		Policy:   SkipAllCache,
	}))

	cache := &localBlockingDataCache{
		memoryCacheBacking: local.memCache.cache,
		updateStarted:      make(chan struct{}),
		releaseUpdate:      make(chan struct{}),
	}
	local.memCache.cache = cache
	releaseUpdate := sync.OnceFunc(func() { close(cache.releaseUpdate) })
	readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	var wg sync.WaitGroup
	vector := &IOVector{
		FilePath: "foo",
		Policy:   SkipFullFilePreloads,
		Entries: []IOEntry{{
			Offset:      0,
			Size:        3,
			ToCacheData: CacheOriginalData,
		}},
	}
	t.Cleanup(func() {
		cancel()
		releaseUpdate()
		wg.Wait()
		vector.Release()
	})

	readDone := make(chan error, 1)
	wg.Add(1)
	go func() {
		defer wg.Done()
		readDone <- local.Read(readCtx, vector)
	}()
	select {
	case <-cache.updateStarted:
	case <-readCtx.Done():
		t.Fatalf("cache update did not start: %v", readCtx.Err())
	}
	require.True(t, local.ioMerger.IsMerging(vector.ioMergeKey()))
	releaseUpdate()
	select {
	case err := <-readDone:
		require.NoError(t, err)
	case <-readCtx.Done():
		t.Fatalf("local read did not finish: %v", readCtx.Err())
	}
}

func TestLocalFS(t *testing.T) {

	t.Run("file service", func(t *testing.T) {
		testFileService(t, 0, func(name string) FileService {
			ctx := context.Background()
			dir := t.TempDir()
			fs, err := NewLocalFS(ctx, name, dir, DisabledCacheConfig, nil)
			assert.Nil(t, err)
			return fs
		})
	})

	t.Run("with memory cache", func(t *testing.T) {
		testFileService(t, 0, func(name string) FileService {
			ctx := context.Background()
			dir := t.TempDir()
			fs, err := NewLocalFS(ctx, name, dir, CacheConfig{
				MemoryCapacity: ptrTo[toml.ByteSize](128 * 1024),
			}, nil)
			assert.Nil(t, err)
			return fs
		})
	})

	t.Run("mutable file service", func(t *testing.T) {
		testMutableFileService(t, func() MutableFileService {
			ctx := context.Background()
			dir := t.TempDir()
			fs, err := NewLocalFS(ctx, "local", dir, DisabledCacheConfig, nil)
			assert.Nil(t, err)
			return fs
		})
	})

	t.Run("replaceable file service", func(t *testing.T) {
		testReplaceableFileService(t, func() ReplaceableFileService {
			ctx := context.Background()
			dir := t.TempDir()
			fs, err := NewLocalFS(ctx, "local", dir, DisabledCacheConfig, nil)
			assert.Nil(t, err)
			return fs
		})
	})

	t.Run("caching file service", func(t *testing.T) {
		testCachingFileService(t, func() CachingFileService {
			ctx := context.Background()
			dir := t.TempDir()
			fs, err := NewLocalFS(ctx, "local", dir, CacheConfig{
				MemoryCapacity: ptrTo[toml.ByteSize](128 * 1024),
			}, nil)
			assert.Nil(t, err)
			return fs
		})
	})

	t.Run("error in write", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		fs, err := NewLocalFS(
			ctx,
			"test",
			t.TempDir(),
			DisabledCacheConfig,
			nil,
		)
		if err != nil {
			t.Fatal(err)
		}
		defer fs.Close(ctx)

		err = fs.Write(ctx, IOVector{
			FilePath: "foo",
			Entries: []IOEntry{
				{
					ReaderForWrite: errReader{},
					Size:           -1,
				},
				{
					ReaderForWrite: errReader{},
					Size:           -1,
				},
			},
		})

		if !errors.Is(err, io.ErrShortWrite) {
			t.Fatalf("got %v", err)
		}
	})

}

func TestLocalDirEntryInfoSkipsMissingEntries(t *testing.T) {
	info, ok, err := localDirEntryInfo(".", fakeDirEntryInfo{
		err: &os.PathError{Op: "lstat", Path: "/tmp/ccTEST.cdtor.c", Err: os.ErrNotExist},
	})
	assert.Nil(t, err)
	assert.False(t, ok)
	assert.Nil(t, info)

	_, _, err = localDirEntryInfo(".", fakeDirEntryInfo{err: fs.ErrPermission})
	assert.ErrorIs(t, err, fs.ErrPermission)
}

type fakeDirEntryInfo struct {
	err error
}

func (f fakeDirEntryInfo) Name() string {
	return "transient"
}

func (f fakeDirEntryInfo) IsDir() bool {
	return false
}

func (f fakeDirEntryInfo) Type() fs.FileMode {
	return 0
}

func (f fakeDirEntryInfo) Info() (fs.FileInfo, error) {
	return nil, f.err
}

func BenchmarkLocalFS(b *testing.B) {
	ctx := context.Background()
	benchmarkFileService(ctx, b, func() FileService {
		dir := b.TempDir()
		fs, err := NewLocalFS(ctx, "local", dir, DisabledCacheConfig, nil)
		assert.Nil(b, err)
		return fs
	})
}

func BenchmarkLocalFSAllocateCacheData(b *testing.B) {
	ctx := context.Background()
	fs, err := NewLocalFS(
		ctx,
		"local",
		b.TempDir(),
		CacheConfig{MemoryCapacity: ptrTo[toml.ByteSize](128 * 1024)},
		nil,
	)
	assert.NoError(b, err)
	b.Cleanup(func() { fs.Close(ctx) })

	benchmarkFileServiceAllocateCacheData(b, fs.AllocateCacheData, 42, 1)
}

func BenchmarkLocalFSAllocateCacheDataHighCardinality(b *testing.B) {
	ctx := context.Background()
	fs, err := NewLocalFS(
		ctx,
		"local",
		b.TempDir(),
		CacheConfig{MemoryCapacity: ptrTo[toml.ByteSize](128 * 1024)},
		nil,
	)
	assert.NoError(b, err)
	b.Cleanup(func() { fs.Close(ctx) })

	benchmarkFileServiceAllocateCacheData(b, fs.AllocateCacheData, 1, 1024)
}

func TestLocalFSWithDiskCache(t *testing.T) {
	ctx := context.Background()
	var counter perfcounter.CounterSet
	ctx = perfcounter.WithCounterSet(ctx, &counter)
	const (
		n       = 32
		dataLen = 32
	)

	// new fs
	fs, err := NewLocalFS(
		ctx,
		"foo",
		t.TempDir(),
		CacheConfig{
			DiskPath:                  ptrTo(t.TempDir()),
			DiskCapacity:              ptrTo[toml.ByteSize](dataLen * n / 32),
			enableDiskCacheForLocalFS: true,
		},
		nil,
	)
	assert.Nil(t, err)
	defer fs.Close(ctx)

	// prepare data
	datas := make([][]byte, 0, n)
	for i := 0; i < n; i++ {
		data := make([]byte, dataLen)
		_, err := rand.Read(data)
		assert.Nil(t, err)
		datas = append(datas, data)
	}

	// write
	for i := 0; i < n; i++ {
		data := datas[i]
		vec := IOVector{
			FilePath: fmt.Sprintf("%d", i),
			Entries: []IOEntry{
				{
					Data: data,
					Size: int64(len(data)),
				},
			},
		}
		err := fs.Write(ctx, vec)
		assert.Nil(t, err)
	}

	// read
	for i := 0; i < n*10; i++ {
		idx := i % n
		expected := datas[idx]
		length := 8
		for j := 0; j < dataLen/length; j++ {
			offset := j * length
			vec := IOVector{
				FilePath: fmt.Sprintf("%d", idx),
				Entries: []IOEntry{
					{
						Offset: int64(offset),
						Size:   int64(length),
					},
				},
			}
			err := fs.Read(ctx, &vec)
			assert.Nil(t, err)
			assert.Equal(t, expected[offset:offset+length], vec.Entries[0].Data)
			vec.Release()
		}
	}

}

// default allocator must use with no memcache
// only memory obtained through memcache.Alloc can be set to memcache
func TestLocalFSWithIOVectorCache(t *testing.T) {
	ctx := context.Background()
	memCache1 := NewMemCache(
		fscache.ConstCapacity(1<<20), nil,
		nil,
		"",
	)
	defer memCache1.Close(ctx)
	memCache2 := NewMemCache(
		fscache.ConstCapacity(1<<20), nil,
		nil,
		"",
	)
	defer memCache2.Close(ctx)
	caches := []IOVectorCache{memCache1, memCache2}

	dir := t.TempDir()
	fs, err := NewLocalFS(ctx, "test", dir, CacheConfig{
		MemoryCapacity: ptrTo[toml.ByteSize](128 * 1024),
	}, nil)
	assert.Nil(t, err)

	err = fs.Write(ctx, IOVector{
		Caches:   caches,
		FilePath: "foo",
		Entries: []IOEntry{
			{
				Size: 8,
				Data: []byte("12345678"),
			},
		},
	})
	assert.Nil(t, err)

	vec := IOVector{
		Caches:   caches,
		FilePath: "foo",
		Entries: []IOEntry{
			{
				Size: 8,
				ToCacheData: CacheDataConstructor{Format: rawCacheFormat, Decode: func(ctx context.Context, r io.Reader, _ []byte, allocator CacheDataAllocator) (fscache.Data, error) {
					cacheData := allocator.AllocateCacheData(ctx, 8)
					_, err := io.ReadFull(r, cacheData.Bytes())
					if err != nil {
						return nil, err
					}
					return cacheData, nil
				}},
			},
		},
	}
	err = fs.Read(ctx, &vec)
	assert.Nil(t, err)
	vec.Release()

	backingSize := int64(DefaultCacheDataAllocator().BackingSize(8))
	assert.Equal(t, backingSize, memCache1.cache.Used())
	assert.Equal(t, backingSize, memCache2.cache.Used())
	memCache1.cache.Flush(ctx)
	memCache2.cache.Flush(ctx)
	fs.FlushCache(ctx)
}

func TestLocalFSEmptyRootPath(t *testing.T) {
	fs, err := NewLocalFS(
		context.Background(),
		"test",
		"",
		CacheConfig{},
		nil,
	)
	assert.Nil(t, err)
	assert.NotNil(t, fs)
}

func TestLocalFSOpenFile(t *testing.T) {
	ctx := context.Background()
	var counter perfcounter.CounterSet
	ctx = perfcounter.WithCounterSet(ctx, &counter)
	const (
		n       = 32
		dataLen = 32
	)

	// new fs
	fs, err := NewLocalFS(
		ctx,
		"foo",
		t.TempDir(),
		CacheConfig{
			DiskPath:                  ptrTo(t.TempDir()),
			DiskCapacity:              ptrTo[toml.ByteSize](dataLen * n / 32),
			enableDiskCacheForLocalFS: true,
		},
		nil,
	)
	assert.Nil(t, err)

	f, err := fs.CreateFile(ctx, "aaa.txt")
	assert.Nil(t, err)

	f.Write([]byte("0123456789"))
	f.Close()

	f, err = fs.OpenFile(ctx, "aaa.txt")
	assert.Nil(t, err)

	buf := make([]byte, 10)
	f.Read(buf)
	assert.Equal(t, []byte("0123456789"), buf)
	f.Close()

	err = fs.RemoveFile(ctx, "aaa.txt")
	assert.Nil(t, err)

	// removed, open should fail.
	f, err = fs.OpenFile(ctx, "aaa.txt")
	assert.NotNil(t, err)

	f2, err := fs.CreateAndRemoveFile(ctx, "aaa2.txt")
	assert.Nil(t, err)
	f2.Write([]byte("0123456789"))
	nn, err := f2.ReadAt(buf, 0)
	assert.Nil(t, err)
	assert.Equal(t, 10, nn)
	assert.Equal(t, []byte("0123456789"), buf)
	f2.Close()

	f2, err = fs.OpenFile(ctx, "aaa2.txt")
	assert.NotNil(t, err)
}

func TestLocalFSConcurrentCreatesPublishOnce(t *testing.T) {
	for _, kind := range []string{"local", "etl"} {
		t.Run(kind, func(t *testing.T) {
			ctx, root := t.Context(), t.TempDir()
			const path = "nested/file"
			var fs FileService
			var err error
			if kind == "etl" {
				fs, err = NewLocalETLFS("test", root)
			} else {
				fs, err = NewLocalFS(ctx, "test", root, CacheConfig{MemoryCapacity: ptrTo[toml.ByteSize](4096)}, nil)
			}
			require.NoError(t, err)
			defer fs.Close(ctx)
			stream, err := fs.(ReaderWriterFileService).NewWriter(ctx, "test:/nested/./file")
			require.NoError(t, err)
			t.Cleanup(func() { _ = stream.Close() })
			_, err = io.WriteString(stream, "bad")
			require.NoError(t, err)
			read := func(policy Policy) *IOVector {
				t.Helper()
				v := IOVector{FilePath: path, Policy: policy, Entries: []IOEntry{{Size: 3, ToCacheData: CacheOriginalData}}}
				t.Cleanup(v.Release)
				require.NoError(t, fs.Read(ctx, &v))
				return &v
			}
			// Publish and read the winner after the outer Write checks the path
			// but before it finishes staging. The stream is also still open.
			winner := IOVector{FilePath: path, Entries: []IOEntry{{Size: 3, Data: []byte("win")}}}
			publish := sync.OnceFunc(func() {
				require.NoError(t, fs.Write(ctx, winner))
				require.Equal(t, "win", string(read(0).Entries[0].CachedData.Bytes()))
			})
			src := strings.NewReader("bad")
			loser := readerFunc(func(p []byte) (int, error) {
				publish()
				return src.Read(p)
			})
			err = fs.Write(ctx, IOVector{FilePath: "test:/nested/./file", Entries: []IOEntry{{Size: 3, ReaderForWrite: loser}}})
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileAlreadyExists), "%v", err)
			err = stream.Close()
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileAlreadyExists), "%v", err)
			require.ErrorIs(t, stream.Close(), err)
			_, err = io.WriteString(stream, "late")
			require.Error(t, err)
			direct, cached := read(SkipAllCache), read(0)
			require.Equal(t, "win", string(direct.Entries[0].CachedData.Bytes()))
			require.Equal(t, direct.Entries[0].CachedData.Bytes(), cached.Entries[0].CachedData.Bytes())
			if kind == "local" {
				require.True(t, cached.Entries[0].WasFromCache())
			}
			staged, err := filepath.Glob(filepath.Join(root, ".tmp.*"))
			require.NoError(t, err)
			require.Empty(t, staged)

			require.NoError(t, fs.Delete(ctx, path))
			require.NoError(t, os.Symlink("missing", filepath.Join(root, path)))
			err = fs.Write(ctx, winner)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileAlreadyExists), "%v", err)
			require.NoError(t, fs.Delete(ctx, path))
			require.NoError(t, os.Remove(filepath.Join(root, "nested")))
			require.NoError(t, fs.Write(ctx, winner), "recreate a removed parent directory")
		})
	}
}

// Failure to sync a directory is distinct from failure to publish the file.
// A caller can observe the committed link and retry the durability operation.
func TestLocalFSCreateVisibleAfterDirectorySyncFailure(t *testing.T) {
	for _, backend := range []string{"local", "etl"} {
		t.Run(backend, func(t *testing.T) {
			ctx, root := t.Context(), t.TempDir()
			var fs FileService
			var err error
			if backend == "local" {
				fs, err = NewLocalFS(ctx, "test", root, DisabledCacheConfig, nil)
			} else {
				fs, err = NewLocalETLFS("test", root)
			}
			require.NoError(t, err)
			t.Cleanup(func() { fs.Close(context.Background()) })
			parent := filepath.Join(root, "searchable")
			require.NoError(t, os.Mkdir(parent, 0700))
			t.Cleanup(func() { require.NoError(t, os.Chmod(parent, 0700)) })
			require.NoError(t, os.Chmod(parent, 0300))
			f, err := os.Open(parent)
			if err == nil {
				require.NoError(t, f.Close())
				t.Skip("test user can open a directory without read permission")
			}
			require.ErrorIs(t, err, os.ErrPermission)

			const payload = "data"
			err = fs.Write(ctx, IOVector{FilePath: "searchable/vector", Entries: []IOEntry{{Size: 4, Data: []byte(payload)}}})
			require.ErrorIs(t, err, os.ErrPermission)

			writer, err := fs.(ReaderWriterFileService).NewWriter(ctx, "searchable/stream")
			require.NoError(t, err)
			t.Cleanup(func() { _ = writer.Close() })
			_, err = io.WriteString(writer, payload)
			require.NoError(t, err)
			require.ErrorIs(t, writer.Close(), os.ErrPermission)
			for _, path := range []string{"searchable/vector", "searchable/stream"} {
				v := IOVector{FilePath: path, Policy: SkipAllCache, Entries: []IOEntry{{Size: 4}}}
				require.NoError(t, fs.Read(ctx, &v))
				require.Equal(t, payload, string(v.Entries[0].Data))
				v.Release()
				err := fs.Write(ctx, IOVector{FilePath: path, Entries: []IOEntry{{Size: 4, Data: []byte("lost")}}})
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileAlreadyExists), "%v", err)
			}
			require.NoError(t, os.Chmod(parent, 0700))
			require.NoError(t, syncLocalDir(parent))
			requireNoLocalDirectoryHandles(t, root, func() { fs.Close(ctx) })
		})
	}
}

func TestRemoveLocalFiles(t *testing.T) {
	root := t.TempDir()
	names := []string{"a/1", "a/2", "b/1", "b/full/1"}
	files := make([]string, 0, len(names))
	for _, name := range names {
		file := filepath.Join(root, name)
		require.NoError(t, os.MkdirAll(filepath.Dir(file), 0755))
		require.NoError(t, os.WriteFile(file, []byte("x"), 0644))
		files = append(files, file)
	}
	require.NoError(t, removeLocalFiles())
	require.NoError(t, removeLocalFiles(filepath.Join(root, "missing/1"), files[0], files[0]))
	require.NoFileExists(t, files[0])

	// The files after one that cannot be removed are removed, too.
	err := removeLocalFiles(filepath.Dir(files[3]), files[1], files[2])
	require.ErrorContains(t, err, "full")
	require.NoFileExists(t, files[1])
	require.NoFileExists(t, files[2])
	require.FileExists(t, files[3])
}
