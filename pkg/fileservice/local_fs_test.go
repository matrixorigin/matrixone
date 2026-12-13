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
	"testing/iotest"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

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

			// A source can fail after staging begins. A failed publisher still
			// owns its temporary file, but must not expose a destination.
			const abandoned = "nested/abandoned"
			sourceErr := errors.New("source failed after writing a byte")
			err = fs.Write(ctx, IOVector{FilePath: abandoned, Entries: []IOEntry{{Size: 3,
				ReaderForWrite: readerFunc(func(p []byte) (int, error) { return copy(p, "x"), sourceErr }),
			}}})
			require.ErrorIs(t, err, sourceErr)
			require.NoFileExists(t, filepath.Join(root, abandoned))
			staged, err = filepath.Glob(filepath.Join(root, ".tmp.*"))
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

func TestLocalFSWritesRetireCachedReads(t *testing.T) {
	for _, operation := range []string{"replace", "mutate", "partial-mutate"} {
		t.Run(operation, func(t *testing.T) {
			ctx := t.Context()
			diskPath := t.TempDir()
			fs, err := NewLocalFS(ctx, "local", t.TempDir(), CacheConfig{
				MemoryCapacity: ptrTo[toml.ByteSize](1 << 20),
				DiskCapacity:   ptrTo[toml.ByteSize](1 << 20), DiskPath: &diskPath,
				enableDiskCacheForLocalFS: true,
			}, nil)
			require.NoError(t, err)
			t.Cleanup(func() { fs.Close(context.Background()) })
			fs.SetAsyncUpdate(false)

			path := "dir/object"
			require.NoError(t, fs.Write(ctx, IOVector{
				FilePath: path, Entries: []IOEntry{{Size: 3, Data: []byte("old")}},
			}))
			read := func(policy Policy) *IOVector {
				t.Helper()
				v := &IOVector{FilePath: path, Policy: policy, Entries: []IOEntry{{
					Size: 3, ToCacheData: CacheOriginalData,
				}}}
				t.Cleanup(v.ReleaseReadResultOnError)
				return v
			}
			require.NoError(t, fs.Read(ctx, read(0)))
			if operation == "replace" {
				// Failure while staging must leave the previously cached file intact.
				require.Error(t, fs.Replace(ctx, IOVector{FilePath: path, Entries: []IOEntry{{Size: 4, Data: []byte("bad")}}}))
			}
			hit := read(0)
			require.NoError(t, fs.ReadCache(ctx, hit))
			require.NotNil(t, hit.Entries[0].CachedData)
			require.Equal(t, "old", string(hit.Entries[0].CachedData.Bytes()))

			// Pause the old storage read in its converter, after reading the old
			// bytes and before publishing anything to either cache.
			inFlight := read(SkipMemoryCacheReads | SkipDiskCacheReads)
			inFlight.Entries[0].ToCacheData.Decode = func(ctx context.Context, r io.Reader, b []byte, a CacheDataAllocator) (fscache.Data, error) {
				old, err := CacheOriginalData.Decode(ctx, r, b, a)
				if err != nil {
					return nil, err
				}
				entry := IOEntry{Size: 3, Data: []byte("new")}
				if operation == "replace" {
					err = fs.Replace(ctx, IOVector{FilePath: "local:/dir/./object", Entries: []IOEntry{entry}})
				} else {
					var mutator Mutator
					mutator, err = fs.NewMutator(ctx, "local:/dir/./object")
					if err == nil {
						if operation == "partial-mutate" {
							writeErr := errors.New("reader stopped after writing")
							entry.ReaderForWrite = io.MultiReader(strings.NewReader("new"), iotest.ErrReader(writeErr))
							mutateErr := mutator.Mutate(ctx, entry)
							if !errors.Is(mutateErr, writeErr) {
								err = fmt.Errorf("partial write should return %v, got %v", writeErr, mutateErr)
							}
						} else {
							err = mutator.Mutate(ctx, entry)
						}
						err = errors.Join(err, mutator.Close())
					}
				}
				if err != nil {
					old.Release()
					return nil, err
				}
				return old, nil
			}
			require.NoError(t, fs.Read(ctx, inFlight))
			require.Equal(t, "old", string(inFlight.Entries[0].CachedData.Bytes()))

			direct := read(SkipAllCache)
			require.NoError(t, fs.Read(ctx, direct))
			require.Equal(t, "new", string(direct.Entries[0].CachedData.Bytes()))
			for _, policy := range []Policy{0, SkipMemoryCache} {
				current := read(policy)
				require.NoError(t, fs.Read(ctx, current))
				require.Equal(t, direct.Entries[0].CachedData.Bytes(), current.Entries[0].CachedData.Bytes())
			}
		})
	}
}

func TestLocalFSPartialDeleteInvalidatesRemovedPrefix(t *testing.T) {
	ctx := t.Context()
	fs, err := NewLocalFS(ctx, "local", t.TempDir(), CacheConfig{MemoryCapacity: ptrTo[toml.ByteSize](1 << 20)}, nil)
	require.NoError(t, err)
	defer fs.Close(ctx)
	for _, path := range []string{"dir/first", "last"} {
		require.NoError(t, fs.Write(ctx, IOVector{FilePath: path, Entries: []IOEntry{{Size: 1, Data: []byte("a")}}}))
		v := IOVector{FilePath: path, Entries: []IOEntry{{Size: 1, ToCacheData: CacheOriginalData}}}
		require.NoError(t, fs.Read(ctx, &v))
		v.Release()
	}
	err = fs.Delete(ctx, "local:/dir/./first", "wrong:/bad", "last")
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrWrongService))
	for _, path := range []string{"dir/first", "last"} {
		v := IOVector{FilePath: path, Entries: []IOEntry{{Size: 1}}}
		require.NoError(t, fs.ReadCache(ctx, &v))
		require.Equal(t, path == "last", v.Entries[0].CachedData != nil)
		v.Release()
	}
}

type localBlockingDataCache struct {
	fscache.DataCache
	updateStarted chan struct{}
	releaseUpdate chan struct{}
	once          sync.Once
}

func (c *localBlockingDataCache) Set(ctx context.Context, key fscache.CacheKey, data fscache.Data, version fscache.ReadVersion) (bool, error) {
	c.once.Do(func() { close(c.updateStarted) })
	select {
	case <-ctx.Done():
		return false, ctx.Err()
	case <-c.releaseUpdate:
	}
	return c.DataCache.Set(ctx, key, data, version)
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
		DataCache:     local.memCache.cache,
		updateStarted: make(chan struct{}),
		releaseUpdate: make(chan struct{}),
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
	info, ok, err := localDirEntryInfo(fakeDirEntryInfo{
		err: &os.PathError{Op: "lstat", Path: "/tmp/ccTEST.cdtor.c", Err: os.ErrNotExist},
	})
	assert.Nil(t, err)
	assert.False(t, ok)
	assert.Nil(t, info)

	_, _, err = localDirEntryInfo(fakeDirEntryInfo{err: fs.ErrPermission})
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

	assert.Equal(t, int64(8), memCache1.cache.Used())
	assert.Equal(t, int64(8), memCache2.cache.Used())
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

type cancelOnMemoryInvalidation struct {
	fscache.DataCache
	cancel context.CancelFunc
}

func (c cancelOnMemoryInvalidation) DeletePaths(ctx context.Context, paths []string) {
	c.DataCache.DeletePaths(ctx, paths)
	c.cancel()
}

func TestLocalFSCommittedDeleteSurvivesCancellation(t *testing.T) {
	ctx := t.Context()
	local, err := NewLocalFS(ctx, "local", t.TempDir(), CacheConfig{
		MemoryCapacity: ptrTo[toml.ByteSize](1 << 20), DiskPath: ptrTo(t.TempDir()),
		DiskCapacity: ptrTo[toml.ByteSize](1 << 20), enableDiskCacheForLocalFS: true,
	}, nil)
	require.NoError(t, err)
	defer local.Close(context.Background())
	require.NoError(t, local.Write(ctx, IOVector{FilePath: "obj", Entries: []IOEntry{{Size: 3, Data: []byte("old")}}}))
	require.NoError(t, local.diskCache.SetFile(ctx, "obj", func(ctx context.Context) (io.ReadCloser, error) {
		return local.NewReader(ctx, "obj")
	}))
	cached := local.diskCache.pathForFile("obj")
	require.FileExists(t, cached)

	// Cancellation at the last cache invalidation cannot undo the committed unlink.
	request, cancel := context.WithCancel(ctx)
	defer cancel()
	local.memCache.cache = cancelOnMemoryInvalidation{local.memCache.cache, cancel}
	require.ErrorIs(t, local.Delete(request, "local:obj"), context.Canceled)
	require.NoFileExists(t, local.toNativeFilePath("obj"))
	require.NoFileExists(t, cached)
}

func TestLocalFSCommittedDeleteQuarantinesDiskCacheUnlinkFailure(t *testing.T) {
	testLocalFSCommittedDeleteQuarantinesDiskCache(t, false)
}

func TestLocalFSCommittedDeleteQuarantinesUnlistableRanges(t *testing.T) {
	testLocalFSCommittedDeleteQuarantinesDiskCache(t, true)
}

func testLocalFSCommittedDeleteQuarantinesDiskCache(t *testing.T, failRangeListing bool) {
	t.Helper()
	ctx := t.Context()
	local, err := NewLocalFS(ctx, "local", t.TempDir(), CacheConfig{
		DiskPath: ptrTo(t.TempDir()), DiskCapacity: ptrTo[toml.ByteSize](1 << 20), enableDiskCacheForLocalFS: true,
	}, nil)
	require.NoError(t, err)
	defer local.Close(context.Background())
	local.SetAsyncUpdate(false)
	cache := local.diskCache
	s3 := &S3FS{diskCache: cache} // Exercise the admission hint against the same cache.
	const object, unrelated = "obj", "unrelated"
	const old, fresh = "oldold", "newnew"
	const size = 3
	write := func(path, data string) {
		t.Helper()
		require.NoError(t, local.Write(ctx, IOVector{FilePath: path, Entries: []IOEntry{{Size: int64(len(data)), Data: []byte(data)}}}))
	}
	populate := func() {
		t.Helper()
		// Prime both an exact-range cache hit and a full-object fallback from
		// real storage. The two ranges distinguish the competing read paths.
		vec := IOVector{FilePath: object, Policy: SkipMemoryCache, Entries: []IOEntry{{Size: size}}}
		defer vec.Release()
		require.NoError(t, local.Read(ctx, &vec))
		require.NoError(t, cache.SetFile(ctx, object, func(ctx context.Context) (io.ReadCloser, error) {
			return local.NewReader(ctx, object)
		}))
	}
	read := func(path string, offset int64, want string) {
		t.Helper()
		vec := IOVector{FilePath: path, Policy: SkipMemoryCache, Entries: []IOEntry{{Offset: offset, Size: size}}}
		defer vec.Release()
		err := local.Read(ctx, &vec)
		if want == "" {
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "deleted-object read: %v", err)
			return
		}
		require.NoError(t, err)
		require.Same(t, cache, vec.Entries[0].fromCache)
		require.Equal(t, want, string(vec.Entries[0].Data))
	}

	write(object, old)
	populate()
	hint := &IOVector{Entries: []IOEntry{{Size: size}}}
	require.True(t, IsWholeObjectCached(s3, object))
	require.True(t, sharedDecodeDiskFillAvailable(cache, object, hint))
	// No source for this entry: a successful unrelated read must be a disk
	// cache hit, not a fallback masked by an available source object.
	require.NoError(t, cache.Update(ctx, &IOVector{
		FilePath: unrelated, Entries: []IOEntry{{Size: size, Data: []byte("hit")}},
	}, false))
	read(object, 0, old[:size])
	read(object, size, old[size:])

	full := cache.pathForFile(object)
	ranges := cache.rangeDirectory(object)
	exact := rangeFilePath(ranges, IOEntry{Size: size})
	if failRangeListing {
		// An existing range can escape enumeration without being removed.
		// Restore the directory after the delete, making that old range
		// physically readable before attempting a cache read.
		hidden := ranges + ".hidden"
		require.NoError(t, os.Rename(ranges, hidden))
		require.NoError(t, os.WriteFile(ranges, nil, 0600))
		require.ErrorIs(t, local.Delete(ctx, object), syscall.ENOTDIR)
		require.NoError(t, os.Remove(ranges))
		require.NoError(t, os.Rename(hidden, ranges))
		require.NoFileExists(t, full)
	} else {
		cache.removeFile = func(path string) error {
			if path == full || path == exact {
				return &os.PathError{Op: "remove", Path: path, Err: syscall.EACCES}
			}
			return os.Remove(path)
		}
		require.ErrorIs(t, local.Delete(ctx, object), syscall.EACCES)
		cache.removeFile = os.Remove
		raw, err := os.ReadFile(full)
		require.NoError(t, err)
		require.Equal(t, old, string(raw))
	}
	require.NoFileExists(t, local.toNativeFilePath(object), "the source deletion already committed")
	require.False(t, IsWholeObjectCached(s3, object), "a stale full-file entry is not usable")
	require.False(t, sharedDecodeDiskFillAvailable(cache, object, hint), "shared decode must not choose stale disk input")
	raw, err := os.ReadFile(exact)
	require.NoError(t, err)
	require.Equal(t, old[:size], string(raw))
	read(object, 0, "")
	read(object, size, "")
	read(unrelated, 0, "hit")

	// Recreating the source must immediately expose fresh storage, even
	// before a cache invalidation retry clears the quarantine.
	write(object, fresh)
	for _, offset := range []int64{0, size} {
		func() {
			vec := IOVector{FilePath: object, Policy: SkipMemoryCache, Entries: []IOEntry{{Offset: offset, Size: size}}}
			defer vec.Release()
			require.NoError(t, local.Read(ctx, &vec))
			require.False(t, vec.Entries[0].WasFromCache())
			require.Equal(t, fresh[offset:offset+size], string(vec.Entries[0].Data))
		}()
	}
	require.NoError(t, cache.DeletePaths(ctx, []string{object}), "retry clears the cached stale bytes")
	require.NoFileExists(t, exact)
	require.NoFileExists(t, full)
	populate()
	require.True(t, IsWholeObjectCached(s3, object))
	require.True(t, sharedDecodeDiskFillAvailable(cache, object, hint))
	read(object, 0, fresh[:size])
	read(object, size, fresh[size:])
}
