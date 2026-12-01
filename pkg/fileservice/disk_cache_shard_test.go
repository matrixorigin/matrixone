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
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"io/fs"
	"os"
	pathpkg "path"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/stretchr/testify/require"
)

func TestDiskCacheShardIsStable(t *testing.T) {
	// Pinned values: a different shard function would make every existing
	// cache file unreachable after an upgrade.
	for path, want := range map[string]string{
		"":  "dc5",
		"a": "92c",
		"query_result/ws_0c604661_01a1396b-fe6e-7c0a-a85b-255064397d69_1.blk": "ea5",
		"01a1396b-b939-7682-af2b-6bc1573dd579_00000":                          "412",
	} {
		require.Equal(t, want, diskCacheShard(path), path)
	}

	for i := 0; i < 1000; i++ {
		path := fmt.Sprintf("object-%d", i)
		h := fnv.New32a()
		_, _ = h.Write([]byte(path))
		require.Equal(t, fmt.Sprintf("%03x", h.Sum32()%diskCacheShardCount), diskCacheShard(path))
		require.True(t, isDiskCacheShard(diskCacheShard(path)))
	}
}

func TestDiskCachePathsNormalizeDotSegments(t *testing.T) {
	cache := newLifecycleTestDiskCache(t)
	// "foo/./bar" and "foo/bar" name the same backing object (this mirrors
	// how S3 and the rest of fileservice treat them, see ParsePath/path.Clean
	// elsewhere in this package). filepath.Join cleans the "N-N..."
	// filename component for free, so the shard has to be derived from the
	// same cleaned form, or the two spellings would be sharded apart and a
	// delete issued through one spelling would leave the other reachable.
	require.Equal(t, cache.objectKey("foo/bar"), cache.objectKey("foo/./bar"))
	require.Equal(t,
		cache.pathForIOEntry("foo/bar", IOEntry{Offset: 1, Size: 2}),
		cache.pathForIOEntry("foo/./bar", IOEntry{Offset: 1, Size: 2}),
	)
}

// TestDiskCacheAliasDelete and TestDiskCacheS3AliasDelete reproduce a review
// finding against the initial version of this change: diskCacheShard hashed
// the raw, uncleaned object path, so an alias like "foo/./bar" sharded apart
// from "foo/bar" even though they name the same object. A delete or
// overwrite issued through one spelling left the other's cache entry
// reachable and stale.
func TestDiskCacheAliasDelete(t *testing.T) {
	ctx := context.Background()
	cache := newLifecycleTestDiskCache(t)
	const original = "foo/./bar"
	const canonical = "foo/bar"
	require.Equal(t, pathpkg.Join("prefix", original), pathpkg.Join("prefix", canonical))
	require.NoError(t, cache.SetFile(ctx, original, func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader([]byte("old"))), nil
	}))
	require.NoError(t, cache.DeletePaths(ctx, []string{canonical}))
	v := &IOVector{FilePath: original, Entries: []IOEntry{{Offset: 0, Size: 3}}}
	defer v.Release()
	require.NoError(t, cache.Read(ctx, v))
	require.False(t, v.Entries[0].done, "alias deletion must invalidate the full file for the same backing object")
}

func TestDiskCacheS3AliasDelete(t *testing.T) {
	ctx := context.Background()
	s, err := NewS3FS(ctx, ObjectStorageArguments{Name: "s3", Endpoint: "disk", Bucket: t.TempDir()}, DisabledCacheConfig, nil, true, false)
	require.NoError(t, err)
	t.Cleanup(func() { s.Close(ctx) })
	cache := newLifecycleTestDiskCache(t)
	s.diskCache = cache
	const original = "foo/./bar"
	const canonical = "foo/bar"
	write := func(data string) {
		require.NoError(t, s.Write(ctx, IOVector{FilePath: original, Entries: []IOEntry{{Size: 3, Data: []byte(data)}}, Policy: SkipFullFilePreloads}))
	}
	write("old")
	require.NoError(t, cache.SetFile(ctx, original, func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader([]byte("old"))), nil
	}))
	require.NoError(t, s.Delete(ctx, canonical))
	write("new")
	v := &IOVector{FilePath: original, Entries: []IOEntry{{Offset: 0, Size: 3}}, Policy: SkipMemoryCache | SkipDiskCacheWrites}
	defer v.Release()
	require.NoError(t, s.Read(ctx, v))
	require.Equal(t, []byte("new"), v.Entries[0].Data, "reading rewritten S3 object must not return its deleted predecessor")
}

// Cache files of an earlier layout are removed at startup and never served.
func TestDiskCacheOldLayoutFilesAreRemovedAtStartup(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	content := []byte("foobar")

	old := []string{
		filepath.Join(dir, "fullfoo"+legacyCacheFileSuffix),
		filepath.Join(dir, "0-3foo"+legacyCacheFileSuffix),
		filepath.Join(dir, diskCacheShard("foo"), "0-6foo"+legacyCacheFileSuffix),
		filepath.Join(dir, diskCacheShard("foo"), rangeFilePrefix+"0-6"+rangeFileSeparator+"foo"+legacyCacheFileSuffix),
		filepath.Join(dir, diskCacheShard("foo"), rangeFilePrefix+"00-6"+rangeFileSeparator+"foo"+cacheFileSuffix),
		filepath.Join(dir, diskCacheShard("foo"), "0-6foo"+cacheFileSuffix),
		filepath.Join(dir, diskCacheShard("foo"), "0-6foo"+legacyCacheFileSuffix+".tmp"),
	}
	for _, path := range old {
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, os.WriteFile(path, content, 0o644))
	}

	cache, err := NewDiskCache(ctx, dir, fscache.ConstCapacity(1<<20), nil, false, nil, "")
	require.NoError(t, err)
	defer cache.Close(ctx)

	for _, path := range old {
		require.False(t, cache.cache.Contains(path), path)
		_, err := os.Stat(path)
		require.ErrorIs(t, err, os.ErrNotExist, path)
	}
	vector := &IOVector{
		FilePath: "foo",
		Entries:  []IOEntry{{Offset: 0, Size: 3}},
	}
	require.NoError(t, cache.Read(ctx, vector))
	require.False(t, vector.Entries[0].done)

	require.NoError(t, cache.SetFile(ctx, "foo", func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(content)), nil
	}))
	cache.Flush(ctx)
	vector = &IOVector{
		FilePath: "foo",
		Entries:  []IOEntry{{Offset: 0, Size: 3}},
	}
	require.NoError(t, cache.Read(ctx, vector))
	require.Equal(t, content[:3], vector.Entries[0].Data)
	vector.Release()
}

func TestClassifyDiskFull(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want diskFullKind
	}{
		{nil, notDiskFull},
		{errors.New("boom"), notDiskFull},
		{&fs.PathError{Op: "rename", Path: "x", Err: syscall.ENOSPC}, diskNoSpace},
		{fmt.Errorf("finalize: %w", &os.LinkError{Op: "rename", Old: "a", New: "b", Err: syscall.ENOSPC}), diskNoSpace},
		{&fs.PathError{Op: "write", Path: "x", Err: syscall.EDQUOT}, diskQuotaExceeded},
		{errorStr("write x: no space left on device"), diskNoSpace},
		{errorStr("write x: disk quota exceeded"), diskQuotaExceeded},
	} {
		require.Equal(t, tc.want, classifyDiskFull(tc.err), "%v", tc.err)
	}
}

const diskFullTestItemBytes = 1024

// newDiskFullTestCache returns a full cache of 100 items. disk reports the
// cache filesystem as exactly as large as the bytes the cache initially used,
// so it is exhausted until the cache frees space.
func newDiskFullTestCache(t *testing.T) (cache *DiskCache, initialUsed int64) {
	t.Helper()
	const numItems = 100
	cache, err := NewDiskCache(
		context.Background(),
		t.TempDir(),
		fscache.ConstCapacity(numItems*diskFullTestItemBytes),
		nil,
		false,
		nil,
		"",
	)
	require.NoError(t, err)
	t.Cleanup(func() { cache.Close(context.Background()) })
	for i := 0; i < numItems; i++ {
		cache.cache.Set(context.Background(), filepath.Join(cache.path, "item", strconv.Itoa(i)), struct{}{}, diskFullTestItemBytes)
	}
	initialUsed = cache.cache.Used()
	require.Equal(t, int64(numItems*diskFullTestItemBytes), initialUsed)
	return cache, initialUsed
}

func (d *DiskCache) withFilesystemAvailable(available func() uint64, ok bool) {
	d.statFilesystem = func(string) (diskCacheFilesystemStat, bool) {
		return diskCacheFilesystemStat{
			availableBytes: available(),
			totalInodes:    1000,
			freeInodes:     1000,
		}, ok
	}
}

// A disk-full error evicts a tenth of the cache when the filesystem is out of bytes or
// inodes, its state is unknown, or a quota is exceeded; an ENOSPC with free bytes and
// inodes (a full directory index) and a source error evict nothing.
func TestDiskCacheEvictForDiskFull(t *testing.T) {
	enospc := &fs.PathError{Op: "write", Path: "x", Err: syscall.ENOSPC}
	stat := func(bytes uint64, total, free uint64, ok bool) func(string) (diskCacheFilesystemStat, bool) {
		return func(string) (diskCacheFilesystemStat, bool) {
			return diskCacheFilesystemStat{availableBytes: bytes, totalInodes: total, freeInodes: free}, ok
		}
	}
	for _, c := range []struct {
		name   string
		stat   func(string) (diskCacheFilesystemStat, bool)
		err    error
		repeat int
		evicts bool
	}{
		{"free space keeps cache", stat(1<<40, 1000, 1000, true), &fs.PathError{Op: "rename", Path: "x", Err: syscall.ENOSPC}, 20, false},
		{"bytes exhausted", stat(0, 1000, 1000, true), enospc, 1, true},
		{"inodes exhausted", stat(1<<40, 1000, 0, true), enospc, 1, true},
		{"inodes exhausted under 100 inodes", stat(1<<40, 64, 0, true), enospc, 1, true},
		{"unknown filesystem state", stat(1<<40, 1000, 1000, false), enospc, 1, true},
		{"quota exceeded", stat(1<<40, 1000, 1000, true), &fs.PathError{Op: "write", Path: "x", Err: syscall.EDQUOT}, 1, true},
		{"source error", stat(0, 1000, 1000, true), &diskCacheSourceError{err: syscall.ENOSPC}, 1, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			cache, used := newDiskFullTestCache(t)
			cache.statFilesystem = c.stat
			for range c.repeat {
				cache.evictForDiskFull(context.Background(), c.err)
			}
			if c.evicts {
				used -= int64(100 * diskFullTestItemBytes / 10)
			}
			require.Equal(t, used, cache.cache.Used())
		})
	}
}

func TestDiskCacheConcurrentDiskFullFailuresEvictOnce(t *testing.T) {
	cache, used := newDiskFullTestCache(t)
	n := int64(100 * diskFullTestItemBytes / 10)
	// The filesystem is exhausted until the cache has released n bytes.
	cache.withFilesystemAvailable(func() uint64 {
		return uint64(used - cache.cache.Used())
	}, true)

	const numFailures = 32
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < numFailures; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			cache.evictForDiskFull(context.Background(), &fs.PathError{Op: "write", Path: "x", Err: syscall.ENOSPC})
		}()
	}
	close(start)
	wg.Wait()

	// Evictions deferred while the eviction lock was busy are applied by the
	// next eviction; include them.
	done := make(chan int64, 1)
	cache.cache.Evict(context.Background(), done, 0)
	<-done
	require.Equal(t, used-n, cache.cache.Used())
}
