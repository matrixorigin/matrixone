// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package fileservice

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/stretchr/testify/require"
)

func TestDiskCacheRetirementSurvivesRemovalFailure(t *testing.T) {
	ctx := t.Context()
	cacheDir, bucket := t.TempDir(), t.TempDir()
	newFS := func() *S3FS {
		f, err := NewS3FS(ctx, ObjectStorageArguments{Name: "review", Endpoint: "disk", Bucket: bucket},
			CacheConfig{DiskPath: &cacheDir, DiskCapacity: ptrTo[toml.ByteSize](1 << 20)}, nil, false, false)
		require.NoError(t, err)
		t.Cleanup(func() { f.Close(context.Background()) })
		<-f.diskCache.load.done
		f.diskCache.prefetchRange = prefetchRangeConfig{}
		return f
	}
	f := newFS()
	write := func(data string) error {
		return f.Write(ctx, IOVector{FilePath: "obj", Policy: SkipDiskCacheWrites,
			Entries: []IOEntry{{Size: 3, Data: []byte(data)}}})
	}
	read := func(policy Policy) string {
		v := &IOVector{FilePath: "obj", Policy: policy | SkipMemoryCache | SkipFullFilePreloads, Entries: []IOEntry{{Size: 3}}}
		defer v.Release()
		require.NoError(t, f.Read(ctx, v))
		return string(v.Entries[0].Data)
	}
	require.NoError(t, write("old"))
	require.Equal(t, "old", read(0))
	f.diskCache.pub.flush(ctx)
	rangePath := f.diskCache.pathForIOEntry("obj", IOEntry{Size: 3})
	require.FileExists(t, rangePath)
	parent := filepath.Dir(rangePath)
	require.NoError(t, os.Chmod(parent, 0500))
	t.Cleanup(func() { require.NoError(t, os.Chmod(parent, 0700)) })
	if probe, err := os.OpenFile(filepath.Join(parent, "permission-probe"), os.O_CREATE|os.O_WRONLY, 0600); err == nil {
		require.NoError(t, probe.Close())
		require.NoError(t, os.Remove(probe.Name()))
		t.Skip("test user bypasses directory write permissions")
	}

	// Storage deletes successfully, but the asynchronous disk removal fails.
	require.NoError(t, f.Delete(ctx, "obj"))
	f.diskCache.pub.flush(ctx)
	require.FileExists(t, rangePath)
	require.True(t, f.diskCache.retirements.has(f.diskCache.objectKey("obj")))
	require.NoError(t, write("new"))
	require.Equal(t, "new", read(SkipDiskCacheWrites))
	require.Equal(t, "new", read(SkipAllCache))

	f.Close(context.Background())
	f = newFS()
	f.diskCache.pub.flush(ctx)
	require.FileExists(t, rangePath)
	require.Equal(t, "new", read(SkipDiskCacheWrites))
	// Old bytes must not become eligible again through startup reindexing.
	require.True(t, f.diskCache.retirements.has(f.diskCache.objectKey("obj")))

	// Restoring the filesystem and retrying cache cleanup recovers admission.
	require.NoError(t, os.Chmod(parent, 0700))
	require.NoError(t, f.diskCache.DeletePaths(ctx, []string{"obj"}))
	f.diskCache.pub.flush(ctx)
	require.False(t, f.diskCache.retirements.has(f.diskCache.objectKey("obj")))
	require.NoFileExists(t, rangePath)
	require.Equal(t, "new", read(0))
	f.diskCache.pub.flush(ctx)
	require.FileExists(t, rangePath)
	b, err := os.ReadFile(rangePath)
	require.NoError(t, err)
	require.Equal(t, "new", string(b))
}

func TestDiskCacheRetirementIntentFailureDoesNotMutateStorage(t *testing.T) {
	ctx := t.Context()
	cacheDir, bucket := t.TempDir(), t.TempDir()
	f, err := NewS3FS(ctx, ObjectStorageArguments{Name: "review", Endpoint: "disk", Bucket: bucket},
		CacheConfig{DiskPath: &cacheDir, DiskCapacity: ptrTo[toml.ByteSize](1 << 20)}, nil, false, false)
	require.NoError(t, err)
	t.Cleanup(func() { f.Close(context.Background()) })
	<-f.diskCache.load.done
	require.NoError(t, f.Write(ctx, IOVector{FilePath: "obj", Policy: SkipDiskCacheWrites, Entries: []IOEntry{{Size: 3, Data: []byte("old")}}}))
	require.NoError(t, f.diskCache.Update(ctx, &IOVector{FilePath: "obj", Entries: []IOEntry{{Size: 3, Data: []byte("old")}}}, false))
	f.diskCache.pub.flush(ctx)
	require.NotEmpty(t, f.diskCache.ranges.of(f.diskCache.objectKey("obj")))
	dir := f.diskCache.retirements.dir
	require.NoError(t, os.Chmod(dir, 0500))
	t.Cleanup(func() { require.NoError(t, os.Chmod(dir, 0700)) })
	if probe, err := os.OpenFile(filepath.Join(dir, "permission-probe"), os.O_CREATE|os.O_WRONLY, 0600); err == nil {
		require.NoError(t, probe.Close())
		require.NoError(t, os.Remove(probe.Name()))
		t.Skip("test user bypasses directory write permissions")
	}
	require.ErrorIs(t, f.Delete(ctx, "obj"), os.ErrPermission)
	v := &IOVector{FilePath: "obj", Policy: SkipAllCache, Entries: []IOEntry{{Size: 3}}}
	t.Cleanup(v.Release)
	require.NoError(t, f.Read(ctx, v))
	require.Equal(t, "old", string(v.Entries[0].Data), "no delete can occur without durable retirement")
}

func TestDiskCacheRetirementRecoveryRequiresDirectorySync(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	var failSync atomic.Bool
	var syncAttempts atomic.Int64
	open := func(interval time.Duration) *DiskCache {
		d, err := newDiskCache(ctx, root, fscache.ConstCapacity(1<<20), nil, false, nil, "", "", diskCacheOptions{
			retirementRetryInterval: interval,
			retirementSyncDir: func(path string) error {
				syncAttempts.Add(1)
				if failSync.Load() {
					return os.ErrPermission
				}
				return syncLocalDir(path)
			},
		})
		require.NoError(t, err)
		t.Cleanup(func() { d.Close(context.Background()) })
		return d
	}
	const object = "nested/path/object"
	d := open(time.Hour)
	require.NoError(t, d.Update(ctx, &IOVector{FilePath: object, Entries: []IOEntry{{Size: 3, Data: []byte("old")}}}, false))
	d.Flush(ctx)
	path := d.pathForIOEntry(object, IOEntry{Size: 3})
	key := d.objectKey(object)
	require.FileExists(t, path)
	failSync.Store(true)
	require.NoError(t, d.DeletePaths(ctx, []string{object}))
	d.Flush(ctx)
	require.NoFileExists(t, path)
	require.True(t, d.retirements.has(key))
	d.Close(context.Background())

	// The failed unlink sync is no longer in memory. The parent directory
	// has disappeared too; an empty startup scan proves neither removal.
	require.NoError(t, os.RemoveAll(filepath.Dir(path)))
	before := syncAttempts.Load()
	d = open(10 * time.Millisecond)
	d.Flush(ctx)
	require.True(t, d.loadComplete.Load())
	require.Greater(t, syncAttempts.Load(), before)
	require.True(t, d.retirements.has(key), "recovery must not forget an unsynced removal")
	rel, err := d.retirements.relative(key)
	require.NoError(t, err)
	marker := filepath.Join(d.retirements.dir, retirementName(rel))
	require.FileExists(t, marker)

	failSync.Store(false)
	require.Eventually(t, func() bool { return !d.retirements.has(key) }, 5*time.Second, 10*time.Millisecond)
	require.NoFileExists(t, marker)
}

func TestDiskCacheRetirementRetriesIncompleteStartupScan(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	const object = "nested/path/object"
	d, err := NewDiskCache(ctx, root, fscache.ConstCapacity(1<<20), nil, false, nil, "")
	require.NoError(t, err)
	t.Cleanup(func() { d.Close(context.Background()) })
	require.NoError(t, d.Update(ctx, &IOVector{FilePath: object, Entries: []IOEntry{{Size: 3, Data: []byte("old")}}}, false))
	d.Flush(ctx)
	path := d.pathForIOEntry(object, IOEntry{Size: 3})
	key := d.objectKey(object)
	shard := filepath.Join(root, diskCacheShard(object))
	require.FileExists(t, path)
	d.Close(context.Background())

	var failSync atomic.Bool
	failSync.Store(true)
	var attempts atomic.Int64
	reopened, err := newDiskCache(ctx, root, fscache.ConstCapacity(1<<20), nil, false, nil, "", "", diskCacheOptions{
		retirementRetryInterval: 10 * time.Millisecond,
		loadWalkDir: func(root string, visit fs.WalkDirFunc) error {
			return filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
				if path == shard {
					if err := visit(path, nil, os.ErrPermission); err != nil {
						return err
					}
					return fs.SkipDir
				}
				return visit(path, entry, err)
			})
		},
		retirementSyncDir: func(path string) error {
			attempts.Add(1)
			if failSync.Load() {
				return os.ErrPermission
			}
			return syncLocalDir(path)
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { reopened.Close(context.Background()) })
	require.False(t, reopened.loadComplete.Load())
	require.Empty(t, reopened.ranges.of(key))
	require.FileExists(t, path, "the incomplete loader did not see the old extent")
	require.NoError(t, reopened.DeletePaths(ctx, []string{object}))
	reopened.Flush(ctx)
	require.True(t, reopened.retirements.has(key))
	require.Positive(t, attempts.Load())
	read := &IOVector{FilePath: object, Entries: []IOEntry{{Size: 3}}}
	defer read.Release()
	require.NoError(t, reopened.Read(ctx, read))
	require.False(t, read.Entries[0].done)

	// No restart and no full reindex: a bounded retry proves the object's
	// namespace after the transient failure, and later deletes also clear.
	failSync.Store(false)
	require.Eventually(t, func() bool { return !reopened.retirements.has(key) }, 5*time.Second, 10*time.Millisecond)
	require.NoFileExists(t, path)
	require.NoError(t, reopened.DeletePaths(ctx, []string{"never-cached"}))
	reopened.Flush(ctx)
	require.False(t, reopened.retirements.has(reopened.objectKey("never-cached")))
	require.False(t, reopened.loadComplete.Load(), "retirement recovery does not rerun startup indexing")
}

func TestDiskCacheRetirementProofCannotClearLaterMutation(t *testing.T) {
	root := t.TempDir()
	r, err := openDiskRetirements(root)
	require.NoError(t, err)
	key := filepath.Join(root, "123", "object.mofscache")
	release, err := r.begin([]string{key}, false)
	require.NoError(t, err)
	release()
	entered, resume := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(resume) })
	defer unblock()
	done := make(chan error, 1)
	go func() {
		done <- r.cleaned(key, func(bool) (bool, error) {
			close(entered)
			<-resume
			return true, nil
		})
	}()
	waitClosed(t, entered, "retirement proof")
	release, err = r.begin([]string{key}, false)
	require.NoError(t, err)
	release()
	unblock()
	require.NoError(t, <-done)
	require.True(t, r.has(key), "a proof from an older mutation cannot clear the new intent")
	require.NoError(t, r.cleaned(key, func(bool) (bool, error) { return true, nil }))
	require.False(t, r.has(key))
}

func TestIndexRetirementRecoveryRequiresDirectorySync(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	r, err := openDiskRetirements(root)
	require.NoError(t, err)
	key := filepath.Join(root, "123", "object"+cacheDirSuffix)
	require.NoError(t, os.MkdirAll(key, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(key, "data"), []byte("old"), 0600))
	release, err := r.begin([]string{key}, false)
	require.NoError(t, err)
	release()
	var failSync atomic.Bool
	failSync.Store(true)
	d, err := newDiskCache(ctx, root, fscache.ConstCapacity(1<<20), nil, false, nil, "", "", diskCacheOptions{
		dirEntries:              true,
		retirementRetryInterval: 10 * time.Millisecond,
		loadWalkDir: func(root string, visit fs.WalkDirFunc) error {
			// Exact-path index proof does not depend on the full load.
			return os.ErrPermission
		},
		retirementSyncDir: func(path string) error {
			if failSync.Load() {
				return os.ErrPermission
			}
			return syncLocalDir(path)
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { d.Close(context.Background()) })
	d.Flush(ctx)
	require.False(t, d.loadComplete.Load())
	require.NoDirExists(t, key)
	require.True(t, d.retirements.has(key))
	failSync.Store(false)
	require.Eventually(t, func() bool { return !d.retirements.has(key) }, 5*time.Second, 10*time.Millisecond)
}
