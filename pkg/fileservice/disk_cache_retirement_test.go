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
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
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
		done <- r.cleaned(key, func(bool, bool) (bool, error) {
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
	require.NoError(t, r.cleaned(key, func(bool, bool) (bool, error) { return true, nil }))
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

func TestDiskCacheRetirementConcurrentOpen(t *testing.T) {
	root := t.TempDir()
	other := t.TempDir()
	longKey := strings.Repeat("x", 200)
	dir := filepath.Join(root, cacheRetirementDir)
	require.NoError(t, os.Mkdir(dir, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(dir, retirementName(longKey)), []byte(longKey), 0600))
	first, peer := &DiskCache{path: root}, &DiskCache{path: root}
	defer first.leaveDir()
	defer peer.leaveDir()
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		started, resume := make(chan struct{}), make(chan struct{})
		unblock := sync.OnceFunc(func() { close(resume) })
		defer unblock()
		firstDone, peerDone := make(chan error, 1), make(chan error, 1)
		go func() {
			firstDone <- first.joinDir(ctx, func(key string) (*diskRetirements, error) {
				close(started)
				<-resume
				return openDiskRetirements(key)
			})
		}()
		<-started

		// A second scan could lose a long-key marker to the first
		// owner's cleanup between ReadDir and ReadFile.
		go func() {
			peerDone <- peer.joinDir(ctx, func(string) (*diskRetirements, error) {
				return nil, fs.ErrNotExist
			})
		}()
		synctest.Wait()
		require.Empty(t, peerDone)
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		require.ErrorIs(t, (&DiskCache{path: root}).joinDir(canceled, openDiskRetirements), context.Canceled)
		// A slow scan must not hold the registry lock across I/O.
		independent := &DiskCache{path: other}
		require.NoError(t, independent.joinDir(ctx, openDiskRetirements))
		independent.leaveDir()

		unblock()
		require.NoError(t, <-firstDone)
		require.NoError(t, <-peerDone)
		require.Same(t, first.retirements, peer.retirements)
		require.True(t, peer.retirements.has(filepath.Join(root, longKey)))
		require.Equal(t, 2, first.retirements.users)
	})
}

func TestDiskCacheRetirementReopenAfterMarkerError(t *testing.T) {
	root := t.TempDir()
	open := func() (*DiskCache, error) {
		return newDiskCache(t.Context(), root, fscache.ConstCapacity(1<<20), nil, false, nil, "", "", diskCacheOptions{})
	}
	d, err := open()
	require.NoError(t, err)
	d.Close(context.Background())

	// With no live owner, a genuine read error must fail recovery.
	// A directory in place of a hashed marker fails even as root.
	marker := filepath.Join(root, cacheRetirementDir, retirementName(strings.Repeat("x", 200)))
	require.NoError(t, os.Mkdir(marker, 0700))
	failed, err := open()
	if failed != nil {
		defer failed.Close(context.Background())
	}
	var readErr *fs.PathError
	require.ErrorAs(t, err, &readErr)
	require.Equal(t, marker, readErr.Path)
	require.NoError(t, os.Remove(marker))
	reopened, err := open()
	require.NoError(t, err)
	defer reopened.Close(context.Background())
	require.NotSame(t, d.retirements, reopened.retirements)
}

func TestSharedDiskCacheRetirementRecoversAfterPeerDrains(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	memory := NewMemCache(fscache.ConstCapacity(1<<20), nil, nil, "")
	t.Cleanup(func() { memory.Close(context.Background()) })
	open := func(allocator CacheDataAllocator) *DiskCache {
		d, err := newDiskCache(ctx, root, fscache.ConstCapacity(1<<20), nil, false, allocator, "", "",
			diskCacheOptions{retirementRetryInterval: 10 * time.Millisecond})
		require.NoError(t, err)
		t.Cleanup(func() { d.Close(context.Background()) })
		return d
	}
	a, b := open(memory), open(nil)
	const object = "nested/old"
	put := func(d *DiskCache, name string, offset int64, value string) string {
		entry := IOEntry{Offset: offset, Size: int64(len(value)), Data: []byte(value)}
		require.NoError(t, d.Update(ctx, &IOVector{FilePath: name, Entries: []IOEntry{entry}}, false))
		d.Flush(ctx)
		path := d.pathForIOEntry(name, entry)
		require.FileExists(t, path)
		return path
	}
	// Independent indexes: neither cache saw a range published by the other.
	old1 := put(a, object, 0, "old")
	old2 := put(a, object, 3, "old")
	peerOnly := put(b, "peer-only", 0, "old")
	key := a.objectKey(object)
	require.Empty(t, b.ranges.of(key))

	v := &IOVector{FilePath: object, Entries: []IOEntry{{Size: 3, CachedData: memory.CopyToCacheData(ctx, []byte("old")), ToCacheData: CacheOriginalData}}}
	t.Cleanup(v.Release)
	require.NoError(t, memory.Update(ctx, v, false))
	source := memory.reads.begin(object)
	defer source.release()
	s := &S3FS{name: "shared", memCache: memory, diskCache: a}
	lookup := func() bool {
		v := &IOVector{FilePath: object, Entries: []IOEntry{{Size: 3, ToCacheData: CacheOriginalData}}}
		defer v.Release()
		return TryReadMemoryCache(ctx, s, v)
	}
	require.True(t, lookup())

	require.NoError(t, b.DeletePaths(ctx, []string{object}))
	b.Flush(ctx)
	require.True(t, a.retirements.has(key))
	require.False(t, lookup(), "the direct memory fast path must honor shared retirement")
	require.FileExists(t, old1)
	require.FileExists(t, old2)

	// A canceled Close must not masquerade as a drained peer.
	entered, resume := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(resume) })
	t.Cleanup(unblock)
	require.True(t, b.pub.queue(key, queuedJob{"test-close", key}, func() error {
		close(entered)
		<-resume
		return nil
	}))
	waitClosed(t, entered, "peer removal")
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	b.Close(cancelled)
	a.retirements.mu.Lock()
	users := a.retirements.users
	a.retirements.mu.Unlock()
	require.Equal(t, 2, users)
	require.True(t, a.retirements.has(key))

	unblock()
	// The canceled caller does not have to invoke Close again.
	require.Eventually(t, func() bool { return !a.retirements.has(key) }, 5*time.Second, 10*time.Millisecond)
	a.Flush(ctx)
	require.NoFileExists(t, old1)
	require.NoFileExists(t, old2)
	require.Empty(t, a.ranges.of(key))
	require.False(t, source.current(), "the surviving owner's pre-delete decode is fenced")
	require.False(t, lookup(), "the old memory entry cannot reappear when the marker is removed")

	// A new mutation after exclusivity returns must also prove absence of
	// any extent left behind by a former peer, even if not locally indexed.
	require.Empty(t, a.ranges.of(a.objectKey("peer-only")))
	require.NoError(t, a.DeletePaths(ctx, []string{"peer-only", "never-cached-1", "never-cached-2"}))
	a.Flush(ctx)
	require.NoFileExists(t, peerOnly)
	require.Zero(t, a.retirements.count.Load())
	markers, err := os.ReadDir(a.retirements.dir)
	require.NoError(t, err)
	require.Empty(t, markers)
}

func TestDiskCacheRetirementProofRejectsMembershipABA(t *testing.T) {
	r, err := openDiskRetirements(t.TempDir())
	require.NoError(t, err)
	key := filepath.Join(r.root, "123", "object"+cacheFileSuffix)
	release, err := r.begin([]string{key}, false)
	require.NoError(t, err)
	release()
	entered, resume := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(resume) })
	defer unblock()
	done := make(chan error, 1)
	go func() {
		done <- r.cleaned(key, func(bool, bool) (bool, error) {
			close(entered)
			<-resume
			return true, nil
		})
	}()
	waitClosed(t, entered, "exclusive proof")
	// A different peer can join and leave while the disk proof is running.
	// Owner count alone is not a sufficient validation token.
	r.mu.Lock()
	r.shared = true
	r.membershipEpoch += 2
	r.mu.Unlock()
	unblock()
	require.NoError(t, <-done)
	require.True(t, r.has(key))
}

// A publisher batch unlinks all of its ready objects before any durability
// proof. One failed parent sync must protect every affected object, without
// keeping an unrelated successfully synced object retired.
func TestDiskCacheBatchRetirementDirectorySync(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	// Find two ordinary objects in the same cache shard and a third in
	// another. Only these three physical range files are needed.
	firstByShard := make(map[string]string)
	var names []string
	for i := 0; i <= diskCacheShardCount; i++ {
		name := "batch-" + strconv.Itoa(i)
		shard := diskCacheShard(name)
		if first, ok := firstByShard[shard]; ok {
			names = []string{first, name}
			break
		}
		firstByShard[shard] = name
	}
	require.Len(t, names, 2)
	for shard, name := range firstByShard {
		if shard != diskCacheShard(names[0]) {
			names = append(names, name)
			break
		}
	}
	require.Len(t, names, 3)
	failedDir := filepath.Join(root, diskCacheShard(names[0]))
	var failSync atomic.Bool
	failSync.Store(true)
	syncStarted, syncResume := make(chan struct{}), make(chan struct{})
	markStarted := sync.OnceFunc(func() {
		close(syncStarted)
		<-syncResume
	})
	resumeSync := sync.OnceFunc(func() { close(syncResume) })
	var mu sync.Mutex
	syncs := make(map[string]int)
	d, err := newDiskCache(ctx, root, fscache.ConstCapacity(1<<20), nil, false, nil, "", "", diskCacheOptions{
		retirementSyncDir: func(dir string) error {
			markStarted()
			mu.Lock()
			syncs[dir]++
			mu.Unlock()
			if failSync.Load() && dir == failedDir {
				return os.ErrPermission
			}
			return syncLocalDir(dir)
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { d.Close(context.Background()) })
	t.Cleanup(resumeSync)
	<-d.load.done
	d.pub.workers = 1
	paths := make([]string, 0, len(names))
	keys := make([]string, 0, len(names))
	for _, name := range names {
		entry := IOEntry{Size: 3, Data: []byte("old")}
		require.NoError(t, d.Update(ctx, &IOVector{FilePath: name, Entries: []IOEntry{entry}}, false))
		paths = append(paths, d.pathForIOEntry(name, entry))
		keys = append(keys, d.objectKey(name))
	}
	d.Flush(ctx)
	for _, path := range paths {
		require.FileExists(t, path)
	}
	held, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	t.Cleanup(unblock)
	require.True(t, d.pub.queue("batch-gate", queuedJob{kind: "test-gate"}, func() error {
		close(held)
		<-release
		return nil
	}))
	waitClosed(t, held, "publisher gate")
	require.NoError(t, d.DeletePaths(ctx, names))
	for _, key := range keys {
		require.True(t, d.retirements.has(key))
	}
	unblock()
	waitClosed(t, syncStarted, "batch directory sync")
	// The first actual fsync is held. Every path must have been unlinked,
	// but no marker may have been forgotten, even for the other directory.
	for i, path := range paths {
		require.NoFileExists(t, path)
		require.True(t, d.retirements.has(keys[i]))
	}
	resumeSync()
	d.Flush(ctx)
	mu.Lock()
	got := syncs[failedDir]
	total := 0
	for _, n := range syncs {
		total += n
	}
	mu.Unlock()
	require.Equal(t, 1, got, "both objects share one directory proof")
	require.Equal(t, 2, total, "one sync per affected parent")
	for i := 0; i < 2; i++ {
		require.True(t, d.retirements.has(keys[i]))
		require.Contains(t, d.ranges.staleOf(keys[i]), paths[i])
	}
	require.False(t, d.retirements.has(keys[2]))
	require.Empty(t, d.ranges.staleOf(keys[2]))
	failSync.Store(false)
	require.NoError(t, d.DeletePaths(ctx, names[:2]))
	d.Flush(ctx)
	for _, key := range keys {
		require.False(t, d.retirements.has(key))
		require.Empty(t, d.ranges.staleOf(key))
	}
}

// A ready deletion must not acquire ownership of an unrelated object whose
// publisher is blocked, even when both removals are adjacent in the queue.
func TestDiskCacheBatchRetirementDoesNotJoinBlockedObject(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	const ready, blocked = "ready", "blocked"
	require.NotEqual(t, diskCacheShard(ready), diskCacheShard(blocked))
	readySync := make(chan struct{})
	signalReady := sync.OnceFunc(func() { close(readySync) })
	d, err := newDiskCache(ctx, root, fscache.ConstCapacity(1<<20), nil, false, nil, "", "", diskCacheOptions{
		retirementSyncDir: func(dir string) error {
			if dir == filepath.Join(root, diskCacheShard(ready)) {
				signalReady()
			}
			return syncLocalDir(dir)
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { d.Close(context.Background()) })
	<-d.load.done
	d.pub.workers = 2
	for _, name := range []string{ready, blocked} {
		require.NoError(t, d.Update(ctx, &IOVector{FilePath: name, Entries: []IOEntry{{Size: 3, Data: []byte("old")}}}, false))
	}
	d.Flush(ctx)

	hold := func(key string) func() {
		entered, release := make(chan struct{}), make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		t.Cleanup(unblock)
		require.True(t, d.pub.queue(key, queuedJob{kind: "test-gate", path: key}, func() error {
			close(entered)
			<-release
			return nil
		}))
		waitClosed(t, entered, "publisher gate")
		return unblock
	}
	unblockObject := hold(d.objectKey(blocked))
	unblockWorker := hold("unrelated-gate")
	require.NoError(t, d.DeletePaths(ctx, []string{ready, blocked}))
	unblockWorker()
	waitClosed(t, readySync, "independent directory sync")
	require.True(t, d.retirements.has(d.objectKey(blocked)))
	unblockObject()
	d.Flush(ctx)
	for _, name := range []string{ready, blocked} {
		require.False(t, d.retirements.has(d.objectKey(name)))
	}
}
