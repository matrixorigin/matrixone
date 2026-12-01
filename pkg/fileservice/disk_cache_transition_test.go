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
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/stretchr/testify/require"
)

func newDiskCacheTransitionFS(t *testing.T) *S3FS {
	t.Helper()
	capacity := toml.ByteSize(1 << 20)
	s, err := NewS3FS(t.Context(), ObjectStorageArguments{Name: "transition", Endpoint: "disk", Bucket: t.TempDir()},
		CacheConfig{MemoryCapacity: &capacity, DiskCapacity: &capacity, DiskPath: ptrTo(t.TempDir())}, nil, false, false)
	require.NoError(t, err)
	s.SetAsyncUpdate(false)
	t.Cleanup(func() { s.Close(context.Background()) })
	return s
}

func writeDiskCacheTransitionObject(t *testing.T, s *S3FS, path, data string) {
	t.Helper()
	require.NoError(t, s.Write(t.Context(), IOVector{FilePath: path, Policy: SkipAllCache,
		Entries: []IOEntry{{Size: int64(len(data)), Data: []byte(data)}}}))
}

func waitDiskCacheTransition(t *testing.T, done <-chan struct{}, phase string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(diskCacheLifecycleTestTimeout):
		t.Fatalf("did not reach %s", phase)
	}
}

func TestDiskCacheTransitionReadFenceRetainsEntryEpoch(t *testing.T) {
	ctx := t.Context()
	s := newDiskCacheTransitionFS(t)
	cache := s.diskCache
	const target, neighbor = collisionObject, collisionNeighbor
	require.Equal(t, diskCacheShardNumber(target), diskCacheShardNumber(neighbor))
	stripe := &cache.rangeStripes[diskCacheShardNumber(target)]
	writeDiskCacheTransitionObject(t, s, target, "old")

	// Keep the stripe active after the exact-path delete finishes.
	neighborDelete, err := cache.beginRangeDelete(ctx, []string{neighbor})
	require.NoError(t, err)
	defer neighborDelete.finish()
	var entryEpoch *uint64
	backing := s.memCache.cache
	s.memCache.cache = observingDeleteCache{backing, func(_ []string) {
		require.False(t, cache.readFence(target).memoryCurrent(), "the target's delete is still active")
		entryEpoch = ptrTo(stripe.readEpoch.Load())
	}}
	require.NoError(t, s.Delete(ctx, target))
	s.memCache.cache = backing
	require.NotNil(t, entryEpoch, "the delete must have reached memory invalidation")
	writeDiskCacheTransitionObject(t, s, target, "new")

	old := cache.readFenceAtEpoch(target, stripe, *entryEpoch)
	require.Equal(t, *entryEpoch, old.readEpoch, "a read spanning deletion must keep its decode identity")
	require.False(t, old.current(), "the old read must not publish to disk")
	require.False(t, old.memoryCurrent(), "the old read must not publish to memory")

	fresh := cache.readFence(target)
	require.True(t, fresh.active, "the neighbor still owns a delete on this stripe")
	require.NotEqual(t, *entryEpoch, fresh.readEpoch)
	require.True(t, fresh.memoryCurrent(), "a stable read of a different path can publish to memory")
}

func TestDiskCacheTransitionDeleteCancelsDuringUnrelatedRangeFill(t *testing.T) {
	ctx := t.Context()
	s := newDiskCacheTransitionFS(t)
	cache := s.diskCache
	waitDiskCacheTransition(t, cache.load.done, "disk-cache load completion")
	const target, unrelated = "retire-target", "retire-unrelated"
	require.NotEqual(t, diskCacheShardNumber(target), diskCacheShardNumber(unrelated))
	writeDiskCacheTransitionObject(t, s, target, "old")
	writeDiskCacheTransitionObject(t, s, unrelated, "oth")
	rangeRead := func(path string) IOVector {
		return IOVector{FilePath: path, Policy: SkipFullFilePreloads | SkipMemoryCache,
			Entries: []IOEntry{{Size: 3}}}
	}
	warm := rangeRead(target)
	defer warm.Release()
	require.NoError(t, s.Read(ctx, &warm))
	require.FileExists(t, rangeFilePath(cache.rangeDir(target), warm.Entries[0]))

	writerPaused, resumeWriter := make(chan struct{}), make(chan struct{})
	releaseWriter := sync.OnceFunc(func() { close(resumeWriter) })
	cache.beforeCacheTempFileCreate = sync.OnceFunc(func() { close(writerPaused); <-resumeWriter })
	writerDone := make(chan struct{})
	var writerErr error
	other := rangeRead(unrelated)
	go func() { defer close(writerDone); writerErr = s.Read(ctx, &other) }()
	defer func() { releaseWriter(); <-writerDone; other.Release() }()
	waitDiskCacheTransition(t, writerPaused, "unrelated range temp-file creation")

	deleteCtx, cancel := context.WithCancel(ctx)
	deleteDone := make(chan struct{})
	var deleteErr error
	go func() { defer close(deleteDone); deleteErr = s.Delete(deleteCtx, target) }()
	defer func() { cancel(); releaseWriter(); <-deleteDone }()
	// The paused creator holds only one permit. Once a single permit cannot
	// be acquired, the delete has queued its exclusive retirement request.
	require.Eventually(t, func() bool {
		if !cache.directoryGate.TryAcquire(1) {
			return true
		}
		cache.directoryGate.Release(1)
		return false
	}, diskCacheLifecycleTestTimeout, time.Millisecond, "delete did not queue for range-directory retirement")
	cancel()
	select {
	case <-deleteDone:
		require.ErrorIs(t, deleteErr, context.Canceled)
		require.FileExists(t, rangeFilePath(cache.rangeDir(target), warm.Entries[0]))
	case <-time.After(diskCacheLifecycleTestTimeout):
		t.Error("canceled S3FS.Delete did not return while the unrelated directory was blocked")
	}
	releaseWriter()
	waitDiskCacheTransition(t, writerDone, "unrelated range fill completion")
	waitDiskCacheTransition(t, deleteDone, "canceled delete completion")
	require.NoError(t, writerErr)
	require.ErrorIs(t, deleteErr, context.Canceled)
	require.Equal(t, "oth", string(other.Entries[0].Data))

	stillThere := rangeRead(target)
	stillThere.Policy = SkipAllCache
	defer stillThere.Release()
	require.NoError(t, s.Read(ctx, &stillThere))
	require.Equal(t, "old", string(stillThere.Entries[0].Data))
	require.NoError(t, s.Delete(ctx, target), "retry must retire the target and delete its backing object")
	after := rangeRead(target)
	defer after.Release()
	err := s.Read(ctx, &after)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "post-retry read: %v", err)
	require.NoDirExists(t, cache.rangeDir(target))
	require.FileExists(t, rangeFilePath(cache.rangeDir(unrelated), other.Entries[0]))
}
