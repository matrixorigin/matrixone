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
	"io"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/stretchr/testify/require"
)

func declinedRanges(offsets ...int64) *IOVector {
	v := &IOVector{FilePath: "obj"}
	for _, offset := range offsets {
		v.Entries = append(v.Entries, IOEntry{Offset: offset, Size: 3, ToCacheData: CacheOriginalData})
	}
	return v
}

// The whole file stays in flight. A slow download rate makes the decision to
// fetch these small, distant ranges independent of scheduling.
func newDeclinedRangeFS(t *testing.T) (*S3FS, *blockingReadObjectStorage, func()) {
	t.Helper()
	disk, _, _ := downloading(t, time.Nanosecond)
	disk.downloads.rate.mu.Lock()
	disk.downloads.rate.bytesPerS = 1
	disk.downloads.rate.mu.Unlock()
	memory := NewMemCache(fscache.ConstCapacity(1<<20), nil, nil, t.Name())
	t.Cleanup(func() { memory.Close(context.Background()) })
	storage := &blockingReadObjectStorage{
		ObjectStorage: &generatedRangeObjectStorage{},
		readStarted:   make(chan struct{}),
		releaseRead:   make(chan struct{}),
	}
	unblock := sync.OnceFunc(func() { close(storage.releaseRead) })
	t.Cleanup(unblock)
	return &S3FS{
		name: "s3", storage: storage, diskCache: disk, memCache: memory, ioMerger: NewIOMerger(),
		sparseReads: newSparseReadBudget(objectStorageMinio, 100, 1024),
	}, storage, unblock
}

func startDeclinedRead(ctx context.Context, fs *S3FS, v *IOVector) chan error {
	done := make(chan error, 1)
	go func() { done <- fs.Read(ctx, v) }()
	return done
}

func TestS3FSFallbackCoalescesRanges(t *testing.T) {
	for _, tc := range []struct {
		name     string
		offsets  []int64
		wantGETs int64
	}{
		{"single", []int64{32}, 1},
		{"columns", []int64{32, 48}, 1},
		{"sparse columns", []int64{32, 3 << 20, 6 << 20, 9 << 20, 12 << 20}, 5},
		{"whole object wait", []int64{32, 48}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, storage, unblock := newDeclinedRangeFS(t)
			leader, follower := declinedRanges(tc.offsets...), declinedRanges(tc.offsets...)
			declined := tc.name != "whole object wait"
			if !declined {
				// A full-object merge can exist before the download is visible.
				leader.FilePath, follower.FilePath = "other", "other"
				full, _ := fs.ioMerger.merge(fs.readMergeKey(leader))
				require.NotNil(t, full)
				t.Cleanup(full)
				previous := shortIOWaitDuration
				shortIOWaitDuration = time.Millisecond
				t.Cleanup(func() { shortIOWaitDuration = previous })
			}
			first := startDeclinedRead(t.Context(), fs, leader)
			waitPendingPublicationSignal(t, "first range GET", storage.readStarted, unblock)

			key, ok := fs.fallbackRangeMergeKey(leader)
			require.True(t, ok)
			require.True(t, fs.ioMerger.IsMerging(key), "fallback must hold the exact range through publication")
			ctx := &waitStartedContext{Context: t.Context(), started: make(chan struct{})}
			second := startDeclinedRead(ctx, fs, follower)
			select {
			case <-ctx.started:
			case err := <-second:
				follower.Release()
				unblock()
				requireReturns(t, first)
				leader.Release()
				t.Fatalf("second read returned before publication, GETs=%d, err=%v", storage.readCount.Load(), err)
			case <-time.After(diskCacheLifecycleTestTimeout):
				t.Fatal("follower did not join the range read")
			}
			unblock()
			requireReturns(t, first)
			leader.Release()
			requireReturns(t, second)
			defer follower.Release()
			require.Equal(t, declined, leader.downloadDeclined)
			require.Equal(t, declined, follower.downloadDeclined)
			require.Equal(t, tc.wantGETs, storage.readCount.Load())
			for i := range follower.Entries {
				require.Same(t, fs.memCache, follower.Entries[i].fromCache)
				require.Equal(t, []byte{0, 0, 0}, follower.Entries[i].CachedData.Bytes())
			}
		})
	}
}

func TestS3FSDeclinedDownloadFallback(t *testing.T) {
	for _, mode := range []string{"cancel follower", "cancel leader", "partial admission", "wait limit"} {
		t.Run(mode, func(t *testing.T) {
			if mode == "wait limit" {
				previous := maxIOWaitDuration
				maxIOWaitDuration = time.Nanosecond
				t.Cleanup(func() { maxIOWaitDuration = previous })
			}
			fs, storage, unblock := newDeclinedRangeFS(t)
			leader, follower := declinedRanges(32, 48), declinedRanges(32, 48)
			if mode == "partial admission" {
				// An allocation can become transient after the initial admission check.
				leader.Entries[1].ToCacheData.Decode = func(ctx context.Context, _ io.Reader, b []byte, _ CacheDataAllocator) (fscache.Data, error) {
					return fs.memCache.transientDecoder.CopyToCacheData(ctx, b), nil
				}
			}
			key, ok := fs.fallbackRangeMergeKey(leader)
			require.True(t, ok)
			ctx, cancelLeader := context.WithCancel(t.Context())
			defer cancelLeader()
			first := startDeclinedRead(ctx, fs, leader)
			waitPendingPublicationSignal(t, "first range GET", storage.readStarted, unblock)
			require.True(t, fs.ioMerger.IsMerging(key))

			other, cancelFollower := context.WithCancel(t.Context())
			defer cancelFollower()
			wait := &waitStartedContext{Context: other, started: make(chan struct{})}
			second := startDeclinedRead(wait, fs, follower)
			if mode != "wait limit" {
				waitPendingPublicationSignal(t, "range follower", wait.started, unblock)
			}
			switch mode {
			case "cancel follower":
				cancelFollower()
				require.ErrorIs(t, waitResult(t, second), context.Canceled)
				require.True(t, fs.ioMerger.IsMerging(key))
				require.Equal(t, int64(1), storage.readCount.Load())
				unblock()
				requireReturns(t, first)
			case "cancel leader":
				cancelLeader()
				require.ErrorIs(t, waitResult(t, first), context.Canceled)
				requireReturns(t, second)
				require.Equal(t, int64(2), storage.readCount.Load())
			case "partial admission":
				unblock()
				requireReturns(t, first)
				requireReturns(t, second)
				require.Same(t, fs.memCache, follower.Entries[0].fromCache)
				reads := storage.ObjectStorage.(*generatedRangeObjectStorage).readRanges()
				require.Len(t, reads, 2)
				require.Equal(t, int64(48), *reads[1].min)
				require.Equal(t, int64(51), *reads[1].max)
			case "wait limit":
				requireReturns(t, second)
				require.True(t, fs.ioMerger.IsMerging(key))
				require.Equal(t, int64(2), storage.readCount.Load())
				unblock()
				requireReturns(t, first)
			}
			defer leader.Release()
			defer follower.Release()
			require.False(t, fs.ioMerger.IsMerging(key))
			if mode != "cancel follower" {
				for i := range follower.Entries {
					require.Equal(t, []byte{0, 0, 0}, follower.Entries[i].CachedData.Bytes())
				}
			}
		})
	}
}

func TestS3FSFallbackRangeMergeKey(t *testing.T) {
	memory := NewMemCache(fscache.ConstCapacity(128), nil, nil, t.Name())
	defer memory.Close(context.Background())
	fs := &S3FS{memCache: memory}
	mustKey := func(v *IOVector) IOMergeKey {
		t.Helper()
		k, ok := fs.fallbackRangeMergeKey(v)
		require.True(t, ok)
		return k
	}
	base := mustKey(declinedRanges(32, 48))
	other := declinedRanges(32, 40, 48)
	require.NotEqual(t, base, mustKey(other))
	other.Entries[1].done = true
	require.Equal(t, base, mustKey(other))
	other.Entries[2].ToCacheData.Format = "different"
	require.NotEqual(t, base, mustKey(other))
	other = declinedRanges(32, 48)
	other.Policy = SkipFullFilePreloads
	require.NotEqual(t, base, mustKey(other))
	for name, change := range map[string]func(*IOVector){
		"skip read":     func(v *IOVector) { v.Policy = SkipMemoryCacheReads },
		"skip write":    func(v *IOVector) { v.Policy = SkipMemoryCacheWrites },
		"no conversion": func(v *IOVector) { v.Entries[1].ToCacheData.Decode = nil },
		"no format":     func(v *IOVector) { v.Entries[1].ToCacheData.Format = "" },
		"raw buffer":    func(v *IOVector) { v.Entries[1].Data = []byte{} },
		"stream":        func(v *IOVector) { v.Entries[1].WriterForRead = io.Discard },
		"read at most":  func(v *IOVector) { v.Entries[1].readAtMost = true },
		"unbounded":     func(v *IOVector) { v.Entries[1].Size = -1 },
		"overflow":      func(v *IOVector) { v.Entries[1].Offset = math.MaxInt64 },
		"over capacity": func(v *IOVector) { v.Entries[1].CachedDataSize = memory.cache.Capacity() },
		"all done":      func(v *IOVector) { v.Entries[0].done = true; v.Entries[1].done = true },
	} {
		v := declinedRanges(32, 48)
		change(v)
		_, ok := fs.fallbackRangeMergeKey(v)
		require.False(t, ok, name)
	}

	memory.Close(t.Context())
	_, ok := fs.fallbackRangeMergeKey(declinedRanges(32, 48))
	require.False(t, ok, "a closed cache cannot publish a range fill")
}
