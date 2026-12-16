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
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/stretchr/testify/require"
)

func TestScanReadEvictionRetry(t *testing.T) {
	ctx, stats := perfcounter.WithScanReadStats(t.Context())
	var cache *MemCache
	insert := func(path string) {
		data := NewBytes([]byte{1})
		defer data.Release()
		ok, err := cache.cache.Set(ctx, fscache.CacheKey{Path: path, Sz: 1}, data, fscache.ReadVersion{})
		require.NoError(t, err)
		require.True(t, ok)
	}
	// Claim the freed byte after unlocking but before the allocating goroutine
	// retries Reserve. This forces two passes without relying on scheduling.
	cache = NewMemCache(fscache.ConstCapacity(1), &CacheCallbacks{PostEvict: []CacheCallbackFunc{
		func(key fscache.CacheKey, _ fscache.Data) {
			if key.Path == "first" {
				insert("second")
			}
		},
	}}, nil, "")
	defer cache.Close(ctx)
	insert("first")
	data := cache.AllocateCacheData(ctx, 1)
	defer data.Release()
	require.Equal(t, int64(2), stats.Load(perfcounter.EvictionLockCount))
	require.Equal(t, int64(1), stats.Load(perfcounter.EvictionRetryCount))
	require.GreaterOrEqual(t, stats.Load(perfcounter.EvictionLockWaitNS), stats.Load(perfcounter.EvictionLockWaitMaxNS))
	require.Positive(t, stats.Load(perfcounter.EvictionWorkNS))
	require.Positive(t, stats.Load(perfcounter.EvictionReleaseNS))
}

func TestScanReadFullObjectHandoff(t *testing.T) {
	fs, storage, data := newDownloadContractFS(t, time.Hour)
	ctx, stats := perfcounter.WithScanReadStats(t.Context())
	v := IOVector{FilePath: "object", Entries: []IOEntry{{Offset: 1024, Size: 8}}}
	defer v.Release()
	done := make(chan error, 1)
	go func() { done <- fs.Read(ctx, &v) }()
	requireReturns(t, done)
	require.Equal(t, data[1024:1032], v.Entries[0].Data)
	elapsed := stats.Load(perfcounter.S3ReadNS)
	require.Positive(t, elapsed)
	require.Positive(t, stats.Load(perfcounter.DownloadRegistryWaitNS))
	close(storage.release)
	flush, cancel := context.WithTimeout(ctx, diskCacheLifecycleTestTimeout)
	defer cancel()
	fs.diskCache.Flush(flush)
	require.NoError(t, flush.Err())
	require.Equal(t, elapsed, stats.Load(perfcounter.S3ReadNS), "background tail charged to scan")
	diskCtx, disk := perfcounter.WithScanReadStats(t.Context())
	hit := IOVector{FilePath: "object", Entries: []IOEntry{{Offset: 1024, Size: 8}}}
	defer hit.Release()
	require.NoError(t, fs.Read(diskCtx, &hit))
	require.Equal(t, v.Entries[0].Data, hit.Entries[0].Data)
	require.Positive(t, disk.Load(perfcounter.DiskCacheReadNS))
	require.Zero(t, disk.Load(perfcounter.S3ReadNS))
}

func TestScanReadSlowLog(t *testing.T) {
	ctx, stats := perfcounter.WithScanReadStats(t.Context())
	LogSlowEvent(WithEventLogger(ctx), time.Hour)
	require.Zero(t, stats.Load(perfcounter.SlowLogNS))
	LogSlowEvent(WithEventLogger(ctx), 0)
	require.Positive(t, stats.Load(perfcounter.SlowLogNS))
}

func TestScanReadRangeAndFailedOpen(t *testing.T) {
	fs, _, data := newDownloadContractFS(t, time.Hour)
	for _, path := range []string{"object", "missing"} {
		t.Run(path, func(t *testing.T) {
			ctx, stats := perfcounter.WithScanReadStats(t.Context())
			v := IOVector{FilePath: path, Policy: SkipDiskCache | SkipMemoryCache, Entries: []IOEntry{{Offset: 17, Size: 1 << 16}}}
			defer v.Release()
			err := fs.Read(ctx, &v)
			if path == "missing" {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				require.Equal(t, data[17:17+(1<<16)], v.Entries[0].Data)
			}
			require.Positive(t, stats.Load(perfcounter.S3ReadNS))
			require.Zero(t, stats.Load(perfcounter.DiskCacheReadNS))
			require.Zero(t, stats.Load(perfcounter.EvictionLockCount))
		})
	}
}

func TestScanReadSharedDecodeRecheck(t *testing.T) {
	fs, _ := newSharedDecodeDiskFillFS(t, CacheCallbacks{}, false)
	ctx, stats := perfcounter.WithScanReadStats(t.Context())
	path := fs.diskCache.pathForFile("columns")
	// Check the recheck in isolation. The initial download lookup would mask
	// a missing timer if we asserted only the total after S3FS.Read.
	for range 32 {
		require.False(t, fs.diskCache.hasFullFileOrDownload(ctx, path))
	}
	require.Positive(t, stats.Load(perfcounter.DownloadRegistryWaitNS))
}

func TestScanReadMemoryLookupBatch(t *testing.T) {
	ctx, stats := perfcounter.WithScanReadStats(t.Context())
	cache := NewMemCache(fscache.ConstCapacity(1024), nil, nil, "")
	defer cache.Close(ctx)
	v := IOVector{FilePath: "object", Entries: []IOEntry{
		{Offset: 0, Size: 1, done: true, ToCacheData: CacheOriginalData},
		{Offset: 1, Size: 1},
	}}
	defer v.Release()
	require.NoError(t, cache.readValues(ctx, &v, false))
	require.Zero(t, stats.Load(perfcounter.MemoryCacheReadNS))
	v.Entries[0].done = false
	v.Entries[1].ToCacheData = CacheOriginalData
	require.NoError(t, cache.readValues(ctx, &v, false))
	require.Positive(t, stats.Load(perfcounter.MemoryCacheReadNS))
	v.Policy = SkipMemoryCacheReads
	before := stats.Load(perfcounter.MemoryCacheReadNS)
	require.NoError(t, cache.readValues(ctx, &v, false))
	require.Equal(t, before, stats.Load(perfcounter.MemoryCacheReadNS))
}
