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
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/gossip"
	pb "github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/queryservice/client"
	metric "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
)

type CacheConfig struct {
	MemoryCapacity       *toml.ByteSize `toml:"memory-capacity" user_setting:"advanced"`
	DiskPath             *string        `toml:"disk-path"`
	DiskCapacity         *toml.ByteSize `toml:"disk-capacity"`
	DiskMinEvictInterval *toml.Duration `toml:"disk-min-evict-interval"`
	DiskEvictTarget      *float64       `toml:"disk-evict-target"`
	// DiskPrefetchObjectSplit is how many parts, from 1 to 4, the download of a whole
	// object, or a prefetch run, of at least DiskPrefetchObjectSplitMin bytes reads at
	// once; 1 reads it as one part. Default DefaultDiskPrefetchObjectSplit.
	DiskPrefetchObjectSplit *int `toml:"disk-prefetch-object-split"`
	// DiskPrefetchObjectSplitMin is the size of the smallest object download or prefetch
	// run that is split. Default DefaultDiskPrefetchObjectSplitMin.
	DiskPrefetchObjectSplitMin *toml.ByteSize `toml:"disk-prefetch-object-split-min"`
	// DiskPrefetchObjectSplitDownloads and DiskDownloadMaxExtraWait are accepted and
	// ignored.
	DiskPrefetchObjectSplitDownloads *int           `toml:"disk-prefetch-object-split-downloads"`
	DiskDownloadMaxExtraWait         *toml.Duration `toml:"disk-download-max-extra-wait"`
	// DiskPrefetchMemoryMax is the most bytes a prefetch downloads into memory, as a
	// MemoryPrefetchObject; a larger one downloads to a file, as a FilePrefetchObject.
	// Default DefaultDiskPrefetchMemoryMax, at least minDiskPrefetchMemoryMax.
	DiskPrefetchMemoryMax *toml.ByteSize `toml:"disk-prefetch-memory-max"`
	// DiskOpenFilesMax is the most cache files the disk cache, and apart the index-file
	// cache, keep open for later reads; 0 keeps none. Default DefaultDiskOpenFilesMax. A
	// disk cache keeps none while another disk cache of the process uses its directory.
	DiskOpenFilesMax   *int         `toml:"disk-open-files-max"`
	RemoteCacheEnabled bool         `toml:"remote-cache-enabled"`
	RPC                morpc.Config `toml:"rpc"`
	CheckOverlaps      bool         `toml:"check-overlaps"`

	// IndexFileDiskCapacity is the capacity of the index-file cache, separate from
	// DiskCapacity; DisableCacheCapacity or less disables it. Default
	// DefaultIndexFileDiskCapacity.
	IndexFileDiskCapacity *toml.ByteSize `toml:"index-file-disk-capacity"`
	// IndexFileDiskPath is the index-file cache directory. Default DiskPath + "-index-file".
	IndexFileDiskPath *string `toml:"index-file-disk-path"`
	// IndexFileIdleTTL is how long an index-file cache entry with no holds stays after its
	// last use; 0 turns idle collection off, while free-space collection still runs.
	// Default DefaultIndexFileIdleTTL.
	IndexFileIdleTTL *toml.Duration `toml:"index-file-idle-ttl"`
	// IndexFileRebuildCache is how an index-file rebuild uses the memory and disk caches:
	// "read-write" (default), "read" or "none".
	IndexFileRebuildCache string `toml:"index-file-rebuild-cache"`
	// IndexFileCheckOnStartup checks the full checksum of each cached index file on its
	// first open since the process started. Default false: opens check the length only.
	IndexFileCheckOnStartup bool `toml:"index-file-check-on-startup"`
	// IndexFileCacheEnabled is set by the service launcher for a CN's SHARED file service.
	IndexFileCacheEnabled bool `toml:"-" json:"-"`

	QueryClient      client.QueryClient            `json:"-"`
	KeyRouterFactory KeyRouterFactory[pb.CacheKey] `json:"-"`
	KeyRouter        client.KeyRouter[pb.CacheKey] `json:"-"`
	InitKeyRouter    *sync.Once                    `json:"-"`
	CacheCallbacks   `json:"-"`

	// MetricScope is assigned by the service launcher. It keeps cache metrics
	// distinct when one mo-service process hosts multiple CN, TN, or LOG nodes.
	MetricScope string `toml:"-" json:"-"`

	enableDiskCacheForLocalFS bool // for testing only
}

// fileServiceCaches owns the cache resources constructed for one FileService.
// Keeping creation and rollback here prevents LocalFS and S3FS from drifting on
// failure handling as cache types gain native resources.
type fileServiceCaches struct {
	remote *RemoteCache
	memory *MemCache
	disk   *DiskCache
	index  *IndexFileCache
}

func newFileServiceCaches(
	ctx context.Context,
	config CacheConfig,
	perfCounterSets []*perfcounter.CounterSet,
	name string,
	enableDiskCache bool,
) (caches fileServiceCaches, err error) {
	config.setDefaults()
	defer func() {
		if err != nil {
			caches.close(context.WithoutCancel(ctx))
		}
	}()
	for setting, set := range map[string]bool{
		"disk-prefetch-object-split-downloads": config.DiskPrefetchObjectSplitDownloads != nil,
		"disk-download-max-extra-wait":         config.DiskDownloadMaxExtraWait != nil,
	} {
		if set {
			logutil.Warn("fileservice: setting ignored", zap.String("name", name), zap.String("setting", setting))
		}
	}

	if config.RemoteCacheEnabled && config.QueryClient == nil {
		return fileServiceCaches{}, moerr.NewInternalError(ctx, "query client is nil")
	}

	if config.MemoryCapacity != nil && *config.MemoryCapacity > DisableCacheCapacity {
		caches.memory = newMemCacheWithMetricScope(
			fscache.ConstCapacity(int64(*config.MemoryCapacity)),
			&config.CacheCallbacks,
			perfCounterSets,
			name,
			config.MetricScope,
		)
		logutil.Info("fileservice: memory cache initialized",
			zap.Any("fs-name", name),
			zap.Any("capacity", config.MemoryCapacity),
		)
	}

	if config.RemoteCacheEnabled {
		caches.remote = NewRemoteCache(config.QueryClient, config.KeyRouterFactory)
		if caches.memory != nil {
			caches.remote.allocator = caches.memory
		}
		logutil.Info("fileservice: remote cache initialized", zap.Any("fs-name", name))
	}

	indexCapacity := config.indexFileDiskCapacity()
	rebuildPolicy, err := ParseIndexFileRebuildCache(config.IndexFileRebuildCache)
	if err != nil {
		return caches, err
	}
	idleTTL, err := config.indexFileIdleTTL()
	if err != nil {
		return caches, err
	}

	if indexCapacity > 0 {
		path := filepath.Clean(*config.DiskPath) + "-index-file"
		if config.IndexFileDiskPath != nil && *config.IndexFileDiskPath != "" {
			path = filepath.Clean(*config.IndexFileDiskPath)
		}
		caches.index, err = acquireIndexFileCache(ctx, *config.DiskPath, indexFileCacheSettings{
			path:           path,
			capacity:       indexCapacity,
			rebuildPolicy:  rebuildPolicy,
			idleTTL:        idleTTL,
			checkOnStartup: config.IndexFileCheckOnStartup,
			openFilesMax:   config.diskOpenFilesMax(),
		}, name+"-index-file", config.MetricScope)
		if err != nil {
			return caches, err
		}
	}

	if enableDiskCache && config.DiskCapacity != nil &&
		*config.DiskCapacity > DisableCacheCapacity && config.DiskPath != nil {
		var cacheDataAllocator CacheDataAllocator
		if caches.memory != nil {
			cacheDataAllocator = caches.memory
		}
		caches.disk, err = newDiskCache(
			ctx,
			*config.DiskPath,
			fscache.ConstCapacity(int64(*config.DiskCapacity)),
			perfCounterSets,
			true,
			cacheDataAllocator,
			name,
			config.MetricScope,
			diskCacheOptions{
				prefetchRange:     prefetchRangeConfig{on: true},
				objectSplit:       config.diskObjectSplit(),
				memoryPrefetchMax: config.diskPrefetchMemoryMax(),
				openFilesMax:      config.diskOpenFilesMax(),
			},
		)
		if err != nil {
			return caches, err
		}
		logutil.Info("fileservice: disk cache initialized",
			zap.Any("fs-name", name),
			zap.Any("config", config),
		)
	}

	return caches, nil
}

// checkIndexFileDiskPath rejects an index-file cache directory that is, contains or lies
// inside the table-data disk cache directory: each cache's restart scan removes files it
// does not own.
func checkIndexFileDiskPath(diskPath, indexPath string) error {
	disk, err := filepath.Abs(diskPath)
	if err != nil {
		return err
	}
	index, err := filepath.Abs(indexPath)
	if err != nil {
		return err
	}
	within := func(dir, path string) bool {
		rel, err := filepath.Rel(dir, path)
		return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
	}
	if within(disk, index) || within(index, disk) {
		return moerr.NewInvalidInputNoCtxf("index-file-disk-path %q overlaps disk-path %q", indexPath, diskPath)
	}
	return nil
}

const (
	// DefaultDiskPrefetchObjectSplit is the default DiskPrefetchObjectSplit.
	DefaultDiskPrefetchObjectSplit = 2
	// DefaultDiskPrefetchObjectSplitMin is the default DiskPrefetchObjectSplitMin.
	DefaultDiskPrefetchObjectSplitMin = 16 << 20
	// diskPrefetchObjectSplitMax is the most ranges a whole-object download reads at once.
	diskPrefetchObjectSplitMax = 4
	// DefaultDiskPrefetchMemoryMax is the default DiskPrefetchMemoryMax.
	DefaultDiskPrefetchMemoryMax = 32 << 20
	// minDiskPrefetchMemoryMax is the least DiskPrefetchMemoryMax.
	minDiskPrefetchMemoryMax = 8 << 20
)

// DefaultDiskOpenFilesMax is the default DiskOpenFilesMax.
const DefaultDiskOpenFilesMax = 128

// diskOpenFilesMax returns the openFilesMax option of DiskOpenFilesMax: -1 keeps none.
func (c *CacheConfig) diskOpenFilesMax() int {
	if c.DiskOpenFilesMax == nil {
		return DefaultDiskOpenFilesMax
	}
	if *c.DiskOpenFilesMax <= 0 {
		return -1
	}
	return *c.DiskOpenFilesMax
}

func (c *CacheConfig) diskPrefetchMemoryMax() int64 {
	if c.DiskPrefetchMemoryMax != nil && *c.DiskPrefetchMemoryMax > 0 {
		return max(int64(*c.DiskPrefetchMemoryMax), minDiskPrefetchMemoryMax)
	}
	return DefaultDiskPrefetchMemoryMax
}

func (c *CacheConfig) diskObjectSplit() objectSplitConfig {
	split := objectSplitConfig{parts: DefaultDiskPrefetchObjectSplit, min: DefaultDiskPrefetchObjectSplitMin}
	if c.DiskPrefetchObjectSplit != nil {
		split.parts = min(max(*c.DiskPrefetchObjectSplit, 1), diskPrefetchObjectSplitMax)
	}
	if c.DiskPrefetchObjectSplitMin != nil {
		split.min = int64(*c.DiskPrefetchObjectSplitMin)
	}
	return split
}

// indexFileDiskCapacity returns the capacity of the index-file cache, 0 when the cache is
// not enabled for this file service.
func (c *CacheConfig) indexFileDiskCapacity() int64 {
	if !c.IndexFileCacheEnabled || c.DiskPath == nil {
		return 0
	}
	capacity := int64(DefaultIndexFileDiskCapacity)
	if c.IndexFileDiskCapacity != nil {
		capacity = int64(*c.IndexFileDiskCapacity)
	}
	if capacity <= DisableCacheCapacity {
		return 0
	}
	return capacity
}

// indexFileIdleTTL returns the idle TTL of index-file cache entries.
func (c *CacheConfig) indexFileIdleTTL() (time.Duration, error) {
	if c.IndexFileIdleTTL == nil {
		return DefaultIndexFileIdleTTL, nil
	}
	ttl := c.IndexFileIdleTTL.Duration
	if ttl < 0 {
		return 0, moerr.NewInvalidInputNoCtxf("invalid index-file-idle-ttl %v, want >= 0", ttl)
	}
	return ttl, nil
}

func (c *fileServiceCaches) close(ctx context.Context) {
	// The disk cache's fills, which publish into the index-file cache, end first.
	if c.disk != nil {
		c.disk.Close(ctx)
		c.disk = nil
	}
	if c.index != nil {
		releaseIndexFileCache(ctx, c.index)
		c.index = nil
	}
	if c.memory != nil {
		c.memory.Close(ctx)
		c.memory = nil
	}
}

// ServiceMetricScope identifies one service's FileService cache metrics.
// Launchers must use this helper so embedded and standalone nodes cannot
// accidentally publish the same cache series from one process.
func ServiceMetricScope(serviceType, nodeUUID string) string {
	return serviceType + "/" + nodeUUID
}

// CacheCallbacks are short-lived notifications. Callbacks must not call
// into the file service or its caches, or wait for other I/O. Queue work
// elsewhere. Data is borrowed for the duration of each callback. A concurrent
// replacement may return before its PostSet runs and is skipped if superseded.
type CacheCallbacks struct {
	PostGet   []CacheCallbackFunc
	PostSet   []CacheCallbackFunc
	PostEvict []CacheCallbackFunc
}

type CacheCallbackFunc = func(fscache.CacheKey, fscache.Data)

func (c *CacheConfig) setDefaults() {
	c.RPC.Adjust()
}

func (c *CacheConfig) SetRemoteCacheCallback() {
	if !c.RemoteCacheEnabled || c.KeyRouterFactory == nil {
		return
	}
	c.InitKeyRouter = &sync.Once{}
	c.CacheCallbacks.PostSet = append(c.CacheCallbacks.PostSet,
		func(key fscache.CacheKey, data fscache.Data) {
			c.InitKeyRouter.Do(func() {
				c.KeyRouter = c.KeyRouterFactory()
			})
			if c.KeyRouter == nil {
				return
			}
			c.KeyRouter.AddItem(gossip.CommonItem{
				Operation: gossip.Operation_Set,
				Key: &gossip.CommonItem_CacheKey{
					CacheKey: &key,
				},
			})
		},
	)
	c.CacheCallbacks.PostEvict = append(c.CacheCallbacks.PostEvict,
		func(key fscache.CacheKey, data fscache.Data) {
			c.InitKeyRouter.Do(func() {
				c.KeyRouter = c.KeyRouterFactory()
			})
			if c.KeyRouter == nil {
				return
			}
			c.KeyRouter.AddItem(gossip.CommonItem{
				Operation: gossip.Operation_Delete,
				Key: &gossip.CommonItem_CacheKey{
					CacheKey: &key,
				},
			})
		},
	)
}

var DisabledCacheConfig = CacheConfig{
	MemoryCapacity: ptrTo[toml.ByteSize](DisableCacheCapacity),
	DiskCapacity:   ptrTo[toml.ByteSize](DisableCacheCapacity),
}

const DisableCacheCapacity = 1

var DefaultCacheDataAllocator = sync.OnceValue(func() CacheDataAllocator {
	return newBytesAllocator(memoryCacheAllocator())
})

// VectorCache caches IOVector
type IOVectorCache interface {
	Read(
		ctx context.Context,
		vector *IOVector,
	) error

	Update(
		ctx context.Context,
		vector *IOVector,
		async bool,
	) error

	Flush(ctx context.Context)

	//TODO file contents may change in TAE that violates the immutibility assumption
	// before they fix this, we still need this sh**.
	DeletePaths(
		ctx context.Context,
		paths []string,
	) error

	// Evict triggers eviction
	// if done is not nil, when eviction finish, target size will be send to the done chan
	Evict(ctx context.Context, done chan int64)

	Close(ctx context.Context)
}

var slowCacheReadThreshold = time.Second * 0

// Only optional caches are invalidated here. Retire disk sources before
// memory values so in-flight reads cannot leave stale data newly visible.
func invalidateFileCaches(ctx context.Context, paths []string, disk *DiskCache, memory *MemCache, release func(), storageErr error) error {
	canonical, cacheErr := canonicalFilePaths(paths)
	if cacheErr == nil {
		if disk != nil {
			cacheErr = disk.deletePrepared(context.WithoutCancel(ctx), canonical, release)
		}
		if memory != nil {
			cacheErr = errors.Join(cacheErr, memory.DeletePaths(ctx, canonical))
		}
	}
	if cacheErr == nil {
		return storageErr
	}
	if storageErr == nil {
		return cacheErr
	}
	return errors.Join(storageErr, cacheErr)
}

func readCache(ctx context.Context, cache IOVectorCache, vector *IOVector) error {
	return readCacheWith(ctx, cache, vector, cache.Read)
}

func readFileCache(ctx context.Context, cache IOVectorCache, vector *IOVector) error {
	read := cache.Read
	switch c := cache.(type) {
	case *MemCache:
		read = func(ctx context.Context, v *IOVector) error { return c.readValues(ctx, v, false) }
	case *RemoteCache:
		read = func(ctx context.Context, v *IOVector) error { return c.readValues(ctx, v, false) }
	}
	return readCacheWith(ctx, cache, vector, read)
}

func readCacheWith(caller context.Context, cache IOVectorCache, vector *IOVector, read func(context.Context, *IOVector) error) error {
	if vector.allDone() {
		return nil
	}

	ctx := caller
	if slowCacheReadThreshold > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeoutCause(ctx, slowCacheReadThreshold, moerr.CauseReadCache)
		defer cancel()
	}

	err := read(ctx, vector)
	if err != nil {

		if errors.Is(err, context.DeadlineExceeded) {
			// Only a cache-local timeout permits fallback to another source.
			if callerErr := caller.Err(); callerErr != nil {
				return callerErr
			}
			LogEvent(ctx, str_read_cache_exceed_deadline)
			err = moerr.AttachCause(ctx, err)
			logutil.Warn("cache read exceed deadline",
				zap.Any("err", err),
				zap.Any("cache type", fmt.Sprintf("%T", cache)),
				zap.Any("path", vector.FilePath),
				zap.Any("entries", vector.Entries),
			)
			return nil
		}

		return err
	}

	return nil
}

var (
	GlobalMemoryCacheSizeHint atomic.Int64
	GlobalDiskCacheSizeHint   atomic.Int64

	allMemoryCaches sync.Map // *MemCache -> memoryCacheRegistration
	allDiskCaches   sync.Map // *DiskCache -> name
)

type memoryCacheRegistration struct {
	name      string
	metricKey memoryCacheMetricKey
}

func EvictMemoryCaches(ctx context.Context) map[string]int64 {
	ret := make(map[string]int64)
	ch := make(chan int64, 1)

	allMemoryCaches.Range(func(k, v any) bool {
		cache := k.(*MemCache)
		name := v.(memoryCacheRegistration).name
		cache.Evict(ctx, ch)
		target := <-ch
		ret[name] = target
		logutil.Info("memory cache forced evicted",
			zap.Any("name", name),
			zap.Any("target", target),
		)

		return true
	})

	return ret
}

func EvictMemoryCachesToCapacityPercent(ctx context.Context, percent int64) map[string]int64 {
	ret := make(map[string]int64)

	percent = min(max(percent, 0), 100)
	allMemoryCaches.Range(func(k, v any) bool {
		if fscache.PressureEvictionCanceled(ctx) {
			return false
		}
		cache := k.(*MemCache)
		if cache.closed.Load() {
			return true
		}
		name := v.(memoryCacheRegistration).name
		capacity := cache.cache.Capacity()
		target := memoryCachePercentTarget(capacity, percent)
		beforeUsed := cache.cache.Used()
		start := time.Now()
		logutil.Info("memory cache pressure evict begin",
			zap.Any("name", name),
			zap.Int64("used-before", beforeUsed),
			zap.Int64("capacity", capacity),
			zap.Int64("target", target),
			zap.Int64("target-percent", percent),
		)
		used := cache.evictForPressure(ctx, target, percent < 100)
		metric.FSCachePressureMemoryEvictCounter.Inc()
		metric.FSCachePressureMemoryEvictDuration.Observe(time.Since(start).Seconds())
		ret[name] = used
		logutil.Info("memory cache pressure evicted",
			zap.Any("name", name),
			zap.Int64("used-before", beforeUsed),
			zap.Int64("used-after", used),
			zap.Int64("capacity", capacity),
			zap.Int64("target", target),
			zap.Int64("target-percent", percent),
			zap.Duration("duration", time.Since(start)),
			zap.Error(ctx.Err()),
		)

		return true
	})

	return ret
}

func EvictDiskCaches(ctx context.Context) map[string]int64 {
	ret := make(map[string]int64)
	ch := make(chan int64, 1)

	allDiskCaches.Range(func(k, v any) bool {
		cache := k.(*DiskCache)
		name := v.(string)
		cache.Evict(ctx, ch)
		target := <-ch
		ret[name] = target
		logutil.Info("disk cache forced evicted",
			zap.Any("name", name),
			zap.Any("target", target),
		)

		return true
	})

	return ret
}
