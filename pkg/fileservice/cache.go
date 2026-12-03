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
	RemoteCacheEnabled   bool           `toml:"remote-cache-enabled"`
	RPC                  morpc.Config   `toml:"rpc"`
	CheckOverlaps        bool           `toml:"check-overlaps"`

	QueryClient      client.QueryClient            `json:"-"`
	KeyRouterFactory KeyRouterFactory[pb.CacheKey] `json:"-"`
	KeyRouter        client.KeyRouter[pb.CacheKey] `json:"-"`
	InitKeyRouter    *sync.Once                    `json:"-"`
	// DiskDownloadMaxExtraWait bounds how much later than a range read another
	// read may receive its bytes by joining a whole-object download.
	DiskDownloadMaxExtraWait *toml.Duration `toml:"disk-download-max-extra-wait"`
	CacheCallbacks           `json:"-"`

	enableDiskCacheForLocalFS bool // for testing only
}

// DefaultDiskDownloadMaxExtraWait is the default extra wait for a disk download.
const DefaultDiskDownloadMaxExtraWait = 200 * time.Millisecond

func (c *CacheConfig) diskDownloadMaxExtraWait() time.Duration {
	if c.DiskDownloadMaxExtraWait == nil {
		return DefaultDiskDownloadMaxExtraWait
	}
	return max(c.DiskDownloadMaxExtraWait.Duration, 0)
}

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

// A read may fill memory from disk. Retire those sources first, then invalidate
// memory so a decoder already holding their old bytes cannot republish them.
func invalidateFileCaches(ctx context.Context, paths []string, disk *DiskCache, memory *MemCache, storageErr error) error {
	var cacheErr error
	if len(paths) > 0 && (disk != nil || memory != nil) {
		canonical, err := canonicalFilePaths(paths)
		cacheErr = err
		if err == nil {
			if disk != nil {
				cacheErr = disk.deletePathsAfterStorage(ctx, canonical)
			}
			if memory != nil {
				memory.deletePaths(ctx, canonical)
			}
		}
	}
	if cacheErr == nil {
		cacheErr = ctx.Err()
	}
	if storageErr == nil {
		return cacheErr
	}
	if cacheErr == nil {
		return storageErr // Preserve the storage error's public MatrixOne code.
	}
	return errors.Join(storageErr, cacheErr)
}

func readCache(ctx context.Context, cache IOVectorCache, vector *IOVector) error {
	return readCacheWith(ctx, cache, vector, func(ctx context.Context, v *IOVector) error {
		return readFileCache(ctx, cache, v)
	})
}

// Value caches return CachedData. During a file read only a caller requesting
// a converted result can consume it. Byte and stream requests use the raw tiers.
func readFileCache(ctx context.Context, cache IOVectorCache, vector *IOVector) error {
	if c, ok := cache.(interface {
		readValues(context.Context, *IOVector, bool) error
	}); ok {
		return c.readValues(ctx, vector, false)
	}
	return cache.Read(ctx, vector)
}

// ReadCache is a lookup for a value, including raw bytes when no format is supplied.
func readCacheOnly(ctx context.Context, vector *IOVector, memory *MemCache) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(vector.Entries) == 0 {
		return moerr.NewEmptyVectorNoCtx()
	}
	for _, cache := range vector.Caches {
		if err := readCacheWith(ctx, cache, vector, cache.Read); err != nil || vector.allDone() {
			return err
		}
		defer func() {
			if err == nil {
				err = cache.Update(ctx, vector, false)
			}
		}()
	}
	if memory != nil {
		return readCacheWith(ctx, memory, vector, memory.Read)
	}
	return nil
}

func readCacheWith(ctx context.Context, cache IOVectorCache, vector *IOVector, read func(context.Context, *IOVector) error) error {
	if vector.allDone() {
		return nil
	}

	if slowCacheReadThreshold > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeoutCause(ctx, slowCacheReadThreshold, moerr.CauseReadCache)
		defer cancel()
	}

	err := read(ctx, vector)
	if err != nil {
		if dst, ok := err.(*readDestinationError); ok {
			return dst.error
		}
		if errors.Is(err, context.DeadlineExceeded) {
			LogEvent(ctx, str_read_cache_exceed_deadline)
			err = moerr.AttachCause(ctx, err)
			logutil.Warn("cache read exceed deadline",
				zap.Any("err", err),
				zap.Any("cache type", fmt.Sprintf("%T", cache)),
				zap.Any("path", vector.FilePath),
				zap.Any("entries", vector.Entries),
			)
			// safe to ignore
			return nil
		}

		return err
	}

	return nil
}

var (
	GlobalMemoryCacheSizeHint atomic.Int64
	GlobalDiskCacheSizeHint   atomic.Int64

	allMemoryCaches sync.Map // *MemCache -> name
	allDiskCaches   sync.Map // *DiskCache -> name
)

func EvictMemoryCaches(ctx context.Context) map[string]int64 {
	ret := make(map[string]int64)
	ch := make(chan int64, 1)

	allMemoryCaches.Range(func(k, v any) bool {
		cache := k.(*MemCache)
		name := v.(string)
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

	if percent < 0 {
		percent = 0
	}
	if percent > 100 {
		percent = 100
	}

	allMemoryCaches.Range(func(k, v any) bool {
		cache := k.(*MemCache)
		name := v.(string)
		capacity := cache.cache.Capacity()
		target := capacity * percent / 100
		beforeUsed := cache.cache.Used()
		start := time.Now()
		logutil.Info("memory cache pressure evict begin",
			zap.Any("name", name),
			zap.Int64("used-before", beforeUsed),
			zap.Int64("capacity", capacity),
			zap.Int64("target", target),
			zap.Int64("target-percent", percent),
		)
		used := cache.EvictToCapacityPercent(ctx, percent)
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
