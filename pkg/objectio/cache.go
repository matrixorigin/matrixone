// Copyright 2021 Matrix Origin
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

package objectio

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	metric "github.com/matrixorigin/matrixone/pkg/util/metric/v2"

	"go.uber.org/zap"

	"github.com/cespare/xxhash/v2"
	"github.com/shirou/gopsutil/v3/mem"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/matrixorigin/matrixone/pkg/fileservice/s3fifo"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
)

const (
	cacheKeyTypeLen = 2
	cacheKeyLen     = ObjectNameShortLen + cacheKeyTypeLen
)

const (
	cacheKeyTypeMeta uint16 = iota
	cacheKeyTypeBloomFilter
)

type CacheConfig struct {
	MemoryCapacity toml.ByteSize `toml:"memory-capacity"`
}

// BlockReadStats collect blk read related cache statistics,
// include mem and disk
type BlockReadStats struct {
	// using this we can collect the number of blks have read and hit among them
	BlkCacheHitStats hitStats
	// using this we can collect the number of entries have read and hit among them
	EntryCacheHitStats hitStats
	// using this we can collect the number of blks each reader will read
	BlksByReaderStats hitStats
	CounterSet        *perfcounter.CounterSet
}

func newBlockReadStats() *BlockReadStats {
	s := BlockReadStats{
		CounterSet: new(perfcounter.CounterSet),
	}
	return &s
}

var BlkReadStats = newBlockReadStats()

type mataCacheKey [cacheKeyLen]byte

var metaCache *s3fifo.Cache[mataCacheKey, metaBytes]

// metaBytes is cached object metadata; it has no reference count.
type metaBytes []byte

func (metaBytes) Retain()  {}
func (metaBytes) Release() {}

func getMeta(key mataCacheKey) ([]byte, bool) {
	v, _, ok, _ := metaCache.Get(key, nil)
	return v, ok
}

var onceInit sync.Once

var (
	metaCachePressureMu            sync.Mutex
	metaCachePressureTargetPercent atomic.Int64
	metaCachePressureDeadline      atomic.Int64
)

// metaLoadCalls deduplicates concurrent loads for the same cache key,
// preventing cache stampede when many goroutines miss the same entry simultaneously.
// Uses mutex+map instead of sync.Map so entries are fully reclaimed after deletion.
var metaLoadMu sync.Mutex
var metaLoadCalls = make(map[mataCacheKey]*loadGroup)

// A group keeps its latest generation reachable by all admitted callers, even
// after completion removes it from metaLoadCalls. Both fields use metaLoadMu.
// It holds no history chain: abandoned generations can be reclaimed as their
// waiters advance. users bounds the lifetime of an abandoned map entry.
type loadGroup struct {
	current *loadCall
	users   int
}

type loadCall struct {
	done      chan struct{}
	val       []byte
	err       error
	completed bool
	abandoned bool
}

func metaCacheSize() int64 {
	v, err := mem.VirtualMemory()
	if err != nil {
		panic(err)
	}

	total := v.Total
	if total < 2*mpool.GB {
		return int64(total / 4)
	}
	if total < 16*mpool.GB {
		return 512 * mpool.MB
	}
	if total < 32*mpool.GB {
		return 1 * mpool.GB
	}
	return 2 * mpool.GB
}

func shardMetaCacheKey(key mataCacheKey) uint64 {
	return xxhash.Sum64(key[:])
}

var GlobalCacheCapacityHint atomic.Int64

func cacheCapacityFunc(size int64) fscache.CapacityFunc {
	return func() int64 {
		if n := GlobalCacheCapacityHint.Load(); n > 0 {
			return n
		}
		return size
	}
}

func init() {
	metaCache = newMetaCache(cacheCapacityFunc(metaCacheSize()))
}

func InitMetaCache(size int64) {
	onceInit.Do(func() {
		metaCache = newMetaCache(cacheCapacityFunc(size))
	})
}

func SetMetaCachePressureTargetPercent(percent int64, until time.Time) {
	now := time.Now()
	if percent <= 0 || !until.After(now) {
		metaCachePressureMu.Lock()
		metaCachePressureTargetPercent.Store(0)
		metaCachePressureDeadline.Store(0)
		metaCachePressureMu.Unlock()
		return
	}
	if percent > 100 {
		percent = 100
	}

	metaCachePressureMu.Lock()
	defer metaCachePressureMu.Unlock()

	oldDeadline := metaCachePressureDeadline.Load()
	oldPercent := metaCachePressureTargetPercent.Load()
	if oldDeadline > now.UnixNano() && oldPercent > 0 && oldPercent < percent {
		return
	}
	metaCachePressureTargetPercent.Store(percent)
	metaCachePressureDeadline.Store(until.UnixNano())
}

func clearMetaCachePressureTargetForTest() {
	metaCachePressureTargetPercent.Store(0)
	metaCachePressureDeadline.Store(0)
}

func metaCachePressureTarget(capacity int64) (int64, bool) {
	deadline := metaCachePressureDeadline.Load()
	if deadline == 0 || time.Now().UnixNano() > deadline {
		return 0, false
	}
	percent := metaCachePressureTargetPercent.Load()
	if percent <= 0 {
		return 0, false
	}
	if percent > 100 {
		percent = 100
	}
	return capacity * percent / 100, true
}

func newMetaCache(capacity fscache.CapacityFunc) *s3fifo.Cache[mataCacheKey, metaBytes] {
	inuseBytes, capacityBytes := metric.GetFsCacheBytesGauge("", "meta")
	capacityBytes.Set(float64(capacity()))
	return s3fifo.New(s3fifo.Options[mataCacheKey, metaBytes]{
		Capacity:  capacity,
		Hash:      shardMetaCacheKey,
		Admission: metaCachePressureTarget,
		OnInsert: func(_ mataCacheKey, _ metaBytes, size int64, _ uint64) {
			inuseBytes.Add(float64(size))
			capacityBytes.Set(float64(capacity()))
		},
		OnRemove: func(_ mataCacheKey, _ metaBytes, size int64, _ uint64, _ s3fifo.Reason) {
			inuseBytes.Add(float64(-size))
			capacityBytes.Set(float64(capacity()))
		},
	})
}

func EvictCache(ctx context.Context) (target int64) {
	target = metaCache.Capacity()
	metaCache.EvictTo(ctx, target)
	logutil.Info("metadata cache forced evicted",
		zap.Any("target", target),
	)
	return
}

func EvictCacheToCapacityPercent(ctx context.Context, percent int64) (used int64) {
	if percent < 0 {
		percent = 0
	}
	if percent > 100 {
		percent = 100
	}
	capacity := metaCache.Capacity()
	target := capacity * percent / 100
	beforeUsed := metaCache.Used()
	start := time.Now()
	logutil.Info("metadata cache pressure evict begin",
		zap.Int64("used-before", beforeUsed),
		zap.Int64("capacity", capacity),
		zap.Int64("target", target),
		zap.Int64("target-percent", percent),
	)
	used = metaCache.EvictTo(ctx, target)
	metric.FSCachePressureMetaEvictCounter.Inc()
	metric.FSCachePressureMetaEvictDuration.Observe(time.Since(start).Seconds())
	logutil.Info("metadata cache pressure evicted",
		zap.Int64("used-before", beforeUsed),
		zap.Int64("used-after", used),
		zap.Int64("capacity", capacity),
		zap.Int64("target", target),
		zap.Int64("target-percent", percent),
		zap.Duration("duration", time.Since(start)),
		zap.Error(ctx.Err()),
	)
	return
}

func encodeCacheKey(name ObjectNameShort, cacheKeyType uint16) mataCacheKey {
	var key mataCacheKey
	copy(key[:], name[:])
	copy(key[ObjectNameShortLen:], types.EncodeUint16(&cacheKeyType))
	return key
}

func LoadObjectMetaByExtent(
	ctx context.Context,
	name *ObjectName,
	extent *Extent,
	prefetch bool,
	policy fileservice.Policy,
	fs fileservice.FileService,
) (meta ObjectMeta, err error) {
	v, err := loadObjectMetaBytes(ctx, name, extent, policy, fs)
	if err != nil {
		return nil, err
	}
	return MustObjectMeta(v), nil
}

func loadObjectMetaBytes(ctx context.Context, name *ObjectName, extent *Extent, policy fileservice.Policy, fs fileservice.FileService) ([]byte, error) {
	metric.FSReadReadMetaCounter.Add(1)
	key := encodeCacheKey(*name.Short(), cacheKeyTypeMeta)
	v, ok := getMeta(key)
	if ok {
		metric.FSReadHitMetaCounter.Add(1)
		return v, nil
	}
	if extent.Length() == 0 {
		logutil.Warn("[LoadObjectMetaByExtent]",
			zap.String("name", name.String()),
			zap.String("extent", extent.String()))
	}
	return dedupLoad(ctx, key, func() ([]byte, error) {
		return ReadExtent(ctx, name.UnsafeString(), extent, policy, fs, constructorFactory)
	})
}

// TryLoadObjectMeta returns cached metadata without reading storage or waiting
// for an in-flight load. A miss is left for the normal loader to account for.
func TryLoadObjectMeta(location Location) (ObjectMeta, bool) {
	if location.IsEmpty() {
		return nil, false
	}
	v, ok := getMeta(encodeCacheKey(*location.ShortName(), cacheKeyTypeMeta))
	if !ok {
		return nil, false
	}
	metric.FSReadReadMetaCounter.Inc()
	metric.FSReadHitMetaCounter.Inc()
	return MustObjectMeta(v), true
}

// TryLoadBloomFilter returns a cached Bloom filter without reading storage.
func TryLoadBloomFilter(location Location) (BloomFilter, bool) {
	if location.IsEmpty() {
		return nil, false
	}
	v, ok := getMeta(encodeCacheKey(*location.ShortName(), cacheKeyTypeBloomFilter))
	if !ok {
		return nil, false
	}
	metric.FSReadReadMetaCounter.Inc()
	metric.FSReadHitMetaCounter.Inc()
	return v, true
}

func validateLocation(ctx context.Context, location *Location) error {
	if location == nil || location.IsEmpty() {
		return moerr.NewInvalidInput(ctx, "object location is empty")
	}
	return nil
}

func FastLoadBF(
	ctx context.Context,
	location Location,
	isPrefetch bool,
	fs fileservice.FileService,
) (BloomFilter, error) {
	if err := validateLocation(ctx, &location); err != nil {
		return nil, err
	}
	metric.FSReadReadMetaCounter.Add(1)
	key := encodeCacheKey(*location.ShortName(), cacheKeyTypeBloomFilter)
	v, ok := getMeta(key)
	if ok {
		metric.FSReadHitMetaCounter.Add(1)
		return v, nil
	}
	meta, err := FastLoadObjectMeta(ctx, &location, isPrefetch, fs)
	if err != nil {
		return nil, err
	}
	return LoadBFWithMeta(ctx, meta.MustDataMeta(), location, fs)
}

func LoadBFWithMeta(
	ctx context.Context,
	meta ObjectDataMeta,
	location Location,
	fs fileservice.FileService,
) (BloomFilter, error) {
	if err := validateLocation(ctx, &location); err != nil {
		return nil, err
	}
	metric.FSReadReadMetaCounter.Add(1)
	key := encodeCacheKey(*location.ShortName(), cacheKeyTypeBloomFilter)
	v, ok := getMeta(key)
	if ok {
		metric.FSReadHitMetaCounter.Add(1)
		return v, nil
	}
	extent := meta.BlockHeader().BFExtent()
	bf, err := dedupLoad(ctx, key, func() ([]byte, error) {
		return ReadBloomFilter(ctx, location.Name().String(), &extent, fileservice.SkipFullFilePreloads, fs)
	})
	if err != nil {
		return nil, err
	}
	return bf, nil
}

// dedupLoad ensures that for a given cache key, only one goroutine performs
// the actual I/O load. Other concurrent callers for the same key wait and
// share the result. This prevents cache stampede under high concurrency.
//
// Uses mutex+map (not sync.Map) so the map shrinks naturally when keys are
// deleted. Waiters share the group's latest result even if cache admission fails.
// A caller executes its I/O closure at most once; owner errors are not retried.
func dedupLoad(ctx context.Context, key mataCacheKey, load func() ([]byte, error)) ([]byte, error) {
	var group *loadGroup
	var call, abandoned *loadCall
	defer func() {
		if group != nil {
			metaLoadMu.Lock()
			group.users--
			if group.users == 0 && metaLoadCalls[key] == group {
				delete(metaLoadCalls, key)
			}
			metaLoadMu.Unlock()
		}
	}()
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		metaLoadMu.Lock()
		// A previous miss may predate a completed load. Serialize this check
		// with election so it cannot grant ownership after that publication.
		if v, ok := getMeta(key); ok {
			metaLoadMu.Unlock()
			return v, nil
		}
		if group == nil {
			group = metaLoadCalls[key]
			if group == nil {
				group = &loadGroup{}
				metaLoadCalls[key] = group
			}
			group.users++
		}
		if pending := group.current; pending != abandoned {
			metaLoadMu.Unlock()
			select {
			case <-pending.done:
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				if v, ok := getMeta(key); ok {
					return v, nil
				}
				if pending.abandoned {
					// Cancellation belongs to the loader, not to its live waiters.
					// Replace only the generation we observed as abandoned. A
					// peer may already have completed its replacement uncached.
					abandoned = pending
					continue
				}
				if pending.err != nil {
					return nil, pending.err
				}
				if !pending.completed {
					return nil, moerr.NewInternalErrorNoCtx("dedup load did not complete")
				}
				return pending.val, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		call = &loadCall{done: make(chan struct{})}
		group.current = call
		metaLoadMu.Unlock()
		break
	}

	defer func() {
		metaLoadMu.Lock()
		close(call.done)
		if !call.abandoned {
			// New callers may start a separate load after a terminal result;
			// existing callers retain this group's result, not the new one's.
			delete(metaLoadCalls, key)
		}
		metaLoadMu.Unlock()
	}()

	call.val, call.err = load()
	call.abandoned = isMetadataLoadCancellation(call.err, ctx.Err())
	call.completed = true
	if call.err == nil {
		if target, ok := metaCachePressureTarget(metaCache.Capacity()); ok &&
			metaCache.Used()+int64(len(call.val)) > target {
			metric.FSCachePressureMetaSkipCounter.Inc()
			return call.val, call.err
		}
		metaCache.Set(key, call.val, int64(len(call.val)))
	}
	return call.val, call.err
}

// isMetadataLoadCancellation requires every error leaf to belong to the
// loader's cancellation. A joined storage failure or independent deadline
// must not be discarded when that loader also happens to be canceled.
func isMetadataLoadCancellation(err, contextErr error) bool {
	if err == nil || contextErr == nil {
		return false
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		children := joined.Unwrap()
		if len(children) == 0 {
			return false
		}
		for _, child := range children {
			if !isMetadataLoadCancellation(child, contextErr) {
				return false
			}
		}
		return true
	}
	if wrapped, ok := err.(interface{ Unwrap() error }); ok {
		if child := wrapped.Unwrap(); child != nil {
			return isMetadataLoadCancellation(child, contextErr)
		}
	}
	return errors.Is(err, contextErr)
}

type fullObjectRead struct {
	context.Context
	name ObjectNameShort
}

// WithFullObjectRead lets a scan which will also read the data populate the
// disk cache on its metadata miss. Only the named object gets the hint.
func WithFullObjectRead(ctx context.Context, name ObjectNameShort) context.Context {
	return fullObjectRead{Context: ctx, name: name}
}

func FastLoadObjectMeta(
	ctx context.Context,
	location *Location,
	prefetch bool,
	fs fileservice.FileService,
) (ObjectMeta, error) {
	if err := validateLocation(ctx, location); err != nil {
		return nil, err
	}
	extent := location.Extent()
	name := location.Name()
	policy := fileservice.Policy(fileservice.SkipFullFilePreloads)
	if scan, ok := ctx.(fullObjectRead); ok && scan.name == *name.Short() {
		policy = 0
	}
	return LoadObjectMetaByExtent(ctx, &name, &extent, prefetch, policy, fs)
}
