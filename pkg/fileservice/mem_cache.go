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
	"hash/maphash"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/matrixorigin/matrixone/pkg/fileservice/s3fifo"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	metric "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
)

type MemCache struct {
	cache       fscache.DataCache
	dataCache   *s3fifo.DataCache
	counterSets []*perfcounter.CounterSet
	callbacksMu [256]sync.Mutex
	postGet     []CacheCallbackFunc

	reads cacheReads

	allocator          *bytesAllocator
	uncachedAllocator  *bytesAllocator
	closed             atomic.Bool
	transientDecoder   transientDecodeAllocator
	nonEvictingDecoder nonEvictingDecodeAllocator

	// reservedBytes is the part of the cache's Used that is reserved for
	// allocated data not yet set. Used already counts it: this counter only
	// tells pending reservations apart, for admission hints and metrics.
	reservedBytes atomic.Int64
	// backingBytes includes pending reservations and every live backing allocation,
	// even after eviction while a reader still retains its buffer.
	backingBytes atomic.Int64

	// idleCacheData contains native buffers whose capacity was reserved but
	// which were released before FIFO insertion. Keeping these size-class
	// buffers avoids an allocator round trip while preserving their charge.
	idleCacheData sync.Map // map[int]*memoryCacheIdlePool, keyed by backing size
}

const (
	// Keep only small transient read buffers. Retaining a large pending buffer
	// would be capacity-correct, but can needlessly pin a meaningful share of a
	// FileService cache after a one-off read.
	maxIdleCacheDataBackingSize = 64 << 10
	idleCacheDataPerClass       = 64
)

type memoryCacheIdlePool struct {
	mu   sync.Mutex
	data chan *Bytes
}

// memoryCacheReservation accounts for an allocated buffer until FIFO insertion
// transfers its capacity into cache.Used(), or buffer Release deallocates it.
// This closes the allocation-before-Set window for foreign cache data.
type memoryCacheReservation struct {
	cache *MemCache
	bytes int64
	state atomic.Uint32
	// The reservation and its buffer have the same lifetime, including
	// time spent in the idle pool. Keep them in one allocation.
	data Bytes
}

const (
	memoryCacheReservationPending uint32 = iota
	memoryCacheReservationClaimed
	memoryCacheReservationReleased
)

func (r *memoryCacheReservation) allocate(size int, hints malloc.Hints) *Bytes {
	if r.data.bytes != nil {
		return prepareReusedCacheData(&r.data, size, hints)
	}
	if err := r.cache.allocator.initCacheBytes(&r.data, size, hints); err != nil {
		r.release()
		panic(err)
	}
	r.data.reservation = r
	return &r.data
}

func (r *memoryCacheReservation) claim() int64 {
	if r.state.CompareAndSwap(memoryCacheReservationPending, memoryCacheReservationClaimed) {
		r.cache.releaseReservedBytes(r.bytes)
		return r.bytes
	}
	return 0
}

func (r *memoryCacheReservation) pendingBytes() int64 {
	if r.state.Load() == memoryCacheReservationPending {
		return r.bytes
	}
	return 0
}

func (r *memoryCacheReservation) release() {
	for {
		state := r.state.Load()
		if state == memoryCacheReservationReleased {
			return
		}
		if r.state.CompareAndSwap(state, memoryCacheReservationReleased) {
			if state == memoryCacheReservationPending {
				r.cache.releaseReservedBytes(r.bytes)
				r.cache.dataCache.Unreserve(r.bytes)
			}
			r.cache.releaseBackingBytes(r.bytes)
			return
		}
	}
}

func (r *memoryCacheReservation) recycle(data *Bytes) bool {
	if r.state.Load() != memoryCacheReservationPending {
		return false
	}
	return r.cache.recycleReservedCacheData(data, int(r.bytes))
}

var memCacheHashSeed = maphash.MakeSeed()

var (
	memCachePressureMu        sync.Mutex
	memCachePressureTargets   = make(map[string]memCachePressureTargetState)
	memCachePressureEffective atomic.Pointer[memCachePressureTargetState]
)

type memCachePressureTargetState struct {
	percent  int64
	deadline int64
}

func SetMemoryCachePressureTargetPercent(percent int64, until time.Time) {
	SetMemoryCachePressureTargetPercentByOwner("", percent, until)
}

func SetMemoryCachePressureTargetPercentByOwner(owner string, percent int64, until time.Time) {
	now := time.Now()
	if percent <= 0 || !until.After(now) {
		ClearMemoryCachePressureTargetByOwner(owner)
		return
	}
	if percent > 100 {
		percent = 100
	}

	memCachePressureMu.Lock()
	defer memCachePressureMu.Unlock()

	old := memCachePressureTargets[owner]
	oldDeadline := old.deadline
	oldPercent := old.percent
	if oldDeadline > now.UnixNano() && oldPercent > 0 && oldPercent < percent {
		return
	}
	memCachePressureTargets[owner] = memCachePressureTargetState{
		percent:  percent,
		deadline: until.UnixNano(),
	}
	recomputeMemoryCachePressureTargetLocked(now.UnixNano())
}

func ClearMemoryCachePressureTarget() {
	memCachePressureMu.Lock()
	clear(memCachePressureTargets)
	recomputeMemoryCachePressureTargetLocked(time.Now().UnixNano())
	memCachePressureMu.Unlock()
}

func ClearMemoryCachePressureTargetByOwner(owner string) {
	memCachePressureMu.Lock()
	delete(memCachePressureTargets, owner)
	recomputeMemoryCachePressureTargetLocked(time.Now().UnixNano())
	memCachePressureMu.Unlock()
}

func clearMemoryCachePressureTargetForTest() {
	ClearMemoryCachePressureTarget()
}

func memoryCachePressureTarget(capacity int64) (int64, bool) {
	effective := memCachePressureEffective.Load()
	if effective == nil {
		return 0, false
	}
	now := time.Now().UnixNano()
	if effective.deadline > now && effective.percent > 0 {
		percent := effective.percent
		if percent > 100 {
			percent = 100
		}
		return capacity * percent / 100, true
	}

	memCachePressureMu.Lock()
	defer memCachePressureMu.Unlock()

	percent, _ := recomputeMemoryCachePressureTargetLocked(now)
	if percent == 0 {
		return 0, false
	}
	if percent > 100 {
		percent = 100
	}
	return capacity * percent / 100, true
}

func recomputeMemoryCachePressureTargetLocked(now int64) (int64, int64) {
	percent := int64(0)
	deadline := int64(0)
	for owner, target := range memCachePressureTargets {
		if target.deadline == 0 || now > target.deadline {
			delete(memCachePressureTargets, owner)
			continue
		}
		if target.percent <= 0 {
			continue
		}
		if percent == 0 || target.percent < percent {
			percent = target.percent
			deadline = target.deadline
		} else if target.percent == percent && target.deadline < deadline {
			deadline = target.deadline
		}
	}
	if percent > 0 && deadline > 0 {
		memCachePressureEffective.Store(&memCachePressureTargetState{
			percent:  percent,
			deadline: deadline,
		})
	} else {
		memCachePressureEffective.Store(nil)
	}
	return percent, deadline
}

func (m *MemCache) callbacksLock(key fscache.CacheKey) *sync.Mutex {
	return &m.callbacksMu[maphash.Comparable(memCacheHashSeed, key)%uint64(len(m.callbacksMu))]
}

func NewMemCache(
	capacity fscache.CapacityFunc,
	callbacks *CacheCallbacks,
	counterSets []*perfcounter.CounterSet,
	name string,
) *MemCache {
	inuseBytes, capacityBytes := metric.GetFsCacheBytesGauge(name, "mem")
	capacityBytes.Set(float64(capacity()))

	capacityFunc := func() int64 {
		// read from global hint
		if n := GlobalMemoryCacheSizeHint.Load(); n > 0 {
			return n
		}
		// fallback
		return capacity()
	}

	var dataCache *s3fifo.DataCache

	ret := &MemCache{
		counterSets:       counterSets,
		allocator:         newBytesAllocator(memoryCacheAllocator()),
		uncachedAllocator: newBytesAllocator(ioAllocator()),
	}
	ret.transientDecoder.cache = ret
	ret.nonEvictingDecoder.cache = ret

	onInsert := func(key fscache.CacheKey, value s3fifo.DataValue, size int64, seq uint64) {
		inuseBytes.Add(float64(size))
		capacityBytes.Set(float64(capacityFunc()))
		if callbacks == nil || len(callbacks.PostSet) == 0 {
			return
		}
		// The key's notifications are serialized and given only while this value is still
		// the cached one, so that a later removal is never notified before it.
		callbackLock := ret.callbacksLock(key)
		callbackLock.Lock()
		defer callbackLock.Unlock()
		if currentSeq, ok := dataCache.CurrentSeq(key); !ok || currentSeq != seq {
			return
		}
		for _, fn := range callbacks.PostSet {
			fn(key, value.Data)
		}
	}

	onRemove := func(key fscache.CacheKey, value s3fifo.DataValue, size int64, seq uint64, _ s3fifo.Reason) {
		inuseBytes.Add(float64(-size))
		capacityBytes.Set(float64(capacityFunc()))
		if callbacks == nil || len(callbacks.PostEvict) == 0 {
			return
		}
		callbackLock := ret.callbacksLock(key)
		callbackLock.Lock()
		defer callbackLock.Unlock()
		if currentSeq, ok := dataCache.CurrentSeq(key); ok && currentSeq != seq {
			return
		}
		for _, fn := range callbacks.PostEvict {
			fn(key, value.Data)
		}
	}

	dataCache = s3fifo.NewDataCache(s3fifo.DataOptions{
		Capacity:  capacityFunc,
		Admission: memoryCachePressureTarget,
		OnInsert:  onInsert,
		OnRemove:  onRemove,
	})
	if callbacks != nil {
		ret.postGet = callbacks.PostGet
	}

	ret.cache = dataCache
	ret.dataCache = dataCache

	if name != "" {
		allMemoryCaches.Store(ret, name)
	}

	return ret
}

var _ IOVectorCache = new(MemCache)
var _ CacheDataAllocator = new(MemCache)

func (m *MemCache) AllocateCacheData(ctx context.Context, size int) fscache.Data {
	return m.allocateCacheData(ctx, size, malloc.NoHints)
}

func (m *MemCache) AllocateCacheDataWithHint(ctx context.Context, size int, hints malloc.Hints) fscache.Data {
	return m.allocateCacheData(ctx, size, hints)
}

func (m *MemCache) CopyToCacheData(ctx context.Context, data []byte) fscache.Data {
	ret := m.allocateCacheData(ctx, len(data), malloc.NoClear)
	copy(ret.Bytes(), data)
	return ret
}

func (m *MemCache) BackingSize(size int) int {
	return m.allocator.BackingSize(size)
}

func (m *MemCache) allocateCacheData(ctx context.Context, size int, hints malloc.Hints) fscache.Data {
	if data := m.tryAllocateCacheData(ctx, size, hints); data != nil {
		return data
	}

	// A cache cannot wait for capacity here: a read may need this data to
	// release the same cache references that would make capacity available.
	// Keep it as an explicit transient read buffer instead of exceeding the
	// cache allocation contract or deadlocking the read.
	ret := m.uncachedAllocator.allocateCacheBytes(size, hints)
	ret.cacheAdmissionOwner = m.allocator.owner
	return ret
}

// tryAllocateCacheData returns only buffers backed by a cache reservation.
func (m *MemCache) tryAllocateCacheData(ctx context.Context, size int, hints malloc.Hints) *Bytes {
	backingSize := m.allocator.BackingSize(size)
	if data := m.reuseReservedCacheData(size, backingSize, hints); data != nil {
		return data
	}
	if r := m.reserveCacheData(ctx, backingSize, hints); r != nil {
		return r.allocate(size, hints)
	}
	return nil
}

func (m *MemCache) reserveCacheData(ctx context.Context, bytes int, hints malloc.Hints) *memoryCacheReservation {
	if bytes <= 0 {
		panic("memory cache reservation requires positive bytes")
	}

	want := int64(bytes)
	var reused *memoryCacheReservation
	for {
		capacity := m.cache.Capacity()
		if m.dataCache.Reserve(want, capacity) {
			break
		}

		// Idle buffers keep their reservations in Used without being cached.
		// Release them before evicting live cache entries.
		if m.releaseIdleCacheData() > 0 {
			continue
		}

		// Active reservations are in Used and cannot be evicted by the FIFO.
		// Fast-reject via reservedBytes, and also check reachability so a
		// concurrent Reserve that has already updated Used (before adding to
		// reservedBytes) still preserves live resident entries.
		if capacity < want || want > capacity-m.reservedBytes.Load() {
			return nil
		}
		ok := m.dataCache.EvictAndReserveWithReuse(withoutEventLogger(ctx), want, capacity, func(v s3fifo.DataValue) bool {
			reused = m.takeBacking(v.Data, want, hints)
			return reused != nil
		})
		if !ok {
			return nil
		}
		break
	}
	m.reservedBytes.Add(want)
	if reused != nil {
		return reused
	}
	m.backingBytes.Add(want)
	return &memoryCacheReservation{cache: m, bytes: want}
}

// takeBacking moves only the allocation. The old handle remains released,
// and the backing stays charged until the new handle's final release.
func (m *MemCache) takeBacking(data fscache.Data, want int64, hints malloc.Hints) *memoryCacheReservation {
	b, ok := data.(*Bytes)
	if !ok || hints&malloc.DoNotReuse != 0 || b.doNotReuse || m.closed.Load() {
		return nil
	}
	old := b.reservation
	if old == nil || old.cache != m || old.bytes != want || old.state.Load() != memoryCacheReservationClaimed {
		return nil
	}
	// Readers and eviction callbacks can still hold a reference.
	if !b.refs.CompareAndSwap(1, 0) {
		return nil
	}

	r := &memoryCacheReservation{cache: m, bytes: want}
	r.data.bytes, r.data.deallocator = b.bytes, b.deallocator
	r.data.owner, r.data.reservation = b.owner, r
	b.bytes, b.deallocator, b.reservation = nil, nil, nil
	old.cache = nil
	old.state.Store(memoryCacheReservationReleased)
	return r
}

func (m *MemCache) idlePool(backingSize int) *memoryCacheIdlePool {
	if pool, ok := m.idleCacheData.Load(backingSize); ok {
		return pool.(*memoryCacheIdlePool)
	}

	newPool := &memoryCacheIdlePool{
		data: make(chan *Bytes, idleCacheDataPerClass),
	}
	pool, loaded := m.idleCacheData.LoadOrStore(backingSize, newPool)
	if !loaded {
		return newPool
	}
	return pool.(*memoryCacheIdlePool)
}

func (m *MemCache) popIdleCacheData(backingSize int, hints malloc.Hints) *Bytes {
	if backingSize > maxIdleCacheDataBackingSize || hints&malloc.DoNotReuse != 0 || m.closed.Load() {
		return nil
	}

	pool, ok := m.idleCacheData.Load(backingSize)
	if !ok {
		return nil
	}
	select {
	case data := <-pool.(*memoryCacheIdlePool).data:
		if cap(data.bytes) != backingSize {
			panic("memory cache idle buffer backing size mismatch")
		}
		return data
	default:
		return nil
	}
}

func prepareReusedCacheData(data *Bytes, size int, hints malloc.Hints) *Bytes {
	data.bytes = data.bytes[:size]
	if hints&malloc.NoClear == 0 {
		clear(data.bytes)
	}
	data.refs.Store(1)
	return data
}

func (m *MemCache) reuseReservedCacheData(size, backingSize int, hints malloc.Hints) *Bytes {
	data := m.popIdleCacheData(backingSize, hints)
	if data == nil {
		return nil
	}
	return prepareReusedCacheData(data, size, hints)
}

func (m *MemCache) recycleReservedCacheData(data *Bytes, backingSize int) bool {
	if backingSize > maxIdleCacheDataBackingSize || m.closed.Load() || cap(data.bytes) != backingSize {
		return false
	}

	pool := m.idlePool(backingSize)
	pool.mu.Lock()
	defer pool.mu.Unlock()
	if m.closed.Load() {
		return false
	}
	select {
	case pool.data <- data:
		return true
	default:
		return false
	}
}

// releaseIdleCacheData frees pending buffers that were retained for reuse.
// Their reservations count in the cache's Used, so this must run before FIFO
// eviction under allocation pressure and at explicit reclamation boundaries.
func (m *MemCache) releaseIdleCacheData() int {
	released := 0
	m.idleCacheData.Range(func(_, value any) bool {
		pool := value.(*memoryCacheIdlePool)
		pool.mu.Lock()
		for {
			select {
			case data := <-pool.data:
				data.releaseAllocation()
				released++
			default:
				pool.mu.Unlock()
				return true
			}
		}
	})
	return released
}

func (m *MemCache) releaseReservedBytes(bytes int64) {
	if m.reservedBytes.Add(-bytes) < 0 {
		panic("memory cache reservation underflow")
	}
}

func (m *MemCache) tryReserveBackingBytes(want, capacity int64) bool {
	for {
		backing := m.backingBytes.Load()
		if want > capacity-backing {
			return false
		}
		if m.backingBytes.CompareAndSwap(backing, backing+want) {
			return true
		}
	}
}

func (m *MemCache) releaseBackingBytes(bytes int64) {
	if m.backingBytes.Add(-bytes) < 0 {
		panic("memory cache backing charge underflow")
	}
}

func (m *MemCache) Read(ctx context.Context, vector *IOVector) error {
	vector.prepareDecodeAllocation(m, vector.Policy)
	return m.readValues(ctx, vector, true)
}

func (m *MemCache) readValues(ctx context.Context, vector *IOVector, cacheOnly bool) error {
	if vector.Policy.Any(SkipMemoryCacheReads) {
		return nil
	}

	var numHit, numRead int64
	defer func() {
		metric.FSReadHitMemCounter.Add(float64(numHit))
		metric.FSReadReadMemCounter.Add(float64(numRead))
		perfcounter.Update(ctx, func(c *perfcounter.CounterSet) {
			c.FileService.Cache.Read.Add(numRead)
			c.FileService.Cache.Hit.Add(numHit)
			c.FileService.Cache.Memory.Read.Add(numRead)
			c.FileService.Cache.Memory.Hit.Add(numHit)
		}, m.counterSets...)
	}()

	path, err := parseCachePath(vector.FilePath)
	if err != nil {
		return err
	}

	// Time the lookup loop once per vector, starting at the first eligible key.
	var reads *perfcounter.ScanReadStats
	var started time.Time
	for i := range vector.Entries {
		entry := &vector.Entries[i]
		if entry.done {
			continue
		}
		key, eligible := vector.cacheKey(path, i, cacheOnly)
		if !eligible {
			continue
		}
		if numRead == 0 {
			reads = perfcounter.ScanReads(ctx)
			started = reads.Start()
		}
		bs, ok := m.cache.Get(ctx, key)
		numRead++
		if ok {
			for _, fn := range m.postGet {
				fn(key, bs)
			}
			entry.CachedData, entry.fromCache, entry.done = bs, m, true
			numHit++
		}
	}
	reads.End(perfcounter.MemoryCacheReadNS, started)
	return nil
}

func (m *MemCache) Update(ctx context.Context, vector *IOVector, _ bool) error {
	return m.update(ctx, vector, nil)
}

func (m *MemCache) update(ctx context.Context, vector *IOVector, source *cacheRead) error {

	if vector.Policy.Any(SkipMemoryCacheWrites) {
		return nil
	}

	path, err := parseCachePath(vector.FilePath)
	if err != nil {
		return err
	}

	if source == nil {
		source = m.reads.begin(path)
		defer source.release()
	}
	version := source.version()
	if !version.Current() {
		return nil
	}

	for i := range vector.Entries {
		entry := &vector.Entries[i]
		if entry.CachedData == nil {
			continue
		}
		if entry.fromCache == m {
			continue
		}
		if !m.cacheAdmissionAllowed(entry.CachedData) {
			metric.FSCachePressureMemorySkipCounter.Inc()
			continue
		}

		key, eligible := vector.cacheKey(path, i, true)
		if !eligible {
			continue
		}
		if vector.Policy.Any(MemoryCacheNoEvict) {
			owned, owns := entry.CachedData.(fscache.DataOwnership)
			_, reserved := entry.CachedData.(fscache.DataCacheReservation)
			cache, supports := m.cache.(*s3fifo.DataCache)
			if !supports || !owns || !reserved || owned.CacheDataOwner() != m.allocator.owner {
				continue
			}
			_, err := cache.SetWithoutEviction(ctx, key, entry.CachedData, version, m.nonEvictingPublicationAllowed)
			if errors.Is(err, fscache.ErrCacheAdmissionRejected) {
				metric.FSCachePressureMemorySkipCounter.Inc()
				continue
			}
			if err != nil {
				return err
			}
			continue
		}

		data := m.admitCacheData(ctx, entry.CachedData)
		if data == nil || !m.cacheAdmissionAllowed(data) {
			if data != nil && data != entry.CachedData {
				data.Release()
			}
			metric.FSCachePressureMemorySkipCounter.Inc()
			continue
		}

		LogEvent(ctx, str_set_memory_cache_entry_begin)
		_, err := m.cache.Set(ctx, key, data, version)
		if data != entry.CachedData {
			data.Release()
		}
		LogEvent(ctx, str_set_memory_cache_entry_end)
		if errors.Is(err, fscache.ErrCacheAdmissionRejected) {
			metric.FSCachePressureMemorySkipCounter.Inc()
			continue
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (m *MemCache) cacheAdmissionAllowed(data fscache.Data) bool {
	if admission, ok := data.(fscache.DataCacheAdmission); ok {
		return admission.CacheAdmissionAllowed(m.allocator.owner)
	}
	return true
}

// admitCacheData makes this cache the physical owner of every admitted entry.
// Reads normally allocate through the FileService's MemCache and take the fast
// path. Data from a vector cache, disk cache, or a legacy caller can originate
// elsewhere; it is copied once here before MemCache retains it.
func (m *MemCache) admitCacheData(ctx context.Context, data fscache.Data) fscache.Data {
	if owned, ok := data.(fscache.DataOwnership); ok {
		if owned.CacheDataOwner() == m.allocator.owner {
			return data
		}
		// Ordinary Bytes need only the copy below. Build an escaping callback
		// only for representations that must rehome their own metadata.
		if _, plain := owned.(*Bytes); !plain {
			return owned.RehomeCacheData(func(bytes []byte) fscache.Data {
				return m.CopyToCacheData(ctx, bytes)
			})
		}
	}
	// The caller already has the data. Unlike a read, a rejected fill has
	// no use for a transient copy.
	src := data.Bytes()
	dst := m.tryAllocateCacheData(ctx, len(src), malloc.NoClear)
	if dst == nil {
		return nil
	}
	copy(dst.bytes, src)
	return dst
}

func (m *MemCache) Flush(ctx context.Context) {
	m.releaseIdleCacheData()
	m.cache.EvictToTargetWithWait(ctx, 0)
}

func (m *MemCache) DeletePaths(
	ctx context.Context,
	paths []string,
) error {
	canonical, err := canonicalFilePaths(paths)
	if err != nil {
		return err
	}
	m.deletePaths(ctx, canonical)
	return nil
}

func (m *MemCache) deletePaths(ctx context.Context, canonical []string) {
	if len(canonical) > 0 {
		m.reads.invalidate(canonical)
		m.cache.DeletePaths(ctx, canonical)
	}
}

func (m *MemCache) Evict(ctx context.Context, done chan int64) {
	m.releaseIdleCacheData()
	m.cache.Evict(ctx, done)
}

func (m *MemCache) EvictToTarget(ctx context.Context, target int64) int64 {
	return m.cache.EvictToTargetWithWait(ctx, target)
}

func (m *MemCache) EvictToCapacityPercent(ctx context.Context, percent int64) int64 {
	if percent < 0 {
		percent = 0
	}
	if percent > 100 {
		percent = 100
	}
	if percent < 100 {
		m.releaseIdleCacheData()
	}
	target := m.cache.Capacity() * percent / 100
	used := m.EvictToTarget(ctx, target)
	return used
}

func (m *MemCache) Close(ctx context.Context) {
	if m.closed.Swap(true) {
		return
	}
	m.Flush(context.WithoutCancel(ctx))
	allMemoryCaches.Delete(m)
}
