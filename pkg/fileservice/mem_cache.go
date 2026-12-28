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
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	metric "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"go.uber.org/zap"
)

type memoryCacheBacking interface {
	fscache.DataCache
	EvictForPressure(context.Context, int64) (used int64, removed bool)
	// Reserve charges bytes to Used for data allocated before it is set, and
	// Unreserve gives back what no entry claimed.
	Reserve(n, limit int64) bool
	Unreserve(n int64)
	EvictAndReserve(ctx context.Context, n int64) bool
}

type MemCache struct {
	reads         cacheReads
	cache         memoryCacheBacking
	counterSets   []*perfcounter.CounterSet
	callbacks     [256]memCacheCallbackState
	postGet       []CacheCallbackFunc
	postEvictOnly bool

	// allocator is dedicated to this cache. Do not use DefaultCacheDataAllocator
	// here: that would merge unrelated FileService caches into one allocator
	// arena and make fragmentation metrics untrustworthy.
	allocator           *bytesAllocator
	uncachedAllocator   *bytesAllocator
	arenaAllocator      malloc.MemoryCacheAllocator
	allocatorGauges     metric.FsCacheAllocatorStatsGauges
	metricKey           memoryCacheMetricKey
	lastStatsUpdate     atomic.Int64
	statsRefreshPending atomic.Bool
	closed              atomic.Bool
	transientDecoder    transientDecodeAllocator

	// reservedBytes is the part of the cache's Used that is reserved for
	// allocated data not yet set. Used already counts it: this counter only
	// tells pending reservations apart, for admission hints and metrics.
	reservedBytes atomic.Int64
	// backingBytes includes pending reservations and every live backing allocation,
	// even after eviction while a reader still retains its buffer.
	backingBytes atomic.Int64

	// idleCacheData contains native buffers whose capacity was reserved but
	// which were released before FIFO insertion. Keeping these exact
	// jemalloc-size-class buffers avoids a mallocx/dallocx round trip on the
	// common read-buffer path without making physical capacity unaccounted.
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

// memoryCacheReservation charges an allocated buffer to the cache's Used from
// allocation on. Setting the buffer claims the charge for its cache entry;
// releasing an unclaimed buffer gives it back. The charge never moves between
// counters, so capacity checks need no lock to avoid counting it twice.
type memoryCacheReservation struct {
	cache *MemCache
	bytes int64
	state atomic.Uint32
}

const (
	memoryCacheReservationPending uint32 = iota
	memoryCacheReservationClaimed
	memoryCacheReservationReleased
)

var _ cacheDataReservation = (*memoryCacheReservation)(nil)

type recyclableCacheDataReservation interface {
	cacheDataReservation
	recycle(*Bytes) bool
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
				r.cache.cache.Unreserve(r.bytes)
			}
			if r.cache.backingBytes.Add(-r.bytes) < 0 {
				panic("memory cache backing charge underflow")
			}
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

type memoryCacheMetricKey struct {
	scope string
	name  string
}

var memCacheCallbackSeed = maphash.MakeSeed()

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
	snap := memCachePressureEffective.Load()
	if snap == nil {
		return 0, false
	}

	now := time.Now().UnixNano()
	if snap.deadline > now && snap.percent > 0 {
		percent := min(snap.percent, 100)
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
	if percent == 0 || deadline == 0 {
		memCachePressureEffective.Store(nil)
	} else {
		memCachePressureEffective.Store(&memCachePressureTargetState{
			percent:  percent,
			deadline: deadline,
		})
	}
	return percent, deadline
}

type memCacheNotification struct {
	key       fscache.CacheKey
	value     s3fifo.DataValue
	callbacks []CacheCallbackFunc
	seq       uint64
	postSet   bool
}

type memCacheCallbackState struct {
	mu        sync.Mutex
	cond      *sync.Cond
	notifying bool
	// Only removals wait here. Insertions wait on cond instead, so a stalled
	// callback cannot let repeated completed Sets grow an unbounded backlog.
	pending []memCacheNotification
}

func (m *MemCache) callbackState(key fscache.CacheKey) *memCacheCallbackState {
	return &m.callbacks[maphash.Comparable(memCacheCallbackSeed, key)%uint64(len(m.callbacks))]
}

func (m *MemCache) callbacksLock(key fscache.CacheKey) *sync.Mutex {
	return &m.callbackState(key).mu
}

// waitForDrain applies insertion backpressure without making the caller a drainer.
// The active callback and every removal it accepted finish before insertion returns.
func (s *memCacheCallbackState) waitForDrain() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for s.notifying {
		s.cond.Wait()
	}
}

// notify serializes a shard's callbacks without holding its mutex while caller code runs.
// Insertions preserve the cache's backpressure. A removal during a callback retains its
// value and returns early, allowing DeletePaths to reenter the shard's active callback.
func (s *memCacheCallbackState) notify(cache *s3fifo.DataCache, n memCacheNotification) {
	if s.startOrQueue(n) {
		s.drain(cache, n)
	}
}

func (s *memCacheCallbackState) startOrQueue(n memCacheNotification) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if n.postSet {
		for s.notifying {
			s.cond.Wait()
		}
	} else if s.notifying {
		n.value.Retain()
		s.pending = append(s.pending, n)
		return false
	}
	s.notifying = true
	return true
}

func (s *memCacheCallbackState) deliver(cache *s3fifo.DataCache, n memCacheNotification) {
	currentSeq, cached := cache.CurrentSeq(n.key)
	deliver := currentSeq == n.seq
	if n.postSet {
		deliver = deliver && cached
	} else {
		deliver = deliver || !cached
	}
	if deliver {
		for _, fn := range n.callbacks {
			fn(n.key, n.value.Data)
		}
	}
}

// drainPending delivers removals accepted during an active callback. Cleanup
// takes the recursive path only when a callback or release panics; successful
// notifications remain iterative, and unwinding continues after all cleanup.
// The empty decision, idle transition and wakeup share one critical section:
// a later removal becomes the next drainer instead of being stranded.
func (s *memCacheCallbackState) drainPending(cache *s3fifo.DataCache) {
	for {
		s.mu.Lock()
		if len(s.pending) == 0 {
			s.notifying = false
			s.cond.Broadcast()
			s.mu.Unlock()
			return
		}
		n := s.pending[0]
		s.pending[0] = memCacheNotification{}
		s.pending = s.pending[1:]
		s.mu.Unlock()

		completed := false
		released := false
		func() {
			defer func() {
				if !completed {
					s.drainPending(cache)
				}
			}()
			defer func() {
				if !released {
					released = true
					n.value.Release()
				}
			}()
			s.deliver(cache, n)
			released = true
			n.value.Release()
			completed = true
		}()
	}
}

func (s *memCacheCallbackState) drain(cache *s3fifo.DataCache, n memCacheNotification) {
	retained := false
	finished := false
	// Separate defers ensure that a release or callback panic cannot skip the
	// remaining accepted removals or leave inserting goroutines blocked.
	defer func() {
		if !finished {
			s.drainPending(cache)
		}
	}()
	defer func() {
		if !finished && retained {
			n.value.Release()
		}
	}()

	for {
		s.deliver(cache, n)
		if retained {
			retained = false
			n.value.Release()
		}

		s.mu.Lock()
		if len(s.pending) == 0 {
			s.notifying = false
			s.cond.Broadcast()
			finished = true
			s.mu.Unlock()
			return
		}
		n = s.pending[0]
		s.pending[0] = memCacheNotification{}
		s.pending = s.pending[1:]
		s.mu.Unlock()
		retained = true
	}
}

func NewMemCache(
	capacity fscache.CapacityFunc,
	callbacks *CacheCallbacks,
	counterSets []*perfcounter.CounterSet,
	name string,
) *MemCache {
	return newMemCacheWithMetricScope(capacity, callbacks, counterSets, name, "")
}

func newMemCacheWithMetricScope(
	capacity fscache.CapacityFunc,
	callbacks *CacheCallbacks,
	counterSets []*perfcounter.CounterSet,
	name string,
	metricScope string,
) *MemCache {

	inuseBytes, capacityBytes := metric.GetFsCacheBytesGaugeWithScope(metricScope, name, "mem")
	logicalInuseBytes := metric.GetFsCacheLogicalBytesGaugeWithScope(metricScope, name, "mem")
	backingOverheadBytes := metric.GetFsCacheBackingOverheadBytesGaugeWithScope(metricScope, name, "mem")
	allocatorGauges := metric.GetFsCacheAllocatorStatsGaugesWithScope(metricScope, name, "mem")
	capacityBytes.Set(float64(capacity()))

	var ret *MemCache
	configuredCapacity := func() int64 {
		// read from global hint
		if n := GlobalMemoryCacheSizeHint.Load(); n > 0 {
			return n
		}
		// fallback
		return capacity()
	}
	capacityFunc := configuredCapacity

	var dataCache *s3fifo.DataCache
	cacheAllocator, arenaAllocator := newMemoryCacheDataAllocator()
	ret = &MemCache{
		counterSets:       counterSets,
		postEvictOnly:     callbacks != nil && len(callbacks.PostSet) == 0 && len(callbacks.PostEvict) > 0,
		allocator:         cacheAllocator,
		uncachedAllocator: newBytesAllocator(ioAllocator()),
		arenaAllocator:    arenaAllocator,
		allocatorGauges:   allocatorGauges,
		metricKey:         memoryCacheMetricKey{scope: metricScope, name: name},
	}
	for i := range ret.callbacks {
		ret.callbacks[i].cond = sync.NewCond(&ret.callbacks[i].mu)
	}
	ret.transientDecoder.cache = ret

	onInsert := func(key fscache.CacheKey, value s3fifo.DataValue, size int64, seq uint64) {
		inuseBytes.Add(float64(size))
		logicalInuseBytes.Add(float64(value.LogicalSize))
		backingOverheadBytes.Add(float64(size - value.LogicalSize))
		capacityBytes.Set(float64(capacityFunc()))
		ret.refreshAllocatorMetrics(false)
		if callbacks == nil || len(callbacks.PostSet) == 0 && len(callbacks.PostEvict) == 0 {
			return
		}
		state := ret.callbackState(key)
		if len(callbacks.PostSet) == 0 {
			state.waitForDrain()
			return
		}
		state.notify(dataCache, memCacheNotification{
			key:       key,
			value:     value,
			callbacks: callbacks.PostSet,
			seq:       seq,
			postSet:   true,
		})
	}

	onRemove := func(key fscache.CacheKey, value s3fifo.DataValue, size int64, seq uint64, _ s3fifo.Reason) {
		inuseBytes.Add(float64(-size))
		logicalInuseBytes.Add(float64(-value.LogicalSize))
		backingOverheadBytes.Add(float64(value.LogicalSize - size))
		capacityBytes.Set(float64(capacityFunc()))
		ret.refreshAllocatorMetrics(false)
		if callbacks == nil || len(callbacks.PostEvict) == 0 {
			return
		}
		ret.callbackState(key).notify(dataCache, memCacheNotification{
			key:       key,
			value:     value,
			callbacks: callbacks.PostEvict,
			seq:       seq,
		})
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
	ret.refreshAllocatorMetrics(true)

	if name != "" {
		allMemoryCaches.Store(ret, memoryCacheRegistration{
			name:      name,
			metricKey: ret.metricKey,
		})
		ret.refreshAllocatorMetrics(true)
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
	backingSize := m.allocator.BackingSize(size)
	if data := m.reuseReservedCacheData(size, backingSize, hints); data != nil {
		return data
	}
	if reservation := m.reserveCacheData(ctx, backingSize); reservation != nil {
		ret, err := m.allocator.tryAllocateCacheBytes(size, hints)
		if err != nil {
			reservation.release()
			panic(err)
		}
		ret.reservation = reservation
		return ret
	}

	// A cache cannot wait for capacity here: a read may need this data to
	// release the same cache references that would make capacity available.
	// Keep it as an explicit transient read buffer instead of exceeding the
	// cache allocation contract or deadlocking the read.
	ret := m.uncachedAllocator.allocateCacheBytes(size, hints)
	ret.cacheAdmissionOwner = m.allocator.owner
	return ret
}

func (m *MemCache) reserveCacheData(ctx context.Context, bytes int) *memoryCacheReservation {
	if bytes <= 0 {
		panic("memory cache reservation requires positive bytes")
	}

	want := int64(bytes)
	for {
		capacity := m.cache.Capacity()
		if !m.cache.Reserve(want, capacity) {
			// Idle buffers keep their reservations in Used without being cached.
			// Release them before evicting live cache entries.
			if m.releaseIdleCacheData() > 0 {
				continue
			}
			if want > capacity || !m.cache.EvictAndReserve(withoutEventLogger(ctx), want) {
				return nil
			}
		}
		m.reservedBytes.Add(want)
		m.backingBytes.Add(want)
		return &memoryCacheReservation{cache: m, bytes: want}
	}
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
	data.clearFrame()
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
	return m.releaseIdleCacheDataBeforeCancel(context.Background())
}

func (m *MemCache) releaseIdleCacheDataBeforeCancel(ctx context.Context) int {
	released := 0
	m.idleCacheData.Range(func(_, value any) bool {
		pool := value.(*memoryCacheIdlePool)
		pool.mu.Lock()
		if fscache.PressureEvictionCanceled(ctx) {
			pool.mu.Unlock()
			return false
		}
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

func (m *MemCache) refreshAllocatorMetrics(force bool) {
	if m.arenaAllocator == nil {
		return
	}

	now := time.Now().UnixNano()
	if !force {
		for {
			last := m.lastStatsUpdate.Load()
			if now-last < int64(time.Second) {
				m.scheduleAllocatorMetricsRefresh(time.Duration(int64(time.Second) - (now - last)))
				return
			}
			if m.lastStatsUpdate.CompareAndSwap(last, now) {
				break
			}
		}
	} else {
		m.lastStatsUpdate.Store(now)
	}

	stats, err := m.allocatorStats()
	if err != nil {
		return
	}
	fragmentation := uint64(0)
	if stats.Active > stats.Allocated {
		fragmentation = stats.Active - stats.Allocated
	}
	m.allocatorGauges.Allocated.Set(float64(stats.Allocated))
	m.allocatorGauges.Arenas.Set(float64(m.allocatorArenaCount()))
	m.allocatorGauges.Active.Set(float64(stats.Active))
	m.allocatorGauges.Fragmentation.Set(float64(fragmentation))
	m.allocatorGauges.Metadata.Set(float64(stats.Metadata))
	m.allocatorGauges.Resident.Set(float64(stats.Resident))
	m.allocatorGauges.Mapped.Set(float64(stats.Mapped))
	m.allocatorGauges.Retained.Set(float64(stats.Retained))
	m.allocatorGauges.Dirty.Set(float64(stats.Dirty))
	m.allocatorGauges.Muzzy.Set(float64(stats.Muzzy))
}

// allocatorStats aggregates every arena contributing to this metric component.
// Cache capacity gauges already aggregate values from same-named MemCaches, so
// publishing only the last arena would make allocator fragmentation appear
// smaller than the logical cache it is meant to explain.
func (m *MemCache) allocatorStats() (malloc.MemoryCacheStats, error) {
	if m.metricKey.name == "" {
		return m.arenaAllocator.Stats()
	}

	var total malloc.MemoryCacheStats
	var statsErr error
	allMemoryCaches.Range(func(key, value any) bool {
		if value.(memoryCacheRegistration).metricKey != m.metricKey {
			return true
		}
		stats, err := key.(*MemCache).arenaAllocator.Stats()
		if err != nil {
			statsErr = err
			return false
		}
		total.Allocated += stats.Allocated
		total.Active += stats.Active
		total.Metadata += stats.Metadata
		total.Resident += stats.Resident
		total.Mapped += stats.Mapped
		total.Retained += stats.Retained
		total.Dirty += stats.Dirty
		total.Muzzy += stats.Muzzy
		return true
	})
	if statsErr != nil {
		return malloc.MemoryCacheStats{}, statsErr
	}
	return total, nil
}

func (m *MemCache) allocatorArenaCount() int {
	if m.metricKey.name == "" {
		return 1
	}
	count := 0
	allMemoryCaches.Range(func(_, value any) bool {
		if value.(memoryCacheRegistration).metricKey == m.metricKey {
			count++
		}
		return true
	})
	return count
}

// scheduleAllocatorMetricsRefresh keeps allocator metrics cheap on the hot
// cache-set path while ensuring a burst's final state is eventually exported.
func (m *MemCache) scheduleAllocatorMetricsRefresh(delay time.Duration) {
	if !m.statsRefreshPending.CompareAndSwap(false, true) {
		return
	}
	time.AfterFunc(delay, func() {
		m.statsRefreshPending.Store(false)
		if !m.closed.Load() {
			m.refreshAllocatorMetrics(true)
		}
	})
}

// TryReadMemoryCache looks up the extents in a fresh vector for an optional
// observation. It only uses the backend's memory cache and bypasses read
// callbacks. A missing extent or a busy shard ends the observation. The caller
// must release any acquired results even when this returns false.
func TryReadMemoryCache(ctx context.Context, fs FileService, vector *IOVector) bool {
	var mem *MemCache
	var serviceName string
	switch fs := fs.(type) {
	case *LocalFS:
		mem, serviceName = fs.memCache, fs.name
	case *S3FS:
		mem, serviceName = fs.memCache, fs.name
	default:
		return false
	}
	if mem == nil || len(vector.Entries) == 0 || vector.Policy.Any(SkipMemoryCacheReads) {
		return false
	}
	cache, ok := mem.cache.(*s3fifo.DataCache)
	if !ok {
		return false
	}
	path, err := parseFilePathAtService(vector.FilePath, serviceName)
	if err != nil {
		return false
	}
	path.File = cleanObjectPath(path.File)
	switch owner := fs.(type) {
	case *S3FS:
		if owner.ghosts.exist(path.File) || owner.cacheRetired(path.File) {
			return false
		}
	case *LocalFS:
		if owner.diskCache != nil && owner.diskCache.retirements.hasAny() &&
			owner.diskCache.retirements.has(owner.diskCache.objectKey(path.File)) {
			return false
		}
	}
	for i := range vector.Entries {
		if ctx.Err() != nil {
			return false
		}
		entry := &vector.Entries[i]
		key, eligible := vector.cacheKeyClean(path.File, i, true)
		if !eligible {
			return false
		}
		data, ok := cache.TryGet(key)
		if !ok {
			return false
		}
		entry.CachedData = data
		entry.done = true
		entry.fromCache = mem
	}
	return ctx.Err() == nil
}

func (m *MemCache) Read(ctx context.Context, vector *IOVector) error {
	return m.readValues(ctx, vector, true)
}

func (m *MemCache) readValues(ctx context.Context, vector *IOVector, cacheOnly bool) (err error) {

	if vector.Policy.Any(SkipMemoryCacheReads) {
		m.prepareDecodeAllocation(vector)
		return nil
	}

	var numHit, numRead int64
	defer func() {
		perfcounter.AddMetric(ctx, metric.FSReadHitMemCounter, float64(numHit))
		perfcounter.AddMetric(ctx, metric.FSReadReadMemCounter, float64(numRead))
		perfcounter.Update(ctx, func(c *perfcounter.CounterSet) {
			c.FileService.Cache.Read.Add(numRead)
			c.FileService.Cache.Hit.Add(numHit)
			c.FileService.Cache.Memory.Read.Add(numRead)
			c.FileService.Cache.Memory.Hit.Add(numHit)
		}, m.counterSets...)
	}()

	path, err := vector.cachePath()
	if err != nil {
		return err
	}
	path.File = cleanObjectPath(path.File)

	for i := range vector.Entries {
		entry := &vector.Entries[i]
		// A stream entry takes its bytes as a stream, which the memory cache does not give.
		if entry.done || entry.streams() {
			continue
		}
		key, eligible := vector.cacheKeyClean(path.File, i, cacheOnly)
		if !eligible {
			continue
		}

		var bs fscache.Data
		var ok bool
		if entry.admitCachedData != nil {
			cache, supportsAdmission := m.cache.(fscache.DataCacheWithPinAdmission)
			if !supportsAdmission {
				continue
			}
			var release func()
			bs, release, ok, err = cache.GetWithPinAdmission(ctx, key, entry.admitCachedData)
			if errors.Is(err, fscache.ErrCacheAdmissionRejected) {
				// The key exists, but retaining its physical backing would violate
				// the caller's pin policy or budget. Treat that as a cache miss so
				// cache warmth cannot turn an otherwise valid read into a failure.
				numRead++
				err = nil
				continue
			}
			if err != nil {
				return err
			}
			if ok {
				vector.Entries[i].releaseCachedData = release
			}
		} else {
			bs, ok = m.cache.Get(ctx, key)
		}
		numRead++
		if ok {
			for _, fn := range m.postGet {
				fn(key, bs)
			}
			vector.Entries[i].CachedData = bs
			vector.Entries[i].done = true
			vector.Entries[i].fromCache = m
			numHit++
		}
	}
	m.prepareDecodeAllocation(vector)

	return
}

func (m *MemCache) Update(
	ctx context.Context,
	vector *IOVector,
	async bool,
) error {
	if !m.postEvictOnly {
		return m.update(ctx, vector, async)
	}
	// A PostEvict-only insertion waits for the active callback. Mark the update
	// as caller code so a nested read does not join this read's merge generation.
	var err error
	runCallerCode(ctx, func() {
		err = m.update(ctx, vector, async)
	})
	return err
}

func (m *MemCache) update(
	ctx context.Context,
	vector *IOVector,
	async bool,
) error {

	if vector.Policy.Any(SkipMemoryCacheWrites) || !vector.sourceRead.current() {
		return nil
	}

	path, err := vector.cachePath()
	if err != nil {
		return err
	}
	path.File = cleanObjectPath(path.File)

	for i := range vector.Entries {
		entry := &vector.Entries[i]
		if entry.CachedData == nil {
			continue
		}
		if entry.fromCache == m {
			continue
		}
		key, eligible := vector.cacheKeyClean(path.File, i, true)
		if !eligible {
			continue
		}
		if !m.cacheAdmissionAllowed(entry.CachedData) {
			metric.FSCachePressureMemorySkipCounter.Inc()
			continue
		}

		data := m.admitCacheData(ctx, entry.CachedData)
		if data != entry.CachedData {
			entry.CachedData.Release()
			entry.CachedData = data
		}
		if !m.cacheAdmissionAllowed(entry.CachedData) {
			metric.FSCachePressureMemorySkipCounter.Inc()
			continue
		}

		LogEvent(ctx, str_set_memory_cache_entry_begin)
		_, err := m.cache.Set(ctx, key, entry.CachedData, vector.sourceRead.version())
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
	// CopyToCacheData reserves capacity before allocation. The reservation remains
	// attached until postSet transfers it to FIFO accounting or the data releases.
	copyData := func(bytes []byte) fscache.Data {
		return m.CopyToCacheData(ctx, bytes)
	}
	if owned, ok := data.(fscache.DataOwnership); ok {
		if owned.CacheDataOwner() == m.allocator.owner {
			return data
		}
		return owned.RehomeCacheData(copyData)
	}
	return copyData(data.Bytes())
}

func (m *MemCache) Flush(ctx context.Context) {
	m.releaseIdleCacheData()
	m.cache.EvictToTargetWithWait(ctx, 0)
	m.reclaimAllocator()
}

func (m *MemCache) DeletePaths(
	ctx context.Context,
	paths []string,
) error {
	canonical, err := canonicalFilePaths(paths)
	if err != nil {
		return err
	}
	m.reads.invalidate(canonical)
	m.cache.DeletePaths(ctx, canonical)
	return nil
}

func (m *MemCache) Evict(ctx context.Context, done chan int64) {
	idleReleased := m.releaseIdleCacheData() > 0
	if done == nil {
		if idleReleased {
			m.reclaimAllocator()
		}
		m.cache.Evict(ctx, nil)
		return
	}

	// DataCache signals completion only after its FIFO post-evict callbacks
	// release the cache-owned buffers. Purge the dedicated arena before
	// forwarding that completion, so forced eviction actually returns RSS.
	fifoDone := make(chan int64, 1)
	m.cache.Evict(ctx, fifoDone)
	target := <-fifoDone
	m.reclaimAllocator()
	done <- target
}

func (m *MemCache) EvictToTarget(ctx context.Context, target int64) int64 {
	return m.cache.EvictToTargetWithWait(ctx, target)
}

func (m *MemCache) EvictToCapacityPercent(ctx context.Context, percent int64) int64 {
	if m.closed.Load() || fscache.PressureEvictionCanceled(ctx) {
		return m.cache.Used()
	}
	percent = min(max(percent, 0), 100)
	target := memoryCachePercentTarget(m.cache.Capacity(), percent)
	return m.evictForPressure(ctx, target, percent < 100)
}

func memoryCachePercentTarget(capacity, percent int64) int64 {
	return capacity/100*percent + capacity%100*percent/100
}

func (m *MemCache) evictForPressure(ctx context.Context, target int64, drainIdle bool) int64 {
	if m.closed.Load() || fscache.PressureEvictionCanceled(ctx) {
		return m.cache.Used()
	}
	idleReleased := false
	if drainIdle {
		idleReleased = m.releaseIdleCacheDataBeforeCancel(ctx) > 0
	}
	used, removed := m.cache.EvictForPressure(ctx, target)
	// Cancellation stops new work. Purging a live arena completes work
	// already admitted, including idle buffers released before FIFO eviction.
	if !m.closed.Load() && (removed || idleReleased || !fscache.PressureEvictionCanceled(ctx)) {
		m.reclaimAllocator()
	}
	return used
}

func (m *MemCache) Close(ctx context.Context) {
	if m.closed.Swap(true) {
		return
	}
	m.Flush(context.WithoutCancel(ctx))
	allMemoryCaches.Delete(m)
	m.refreshAllocatorMetrics(true)
	if err := m.arenaAllocator.Close(); err != nil {
		panic(err)
	}
}

func (m *MemCache) reclaimAllocator() {
	if err := m.arenaAllocator.Reclaim(); err != nil {
		logutil.Warn("reclaim memory cache allocator", zap.Error(err))
	}
	m.refreshAllocatorMetrics(true)
}
