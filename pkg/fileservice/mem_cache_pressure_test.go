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
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/matrixorigin/matrixone/pkg/fileservice/s3fifo"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/stretchr/testify/require"
)

func TestMemoryCachePressureTargetLockFreeWhenInactiveAndActive(t *testing.T) {
	clearMemoryCachePressureTargetForTest()
	defer clearMemoryCachePressureTargetForTest()

	// Inactive steady state must not acquire memCachePressureMu.
	memCachePressureMu.Lock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		target, active := memoryCachePressureTarget(1000)
		require.False(t, active)
		require.Zero(t, target)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		memCachePressureMu.Unlock()
		t.Fatal("inactive memoryCachePressureTarget blocked on memCachePressureMu")
	}
	memCachePressureMu.Unlock()

	// Active steady state must also be lock-free.
	SetMemoryCachePressureTargetPercentByOwner(t.Name(), 40, time.Now().Add(time.Minute))
	memCachePressureMu.Lock()
	doneActive := make(chan struct{})
	go func() {
		defer close(doneActive)
		target, active := memoryCachePressureTarget(1000)
		require.True(t, active)
		require.Equal(t, int64(400), target)
	}()
	select {
	case <-doneActive:
	case <-time.After(5 * time.Second):
		memCachePressureMu.Unlock()
		t.Fatal("active memoryCachePressureTarget blocked on memCachePressureMu")
	}
	memCachePressureMu.Unlock()

	// Expired deadline falls back to recompute and clears the effective snapshot.
	ClearMemoryCachePressureTargetByOwner(t.Name())
	SetMemoryCachePressureTargetPercentByOwner(t.Name(), 40, time.Now().Add(5*time.Millisecond))
	require.Eventually(t, func() bool {
		_, active := memoryCachePressureTarget(1000)
		return !active
	}, time.Second, 2*time.Millisecond)
	require.Nil(t, memCachePressureEffective.Load())
}

func BenchmarkMemCacheUniqueReserveAndSetParallel(b *testing.B) {
	ctx := context.Background()
	cache := NewMemCache(fscache.ConstCapacity(256<<20), nil, nil, "")
	b.Cleanup(func() { cache.Close(ctx) })

	const numKeys = 16384
	keys := make([]fscache.CacheKey, numKeys)
	for i := range keys {
		keys[i] = fscache.CacheKey{Path: fmt.Sprintf("u-%06d", i), Sz: 4096}
	}

	var seq atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			n := seq.Add(1)
			key := keys[n&(numKeys-1)]
			key.Offset = int64(n / numKeys)
			data := cache.AllocateCacheDataWithHint(ctx, 4096, malloc.NoClear|malloc.DoNotReuse)
			_, err := cache.cache.Set(ctx, key, data, fscache.ReadVersion{})
			if err != nil && err != fscache.ErrCacheAdmissionRejected {
				b.Fatal(err)
			}
			data.Release()
		}
	})
}

func BenchmarkMemCachePressureTargetParallel(b *testing.B) {
	clearMemoryCachePressureTargetForTest()
	b.Cleanup(clearMemoryCachePressureTargetForTest)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, _ = memoryCachePressureTarget(6 << 30)
		}
	})
}

func TestMemCacheUnsatisfiableReservationPreservesResidents(t *testing.T) {
	ctx := context.Background()
	unit := int64(DefaultCacheDataAllocator().(*bytesAllocator).BackingSize(64))
	capacity := 2 * unit

	t.Run("active_reservation_preserves_resident", func(t *testing.T) {
		cache := NewMemCache(fscache.ConstCapacity(capacity), nil, nil, "")
		defer cache.Close(ctx)

		// Cache 1 unit of resident data.
		hot := cache.AllocateCacheDataWithHint(ctx, 64, malloc.DoNotReuse)
		copy(hot.Bytes(), "hot-resident")
		seed := &IOVector{FilePath: "hot", Entries: []IOEntry{{Size: 64, CachedData: hot}}}
		require.NoError(t, cache.Update(ctx, seed, false))
		hot.Release()
		require.Equal(t, unit, cachedBytes(cache))

		// Hold 1 unit as an active (non-idle) pending reservation.
		active := cache.AllocateCacheDataWithHint(ctx, 64, malloc.DoNotReuse)
		defer active.Release()
		require.Equal(t, unit, cache.reservedBytes.Load())
		require.Equal(t, capacity, cache.cache.Used())

		// Requesting 2 units cannot fit alongside the active 1-unit reservation:
		// allocation must fall back to transient WITHOUT evicting the live resident.
		oversized := cache.AllocateCacheDataWithHint(ctx, int(capacity), malloc.DoNotReuse)
		defer oversized.Release()
		require.False(t, cache.cacheAdmissionAllowed(oversized))
		require.Equal(t, unit, cachedBytes(cache), "resident must not be evicted for an unsatisfiable reservation")

		hitVec := &IOVector{FilePath: "hot", Entries: []IOEntry{{Size: 64}}}
		defer hitVec.Release()
		require.NoError(t, cache.Read(ctx, hitVec))
		require.True(t, hitVec.Entries[0].WasFromCache())
		require.Equal(t, []byte("hot-resident"), hitVec.Entries[0].CachedData.Bytes()[:len("hot-resident")])
	})

	t.Run("reserve_before_reservedBytes_increment_preserves_resident", func(t *testing.T) {
		cache := NewMemCache(fscache.ConstCapacity(capacity), nil, nil, "")
		defer cache.Close(ctx)

		// Cache 1 unit of resident data.
		hot := cache.AllocateCacheDataWithHint(ctx, 64, malloc.DoNotReuse)
		copy(hot.Bytes(), "hot-window")
		seed := &IOVector{FilePath: "hot", Entries: []IOEntry{{Size: 64, CachedData: hot}}}
		require.NoError(t, cache.Update(ctx, seed, false))
		hot.Release()
		require.Equal(t, unit, cachedBytes(cache))

		// Simulate the window after dataCache.Reserve updated Used but before
		// reservedBytes.Add(unit) has executed.
		require.True(t, cache.dataCache.Reserve(unit, capacity))
		defer cache.dataCache.Unreserve(unit)
		require.Zero(t, cache.reservedBytes.Load())
		require.Equal(t, capacity, cache.cache.Used())

		oversized := cache.AllocateCacheDataWithHint(ctx, int(capacity), malloc.DoNotReuse)
		defer oversized.Release()
		require.False(t, cache.cacheAdmissionAllowed(oversized))
		require.Equal(t, capacity, cache.cache.Used())

		hitVec := &IOVector{FilePath: "hot", Entries: []IOEntry{{Size: 64}}}
		defer hitVec.Release()
		require.NoError(t, cache.Read(ctx, hitVec))
		require.True(t, hitVec.Entries[0].WasFromCache())
		require.Equal(t, []byte("hot-window"), hitVec.Entries[0].CachedData.Bytes()[:len("hot-window")])
	})

	t.Run("idle_reservation_is_reclaimed_to_satisfy_request", func(t *testing.T) {
		cache := NewMemCache(fscache.ConstCapacity(capacity), nil, nil, "")
		defer cache.Close(ctx)

		// Cache 1 unit of resident data.
		hot := cache.AllocateCacheDataWithHint(ctx, 64, malloc.DoNotReuse)
		seed := &IOVector{FilePath: "hot", Entries: []IOEntry{{Size: 64, CachedData: hot}}}
		require.NoError(t, cache.Update(ctx, seed, false))
		hot.Release()

		// Create 1 unit of recyclable idle reservation.
		idle := cache.AllocateCacheData(ctx, 64)
		idle.Release()
		require.Equal(t, unit, cache.reservedBytes.Load())

		// Requesting 2 units releases the idle reservation and evicts resident, succeeding.
		big := cache.AllocateCacheDataWithHint(ctx, int(capacity), malloc.DoNotReuse)
		defer big.Release()
		require.True(t, cache.cacheAdmissionAllowed(big))
		require.Zero(t, cachedBytes(cache))
		require.Equal(t, capacity, cache.cache.Used())
	})
}

func TestMemCacheEvictAndReserveConcurrent(t *testing.T) {
	const workers, iterations, size = 32, 80, 64
	unit := int64(DefaultCacheDataAllocator().(*bytesAllocator).BackingSize(size))
	capacity := 2 * workers * unit
	ctx, stats := perfcounter.WithScanReadStats(t.Context())
	var residents atomic.Int64
	cache := NewMemCache(fscache.ConstCapacity(capacity), &CacheCallbacks{
		PostSet:   []CacheCallbackFunc{func(fscache.CacheKey, fscache.Data) { residents.Add(1) }},
		PostEvict: []CacheCallbackFunc{func(fscache.CacheKey, fscache.Data) { residents.Add(-1) }},
	}, nil, "")
	defer cache.Close(ctx)
	publish := func(path string, offset int, data fscache.Data) bool {
		ok, err := cache.cache.Set(ctx, fscache.CacheKey{Path: path, Offset: int64(offset), Sz: size}, data, fscache.ReadVersion{})
		if err != nil {
			t.Error(err)
		}
		return ok
	}
	for i := range 2 * workers {
		data := cache.AllocateCacheDataWithHint(ctx, size, malloc.DoNotReuse)
		ok := publish("seed", i, data)
		data.Release()
		require.True(t, ok)
	}
	require.Equal(t, capacity, cache.cache.Used())

	var wg sync.WaitGroup
	start := make(chan struct{})
	for worker := range workers {
		wg.Go(func() {
			<-start
			for i := range iterations {
				if i%4 == 0 {
					// Exercise both recycling and concurrent drains during admission.
					data := cache.AllocateCacheData(ctx, size)
					data.Release()
					continue
				}
				data := cache.AllocateCacheDataWithHint(ctx, size, malloc.DoNotReuse)
				if cache.cacheAdmissionAllowed(data) && !publish("stress", worker*iterations+i, data) {
					t.Error("publishing a unique reserved buffer failed")
				}
				data.Release()
			}
		})
	}
	close(start)
	wg.Wait()
	require.Positive(t, stats.Load(perfcounter.EvictionLockCount))
	require.Equal(t, residents.Load()*unit+cache.reservedBytes.Load(), cache.cache.Used())
	require.Equal(t, cache.cache.Used(), cache.backingBytes.Load())
	require.LessOrEqual(t, cache.cache.Used(), capacity)
	cache.Flush(ctx)
	require.Zero(t, residents.Load())
	require.Zero(t, cache.cache.Used())
	require.Zero(t, cache.reservedBytes.Load())
	require.Zero(t, cache.backingBytes.Load())
}

func TestMemCacheNoEvictConcurrentRace(t *testing.T) {
	ctx := context.Background()
	cache := NewMemCache(fscache.ConstCapacity(64<<10), nil, nil, "")
	defer cache.Close(ctx)

	const workers = 16
	const iters = 100
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := range workers {
		go func(id int) {
			defer wg.Done()
			for i := range iters {
				key := fscache.CacheKey{Path: fmt.Sprintf("noevict-%d", (id*7+i)%32), Sz: 4096}
				switch (id + i) % 4 {
				case 0:
					data := cache.nonEvictingDecoder.AllocateCacheDataWithHint(ctx, 4096, malloc.NoClear)
					v := &IOVector{
						FilePath: key.Path,
						Policy:   MemoryCacheNoEvict,
						Entries:  []IOEntry{{Size: 4096, CachedData: data}},
					}
					require.NoError(t, cache.Update(ctx, v, false))
					data.Release()
				case 1:
					data := cache.AllocateCacheDataWithHint(ctx, 4096, malloc.NoClear)
					v := &IOVector{
						FilePath: key.Path,
						Entries:  []IOEntry{{Size: 4096, CachedData: data}},
					}
					require.NoError(t, cache.Update(ctx, v, false))
					data.Release()
				case 2:
					if d, ok := cache.cache.Get(ctx, key); ok {
						d.Release()
					}
				case 3:
					cache.EvictToTarget(ctx, 32<<10)
				}
			}
		}(w)
	}
	wg.Wait()
	cache.Flush(ctx)
	require.Zero(t, cache.cache.Used())
	require.Zero(t, cache.reservedBytes.Load())
	require.Zero(t, cache.backingBytes.Load())
}

func BenchmarkMemCacheNoEvictReserveParallel(b *testing.B) {
	ctx := context.Background()
	cache := NewMemCache(fscache.ConstCapacity(64<<20), nil, nil, "")
	b.Cleanup(func() { cache.Close(ctx) })
	dc := cache.cache.(*s3fifo.DataCache)

	const numKeys = 1024
	keys := make([]fscache.CacheKey, numKeys)
	for i := range keys {
		keys[i] = fscache.CacheKey{Path: fmt.Sprintf("noevict-bench-%04d", i), Sz: 4096}
	}

	var seq atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		id := seq.Add(1)
		for pb.Next() {
			data := cache.nonEvictingDecoder.AllocateCacheDataWithHint(ctx, 4096, malloc.NoClear)
			key := keys[(id+seq.Add(1))&(numKeys-1)]
			_, err := dc.SetWithoutEviction(ctx, key, data, fscache.ReadVersion{}, cache.nonEvictingPublicationAllowed)
			if err != nil && err != fscache.ErrCacheAdmissionRejected {
				b.Fatal(err)
			}
			data.Release()
		}
	})
}
