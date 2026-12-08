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
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/stretchr/testify/require"
)

func TestNonEvictingAllocatorAndSharedDecodeHintSkipCapacityMuWhenFull(t *testing.T) {
	ctx := context.Background()
	clearMemoryCachePressureTargetForTest()
	defer clearMemoryCachePressureTargetForTest()

	unit := int64(DefaultCacheDataAllocator().BackingSize(64))
	cache := NewMemCache(fscache.ConstCapacity(2*unit), nil, nil, "")
	defer cache.Close(ctx)

	// Fill one slot with a cached entry and hold a second slot as an active
	// reservation so cache is full AND reservedBytes > 0 (defeating the old
	// reservedBytes == 0 guard in cannotReserveWithoutEviction).
	cachedData := cache.AllocateCacheData(ctx, 64)
	v := IOVector{
		FilePath: "full",
		Entries: []IOEntry{
			{Offset: 0, Size: 64, CachedData: cachedData},
		},
	}
	require.NoError(t, cache.Update(ctx, &v, false))
	cachedData.Release()

	pending := cache.AllocateCacheData(ctx, 64)
	defer pending.Release()
	require.Equal(t, unit, cache.cache.Used())
	require.Equal(t, unit, cache.reservedBytes.Load())
	require.Equal(t, 2*unit, cache.backingBytes.Load())

	// Hold capacityMu externally: full-cache non-evicting allocation and
	// sharedDecodeFillMayStart must both complete without blocking on capacityMu.
	cache.capacityMu.Lock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		d := cache.nonEvictingDecoder.AllocateCacheDataWithHint(ctx, 64, malloc.NoHints)
		require.NotNil(t, d)
		// Must be a transient buffer (no pending cache reservation).
		if p, ok := d.(fscache.DataCachePendingReservation); ok {
			require.False(t, p.CacheReservationPending())
		}
		d.Release()

		require.True(t, sharedDecodeFillMayStart(cache, 64))
		require.False(t, sharedDecodeFillMayStart(cache, 3*unit))
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		cache.capacityMu.Unlock()
		t.Fatal("non-evicting full-cache allocation or sharedDecodeFillMayStart blocked on capacityMu")
	}
	cache.capacityMu.Unlock()
	require.False(t, sharedDecodeFillMayStart(cache, 2*unit))
}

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

func TestMemCacheConcurrentGetAndNoEvictUnderFullCache(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	clearMemoryCachePressureTargetForTest()
	defer clearMemoryCachePressureTargetForTest()

	unit := int64(DefaultCacheDataAllocator().BackingSize(256))
	cache := NewMemCache(fscache.ConstCapacity(8*unit), nil, nil, "")
	defer cache.Close(ctx)

	// Pre-populate hot entries.
	for i := 0; i < 8; i++ {
		data := cache.AllocateCacheData(ctx, 256)
		v := IOVector{
			FilePath: fmt.Sprintf("hot-%d", i),
			Entries:  []IOEntry{{Offset: 0, Size: 256, CachedData: data}},
		}
		require.NoError(t, cache.Update(ctx, &v, false))
		data.Release()
	}

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		id := g
		wg.Go(func() {
			for i := 0; i < 200; i++ {
				switch id % 3 {
				case 0:
					v := IOVector{
						FilePath: fmt.Sprintf("hot-%d", i%8),
						Entries:  []IOEntry{{Offset: 0, Size: 256}},
					}
					require.NoError(t, cache.Read(ctx, &v))
					v.Release()
				case 1:
					d := cache.nonEvictingDecoder.AllocateCacheDataWithHint(ctx, 256, malloc.NoHints)
					v := IOVector{
						FilePath: fmt.Sprintf("noevict-%d-%d", id, i),
						Policy:   MemoryCacheNoEvict,
						Entries:  []IOEntry{{Offset: 0, Size: 256, CachedData: d}},
					}
					require.NoError(t, cache.Update(ctx, &v, false))
					d.Release()
				case 2:
					d := cache.AllocateCacheData(ctx, 256)
					v := IOVector{
						FilePath: fmt.Sprintf("normal-%d-%d", id, i%16),
						Entries:  []IOEntry{{Offset: 0, Size: 256, CachedData: d}},
					}
					require.NoError(t, cache.Update(ctx, &v, false))
					d.Release()
				}
			}
		})
	}
	wg.Wait()

	cache.Flush(ctx)
	require.Zero(t, cache.cache.Used())
	require.Zero(t, cache.reservedBytes.Load())
	require.Zero(t, cache.backingBytes.Load())
}

func BenchmarkMemCacheGetUnderFullNoEvictContention(b *testing.B) {
	ctx := context.Background()
	clearMemoryCachePressureTargetForTest()
	defer clearMemoryCachePressureTargetForTest()

	unit := int64(DefaultCacheDataAllocator().BackingSize(256))
	cache := NewMemCache(fscache.ConstCapacity(65*unit), nil, nil, "")
	defer cache.Close(ctx)

	hotPaths := make([]string, 64)
	for i := range hotPaths {
		hotPaths[i] = fmt.Sprintf("hot-%d", i)
		d := cache.AllocateCacheData(ctx, 256)
		v := IOVector{
			FilePath: hotPaths[i],
			Entries:  []IOEntry{{Offset: 0, Size: 256, CachedData: d}},
		}
		if err := cache.Update(ctx, &v, false); err != nil {
			b.Fatal(err)
		}
		d.Release()
	}

	// Hold one active reservation so the cache is at 65/65 capacity with reservedBytes > 0.
	pending := cache.AllocateCacheData(ctx, 256)
	defer pending.Release()
	stop := make(chan struct{})
	var writers sync.WaitGroup
	for w := 0; w < 4; w++ {
		wid := w
		writers.Go(func() {
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				d := cache.nonEvictingDecoder.AllocateCacheDataWithHint(ctx, 256, malloc.NoHints)
				v := IOVector{
					FilePath: fmt.Sprintf("miss-%d-%d", wid, i),
					Policy:   MemoryCacheNoEvict,
					Entries:  []IOEntry{{Offset: 0, Size: 256, CachedData: d}},
				}
				_ = cache.Update(ctx, &v, false)
				d.Release()
			}
		})
	}

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			v := IOVector{
				FilePath: hotPaths[i&63],
				Entries:  []IOEntry{{Offset: 0, Size: 256}},
			}
			if err := cache.Read(ctx, &v); err != nil {
				b.Fatal(err)
			}
			v.Release()
			i++
		}
	})
	b.StopTimer()
	close(stop)
	writers.Wait()
}
