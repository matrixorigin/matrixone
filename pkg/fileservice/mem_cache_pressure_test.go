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
