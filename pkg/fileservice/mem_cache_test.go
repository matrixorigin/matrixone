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
	"bytes"
	"context"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/matrixorigin/matrixone/pkg/fileservice/s3fifo"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	metric "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func requireDataCacheSet(t *testing.T, cache fscache.DataCache, ctx context.Context, key fscache.CacheKey, data fscache.Data) {
	t.Helper()
	_, err := cache.Set(ctx, key, data)
	require.NoError(t, err)
}

func TestTryReadMemoryCacheDeclinesBusyShard(t *testing.T) {
	ctx := t.Context()
	mem := NewMemCache(fscache.ConstCapacity(1<<20), nil, nil, "")
	t.Cleanup(func() { mem.Close(ctx) })
	fs := &LocalFS{name: "local", memCache: mem}
	cache := mem.cache.(*s3fifo.DataCache)
	key := fscache.CacheKey{Path: "sample", Offset: 0, Sz: 1}
	data := mem.CopyToCacheData(ctx, []byte{42})
	defer data.Release()
	requireDataCacheSet(t, cache, ctx, key, data)

	read := func() (bool, byte) {
		vec := IOVector{FilePath: "local:sample", Entries: []IOEntry{{Size: 1}}}
		defer vec.ReleaseReadResultOnError()
		if !TryReadMemoryCache(ctx, fs, &vec) {
			return false, 0
		}
		return true, vec.Entries[0].CachedData.Bytes()[0]
	}
	hit, value := read()
	require.True(t, hit)
	require.Equal(t, byte(42), value)

	locked, unlock, holderDone := make(chan struct{}), make(chan struct{}), make(chan struct{})
	attemptDone := make(chan struct{})
	attemptStarted := false
	go func() {
		defer close(holderDone)
		held, _, ok, _ := cache.GetWithPinAdmission(ctx, key, func(int64) (func(), error) {
			close(locked)
			<-unlock
			return nil, nil
		})
		if ok {
			held.Release()
		}
	}()
	defer func() {
		close(unlock)
		<-holderDone
		if attemptStarted {
			<-attemptDone
		}
	}()
	select {
	case <-locked:
	case <-holderDone:
		t.Fatal("the fixture did not acquire the cached key's shard")
	}

	var contendedHit bool
	attemptStarted = true
	go func() {
		defer close(attemptDone)
		contendedHit, _ = read()
	}()
	select {
	case <-attemptDone:
		require.False(t, contendedHit)
	case <-time.After(5 * time.Second):
		t.Fatal("optional cache read waited for the shard holder")
	}
}

type reclaimTrackingAllocator struct {
	malloc.MemoryCacheAllocator
	reclaims atomic.Int64
}

func (a *reclaimTrackingAllocator) Reclaim() error {
	a.reclaims.Add(1)
	return nil
}

type closeTrackingAllocator struct {
	malloc.MemoryCacheAllocator
	closes atomic.Int64
}

func (a *closeTrackingAllocator) Close() error {
	a.closes.Add(1)
	return a.MemoryCacheAllocator.Close()
}

type oomExactAllocator struct{}

func (oomExactAllocator) Allocate(uint64, malloc.Hints) ([]byte, malloc.Deallocator, error) {
	return nil, nil, moerr.NewOOMNoCtx()
}

func (oomExactAllocator) BackingSize(size uint64) (uint64, error) {
	return size, nil
}

// memCacheSetReturnGate pauses after the delegated DataCache.Set returns.
// It observes the real Set-return boundary without blocking the reservation
// commit callback inside the accounting guard.
type memCacheSetReturnGate struct {
	memoryCacheBacking
	key       fscache.CacheKey
	entered   chan struct{}
	release   chan struct{}
	enterOnce sync.Once
	openOnce  sync.Once
}

func (g *memCacheSetReturnGate) Set(ctx context.Context, key fscache.CacheKey, data fscache.Data) (bool, error) {
	inserted, err := g.memoryCacheBacking.Set(ctx, key, data)
	if key == g.key {
		g.enterOnce.Do(func() { close(g.entered) })
		<-g.release
	}
	return inserted, err
}

func (g *memCacheSetReturnGate) unblock() {
	g.openOnce.Do(func() { close(g.release) })
}

func TestMemCacheLeak(t *testing.T) {
	ctx := context.Background()
	var counter perfcounter.CounterSet
	ctx = perfcounter.WithCounterSet(ctx, &counter)

	fs, err := NewMemoryFS("test", DisabledCacheConfig, nil)
	assert.Nil(t, err)
	err = fs.Write(ctx, IOVector{
		FilePath: "foo",
		Entries: []IOEntry{
			{
				Size: 3,
				Data: []byte("foo"),
			},
		},
	})
	assert.Nil(t, err)

	size := int64(DefaultCacheDataAllocator().BackingSize(1))
	m := NewMemCache(fscache.ConstCapacity(size), nil, nil, "")
	defer m.Close(ctx)

	newReadVec := func() *IOVector {
		vec := &IOVector{
			FilePath: "foo",
			Entries: []IOEntry{
				{
					Size: 3,
					ToCacheData: func(ctx context.Context, reader io.Reader, data []byte, allocator CacheDataAllocator) (fscache.Data, error) {
						cacheData := allocator.CopyToCacheData(ctx, []byte{42})
						return cacheData, nil
					},
				},
			},
		}
		return vec
	}

	vec := newReadVec()
	err = m.Read(ctx, vec)
	assert.Nil(t, err)
	vec.Release()

	vec = newReadVec()
	err = fs.Read(ctx, vec)
	assert.Nil(t, err)
	err = m.Update(ctx, vec, false)
	assert.Nil(t, err)
	vec.Release()

	assert.Equal(t, size, m.cache.Used())
	assert.Equal(t, size, m.cache.Capacity()-m.cache.Available())
	assert.Equal(t, int64(0), m.cache.Available())

	// read from cache
	newReadVec = func() *IOVector {
		vec := &IOVector{
			FilePath: "foo",
			Entries: []IOEntry{
				{
					Size: 3,
					ToCacheData: func(ctx context.Context, reader io.Reader, data []byte, allocator CacheDataAllocator) (fscache.Data, error) {
						cacheData := allocator.CopyToCacheData(ctx, []byte{42})
						return cacheData, nil
					},
				},
			},
		}
		return vec
	}
	vec = newReadVec()
	err = m.Read(ctx, vec)
	assert.Nil(t, err)
	vec.Release()

	vec = newReadVec()
	err = fs.Read(ctx, vec)
	assert.Nil(t, err)
	err = m.Update(ctx, vec, false)
	assert.Nil(t, err)
	vec.Release()

	assert.Equal(t, size, m.cache.Capacity()-m.cache.Available())
	assert.Equal(t, int64(0), m.cache.Available())
	assert.Equal(t, size, m.cache.Used())

}

func TestMemCacheUpdateRehomesForeignData(t *testing.T) {
	ctx := context.Background()
	foreign := DefaultCacheDataAllocator().CopyToCacheData(ctx, []byte("cache-data"))
	foreignBytes := foreign.(*Bytes)

	cache := NewMemCache(fscache.ConstCapacity(foreign.Capacity()), nil, nil, "")
	defer cache.Close(ctx)
	require.NotSame(t, cache.allocator.owner, foreignBytes.CacheDataOwner())

	vector := &IOVector{
		FilePath: "shared:/object",
		Entries: []IOEntry{{
			Size:       int64(len("cache-data")),
			CachedData: foreign,
		}},
	}
	require.NoError(t, cache.Update(ctx, vector, false))

	rehomed := vector.Entries[0].CachedData.(*Bytes)
	require.NotSame(t, foreign, rehomed)
	require.Same(t, cache.allocator.owner, rehomed.CacheDataOwner())
	require.Equal(t, []byte("cache-data"), rehomed.Bytes())

	vector.Release()
	read := &IOVector{FilePath: "shared:/object", Entries: []IOEntry{{Size: int64(len("cache-data"))}}}
	require.NoError(t, cache.Read(ctx, read))
	require.Same(t, rehomed, read.Entries[0].CachedData)
	read.Release()
}

func TestMemCacheUpdateRetainsOwnedDataWithoutCopy(t *testing.T) {
	ctx := context.Background()
	cache := NewMemCache(fscache.ConstCapacity(1024), nil, nil, "")
	defer cache.Close(ctx)

	data := cache.CopyToCacheData(ctx, []byte("cache-data"))
	vector := &IOVector{
		FilePath: "shared:/object",
		Entries: []IOEntry{{
			Size:       int64(len("cache-data")),
			CachedData: data,
		}},
	}
	require.NoError(t, cache.Update(ctx, vector, false))
	require.Same(t, data, vector.Entries[0].CachedData)
	vector.Release()
}

func TestMemCacheRehomeReservesCapacityBeforeCopy(t *testing.T) {
	ctx := context.Background()
	const capacity = 1 << 20
	const request = 700 << 10

	cache := NewMemCache(fscache.ConstCapacity(capacity), nil, nil, "")
	defer cache.Close(ctx)
	backing := cache.BackingSize(request)

	seed := &IOVector{
		FilePath: "shared:/seed",
		Entries: []IOEntry{{
			Size:       capacity,
			CachedData: cache.CopyToCacheData(ctx, make([]byte, capacity)),
		}},
	}
	require.NoError(t, cache.Update(ctx, seed, false))
	seed.Release()
	require.Equal(t, int64(capacity), cache.cache.Used())

	foreign := DefaultCacheDataAllocator().CopyToCacheData(ctx, make([]byte, request))
	defer foreign.Release()
	rehomed := cache.admitCacheData(ctx, foreign)
	rehomedBytes := rehomed.(*Bytes)
	require.Same(t, cache.allocator.owner, rehomedBytes.CacheDataOwner())
	require.Equal(t, int64(backing), cache.cache.Used(), "the seed was evicted for the reservation")
	require.Zero(t, cachedBytes(cache))

	stats, err := cache.arenaAllocator.Stats()
	require.NoError(t, err)
	require.LessOrEqual(t, stats.Allocated, uint64(capacity))
	require.Equal(t, int64(backing), cache.reservedBytes.Load())

	rehomed.Release()
	require.Equal(t, int64(0), cache.reservedBytes.Load())
	require.Zero(t, cache.cache.Used())
}

func TestMemCacheCapacityReservationBypassesPendingAllocation(t *testing.T) {
	ctx := context.Background()
	const capacity = 1 << 20
	const request = 700 << 10

	cache := NewMemCache(fscache.ConstCapacity(capacity), nil, nil, "")
	defer cache.Close(ctx)
	backing := cache.BackingSize(request)
	first := cache.reserveCacheData(ctx, backing)

	second := cache.AllocateCacheDataWithHint(ctx, request, malloc.NoClear)
	admission, ok := second.(fscache.DataCacheAdmission)
	require.True(t, ok)
	require.False(t, admission.CacheAdmissionAllowed(cache.allocator.owner))
	require.Equal(t, int64(backing), cache.reservedBytes.Load())
	second.Release()
	first.release()
	require.Equal(t, int64(0), cache.reservedBytes.Load())
}

func TestMemCacheAllocationFailureReleasesCapacityReservation(t *testing.T) {
	ctx := context.Background()
	const capacity = 4 << 10

	cache := NewMemCache(fscache.ConstCapacity(capacity), nil, nil, "")
	defer cache.Close(ctx)
	cache.allocator.allocator = oomExactAllocator{}

	require.Panics(t, func() {
		cache.AllocateCacheData(ctx, capacity)
	})
	require.Zero(t, cache.reservedBytes.Load())

	reservation := cache.reserveCacheData(ctx, capacity)
	require.NotNil(t, reservation)
	reservation.release()
	require.Zero(t, cache.reservedBytes.Load())
}

func TestMemCacheCloseRetiresDedicatedAllocator(t *testing.T) {
	ctx := context.Background()
	cache := NewMemCache(fscache.ConstCapacity(4<<10), nil, nil, "")
	tracking := &closeTrackingAllocator{MemoryCacheAllocator: cache.arenaAllocator}
	cache.arenaAllocator = tracking

	cache.Close(ctx)
	require.Equal(t, int64(1), tracking.closes.Load())
}

func TestMemCacheReusesSmallPendingAllocation(t *testing.T) {
	ctx := context.Background()
	const request = 4 << 10

	cache := NewMemCache(fscache.ConstCapacity(1<<20), nil, nil, "")
	defer cache.Close(ctx)
	backing := cache.BackingSize(request)
	require.LessOrEqual(t, backing, maxIdleCacheDataBackingSize)

	first := cache.AllocateCacheData(ctx, request).(*Bytes)
	first.Release()
	require.Equal(t, int64(backing), cache.reservedBytes.Load())

	second := cache.AllocateCacheData(ctx, request).(*Bytes)
	require.Same(t, first, second)
	require.Equal(t, int64(backing), cache.reservedBytes.Load())
	second.Release()

	allocations := testing.AllocsPerRun(1000, func() {
		data := cache.AllocateCacheData(ctx, request)
		data.Release()
	})
	require.Zero(t, allocations)
}

func TestMemCacheReusedPendingAllocationIsCleared(t *testing.T) {
	ctx := context.Background()
	const request = 4 << 10

	cache := NewMemCache(fscache.ConstCapacity(1<<20), nil, nil, "")
	defer cache.Close(ctx)

	first := cache.AllocateCacheDataWithHint(ctx, request, malloc.NoClear).(*Bytes)
	for i := range first.Bytes() {
		first.Bytes()[i] = 0xff
	}
	first.Release()

	second := cache.AllocateCacheData(ctx, request).(*Bytes)
	for _, value := range second.Bytes() {
		require.Zero(t, value)
	}
	second.Release()
}

func TestMemCacheCapacityPressureDrainsIdlePendingAllocation(t *testing.T) {
	ctx := context.Background()
	const (
		firstRequest  = 4 << 10
		secondRequest = 8 << 10
	)

	cache := NewMemCache(fscache.ConstCapacity(8<<10), nil, nil, "")
	defer cache.Close(ctx)
	firstBacking := cache.BackingSize(firstRequest)
	secondBacking := cache.BackingSize(secondRequest)
	require.Less(t, firstBacking, secondBacking)
	require.Equal(t, cache.cache.Capacity(), int64(secondBacking))

	first := cache.AllocateCacheData(ctx, firstRequest).(*Bytes)
	first.Release()
	require.Equal(t, int64(firstBacking), cache.reservedBytes.Load())

	second := cache.AllocateCacheData(ctx, secondRequest).(*Bytes)
	require.Same(t, cache.allocator.owner, second.CacheDataOwner())
	require.Equal(t, int64(secondBacking), cache.reservedBytes.Load())
	second.Release()
}

func TestMemCacheFlushReleasesIdlePendingAllocation(t *testing.T) {
	ctx := context.Background()
	const request = 4 << 10

	cache := NewMemCache(fscache.ConstCapacity(1<<20), nil, nil, "")
	defer cache.Close(ctx)
	backing := cache.BackingSize(request)

	first := cache.AllocateCacheData(ctx, request).(*Bytes)
	first.Release()
	require.Equal(t, int64(backing), cache.reservedBytes.Load())

	cache.Flush(ctx)
	require.Zero(t, cache.reservedBytes.Load())

	stats, err := cache.arenaAllocator.Stats()
	require.NoError(t, err)
	require.Zero(t, stats.Allocated)

	second := cache.AllocateCacheData(ctx, request).(*Bytes)
	require.NotSame(t, first, second)
	second.Release()
}

func TestMemCacheForcedEvictionReleasesIdlePendingAllocation(t *testing.T) {
	ctx := context.Background()
	const request = 4 << 10

	cache := NewMemCache(fscache.ConstCapacity(1<<20), nil, nil, "")
	defer cache.Close(ctx)
	backing := cache.BackingSize(request)

	data := cache.AllocateCacheData(ctx, request)
	data.Release()
	require.Equal(t, int64(backing), cache.reservedBytes.Load())

	done := make(chan int64, 1)
	cache.Evict(ctx, done)
	<-done
	require.Zero(t, cache.reservedBytes.Load())
}

func TestMemCacheForcedEvictionReclaimsFIFOAllocation(t *testing.T) {
	ctx := context.Background()
	const request = 4 << 10

	cache := NewMemCache(fscache.ConstCapacity(1<<20), nil, nil, "")
	defer cache.Close(ctx)

	data := cache.AllocateCacheData(ctx, request)
	requireDataCacheSet(t, cache.cache, ctx, fscache.CacheKey{Path: "cached", Sz: request}, data)
	data.Release()
	require.Equal(t, int64(cache.BackingSize(request)), cache.cache.Used())
	GlobalMemoryCacheSizeHint.Store(1)
	defer GlobalMemoryCacheSizeHint.Store(0)

	tracking := &reclaimTrackingAllocator{MemoryCacheAllocator: cache.arenaAllocator}
	cache.arenaAllocator = tracking

	done := make(chan int64, 1)
	cache.Evict(ctx, done)
	<-done
	require.Zero(t, cache.cache.Used())
	require.Equal(t, int64(1), tracking.reclaims.Load())
}

func TestMemCacheReservationHandoffFitsAtSetReturn(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	const request = 1 << 20
	unit := int64(DefaultCacheDataAllocator().BackingSize(request))
	// Four values, and the window's hundredth beside them: main's share holds all four.
	capacity := 4*unit + unit/16

	cache := NewMemCache(fscache.ConstCapacity(capacity), nil, nil, "")
	defer cache.Close(context.Background())
	backing := cache.BackingSize(request)
	require.Equal(t, unit, int64(backing))

	makeVector := func(offset int64, marker byte) *IOVector {
		data := cache.AllocateCacheDataWithHint(ctx, request, malloc.NoClear).(*Bytes)
		data.Bytes()[0] = marker
		return &IOVector{
			FilePath: "shared:/reservation-handoff",
			Entries:  []IOEntry{{Offset: offset, Size: request, CachedData: data}},
		}
	}
	key := func(offset int64) fscache.CacheKey {
		return fscache.CacheKey{Path: "reservation-handoff", Offset: offset, Sz: int64(request)}
	}

	for offset := int64(0); offset < 2; offset++ {
		vector := makeVector(offset, byte('A'+offset))
		require.NoError(t, cache.Update(ctx, vector, false))
		vector.Release()
	}
	require.Equal(t, 2*unit, cache.cache.Used())
	require.Zero(t, cache.reservedBytes.Load())

	cVector := makeVector(2, 'C')
	defer cVector.Release()

	gate := &memCacheSetReturnGate{
		memoryCacheBacking: cache.cache,
		key:                key(2),
		entered:            make(chan struct{}),
		release:            make(chan struct{}),
	}
	cache.cache = gate
	updateDone := make(chan error, 1)
	go func() { updateDone <- cache.Update(ctx, cVector, false) }()
	updateFinished := false
	defer func() {
		gate.unblock()
		if !updateFinished {
			select {
			case err := <-updateDone:
				require.NoError(t, err)
			case <-time.After(5 * time.Second):
				t.Error("timed out waiting for gated MemCache.Update cleanup")
			}
		}
	}()

	select {
	case <-gate.entered:
	case <-ctx.Done():
		t.Fatal("timed out waiting for the production Set-return boundary")
	}
	require.Equal(t, 3*unit, cache.cache.Used())
	require.Zero(t, cache.reservedBytes.Load())

	// D must fit while C's caller remains paused after Set. A stale outer
	// reservation commit would make the allocator evict a resident entry here.
	dVector := makeVector(3, 'D')
	defer dVector.Release()
	require.NoError(t, cache.Update(ctx, dVector, false))
	require.Equal(t, 4*unit, cache.cache.Used())
	require.Zero(t, cache.reservedBytes.Load())
	for offset, want := range map[int64]byte{0: 'A', 1: 'B', 2: 'C', 3: 'D'} {
		func() {
			data, ok := cache.cache.Get(ctx, key(offset))
			require.True(t, ok, "resident key offset=%d", offset)
			defer data.Release()
			require.NotEmpty(t, data.Bytes())
			require.Equal(t, want, data.Bytes()[0], "resident marker offset=%d", offset)
		}()
	}

	gate.unblock()
	updateErr := <-updateDone
	updateFinished = true
	require.NoError(t, updateErr)

	stats, err := cache.arenaAllocator.Stats()
	require.NoError(t, err)
	require.LessOrEqual(t, stats.Allocated, uint64(capacity))
}

func TestMemCacheOversizedDataBypassesAdmission(t *testing.T) {
	ctx := context.Background()
	const capacity = 1 << 20
	const request = 2 << 20

	cache := NewMemCache(fscache.ConstCapacity(capacity), nil, nil, "")
	defer cache.Close(ctx)
	require.Greater(t, cache.BackingSize(request), capacity)

	vector := &IOVector{
		FilePath: "shared:/oversized",
		Entries: []IOEntry{{
			Size:       request,
			CachedData: cache.AllocateCacheDataWithHint(ctx, request, malloc.NoClear),
		}},
	}
	admission, ok := vector.Entries[0].CachedData.(fscache.DataCacheAdmission)
	require.True(t, ok)
	require.False(t, admission.CacheAdmissionAllowed(cache.allocator.owner))

	require.NoError(t, cache.Update(ctx, vector, false))
	require.Equal(t, int64(0), cache.cache.Used())
	require.Equal(t, int64(0), cache.reservedBytes.Load())
	vector.Release()
}

func TestMemCacheDuplicateSetKeepsReservationUntilDataRelease(t *testing.T) {
	ctx := context.Background()
	const capacity = 2 << 20
	const request = 700 << 10

	cache := NewMemCache(fscache.ConstCapacity(capacity), nil, nil, "")
	defer cache.Close(ctx)
	backing := cache.BackingSize(request)

	first := &IOVector{
		FilePath: "shared:/same-key",
		Entries: []IOEntry{{
			Size:       request,
			CachedData: cache.CopyToCacheData(ctx, make([]byte, request)),
		}},
	}
	require.NoError(t, cache.Update(ctx, first, false))
	first.Release()
	require.Equal(t, int64(0), cache.reservedBytes.Load())

	duplicate := &IOVector{
		FilePath: "shared:/same-key",
		Entries: []IOEntry{{
			Size:       request,
			CachedData: cache.CopyToCacheData(ctx, make([]byte, request)),
		}},
	}
	require.Equal(t, int64(backing), cache.reservedBytes.Load())
	require.NoError(t, cache.Update(ctx, duplicate, false))
	require.Equal(t, int64(backing), cache.reservedBytes.Load())

	duplicate.Release()
	require.Equal(t, int64(0), cache.reservedBytes.Load())
}

func TestMemCacheAllocatorMetricsRefreshAfterBurst(t *testing.T) {
	ctx := context.Background()
	name := t.Name()
	cache := NewMemCache(fscache.ConstCapacity(4<<20), nil, nil, name)
	defer cache.Close(ctx)

	for i := range 2 {
		vector := &IOVector{
			FilePath: "shared:/object",
			Entries: []IOEntry{{
				Offset:     int64(i) << 20,
				Size:       700 << 10,
				CachedData: NewBytes(make([]byte, 700<<10)),
			}},
		}
		require.NoError(t, cache.Update(ctx, vector, false))
		vector.Release()
	}

	physical, _ := metric.GetFsCacheBytesGauge(name, "mem")
	allocator := metric.GetFsCacheAllocatorStatsGauges(name, "mem")
	expected := float64(cache.cache.Used())
	require.Eventually(t, func() bool {
		return testutil.ToFloat64(physical) == expected &&
			testutil.ToFloat64(allocator.Allocated) >= expected
	}, 3*time.Second, 10*time.Millisecond)
}

func TestMemCacheAllocatorMetricsAggregateSameComponent(t *testing.T) {
	ctx := context.Background()
	name := t.Name()
	first := NewMemCache(fscache.ConstCapacity(2<<20), nil, nil, name)
	defer first.Close(ctx)
	second := NewMemCache(fscache.ConstCapacity(2<<20), nil, nil, name)
	defer second.Close(ctx)

	for index, cache := range []*MemCache{first, second} {
		vector := &IOVector{
			FilePath: "shared:/object",
			Entries: []IOEntry{{
				Offset:     int64(index) << 20,
				Size:       700 << 10,
				CachedData: NewBytes(make([]byte, 700<<10)),
			}},
		}
		require.NoError(t, cache.Update(ctx, vector, false))
		vector.Release()
	}

	first.refreshAllocatorMetrics(true)
	physical, _ := metric.GetFsCacheBytesGauge(name, "mem")
	allocator := metric.GetFsCacheAllocatorStatsGauges(name, "mem")
	expected := float64(first.cache.Used() + second.cache.Used())
	require.Eventually(t, func() bool {
		return testutil.ToFloat64(physical) == expected
	}, time.Second, 10*time.Millisecond)
	first.refreshAllocatorMetrics(true)
	require.Equal(t, float64(2), testutil.ToFloat64(allocator.Arenas))
	require.GreaterOrEqual(t, testutil.ToFloat64(allocator.Allocated), expected)
}

func TestMemCacheAllocatorMetricsSeparateServiceScopes(t *testing.T) {
	ctx := context.Background()
	name := t.Name()
	firstCN := newMemCacheWithMetricScope(fscache.ConstCapacity(2<<20), nil, nil, name, "CN/cn-1")
	defer firstCN.Close(ctx)
	secondCN := newMemCacheWithMetricScope(fscache.ConstCapacity(4<<20), nil, nil, name, "CN/cn-2")
	defer secondCN.Close(ctx)

	for index, cache := range []*MemCache{firstCN, secondCN} {
		vector := &IOVector{
			FilePath: "shared:/object",
			Entries: []IOEntry{{
				Offset:     int64(index) << 20,
				Size:       700 << 10,
				CachedData: NewBytes(make([]byte, 700<<10)),
			}},
		}
		require.NoError(t, cache.Update(ctx, vector, false))
		vector.Release()
		cache.refreshAllocatorMetrics(true)
	}

	firstInuse, firstCap := metric.GetFsCacheBytesGaugeWithScope("CN/cn-1", name, "mem")
	secondInuse, secondCap := metric.GetFsCacheBytesGaugeWithScope("CN/cn-2", name, "mem")
	firstAllocator := metric.GetFsCacheAllocatorStatsGaugesWithScope("CN/cn-1", name, "mem")
	secondAllocator := metric.GetFsCacheAllocatorStatsGaugesWithScope("CN/cn-2", name, "mem")
	require.Equal(t, float64(firstCN.cache.Used()), testutil.ToFloat64(firstInuse))
	require.Equal(t, float64(secondCN.cache.Used()), testutil.ToFloat64(secondInuse))
	require.Equal(t, float64(2<<20), testutil.ToFloat64(firstCap))
	require.Equal(t, float64(4<<20), testutil.ToFloat64(secondCap))
	require.Equal(t, float64(1), testutil.ToFloat64(firstAllocator.Arenas))
	require.Equal(t, float64(1), testutil.ToFloat64(secondAllocator.Arenas))
	require.GreaterOrEqual(t, testutil.ToFloat64(firstAllocator.Allocated), float64(firstCN.cache.Used()))
	require.GreaterOrEqual(t, testutil.ToFloat64(secondAllocator.Allocated), float64(secondCN.cache.Used()))
}

func TestMemCacheSeparatesPhysicalAndLogicalBytesMetrics(t *testing.T) {
	ctx := context.Background()
	name := t.Name()
	cache := NewMemCache(fscache.ConstCapacity(1024), nil, nil, name)
	defer cache.Close(ctx)

	physical, _ := metric.GetFsCacheBytesGauge(name, "mem")
	logical := metric.GetFsCacheLogicalBytesGauge(name, "mem")
	backingOverhead := metric.GetFsCacheBackingOverheadBytesGauge(name, "mem")
	data := NewBytes(make([]byte, 3, 8))
	key := fscache.CacheKey{Path: "foo", Sz: 3}
	requireDataCacheSet(t, cache.cache, ctx, key, data)
	data.Release()

	require.Equal(t, int64(8), cache.cache.Used())
	require.Equal(t, float64(8), testutil.ToFloat64(physical))
	require.Equal(t, float64(3), testutil.ToFloat64(logical))
	require.Equal(t, float64(5), testutil.ToFloat64(backingOverhead))

	cache.EvictToTarget(ctx, 0)
	require.Equal(t, float64(0), testutil.ToFloat64(physical))
	require.Equal(t, float64(0), testutil.ToFloat64(logical))
	require.Equal(t, float64(0), testutil.ToFloat64(backingOverhead))
}

// TestHighConcurrency this test is to mainly test concurrency issue in objectCache
// and dataOverlap-checker.
func TestHighConcurrency(t *testing.T) {
	ctx := context.Background()
	m := NewMemCache(fscache.ConstCapacity(2), nil, nil, "")
	defer m.Close(ctx)

	n := 10

	var vecArr []*IOVector
	for i := 0; i < n; i++ {
		vecArr = append(vecArr,
			&IOVector{
				FilePath: fmt.Sprintf("key%d", i),
				Entries: []IOEntry{
					{
						Size: 4,
						Data: []byte(fmt.Sprintf("val%d", i)),
					},
				},
			},
		)
	}

	// n go-routines are spun.
	wg := sync.WaitGroup{}
	wg.Add(n)

	for i := 0; i < n; i++ {
		// each go-routine tries to insert vecArr[i] for 10 times
		// these updates should invoke postSet and postEvict inside objectCache.
		// Since postSet and postEvict are guarded by objectCache mutex, this test
		// should not throw concurrency related panics.
		go func(idx int) {
			for j := 0; j < 10; j++ {
				_ = m.Update(ctx, vecArr[idx], false)
			}
			wg.Done()
		}(i)
	}
	wg.Wait()
}

type blockingReleaseData struct {
	bytes   []byte
	started chan struct{}
	unblock chan struct{}
}

var _ fscache.Data = (*blockingReleaseData)(nil)

func (d *blockingReleaseData) Bytes() []byte {
	return d.bytes
}

func (d *blockingReleaseData) Size() int64 {
	return int64(len(d.bytes))
}

func (d *blockingReleaseData) Capacity() int64 {
	return int64(cap(d.bytes))
}

func (d *blockingReleaseData) Slice(length int) fscache.Data {
	return &blockingReleaseData{
		bytes:   d.bytes[:length],
		started: d.started,
		unblock: d.unblock,
	}
}

func (d *blockingReleaseData) Retain() {}

func (d *blockingReleaseData) Release() {
	select {
	case <-d.started:
	default:
		close(d.started)
	}
	<-d.unblock
}

type staticTestData []byte

var _ fscache.Data = staticTestData{}

func (d staticTestData) Bytes() []byte {
	return d
}

func (d staticTestData) Size() int64 {
	return int64(len(d))
}

func (d staticTestData) Capacity() int64 {
	return int64(cap(d))
}

func (d staticTestData) Slice(length int) fscache.Data {
	return d[:length]
}

func (d staticTestData) Retain() {}

func (d staticTestData) Release() {}

type blockingRetainData struct {
	bytes               []byte
	retainStarted       chan struct{}
	unblockRetain       chan struct{}
	releaseCalled       chan struct{}
	retainDone          atomic.Bool
	releaseBeforeRetain atomic.Bool
}

var _ fscache.Data = (*blockingRetainData)(nil)

func (d *blockingRetainData) Bytes() []byte {
	return d.bytes
}

func (d *blockingRetainData) Size() int64 {
	return int64(len(d.bytes))
}

func (d *blockingRetainData) Capacity() int64 {
	return int64(cap(d.bytes))
}

func (d *blockingRetainData) Slice(length int) fscache.Data {
	return &blockingRetainData{
		bytes:         d.bytes[:length],
		retainStarted: d.retainStarted,
		unblockRetain: d.unblockRetain,
		releaseCalled: d.releaseCalled,
	}
}

func (d *blockingRetainData) Retain() {
	select {
	case <-d.retainStarted:
	default:
		close(d.retainStarted)
	}
	<-d.unblockRetain
	d.retainDone.Store(true)
}

func (d *blockingRetainData) Release() {
	if !d.retainDone.Load() {
		d.releaseBeforeRetain.Store(true)
	}
	select {
	case <-d.releaseCalled:
	default:
		close(d.releaseCalled)
	}
}

func TestMemCacheRetainsBeforeSetVisible(t *testing.T) {
	ctx := context.Background()
	cache := NewMemCache(fscache.ConstCapacity(1), nil, nil, "")
	defer cache.Close(ctx)

	data := &blockingRetainData{
		bytes:         []byte("a"),
		retainStarted: make(chan struct{}),
		unblockRetain: make(chan struct{}),
		releaseCalled: make(chan struct{}),
	}
	key := fscache.CacheKey{Path: "foo", Offset: 0, Sz: 1}
	setDone := make(chan error, 1)
	go func() {
		_, err := cache.cache.Set(ctx, key, data)
		setDone <- err
	}()

	<-data.retainStarted
	cache.DeletePaths(ctx, []string{"foo"})
	select {
	case <-data.releaseCalled:
		t.Fatal("cache value was released before cache ownership was retained")
	default:
	}
	close(data.unblockRetain)
	assert.NoError(t, <-setDone)
	assert.False(t, data.releaseBeforeRetain.Load())
}

func TestMemCacheCanonicalizesDeletePaths(t *testing.T) {
	ctx := context.Background()
	for _, filePath := range []string{"shared:/foo", "/foo"} {
		t.Run(filePath, func(t *testing.T) {
			capacity := int64(DefaultCacheDataAllocator().BackingSize(3))
			cache := NewMemCache(fscache.ConstCapacity(capacity), nil, nil, "")
			defer cache.Close(ctx)

			vector := &IOVector{
				FilePath: filePath,
				Entries: []IOEntry{{
					Size:       3,
					CachedData: DefaultCacheDataAllocator().CopyToCacheData(ctx, []byte("foo")),
				}},
			}
			defer vector.Release()
			require.NoError(t, cache.Update(ctx, vector, false))

			require.NoError(t, cache.DeletePaths(ctx, []string{"foo"}))
			readVector := &IOVector{
				FilePath: "foo",
				Entries:  []IOEntry{{Size: 3}},
			}
			defer readVector.Release()
			require.NoError(t, cache.Read(ctx, readVector))
			require.False(t, readVector.Entries[0].done)
		})
	}
}

func TestMemCacheDeletePathsRejectsInvalidListAtomically(t *testing.T) {
	ctx := context.Background()
	capacity := int64(DefaultCacheDataAllocator().BackingSize(3))
	cache := NewMemCache(fscache.ConstCapacity(capacity), nil, nil, "")
	defer cache.Close(ctx)

	vector := &IOVector{
		FilePath: "shared:/foo",
		Entries: []IOEntry{{
			Size:       3,
			CachedData: DefaultCacheDataAllocator().CopyToCacheData(ctx, []byte("foo")),
		}},
	}
	defer vector.Release()
	require.NoError(t, cache.Update(ctx, vector, false))

	err := cache.DeletePaths(ctx, []string{"foo", "foo#bar"})
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidPath), "unexpected error: %v", err)

	readVector := &IOVector{
		FilePath: "foo",
		Entries:  []IOEntry{{Size: 3}},
	}
	defer readVector.Release()
	require.NoError(t, cache.Read(ctx, readVector))
	require.True(t, readVector.Entries[0].done)
	require.Equal(t, []byte("foo"), readVector.Entries[0].CachedData.Bytes())
}

// A key reinserted while the eviction of its previous value is still releasing it ends with
// its insertion notified last: an eviction is never notified after the reinsert.
func TestMemCacheSkipsStalePostEvictAfterReinsert(t *testing.T) {
	ctx := context.Background()
	releaseStarted := make(chan struct{})
	releaseUnblock := make(chan struct{})

	var mu sync.Mutex
	events := make(map[fscache.CacheKey][]string)
	record := func(event string) CacheCallbackFunc {
		return func(key fscache.CacheKey, _ fscache.Data) {
			mu.Lock()
			events[key] = append(events[key], event)
			mu.Unlock()
		}
	}
	cache := NewMemCache(
		fscache.ConstCapacity(1),
		&CacheCallbacks{
			PostSet:   []CacheCallbackFunc{record("set")},
			PostEvict: []CacheCallbackFunc{record("evict")},
		},
		nil,
		"",
	)
	defer cache.Close(ctx)

	key1 := fscache.CacheKey{Path: "foo", Offset: 0, Sz: 1}
	key2 := fscache.CacheKey{Path: "bar", Offset: 0, Sz: 1}
	requireDataCacheSet(t, cache.cache, ctx, key1, &blockingReleaseData{
		bytes:   []byte("a"),
		started: releaseStarted,
		unblock: releaseUnblock,
	})

	// key2, looked up more often than key1, takes key1's place.
	for range 3 {
		if d, ok := cache.cache.Get(ctx, key2); ok {
			d.Release()
		}
	}
	setDone := make(chan error, 1)
	go func() {
		_, err := cache.cache.Set(ctx, key2, staticTestData([]byte("b")))
		setDone <- err
	}()

	<-releaseStarted
	requireDataCacheSet(t, cache.cache, ctx, key1, staticTestData([]byte("c")))
	close(releaseUnblock)
	assert.NoError(t, <-setDone)

	mu.Lock()
	defer mu.Unlock()
	for _, key := range []fscache.CacheKey{key1, key2} {
		_, cached := cache.cache.(*s3fifo.DataCache).CurrentSeq(key)
		want := "evict"
		if cached {
			want = "set"
		}
		require.NotEmpty(t, events[key])
		assert.Equal(t, want, events[key][len(events[key])-1], "%v", events[key])
	}
}

// A removal notified after its key was set again is stale and not passed on: the key's
// notification lock is held while the removal and the reinsert both happen, so the removal is
// delivered after the reinsert is cached.
func TestMemCacheSuppressesStaleEvictNotice(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	events := make(map[fscache.CacheKey][]string)
	record := func(event string) CacheCallbackFunc {
		return func(key fscache.CacheKey, _ fscache.Data) {
			mu.Lock()
			events[key] = append(events[key], event)
			mu.Unlock()
		}
	}
	cache := NewMemCache(
		fscache.ConstCapacity(1<<20),
		&CacheCallbacks{
			PostSet:   []CacheCallbackFunc{record("set")},
			PostEvict: []CacheCallbackFunc{record("evict")},
		},
		nil,
		"",
	)
	defer cache.Close(ctx)

	key := fscache.CacheKey{Path: "foo", Offset: 0, Sz: 1}
	requireDataCacheSet(t, cache.cache, ctx, key, staticTestData([]byte("a")))
	cached := func() bool {
		_, ok := cache.cache.(*s3fifo.DataCache).CurrentSeq(key)
		return ok
	}

	lock := cache.callbacksLock(key)
	lock.Lock()
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		cache.cache.DeletePaths(ctx, []string{key.Path})
	}()
	require.Eventually(t, func() bool { return !cached() }, 5*time.Second, time.Millisecond, "key removed")
	go func() {
		defer wg.Done()
		_, _ = cache.cache.Set(ctx, key, staticTestData([]byte("c")))
	}()
	require.Eventually(t, cached, 5*time.Second, time.Millisecond, "key set again")
	lock.Unlock()
	wg.Wait()

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []string{"set", "set"}, events[key], "the stale removal is not passed on")
}

func TestMemCacheSerializesSameKeyCallbacks(t *testing.T) {
	ctx := context.Background()
	evictStarted := make(chan struct{})
	evictUnblock := make(chan struct{})
	events := make(chan string, 4)
	var evictOnce sync.Once
	cache := NewMemCache(
		fscache.ConstCapacity(1),
		&CacheCallbacks{
			PostSet: []CacheCallbackFunc{
				func(key fscache.CacheKey, _ fscache.Data) {
					if key.Path == "foo" {
						events <- "set"
					}
				},
			},
			PostEvict: []CacheCallbackFunc{
				func(key fscache.CacheKey, _ fscache.Data) {
					if key.Path != "foo" {
						return
					}
					triggered := false
					evictOnce.Do(func() {
						triggered = true
						close(evictStarted)
						<-evictUnblock
						events <- "evict"
					})
					if !triggered {
						return
					}
				},
			},
		},
		nil,
		"",
	)
	defer cache.Close(ctx)

	key1 := fscache.CacheKey{Path: "foo", Offset: 0, Sz: 1}
	key2 := fscache.CacheKey{Path: "bar", Offset: 0, Sz: 1}
	requireDataCacheSet(t, cache.cache, ctx, key1, staticTestData([]byte("a")))
	assert.Equal(t, "set", <-events)

	// key2, looked up more often than key1, takes key1's place.
	for range 3 {
		if d, ok := cache.cache.Get(ctx, key2); ok {
			d.Release()
		}
	}
	firstSetDone := make(chan error, 1)
	go func() {
		_, err := cache.cache.Set(ctx, key2, staticTestData([]byte("b")))
		firstSetDone <- err
	}()

	<-evictStarted
	secondSetDone := make(chan error, 1)
	go func() {
		_, err := cache.cache.Set(ctx, key1, staticTestData([]byte("c")))
		secondSetDone <- err
	}()

	select {
	case err := <-secondSetDone:
		assert.NoError(t, err)
		t.Fatal("same-key post-set callback was not serialized behind post-evict")
	default:
	}

	close(evictUnblock)
	assert.NoError(t, <-firstSetDone)
	assert.NoError(t, <-secondSetDone)
	assert.Equal(t, "evict", <-events)
	assert.Equal(t, "set", <-events)
}

func BenchmarkMemoryCacheUpdate(b *testing.B) {
	ctx := context.Background()

	cache := NewMemCache(
		fscache.ConstCapacity(1024),
		nil,
		nil,
		"",
	)
	defer cache.Flush(ctx)

	b.ResetTimer()

	b.RunParallel(func(pb *testing.PB) {
		for i := 0; pb.Next(); i++ {
			vec := &IOVector{
				FilePath: fmt.Sprintf("%d", i),
				Entries: []IOEntry{
					{
						Data:       []byte("a"),
						Size:       1,
						CachedData: DefaultCacheDataAllocator().AllocateCacheData(ctx, 1),
					},
				},
			}
			if err := cache.Update(ctx, vec, false); err != nil {
				b.Fatal(err)
			}
			vec.Release()
		}
	})

}

func BenchmarkMemoryCacheRead(b *testing.B) {
	ctx := context.Background()

	cache := NewMemCache(
		fscache.ConstCapacity(1024),
		nil,
		nil,
		"",
	)
	defer cache.Flush(ctx)

	vec := &IOVector{
		FilePath: "foo",
		Entries: []IOEntry{
			{
				Data:       []byte("a"),
				Size:       1,
				CachedData: DefaultCacheDataAllocator().AllocateCacheData(ctx, 1),
			},
		},
	}
	if err := cache.Update(ctx, vec, false); err != nil {
		b.Fatal(err)
	}
	vec.Release()

	b.ResetTimer()

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			vec := &IOVector{
				FilePath: "foo",
				Entries: []IOEntry{
					{
						Size:        1,
						ToCacheData: CacheOriginalData,
					},
				},
			}
			if err := cache.Read(ctx, vec); err != nil {
				b.Fatal(err)
			}
			vec.Release()
		}
	})

}

func BenchmarkMemCacheSetSequential(b *testing.B) {
	benchmarkMemCacheSet(b, false)
}

func BenchmarkMemCacheSetParallel(b *testing.B) {
	benchmarkMemCacheSet(b, true)
}

func benchmarkMemCacheSet(b *testing.B, parallel bool) {
	ctx := context.Background()
	cache := NewMemCache(fscache.ConstCapacity(1024), nil, nil, "")
	b.Cleanup(func() { cache.Close(ctx) })

	keys := make([]fscache.CacheKey, 2048)
	for i := range keys {
		keys[i] = fscache.CacheKey{Path: fmt.Sprintf("benchmark-%d", i), Sz: 1, Offset: int64(i)}
	}
	data := staticTestData([]byte("a"))

	b.ReportAllocs()
	b.ResetTimer()
	if !parallel {
		for i := 0; i < b.N; i++ {
			if _, err := cache.cache.Set(ctx, keys[i%len(keys)], data); err != nil {
				b.Fatal(err)
			}
		}
		return
	}

	var next atomic.Uint64
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			i := next.Add(1) - 1
			if _, err := cache.cache.Set(ctx, keys[i%uint64(len(keys))], data); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func TestMemoryCacheGlobalSizeHint(t *testing.T) {
	ctx := context.Background()

	cache := NewMemCache(
		fscache.ConstCapacity(1<<20),
		nil,
		nil,
		"test",
	)
	defer cache.Close(ctx)

	ch := make(chan int64, 1)
	cache.Evict(ctx, ch)
	n := <-ch
	if n > 1<<20 {
		t.Fatalf("got %v", n)
	}

	// shrink
	GlobalMemoryCacheSizeHint.Store(1 << 10)
	defer GlobalMemoryCacheSizeHint.Store(0)
	cache.Evict(ctx, ch)
	n = <-ch
	if n > 1<<10 {
		t.Fatalf("got %v", n)
	}

	// shrink
	GlobalMemoryCacheSizeHint.Store(1 << 9)
	defer GlobalMemoryCacheSizeHint.Store(0)
	ret := EvictMemoryCaches(ctx)
	if ret["test"] > 1<<9 {
		t.Fatalf("got %v", ret)
	}

}

func TestMemoryCacheEvictToCapacityPercent(t *testing.T) {
	ctx := context.Background()
	cache := NewMemCache(
		fscache.ConstCapacity(10),
		nil,
		nil,
		"test-target-evict",
	)
	defer cache.Close(ctx)

	for i := 0; i < 10; i++ {
		key := fscache.CacheKey{Path: fmt.Sprintf("key-%d", i), Offset: int64(i), Sz: 1}
		requireDataCacheSet(t, cache.cache, ctx, key, staticTestData([]byte{byte(i)}))
	}
	assert.Equal(t, int64(10), cache.cache.Used())

	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	assert.NotContains(t, EvictMemoryCachesToCapacityPercent(cancelled, 50), "test-target-evict")
	assert.Equal(t, int64(10), cache.cache.Used())

	ret := EvictMemoryCachesToCapacityPercent(ctx, 50)
	assert.Equal(t, int64(5), ret["test-target-evict"])
	assert.LessOrEqual(t, cache.cache.Used(), int64(5))
}

func TestMemoryCachePressureStopsBeforeBatch(t *testing.T) {
	for _, cancelAt := range []struct {
		name string
		read int
		idle bool
	}{
		{name: "target snapshot", read: 1, idle: true},
		{name: "under evictor lock", read: 2},
		{name: "under evictor lock after releasing idle buffers", read: 2, idle: true},
	} {
		t.Run(cancelAt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			reads := 0
			armed := false
			evictions := 0
			cache := NewMemCache(func() int64 {
				if !armed {
					return 1 << 20
				}
				reads++
				if reads == cancelAt.read {
					cancel()
				}
				return 80
			}, &CacheCallbacks{
				PostEvict: []CacheCallbackFunc{func(fscache.CacheKey, fscache.Data) { evictions++ }},
			}, nil, "cancel-during-capacity-read")
			defer cache.Close(t.Context())
			tracking := &reclaimTrackingAllocator{MemoryCacheAllocator: cache.arenaAllocator}
			cache.arenaAllocator = tracking
			for i := range 8 {
				key := fscache.CacheKey{Path: fmt.Sprint(i), Sz: 10}
				requireDataCacheSet(t, cache.cache, ctx, key, staticTestData(make([]byte, 10)))
			}
			if cancelAt.idle {
				cache.AllocateCacheData(ctx, 4096).Release()
			}
			idleBytes := cache.reservedBytes.Load()
			armed = true
			EvictMemoryCachesToCapacityPercent(ctx, 50)
			require.ErrorIs(t, ctx.Err(), context.Canceled)
			require.Equal(t, int64(80), cachedBytes(cache))
			require.Zero(t, evictions)
			if cancelAt.read == 2 && cancelAt.idle {
				require.EqualValues(t, 1, tracking.reclaims.Load(), "idle page release was already admitted")
			} else {
				require.Zero(t, tracking.reclaims.Load())
			}
			if cancelAt.read == 1 {
				require.Equal(t, idleBytes, cache.reservedBytes.Load())
			} else {
				require.Zero(t, cache.reservedBytes.Load(), "already admitted idle cleanup commits")
			}
		})
	}
}

type controlledPressureDeadline struct {
	context.Context
	deadline time.Time
}

func (c *controlledPressureDeadline) Deadline() (time.Time, bool) { return c.deadline, true }

func TestMemoryCachePressureReclaimsAdmittedBatchAfterDeadline(t *testing.T) {
	ctx := &controlledPressureDeadline{Context: t.Context(), deadline: time.Now().Add(time.Hour)}
	callbacks := 0
	cache := NewMemCache(fscache.ConstCapacity(1<<20), &CacheCallbacks{
		PostEvict: []CacheCallbackFunc{func(_ fscache.CacheKey, data fscache.Data) {
			require.Equal(t, "cached value", string(data.Bytes()))
			callbacks++
			ctx.deadline = time.Now().Add(-time.Second)
		}},
	}, nil, "pressure-reclaim-after-deadline")
	defer cache.Close(t.Context())
	tracking := &reclaimTrackingAllocator{MemoryCacheAllocator: cache.arenaAllocator}
	cache.arenaAllocator = tracking
	const batchSize = 64
	const value = "cached value"
	for i := range batchSize + 1 {
		func() {
			data := cache.CopyToCacheData(t.Context(), []byte(value))
			defer data.Release()
			requireDataCacheSet(t, cache.cache, t.Context(), fscache.CacheKey{Path: fmt.Sprint(i), Sz: int64(len(value))}, data)
		}()
	}
	require.EqualValues(t, cache.BackingSize(len(value)), cache.EvictToCapacityPercent(ctx, 0))
	require.NoError(t, ctx.Err(), "elapsed deadline can precede the timeout notification")
	require.Equal(t, batchSize, callbacks)
	require.EqualValues(t, 1, tracking.reclaims.Load(), "the walk purges after completing the batch")
}

func TestMemoryCacheCloseDuringPressureEviction(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	started := make(chan struct{})
	release := make(chan struct{})
	callbackResult := make(chan string, 1)
	unblock := sync.OnceFunc(func() { close(release) })
	const name = "close-during-pressure-eviction"
	cache := NewMemCache(fscache.ConstCapacity(1<<20), &CacheCallbacks{
		PostEvict: []CacheCallbackFunc{func(_ fscache.CacheKey, data fscache.Data) {
			close(started)
			<-release
			callbackResult <- string(data.Bytes())
		}},
	}, nil, name)
	tracking := &reclaimTrackingAllocator{MemoryCacheAllocator: cache.arenaAllocator}
	cache.arenaAllocator = tracking
	defer cache.Close(ctx)
	defer unblock()
	func() {
		data := cache.CopyToCacheData(ctx, []byte("retained during callback"))
		defer data.Release()
		requireDataCacheSet(t, cache.cache, ctx, fscache.CacheKey{Path: "one", Sz: int64(len(data.Bytes()))}, data)
	}()

	walkCtx, stop := context.WithCancel(ctx)
	defer stop()
	evicted := make(chan struct{})
	go func() {
		EvictMemoryCachesToCapacityPercent(walkCtx, 0)
		close(evicted)
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	stop()
	closed := make(chan struct{})
	go func() {
		cache.Close(ctx)
		close(closed)
	}()
	select {
	case <-closed:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	require.NotContains(t, EvictMemoryCachesToCapacityPercent(ctx, 0), name)
	unblock()
	select {
	case <-evicted:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	require.Equal(t, "retained during callback", <-callbackResult)
	require.Equal(t, int64(1), tracking.reclaims.Load(), "only Close reclaims the retired arena")
}

func TestMemoryCacheExplicitEvictionReclaimsAllocator(t *testing.T) {
	ctx := context.Background()
	cache := NewMemCache(fscache.ConstCapacity(10), nil, nil, "")
	defer cache.Close(ctx)

	tracking := &reclaimTrackingAllocator{MemoryCacheAllocator: cache.arenaAllocator}
	cache.arenaAllocator = tracking

	cache.EvictToCapacityPercent(ctx, 50)
	assert.Equal(t, int64(1), tracking.reclaims.Load())

	cache.Flush(ctx)
	assert.Equal(t, int64(2), tracking.reclaims.Load())
}

func TestMemoryCacheReservationReleaseDoesNotAllocate(t *testing.T) {
	cache := NewMemCache(fscache.ConstCapacity(1), nil, nil, "")
	defer cache.Close(context.Background())

	allocations := testing.AllocsPerRun(1000, func() {
		cache.reservedBytes.Store(1)
		cache.releaseReservedBytes(1)
	})
	assert.Zero(t, allocations)
}

func TestMemoryCachePressureAdmissionSkipsWritesAboveTarget(t *testing.T) {
	ctx := context.Background()
	clearMemoryCachePressureTargetForTest()
	defer clearMemoryCachePressureTargetForTest()

	unit := int64(DefaultCacheDataAllocator().BackingSize(1))
	cache := NewMemCache(
		fscache.ConstCapacity(10*unit),
		nil,
		nil,
		"",
	)
	defer cache.Close(ctx)
	assert.Equal(t, unit, int64(cache.BackingSize(1)))

	SetMemoryCachePressureTargetPercent(50, time.Now().Add(time.Minute))

	for i := 0; i < 5; i++ {
		vec := &IOVector{
			FilePath: "foo",
			Entries: []IOEntry{{
				Offset:     int64(i),
				Size:       1,
				CachedData: staticTestData([]byte{byte(i)}),
			}},
		}
		assert.NoError(t, cache.Update(ctx, vec, false))
		vec.Release()
	}
	assert.Equal(t, 5*unit, cache.cache.Used())

	vec := &IOVector{
		FilePath: "foo",
		Entries: []IOEntry{{
			Offset:     5,
			Size:       1,
			CachedData: staticTestData([]byte{5}),
		}},
	}
	defer vec.Release()
	assert.NoError(t, cache.Update(ctx, vec, false))
	assert.Equal(t, 5*unit, cachedBytes(cache), "the copy made for the rejected entry is idle, not cached")

	_, ok := cache.cache.Get(ctx, fscache.CacheKey{Path: "foo", Offset: 5, Sz: 1})
	assert.False(t, ok)
}

func TestClearMemoryCachePressureTarget(t *testing.T) {
	clearMemoryCachePressureTargetForTest()
	defer clearMemoryCachePressureTargetForTest()

	SetMemoryCachePressureTargetPercent(50, time.Now().Add(time.Minute))
	target, ok := memoryCachePressureTarget(10)
	assert.True(t, ok)
	assert.Equal(t, int64(5), target)

	ClearMemoryCachePressureTarget()
	_, ok = memoryCachePressureTarget(10)
	assert.False(t, ok)
}

func TestMemoryCachePressureTargetOwnerIsolation(t *testing.T) {
	clearMemoryCachePressureTargetForTest()
	defer clearMemoryCachePressureTargetForTest()

	SetMemoryCachePressureTargetPercentByOwner("cn-rss", 50, time.Now().Add(time.Minute))
	SetMemoryCachePressureTargetPercentByOwner("workspace-rss", 80, time.Now().Add(time.Minute))

	target, ok := memoryCachePressureTarget(100)
	assert.True(t, ok)
	assert.Equal(t, int64(50), target)

	ClearMemoryCachePressureTargetByOwner("workspace-rss")
	target, ok = memoryCachePressureTarget(100)
	assert.True(t, ok)
	assert.Equal(t, int64(50), target)

	ClearMemoryCachePressureTargetByOwner("cn-rss")
	_, ok = memoryCachePressureTarget(100)
	assert.False(t, ok)
}

// Under a pressure target, a new entry is admitted only if it was looked up at least twice
// recently; it then takes the place of a less frequently looked-up resident.
func TestMemoryCachePressureAdmissionAdmitsFrequentEntry(t *testing.T) {
	ctx := context.Background()
	clearMemoryCachePressureTargetForTest()
	defer clearMemoryCachePressureTargetForTest()

	unit := int64(DefaultCacheDataAllocator().BackingSize(1))
	cache := NewMemCache(
		fscache.ConstCapacity(4*unit),
		nil,
		nil,
		"",
	)
	defer cache.Close(ctx)
	assert.Equal(t, unit, int64(cache.BackingSize(1)))

	for i := 0; i < 3; i++ {
		vec := &IOVector{
			FilePath: "foo",
			Entries: []IOEntry{{
				Offset:     int64(i),
				Size:       1,
				CachedData: staticTestData([]byte{byte(i)}),
			}},
		}
		assert.NoError(t, cache.Update(ctx, vec, false))
		vec.Release()
	}

	assert.Equal(t, 2*unit, cache.cache.EvictToTargetWithWait(ctx, 2*unit))
	assert.Equal(t, 2*unit, cache.cache.Used())
	key0 := fscache.CacheKey{Path: "foo", Offset: 0, Sz: 1}
	key1 := fscache.CacheKey{Path: "foo", Offset: 1, Sz: 1}
	key2 := fscache.CacheKey{Path: "foo", Offset: 2, Sz: 1}
	key3 := fscache.CacheKey{Path: "foo", Offset: 3, Sz: 1}
	hasCacheData := func(key fscache.CacheKey) bool {
		data, ok := cache.cache.Get(ctx, key)
		if ok {
			data.Release()
		}
		return ok
	}
	assert.False(t, hasCacheData(key0))
	assert.True(t, hasCacheData(key1))
	assert.True(t, hasCacheData(key2))

	SetMemoryCachePressureTargetPercent(50, time.Now().Add(time.Minute))

	coldVec := &IOVector{
		FilePath: "foo",
		Entries: []IOEntry{{
			Offset:     3,
			Size:       1,
			CachedData: staticTestData([]byte{3}),
		}},
	}
	assert.NoError(t, cache.Update(ctx, coldVec, false))
	coldVec.Release()
	assert.Equal(t, 2*unit, cachedBytes(cache), "the copy made for the rejected entry is idle, not cached")
	assert.False(t, hasCacheData(key3))
	assert.False(t, hasCacheData(key0), "key0's second lookup")

	ghostVec := &IOVector{
		FilePath: "foo",
		Entries: []IOEntry{{
			Offset:     0,
			Size:       1,
			CachedData: staticTestData([]byte{0}),
		}},
	}
	assert.NoError(t, cache.Update(ctx, ghostVec, false))
	ghostVec.Release()
	assert.Equal(t, 2*unit, cache.cache.Used())
	assert.True(t, hasCacheData(key0))
	assert.False(t, hasCacheData(key1))
}

func TestMemoryCachePressureAdmissionExpires(t *testing.T) {
	ctx := context.Background()
	clearMemoryCachePressureTargetForTest()
	defer clearMemoryCachePressureTargetForTest()

	unit := int64(DefaultCacheDataAllocator().BackingSize(1))
	cache := NewMemCache(
		fscache.ConstCapacity(10*unit),
		nil,
		nil,
		"",
	)
	defer cache.Close(ctx)
	assert.Equal(t, unit, int64(cache.BackingSize(1)))

	SetMemoryCachePressureTargetPercent(50, time.Now().Add(-time.Second))

	vec := &IOVector{
		FilePath: "foo",
		Entries: []IOEntry{{
			Offset:     0,
			Size:       1,
			CachedData: staticTestData([]byte{1}),
		}},
	}
	assert.NoError(t, cache.Update(ctx, vec, false))
	vec.Release()
	assert.Equal(t, unit, cache.cache.Used())
}

// A stream entry of a range the memory cache holds still gets its stream.
func TestMemCacheHitGivesStreamEntriesTheirStream(t *testing.T) {
	ctx := context.Background()
	mem := toml.ByteSize(64 << 20)
	fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: "s3", Endpoint: "disk", Bucket: t.TempDir()},
		CacheConfig{MemoryCapacity: &mem}, nil, false, false)
	require.NoError(t, err)
	defer fs.Close(ctx)
	require.NoError(t, fs.Write(ctx, IOVector{FilePath: "obj", Entries: []IOEntry{{Size: 8, Data: []byte("ABCDEFGH")}}}))
	warm := &IOVector{FilePath: "obj", Entries: []IOEntry{{Size: 4, ToCacheData: CacheOriginalData}}}
	require.NoError(t, fs.Read(ctx, warm))
	warm.Release()
	require.Eventually(t, func() bool {
		cached := &IOVector{FilePath: "obj", Entries: []IOEntry{{Size: 4}}}
		defer cached.Release()
		return fs.memCache.Read(ctx, cached) == nil && cached.Entries[0].done
	}, 5*time.Second, 10*time.Millisecond, "the range is in the memory cache")

	var r io.ReadCloser
	var w bytes.Buffer
	v := &IOVector{FilePath: "obj", Entries: []IOEntry{{Size: 4, ReadCloserForRead: &r}, {Size: 4, WriterForRead: &w}}}
	require.NoError(t, fs.Read(ctx, v))
	require.NotNil(t, r)
	got, err := io.ReadAll(r)
	require.NoError(t, err)
	require.NoError(t, r.Close())
	require.Equal(t, "ABCD", string(got))
	require.Equal(t, "ABCD", w.String())
	v.Release()
}

// cachedBytes is the part of a MemCache's Used held by cached entries: Used also counts the
// reservations of allocated data not yet cached, idle buffers kept for reuse included.
func cachedBytes(m *MemCache) int64 {
	return m.cache.Used() - m.reservedBytes.Load()
}

func TestClearMemoryCachesEmptiesEveryCache(t *testing.T) {
	ctx := context.Background()
	names := []string{"test-clear-a", "test-clear-b"}
	caches := make([]*MemCache, len(names))
	for i, name := range names {
		caches[i] = NewMemCache(fscache.ConstCapacity(10), nil, nil, name)
		defer caches[i].Close(ctx)
		for j := 0; j < 4+i; j++ {
			key := fscache.CacheKey{Path: fmt.Sprintf("%s-%d", name, j), Offset: int64(j), Sz: 1}
			requireDataCacheSet(t, caches[i].cache, ctx, key, staticTestData([]byte{byte(j)}))
		}
	}

	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	ret, err := ClearMemoryCaches(cancelled)
	require.ErrorIs(t, err, context.Canceled)
	for i, name := range names {
		assert.NotContains(t, ret, name)
		assert.Equal(t, int64(4+i), caches[i].cache.Used())
	}

	ret, err = ClearMemoryCaches(ctx)
	require.NoError(t, err)
	for i, name := range names {
		assert.Equal(t, int64(4+i), ret[name])
		assert.Zero(t, caches[i].cache.Used())
	}

	// A closed cache has left the registry and is not reported again.
	caches[0].Close(ctx)
	ret, err = ClearMemoryCaches(ctx)
	require.NoError(t, err)
	assert.NotContains(t, ret, names[0])
}
