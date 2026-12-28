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
	"runtime"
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
	key := fscache.CacheKey{Path: "sample", Offset: 0, Sz: 1, Representation: rawCacheFormat}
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

func (g *memCacheSetReturnGate) Set(ctx context.Context, key fscache.CacheKey, data fscache.Data, versions ...fscache.ReadVersion) (bool, error) {
	inserted, err := g.memoryCacheBacking.Set(ctx, key, data, versions...)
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
					ToCacheData: CacheDataConstructor{Format: rawCacheFormat, Decode: func(ctx context.Context, reader io.Reader, data []byte, allocator CacheDataAllocator) (fscache.Data, error) {
						cacheData := allocator.CopyToCacheData(ctx, []byte{42})
						return cacheData, nil
					}},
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
					ToCacheData: CacheDataConstructor{Format: rawCacheFormat, Decode: func(ctx context.Context, reader io.Reader, data []byte, allocator CacheDataAllocator) (fscache.Data, error) {
						cacheData := allocator.CopyToCacheData(ctx, []byte{42})
						return cacheData, nil
					}},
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
		return fscache.CacheKey{Path: "reservation-handoff", Offset: offset, Sz: int64(request), Representation: rawCacheFormat}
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

func TestMemCachePostEvictOnly(t *testing.T) {
	ctx := context.Background()
	var events []string
	cache := NewMemCache(fscache.ConstCapacity(1024), &CacheCallbacks{
		PostEvict: []CacheCallbackFunc{func(_ fscache.CacheKey, value fscache.Data) {
			require.Equal(t, int32(2), value.(*Bytes).refs.Load())
			events = append(events, "evict:"+string(value.Bytes()))
		}},
	}, nil, "")
	defer cache.Close(ctx)
	v := &IOVector{FilePath: "object", Entries: []IOEntry{{
		Size: 1, CachedData: cache.CopyToCacheData(ctx, []byte("x")),
	}}}
	defer v.Release()
	require.NoError(t, cache.Update(ctx, v, false))
	require.Empty(t, events)
	require.NoError(t, cache.DeletePaths(ctx, []string{"object"}))
	require.Equal(t, []string{"evict:x"}, events)
	require.Equal(t, int32(1), v.Entries[0].CachedData.(*Bytes).refs.Load())
}

func TestMemCacheCallbackSelfDelete(t *testing.T) {
	for _, tc := range []struct {
		name          string
		withPostEvict bool
	}{
		{name: "post_set_only"},
		{name: "post_set_and_evict", withPostEvict: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			var events []string
			var data *Bytes
			var cache *MemCache
			callbacks := &CacheCallbacks{
				PostSet: []CacheCallbackFunc{func(k fscache.CacheKey, _ fscache.Data) {
					events = append(events, "set:start")
					require.NoError(t, cache.DeletePaths(ctx, []string{k.Path}))
					wantRefs := int32(1)
					if tc.withPostEvict {
						wantRefs = 2 // the caller and the pending eviction each own a reference
					}
					require.Equal(t, wantRefs, data.refs.Load())
					events = append(events, "set:end")
				}},
			}
			if tc.withPostEvict {
				callbacks.PostEvict = []CacheCallbackFunc{func(_ fscache.CacheKey, value fscache.Data) {
					require.Same(t, data, value)
					require.Equal(t, int32(2), data.refs.Load())
					require.Equal(t, []byte("x"), value.Bytes())
					events = append(events, "evict")
				}}
			}
			cache = NewMemCache(fscache.ConstCapacity(1024), callbacks, nil, "")
			defer cache.Close(ctx)
			cachedData := cache.CopyToCacheData(ctx, []byte("x"))
			data = cachedData.(*Bytes)
			v := &IOVector{FilePath: "object", Entries: []IOEntry{{Size: 1, CachedData: cachedData}}}
			released := false
			defer func() {
				if !released {
					v.Release()
				}
			}()

			require.NoError(t, cache.Update(ctx, v, false))
			wantEvents := []string{"set:start", "set:end"}
			if tc.withPostEvict {
				wantEvents = append(wantEvents, "evict")
			}
			require.Equal(t, wantEvents, events)
			require.Equal(t, int32(1), data.refs.Load(), "only the caller retains the value")
			v.Release()
			released = true
			require.Zero(t, data.refs.Load())
		})
	}
}

func TestMemCacheCallbackPanicReleasesPending(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		panicInPostSet          bool
		panicInPendingPostEvict bool
		goexit                  bool
	}{
		{name: "post_set", panicInPostSet: true},
		{name: "post_set_goexit", panicInPostSet: true, goexit: true},
		{name: "post_evict"},
		{name: "post_set_and_pending_post_evict", panicInPostSet: true, panicInPendingPostEvict: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			var cache *MemCache
			var events []string
			var otherPath string
			shouldPanic := true
			cache = NewMemCache(fscache.ConstCapacity(1024), &CacheCallbacks{
				PostSet: []CacheCallbackFunc{func(k fscache.CacheKey, _ fscache.Data) {
					if k.Path != "object" || !shouldPanic {
						return
					}
					require.NoError(t, cache.DeletePaths(ctx, []string{k.Path, otherPath}))
					if tc.panicInPostSet {
						shouldPanic = tc.panicInPendingPostEvict
						if tc.goexit {
							runtime.Goexit()
						}
						panic("post-set panic")
					}
				}},
				PostEvict: []CacheCallbackFunc{func(k fscache.CacheKey, _ fscache.Data) {
					events = append(events, "evict:"+k.Path)
					if k.Path == "object" && shouldPanic {
						shouldPanic = false
						panic("post-evict panic")
					}
				}},
			}, nil, "")
			defer cache.Close(ctx)
			newVector := func(path, text string) *IOVector {
				return &IOVector{FilePath: path, Entries: []IOEntry{{
					Size: int64(len(text)), CachedData: cache.CopyToCacheData(ctx, []byte(text)),
				}}}
			}
			targetKey := fscache.CacheKey{Path: "object", Sz: 1, Representation: rawCacheFormat}
			for i := 0; ; i++ {
				path := fmt.Sprintf("other-%d", i)
				key := fscache.CacheKey{Path: path, Sz: 1, Representation: rawCacheFormat}
				if cache.callbacksLock(targetKey) == cache.callbacksLock(key) {
					otherPath = path
					break
				}
			}
			other := newVector(otherPath, "o")
			defer other.Release()
			require.NoError(t, cache.Update(ctx, other, false))
			first := newVector("object", "x")
			firstReleased := false
			defer func() {
				if !firstReleased {
					first.Release()
				}
			}()

			if tc.goexit {
				updateDone := make(chan struct{})
				var updateReturned atomic.Bool
				go func() {
					defer close(updateDone)
					_ = cache.Update(ctx, first, false)
					updateReturned.Store(true)
				}()
				select {
				case <-updateDone:
				case <-time.After(5 * time.Second):
					t.Fatal("post-set Goexit cleanup did not finish")
				}
				require.False(t, updateReturned.Load(), "the post-set goroutine must exit through Goexit")
			} else {
				require.Panics(t, func() { _ = cache.Update(ctx, first, false) })
			}
			require.Equal(t, []string{"evict:object", "evict:" + otherPath}, events,
				"every removal accepted before the panic is delivered")
			firstData := first.Entries[0].CachedData.(*Bytes)
			require.Equal(t, int32(1), firstData.refs.Load(), "pending references are released during panic unwinding")
			require.Equal(t, int32(1), other.Entries[0].CachedData.(*Bytes).refs.Load())
			first.Release()
			firstReleased = true
			require.Zero(t, firstData.refs.Load())

			// The same shard remains usable after either panic path.
			second := newVector("object", "y")
			secondReleased := false
			defer func() {
				if !secondReleased {
					second.Release()
				}
			}()
			require.NoError(t, cache.Update(ctx, second, false))
			require.NoError(t, cache.DeletePaths(ctx, []string{"object"}))
			secondData := second.Entries[0].CachedData.(*Bytes)
			require.Equal(t, int32(1), secondData.refs.Load())
			second.Release()
			secondReleased = true
			require.Zero(t, secondData.refs.Load())
		})
	}
}

func TestMemCacheCallbackPanicHandoffFinalRemoval(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var evictions atomic.Int64
	cache := NewMemCache(fscache.ConstCapacity(1024), &CacheCallbacks{
		PostEvict: []CacheCallbackFunc{func(fscache.CacheKey, fscache.Data) {
			evictions.Add(1)
		}},
	}, nil, "")
	key := fscache.CacheKey{Path: "object", Sz: 1, Representation: rawCacheFormat}
	state := cache.callbackState(key)
	dataCache := cache.cache.(*s3fifo.DataCache)
	var workers sync.WaitGroup
	t.Cleanup(func() {
		state.mu.Lock()
		state.notifying = false
		state.cond.Broadcast()
		state.mu.Unlock()
		done := make(chan struct{})
		go func() {
			workers.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("callback handoff workers did not finish during cleanup")
			return
		}
		state.mu.Lock()
		pending := state.pending
		state.pending = nil
		state.mu.Unlock()
		for _, n := range pending {
			n.value.Release()
		}
		cache.Close(ctx)
	})
	v := &IOVector{FilePath: key.Path, Entries: []IOEntry{{
		Size: 1, CachedData: cache.CopyToCacheData(ctx, []byte("x")),
	}}}
	t.Cleanup(v.Release)
	require.NoError(t, cache.Update(ctx, v, false))
	data := v.Entries[0].CachedData.(*Bytes)

	// Freeze the old panic-cleanup gap: drainPending has returned with no
	// active drainer, but the separate deferred idle transition has not run.
	// No later cache event is allowed to rescue the final removal.
	state.mu.Lock()
	state.notifying = true
	state.mu.Unlock()
	waiterStarted := make(chan struct{})
	waiterDone := make(chan struct{})
	workers.Add(1)
	go func() {
		defer workers.Done()
		state.mu.Lock()
		defer state.mu.Unlock()
		close(waiterStarted)
		for state.notifying {
			state.cond.Wait()
		}
		close(waiterDone)
	}()
	select {
	case <-waiterStarted:
	case <-ctx.Done():
		t.Fatal("callback waiter did not start")
	}
	state.drainPending(dataCache)

	deleteDone := make(chan error, 1)
	workers.Add(1)
	go func() {
		defer workers.Done()
		deleteDone <- cache.DeletePaths(ctx, []string{key.Path})
	}()
	select {
	case err := <-deleteDone:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("final removal did not return")
	}
	require.Equal(t, int64(1), evictions.Load(), "the final removal is delivered exactly once")
	require.Equal(t, int32(1), data.refs.Load(), "only the caller retains the removed value")
	state.mu.Lock()
	pending := len(state.pending)
	notifying := state.notifying
	state.mu.Unlock()
	require.Zero(t, pending)
	require.False(t, notifying)
	select {
	case <-waiterDone:
	case <-ctx.Done():
		t.Fatal("callback waiter was not released")
	}
	require.Equal(t, int64(1), evictions.Load(), "the waiter must not duplicate the callback")
}

func TestMemCacheCallbackDeleteOtherObject(t *testing.T) {
	for _, tc := range []struct {
		name      string
		colliding bool
	}{
		{name: "unrelated_callback_shard"},
		{name: "colliding_callback_shard", colliding: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			var cache *MemCache
			var events []string
			var otherPath string
			cache = NewMemCache(fscache.ConstCapacity(1024), &CacheCallbacks{
				PostSet: []CacheCallbackFunc{func(k fscache.CacheKey, _ fscache.Data) {
					if k.Path != "object" {
						return
					}
					events = append(events, "set:start")
					require.NoError(t, cache.DeletePaths(ctx, []string{otherPath}))
					events = append(events, "set:end")
				}},
				PostEvict: []CacheCallbackFunc{func(k fscache.CacheKey, _ fscache.Data) {
					if k.Path == otherPath {
						events = append(events, "evict")
					}
				}},
			}, nil, "")
			defer cache.Close(ctx)

			targetKey := fscache.CacheKey{Path: "object", Sz: 1, Representation: rawCacheFormat}
			for i := 0; ; i++ {
				path := fmt.Sprintf("other-%d", i)
				key := fscache.CacheKey{Path: path, Sz: 1, Representation: rawCacheFormat}
				if (cache.callbacksLock(targetKey) == cache.callbacksLock(key)) == tc.colliding {
					otherPath = path
					break
				}
			}
			other := &IOVector{FilePath: otherPath, Entries: []IOEntry{{
				Size: 1, CachedData: cache.CopyToCacheData(ctx, []byte("o")),
			}}}
			defer other.Release()
			require.NoError(t, cache.Update(ctx, other, false))
			object := &IOVector{FilePath: "object", Entries: []IOEntry{{
				Size: 1, CachedData: cache.CopyToCacheData(ctx, []byte("x")),
			}}}
			defer object.Release()
			require.NoError(t, cache.Update(ctx, object, false))

			wantEvents := []string{"set:start", "evict", "set:end"}
			if tc.colliding {
				wantEvents = []string{"set:start", "set:end", "evict"}
			}
			require.Equal(t, wantEvents, events)
			require.Equal(t, int32(1), other.Entries[0].CachedData.(*Bytes).refs.Load())
		})
	}
}

func TestMemCacheCallbackPostEvictReentrantDelete(t *testing.T) {
	ctx := context.Background()
	var cache *MemCache
	var otherPath string
	var events []string
	cache = NewMemCache(fscache.ConstCapacity(1024), &CacheCallbacks{
		PostEvict: []CacheCallbackFunc{
			func(k fscache.CacheKey, _ fscache.Data) {
				if k.Path != "object" {
					return
				}
				events = append(events, "object:first:start")
				require.NoError(t, cache.DeletePaths(ctx, []string{otherPath}))
				events = append(events, "object:first:end")
			},
			func(k fscache.CacheKey, _ fscache.Data) {
				if k.Path == "object" {
					events = append(events, "object:second")
				}
			},
			func(k fscache.CacheKey, _ fscache.Data) {
				if k.Path == otherPath {
					events = append(events, "other")
				}
			},
		},
	}, nil, "")
	defer cache.Close(ctx)

	targetKey := fscache.CacheKey{Path: "object", Sz: 1, Representation: rawCacheFormat}
	for i := 0; ; i++ {
		path := fmt.Sprintf("other-%d", i)
		key := fscache.CacheKey{Path: path, Sz: 1, Representation: rawCacheFormat}
		if cache.callbacksLock(targetKey) == cache.callbacksLock(key) {
			otherPath = path
			break
		}
	}
	for _, path := range []string{"object", otherPath} {
		v := &IOVector{FilePath: path, Entries: []IOEntry{{
			Size: 1, CachedData: cache.CopyToCacheData(ctx, []byte("x")),
		}}}
		require.NoError(t, cache.Update(ctx, v, false))
		v.Release()
	}
	require.NoError(t, cache.DeletePaths(ctx, []string{"object"}))
	require.Equal(t, []string{"object:first:start", "object:first:end", "object:second", "other"}, events)
}

func TestMemCacheCallbackBacklogBoundedByRemovedValues(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	started := make(chan struct{})
	unblock := make(chan struct{})
	var startOnce, unblockOnce sync.Once
	releaseCallback := func() { unblockOnce.Do(func() { close(unblock) }) }
	var evictions atomic.Int64
	var cache *MemCache
	cache = NewMemCache(fscache.ConstCapacity(1<<20), &CacheCallbacks{
		PostSet: []CacheCallbackFunc{func(k fscache.CacheKey, _ fscache.Data) {
			if k.Path == "block" {
				startOnce.Do(func() { close(started) })
				<-unblock
			}
		}},
		PostEvict: []CacheCallbackFunc{func(fscache.CacheKey, fscache.Data) {
			evictions.Add(1)
		}},
	}, nil, "")
	t.Cleanup(func() { cache.Close(ctx) })
	newVector := func(path string) *IOVector {
		v := &IOVector{FilePath: path, Entries: []IOEntry{{
			Size: 1, CachedData: cache.CopyToCacheData(ctx, []byte("x")),
		}}}
		t.Cleanup(func() { v.Release() })
		return v
	}

	const cachedKeys = 4
	targetKey := fscache.CacheKey{Path: "block", Sz: 1, Representation: rawCacheFormat}
	keys := make([]fscache.CacheKey, 0, cachedKeys)
	cachedVectors := make([]*IOVector, 0, cachedKeys+1)
	paths := make([]string, 0, cachedKeys+1)
	for i := 0; len(keys) < cachedKeys; i++ {
		path := fmt.Sprintf("key-%d", i)
		key := fscache.CacheKey{Path: path, Sz: 1, Representation: rawCacheFormat}
		if cache.callbacksLock(targetKey) != cache.callbacksLock(key) {
			continue
		}
		keys = append(keys, key)
		paths = append(paths, path)
		v := newVector(path)
		cachedVectors = append(cachedVectors, v)
		require.NoError(t, cache.Update(ctx, v, false))
	}
	block := newVector("block")
	cachedVectors = append(cachedVectors, block)
	paths = append(paths, "block")
	replacement := newVector(keys[0].Path)

	var workers sync.WaitGroup
	t.Cleanup(func() {
		releaseCallback()
		done := make(chan struct{})
		go func() {
			workers.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("backlog workers did not finish during cleanup")
		}
	})
	blockerDone := make(chan error, 1)
	workers.Add(1)
	go func() {
		defer workers.Done()
		blockerDone <- cache.Update(ctx, block, false)
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("blocking post-set did not start")
	}

	require.NoError(t, cache.DeletePaths(ctx, paths))
	state := cache.callbackState(targetKey)
	pending := func() int {
		state.mu.Lock()
		defer state.mu.Unlock()
		return len(state.pending)
	}
	require.Equal(t, cachedKeys+1, pending())
	for _, v := range cachedVectors {
		require.Equal(t, int32(2), v.Entries[0].CachedData.(*Bytes).refs.Load())
	}
	require.NoError(t, cache.DeletePaths(ctx, paths))
	require.Equal(t, cachedKeys+1, pending(), "deleting absent values cannot grow the backlog")

	replacementDone := make(chan error, 1)
	workers.Add(1)
	go func() {
		defer workers.Done()
		replacementDone <- cache.Update(ctx, replacement, false)
	}()
	require.Eventually(t, func() bool {
		_, cached := cache.cache.(*s3fifo.DataCache).CurrentSeq(keys[0])
		return cached
	}, 5*time.Second, time.Millisecond, "replacement published")
	select {
	case err := <-replacementDone:
		require.NoError(t, err)
		t.Fatal("replacement Set returned while its post-set was still blocked")
	default:
	}
	require.NoError(t, cache.DeletePaths(ctx, []string{keys[0].Path}))
	require.Equal(t, cachedKeys+2, pending(), "one blocked insertion adds exactly one retained removal")
	require.Equal(t, int32(2), replacement.Entries[0].CachedData.(*Bytes).refs.Load())

	releaseCallback()
	for _, done := range []<-chan error{blockerDone, replacementDone} {
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-ctx.Done():
			t.Fatal("callback worker did not finish")
		}
	}
	require.Zero(t, pending())
	state.mu.Lock()
	require.False(t, state.notifying)
	state.mu.Unlock()
	for _, v := range append(cachedVectors, replacement) {
		require.Equal(t, int32(1), v.Entries[0].CachedData.(*Bytes).refs.Load())
	}
	require.Equal(t, int64(cachedKeys+2), evictions.Load())
}

func TestMemCachePostEvictOnlyBackpressureBoundsPending(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	const iterations = 4
	key := fscache.CacheKey{Path: "object", Sz: 1, Representation: rawCacheFormat}
	started := make(chan struct{})
	unblock := make(chan struct{})
	var startOnce, unblockOnce sync.Once
	releaseCallback := func() { unblockOnce.Do(func() { close(unblock) }) }
	var evictions atomic.Int64
	cache := NewMemCache(fscache.ConstCapacity(1<<20), &CacheCallbacks{
		PostEvict: []CacheCallbackFunc{func(fscache.CacheKey, fscache.Data) {
			evictions.Add(1)
			startOnce.Do(func() {
				close(started)
				<-unblock
			})
		}},
	}, nil, "")
	state := cache.callbackState(key)
	vectors := make([]*IOVector, iterations)
	values := make([]*Bytes, iterations)
	released := make([]bool, iterations)
	for i := range iterations {
		vectors[i] = &IOVector{FilePath: key.Path, Entries: []IOEntry{{
			Size: 1, CachedData: cache.CopyToCacheData(ctx, []byte{byte(i)}),
		}}}
		values[i] = vectors[i].Entries[0].CachedData.(*Bytes)
	}
	seed := &IOVector{FilePath: key.Path, Entries: []IOEntry{{
		Size: 1, CachedData: cache.CopyToCacheData(ctx, []byte("seed")),
	}}}
	require.NoError(t, cache.Update(ctx, seed, false))
	seedData := seed.Entries[0].CachedData.(*Bytes)
	seed.Release()

	updateStarted := make(chan int, iterations)
	updateReturned := make(chan int, iterations)
	deleteAllowed := make(chan struct{})
	iterationDone := make(chan int, iterations)
	producerDone := make(chan error, 1)
	firstDeleteDone := make(chan error, 1)
	producerFinished := false
	firstDeleteFinished := false
	t.Cleanup(func() {
		releaseCallback()
		if !producerFinished {
			done := make(chan struct{})
			go func() {
				for {
					select {
					case <-updateReturned:
						deleteAllowed <- struct{}{}
					case <-producerDone:
						close(done)
						return
					}
				}
			}()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Error("post-evict producer did not finish during cleanup")
				return
			}
		}
		if !firstDeleteFinished {
			select {
			case <-firstDeleteDone:
			case <-time.After(5 * time.Second):
				t.Error("first post-evict did not finish during cleanup")
				return
			}
		}
		for i, v := range vectors {
			if !released[i] {
				v.Release()
				released[i] = true
			}
		}
		cache.Close(ctx)
	})

	go func() { firstDeleteDone <- cache.DeletePaths(ctx, []string{key.Path}) }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("first post-evict did not start")
	}
	go func() {
		for i := range iterations {
			updateStarted <- i
			if err := cache.Update(ctx, vectors[i], false); err != nil {
				producerDone <- err
				return
			}
			updateReturned <- i
			<-deleteAllowed
			if err := cache.DeletePaths(ctx, []string{key.Path}); err != nil {
				producerDone <- err
				return
			}
			iterationDone <- i
		}
		producerDone <- nil
	}()

	receive := func(ch <-chan int, want int, what string) {
		select {
		case got := <-ch:
			require.Equal(t, want, got, what)
		case <-ctx.Done():
			t.Fatal("timed out waiting for " + what)
		}
	}
	allowAfterReturn := func(i int) {
		deleteAllowed <- struct{}{}
		receive(iterationDone, i, "deletion")
		vectors[i].Release()
		released[i] = true
	}
	pending := func() int {
		state.mu.Lock()
		defer state.mu.Unlock()
		return len(state.pending)
	}
	refs := func() []int32 {
		ret := make([]int32, iterations)
		for i, data := range values {
			ret[i] = data.refs.Load()
		}
		return ret
	}
	blocked := false
	completed := 0
	for i := range iterations {
		receive(updateStarted, i, "update start")
		require.Eventually(t, func() bool {
			data, ok := cache.cache.Get(ctx, key)
			if !ok {
				return false
			}
			defer data.Release()
			return len(data.Bytes()) == 1 && data.Bytes()[0] == byte(i)
		}, 5*time.Second, time.Millisecond, "fresh value %d published", i)
		select {
		case got := <-updateReturned:
			require.Equal(t, i, got)
			allowAfterReturn(i)
			completed++
		default:
			blocked = true
		}
		if blocked {
			break
		}
	}
	if !blocked {
		require.Truef(t, blocked,
			"sequential producer completed %d iterations before the first PostEvict returned; pending=%d Used=%d refs=%v evictions=%d",
			completed, pending(), cache.cache.Used(), refs(), evictions.Load())
	}
	require.Zero(t, pending(), "the first insertion must wait before it can create another removal")
	require.Positive(t, cache.cache.Used(), "the published fresh value remains admitted")
	require.Equal(t, int32(2), values[0].refs.Load(), "caller and cache own the first fresh value; nothing is pending")

	releaseCallback()
	select {
	case err := <-firstDeleteDone:
		firstDeleteFinished = true
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("first post-evict did not finish")
	}
	for i := completed; i < iterations; i++ {
		receive(updateReturned, i, "update return")
		allowAfterReturn(i)
		completed++
	}
	select {
	case err := <-producerDone:
		producerFinished = true
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("sequential producer did not finish")
	}
	// No further cache event is needed to drain callbacks or release references.
	require.Zero(t, pending())
	require.Zero(t, cache.cache.Used())
	require.Equal(t, int64(iterations+1), evictions.Load())
	require.Zero(t, seedData.refs.Load())
	for i, data := range values {
		require.Zero(t, data.refs.Load(), "value %d retained after cleanup", i)
	}
	state.mu.Lock()
	require.False(t, state.notifying)
	state.mu.Unlock()
}

func TestMemCachePostEvictOnlyReinsertDuringCallback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	key := fscache.CacheKey{Path: "object", Sz: 1, Representation: rawCacheFormat}
	started := make(chan struct{})
	unblock := make(chan struct{})
	var unblockOnce sync.Once
	releaseCallback := func() { unblockOnce.Do(func() { close(unblock) }) }
	events := make(chan string, 4)
	cache := NewMemCache(fscache.ConstCapacity(1024), &CacheCallbacks{
		PostEvict: []CacheCallbackFunc{func(_ fscache.CacheKey, value fscache.Data) {
			text := string(value.Bytes())
			if text == "old" {
				close(started)
				<-unblock
			}
			events <- "evict:" + text
		}},
	}, nil, "")
	state := cache.callbackState(key)
	t.Cleanup(func() { cache.Close(ctx) })
	newVector := func(text string) *IOVector {
		return &IOVector{FilePath: key.Path, Entries: []IOEntry{{
			Size: 1, CachedData: cache.CopyToCacheData(ctx, []byte(text)),
		}}}
	}
	first := newVector("old")
	second := newVector("new")
	t.Cleanup(func() { first.Release() })
	t.Cleanup(func() { second.Release() })
	firstDeleteDone := make(chan error, 1)
	secondUpdateDone := make(chan error, 1)
	var workers sync.WaitGroup
	t.Cleanup(func() {
		releaseCallback()
		done := make(chan struct{})
		go func() {
			workers.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("post-evict reinsert workers did not finish during cleanup")
		}
	})
	nextEvent := func() string {
		select {
		case event := <-events:
			return event
		case <-ctx.Done():
			t.Fatal("timed out waiting for post-evict")
			return ""
		}
	}

	require.NoError(t, cache.Update(ctx, first, false))
	workers.Add(1)
	go func() {
		defer workers.Done()
		firstDeleteDone <- cache.DeletePaths(ctx, []string{key.Path})
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("old post-evict did not start")
	}
	workers.Add(1)
	go func() {
		defer workers.Done()
		secondUpdateDone <- cache.Update(ctx, second, false)
	}()
	require.Eventually(t, func() bool {
		data, ok := cache.cache.Get(ctx, key)
		if !ok {
			return false
		}
		defer data.Release()
		return string(data.Bytes()) == "new"
	}, 5*time.Second, time.Millisecond, "replacement published")
	select {
	case err := <-secondUpdateDone:
		require.NoError(t, err)
		t.Fatal("post-evict-only reinsert returned before the active callback finished")
	default:
	}

	releaseCallback()
	select {
	case err := <-firstDeleteDone:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("old post-evict did not finish")
	}
	select {
	case err := <-secondUpdateDone:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("post-evict-only reinsert did not finish")
	}
	require.Equal(t, "evict:old", nextEvent())
	select {
	case event := <-events:
		t.Fatalf("unexpected callback before reinsert returned: %s", event)
	default:
	}
	require.Equal(t, int32(1), first.Entries[0].CachedData.(*Bytes).refs.Load())
	require.Equal(t, int32(2), second.Entries[0].CachedData.(*Bytes).refs.Load())

	readVector := &IOVector{FilePath: key.Path, Entries: []IOEntry{{Size: 1}}}
	require.NoError(t, cache.Read(ctx, readVector))
	require.True(t, readVector.Entries[0].done)
	require.Equal(t, []byte("new"), readVector.Entries[0].CachedData.Bytes())
	readVector.Release()
	require.NoError(t, cache.DeletePaths(ctx, []string{key.Path}))
	require.Equal(t, "evict:new", nextEvent())
	require.Equal(t, int32(1), second.Entries[0].CachedData.(*Bytes).refs.Load())
	state.mu.Lock()
	require.Empty(t, state.pending)
	require.False(t, state.notifying)
	state.mu.Unlock()
}

func TestMemCacheCallbackReinsertAfterSelfDelete(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var cache *MemCache
	var second *IOVector
	var events []string
	secondDone := make(chan error, 1)
	secondCompleted := false
	cache = NewMemCache(fscache.ConstCapacity(1024), &CacheCallbacks{
		PostSet: []CacheCallbackFunc{func(k fscache.CacheKey, value fscache.Data) {
			text := string(value.Bytes())
			events = append(events, "set:"+text)
			if text != "old" {
				return
			}
			require.NoError(t, cache.DeletePaths(ctx, []string{k.Path}))
			go func() { secondDone <- cache.Update(ctx, second, false) }()
			// The replacement publishes before its PostSet waits for this callback.
			require.Eventually(t, func() bool {
				_, cached := cache.cache.(*s3fifo.DataCache).CurrentSeq(k)
				return cached
			}, 5*time.Second, time.Millisecond, "key reinserted")
			events = append(events, "set:old:return")
		}},
		PostEvict: []CacheCallbackFunc{func(_ fscache.CacheKey, value fscache.Data) {
			events = append(events, "evict:"+string(value.Bytes()))
		}},
	}, nil, "")
	t.Cleanup(func() { cache.Close(ctx) })
	first := &IOVector{FilePath: "object", Entries: []IOEntry{{
		Size: 1, CachedData: cache.CopyToCacheData(ctx, []byte("old")),
	}}}
	t.Cleanup(func() { first.Release() })
	second = &IOVector{FilePath: "object", Entries: []IOEntry{{
		Size: 1, CachedData: cache.CopyToCacheData(ctx, []byte("new")),
	}}}
	t.Cleanup(func() { second.Release() })
	t.Cleanup(func() {
		if secondCompleted {
			return
		}
		select {
		case <-secondDone:
		case <-time.After(5 * time.Second):
			t.Error("reinserting update did not finish during cleanup")
		}
	})

	require.NoError(t, cache.Update(ctx, first, false))
	select {
	case err := <-secondDone:
		require.NoError(t, err)
		secondCompleted = true
	case <-ctx.Done():
		t.Fatal("reinserting update did not finish")
	}
	require.Equal(t, []string{"set:old", "set:old:return", "set:new"}, events,
		"the reinsertion makes the pending eviction stale")
	require.Equal(t, int32(1), first.Entries[0].CachedData.(*Bytes).refs.Load())
	require.Equal(t, int32(2), second.Entries[0].CachedData.(*Bytes).refs.Load())

	readVector := &IOVector{FilePath: "object", Entries: []IOEntry{{Size: 1}}}
	defer readVector.Release()
	require.NoError(t, cache.Read(ctx, readVector))
	require.True(t, readVector.Entries[0].done)
	require.Equal(t, []byte("new"), readVector.Entries[0].CachedData.Bytes())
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
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	evictStarted := make(chan struct{})
	evictUnblock := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(evictUnblock) })
	events := make(chan string, 4)
	nextEvent := func() string {
		select {
		case event := <-events:
			return event
		case <-ctx.Done():
			t.Fatal("timed out waiting for callback event")
			return ""
		}
	}
	var evictOnce sync.Once
	cache := NewMemCache(
		fscache.ConstCapacity(1<<20),
		&CacheCallbacks{
			PostSet: []CacheCallbackFunc{func(key fscache.CacheKey, _ fscache.Data) {
				if key.Path == "foo" {
					events <- "set"
				}
			}},
			PostEvict: []CacheCallbackFunc{func(key fscache.CacheKey, _ fscache.Data) {
				if key.Path == "foo" {
					evictOnce.Do(func() {
						close(evictStarted)
						<-evictUnblock
						events <- "evict"
					})
				}
			}},
		},
		nil,
		"",
	)
	t.Cleanup(func() { cache.Close(ctx) })

	var workers sync.WaitGroup
	t.Cleanup(func() {
		unblock()
		done := make(chan struct{})
		go func() {
			workers.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("callback workers did not finish during cleanup")
		}
	})

	key := fscache.CacheKey{Path: "foo", Offset: 0, Sz: 1}
	requireDataCacheSet(t, cache.cache, ctx, key, staticTestData([]byte("a")))
	require.Equal(t, "set", nextEvent())

	workers.Add(1)
	go func() {
		defer workers.Done()
		cache.cache.DeletePaths(ctx, []string{key.Path})
	}()
	select {
	case <-evictStarted:
	case <-ctx.Done():
		t.Fatal("post-evict did not start")
	}

	type setResult struct {
		inserted bool
		err      error
	}
	secondSetDone := make(chan setResult, 1)
	workers.Add(1)
	go func() {
		defer workers.Done()
		inserted, err := cache.cache.Set(ctx, key, staticTestData([]byte("c")))
		secondSetDone <- setResult{inserted: inserted, err: err}
	}()
	// With ample capacity and no competitor, publication precedes the callback wait.
	require.Eventually(t, func() bool {
		_, cached := cache.cache.(*s3fifo.DataCache).CurrentSeq(key)
		return cached
	}, 5*time.Second, time.Millisecond, "key reinserted")
	select {
	case result := <-secondSetDone:
		require.NoError(t, result.err)
		t.Fatal("same-key Set returned before the active post-evict finished")
	default:
	}

	unblock()
	var result setResult
	select {
	case result = <-secondSetDone:
	case <-ctx.Done():
		t.Fatal("second Set did not finish")
	}
	require.NoError(t, result.err)
	require.True(t, result.inserted, "the test exercised insertion, not admission rejection")
	require.Equal(t, "evict", nextEvent())
	require.Equal(t, "set", nextEvent())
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
	key0 := fscache.CacheKey{Path: "foo", Offset: 0, Sz: 1, Representation: rawCacheFormat}
	key1 := fscache.CacheKey{Path: "foo", Offset: 1, Sz: 1, Representation: rawCacheFormat}
	key2 := fscache.CacheKey{Path: "foo", Offset: 2, Sz: 1, Representation: rawCacheFormat}
	key3 := fscache.CacheKey{Path: "foo", Offset: 3, Sz: 1, Representation: rawCacheFormat}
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
