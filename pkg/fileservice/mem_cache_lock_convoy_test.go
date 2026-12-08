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
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/stretchr/testify/require"
)

func TestSharedDecodeHintSkipsCapacityMuWhenFull(t *testing.T) {
	ctx := context.Background()
	clearMemoryCachePressureTargetForTest()
	defer clearMemoryCachePressureTargetForTest()

	unit := int64(DefaultCacheDataAllocator().BackingSize(64))
	cache := NewMemCache(fscache.ConstCapacity(2*unit), nil, nil, "")
	defer cache.Close(ctx)

	// Fill one slot with a cached entry and hold a second slot as an active
	// reservation so cache is full AND reservedBytes > 0 (defeating the old
	// reservedBytes == 0 shortcut).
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

	// Hold capacityMu externally: sharedDecodeFillMayStart must complete
	// without blocking on capacityMu.
	cache.capacityMu.Lock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		require.True(t, sharedDecodeFillMayStart(cache, 64))
		require.False(t, sharedDecodeFillMayStart(cache, 3*unit))
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		cache.capacityMu.Unlock()
		t.Fatal("sharedDecodeFillMayStart blocked on capacityMu")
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
