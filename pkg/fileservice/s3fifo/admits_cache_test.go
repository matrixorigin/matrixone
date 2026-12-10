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

package s3fifo

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/stretchr/testify/require"
)

func primeCachedVictim(c *Cache[int, *value], key int, size int64) {
	for range staleVictimChecks {
		c.Admits(key, size)
	}
}

func TestAdmitsSaturatedTieAtStaleThreshold(t *testing.T) {
	const capacity, size = 4 << 10, 3 << 10
	const resident, challenger = 1, 2
	c := newIntCache(capacity, hashInt)
	for _, key := range []int{resident, challenger} {
		for range sketchMaxFrequency {
			_, _, hit, err := c.Get(key, nil)
			require.NoError(t, err)
			require.False(t, hit)
		}
		require.Equal(t, sketchMaxFrequency, c.sketch.estimate(hashInt(key)))
	}
	c.Set(resident, intValue(resident), size)

	for range staleVictimChecks - 1 {
		require.False(t, c.Admits(challenger, size))
		require.Nil(t, c.cachedVictim.Load())
	}
	require.True(t, c.Admits(challenger, size))
	require.NotNil(t, c.cachedVictim.Load())
	require.True(t, c.Admits(challenger, size))
}

func TestAdmitsFastPathSkipsEvictorLockWhenVictimUnchanged(t *testing.T) {
	var misuse atomic.Int32
	const size = 100
	c := newCache(1000)
	defer func() {
		c.EvictTo(context.Background(), 0)
		require.Zero(t, misuse.Load())
	}()

	// Fill cache so entries move into main (probation) and cache is at capacity.
	for k := 1; k <= 12; k++ {
		v := newValue(k, &misuse)
		c.Set(k, v, size)
		v.Release()
	}

	// Inspect the victim until the cache can publish it.
	primeCachedVictim(c, 999, size)
	cv := c.cachedVictim.Load()
	require.NotNil(t, cv)
	victimKey := cv.e.key

	// Hold evictor externally: Admits must succeed without blocking on evictor
	// while the cached victim is unchanged.
	c.evictor.Lock()
	done := make(chan bool, 1)
	go func() {
		done <- c.Admits(999, size)
	}()
	select {
	case admitted := <-done:
		c.evictor.Unlock()
		require.False(t, admitted)
	case <-time.After(5 * time.Second):
		c.evictor.Unlock()
		t.Fatal("Admits blocked on evictor while cached victim was valid")
	}

	// Hitting the cached victim increments its freq, invalidating the fast path
	// so the next Admits promotes it and selects a new victim under evictor.
	got, _, ok, err := c.Get(victimKey, nil)
	require.NoError(t, err)
	require.True(t, ok)
	got.Release()

	primeCachedVictim(c, 999, size)
	cv2 := c.cachedVictim.Load()
	require.NotNil(t, cv2)
	require.NotEqual(t, victimKey, cv2.e.key, "hit victim must be promoted and replaced by next victim")
}

func TestAdmitsRechecksVictimAfterConcurrentPromotion(t *testing.T) {
	const size = 100
	const candidate = 999
	var misuse atomic.Int32
	var pause atomic.Bool
	hashing := make(chan struct{})
	resume := make(chan struct{})
	done := make(chan bool, 1)
	c := New(Options[int, *value]{
		Capacity: func() int64 { return 1000 },
		Hash: func(key int) uint64 {
			if key == candidate && pause.CompareAndSwap(true, false) {
				close(hashing)
				<-resume
			}
			return hashInt(key)
		},
	})
	defer func() {
		c.EvictTo(context.Background(), 0)
		require.Zero(t, misuse.Load())
	}()

	for key := 1; key <= 12; key++ {
		v := newValue(key, &misuse)
		c.Set(key, v, size)
		v.Release()
	}
	primeCachedVictim(c, candidate, size)
	old := c.cachedVictim.Load()
	require.NotNil(t, old)
	c.sketch.increment(hashInt(candidate), noReset)

	pause.Store(true)
	go func() { done <- c.Admits(candidate, size) }()
	defer func() {
		close(resume)
		require.True(t, <-done)
	}()
	<-hashing

	// Promote the old victim while the first caller is hashing its key.
	got, _, hit, err := c.Get(old.e.key, nil)
	require.NoError(t, err)
	require.True(t, hit)
	got.Release()
	c.sketch.increment(old.hash, noReset)
	primeCachedVictim(c, candidate+1, size)
	next := c.cachedVictim.Load()
	require.NotNil(t, next)
	require.NotEqual(t, old.e, next.e)
	require.Zero(t, old.e.freq.Load())
	require.Greater(t, c.sketch.estimate(hashInt(candidate)), c.sketch.estimate(next.hash))
	require.LessOrEqual(t, c.sketch.estimate(hashInt(candidate)), c.sketch.estimate(old.hash))
}

func TestMainEpochOddEvenSkipsRMWDuringEvictionBursts(t *testing.T) {
	var misuse atomic.Int32
	c := newCache(500)
	defer func() {
		c.EvictTo(context.Background(), 0)
		require.Zero(t, misuse.Load())
	}()

	// Pure insertion/eviction bursts without Admits leave mainEpoch at 0 (even).
	for key := 1; key <= 30; key++ {
		v := newValue(key, &misuse)
		c.Set(key, v, 100)
		v.Release()
	}
	require.Zero(t, c.mainEpoch.Load(), "mutations without Admits must not bump mainEpoch")

	// Admits establishes an odd epoch and caches the victim.
	primeCachedVictim(c, 999, 100)
	oddEpoch := c.mainEpoch.Load()
	require.Equal(t, uint64(1), oddEpoch&1)
	require.NotNil(t, c.cachedVictim.Load())

	// Window-only rejections must not invalidate mainEpoch.
	for key := 31; key <= 40; key++ {
		v := newValue(key, &misuse)
		c.Set(key, v, 100)
		v.Release()
	}
	require.Equal(t, oddEpoch, c.mainEpoch.Load(), "window-only evictions must leave mainEpoch unchanged")

	// Evicting all main entries flips odd -> even exactly once, and subsequent
	// main mutations in the burst do not bump mainEpoch again.
	c.EvictTo(context.Background(), 0)
	evenEpoch := c.mainEpoch.Load()
	require.Equal(t, oddEpoch+1, evenEpoch, "burst of main mutations after invalidation must only flip odd->even once")
	require.Zero(t, evenEpoch&1)
}

func TestAdmitsInvalidatedByDeleteReplaceCapacityShrinkAndAging(t *testing.T) {
	var misuse atomic.Int32
	var capVal atomic.Int64
	capVal.Store(1000)
	const size = 100
	c := New(Options[int, *value]{
		Capacity: capVal.Load,
		Hash:     hashInt,
	})
	defer func() {
		c.EvictTo(context.Background(), 0)
		require.Nil(t, c.cachedVictim.Load(), "Flush must not retain a deleted victim entry")
		require.Zero(t, misuse.Load())
	}()

	for k := 1; k <= 12; k++ {
		v := newValue(k, &misuse)
		c.Set(k, v, size)
		v.Release()
	}

	// 1. Delete invalidates cachedVictim and clears pointer to deleted entry.
	primeCachedVictim(c, 900, size)
	cv := c.cachedVictim.Load()
	require.NotNil(t, cv)
	delKey := cv.e.key
	c.Delete(delKey)
	require.Nil(t, c.cachedVictim.Load())

	// Fill the vacated slot so the cache is full again, then verify Replace invalidates cachedVictim.
	vFill := newValue(100, &misuse)
	c.Set(100, vFill, size)
	vFill.Release()
	primeCachedVictim(c, 900, size)
	cv = c.cachedVictim.Load()
	require.NotNil(t, cv)
	repKey := cv.e.key
	vRep := newValue(repKey, &misuse)
	require.True(t, c.Replace(repKey, vRep, size))
	vRep.Release()
	require.Nil(t, c.cachedVictim.Load())

	// 2. Sketch aging is reflected live even when cachedVictim stays valid.
	primeCachedVictim(c, 901, size)
	cv = c.cachedVictim.Load()
	require.NotNil(t, cv)
	// Raise victim's sketch frequency to 4 via direct sketch increments (not touching entry.freq).
	for range 4 {
		c.sketch.increment(cv.hash, noReset)
	}
	// Candidate 902 has frequency 3: loses before aging (3 <= 4).
	for range 3 {
		c.sketch.increment(hashInt(902), noReset)
	}
	require.False(t, c.Admits(902, size))
	// Trigger a full sketch aging sweep: victim drops 4 -> 2, candidate 902 drops 3 -> 1,
	// then candidate 902 gets two more lookups (1 -> 3 > 2) and must be admitted via fast path.
	c.sketch.additions.Store(sketchMinSample - 1)
	c.sketch.increment(hashInt(902), sketchMinSample)
	finishAging(c.sketch)
	c.sketch.increment(hashInt(902), noReset)
	c.sketch.increment(hashInt(902), noReset)
	require.True(t, c.Admits(902, size))

	// 3. Capacity shrink that puts protected over its limit bypasses the fast path.
	// Promote residents into protected first.
	for k := 1; k <= 12; k++ {
		if got, _, ok, _ := c.Get(k, nil); ok {
			got.Release()
		}
	}
	_ = c.Admits(903, size)
	capVal.Store(200)
	// Admits must still run mainVictim to demote protected overflow without panicking or misbehaving.
	_ = c.Admits(903, size)
	capVal.Store(1000)
}

func TestAdmitsConcurrentRaceWithMutations(t *testing.T) {
	ctx := context.Background()
	var misuse atomic.Int32
	var capVal atomic.Int64
	capVal.Store(32 * 100)
	c := New(Options[int, *value]{
		Capacity: capVal.Load,
		Hash:     hashInt,
	})
	defer func() {
		capVal.Store(32 * 100)
		c.EvictTo(ctx, 0)
		require.Nil(t, c.cachedVictim.Load())
		require.Zero(t, misuse.Load())
	}()

	for k := 0; k < 32; k++ {
		v := newValue(k, &misuse)
		c.Set(k, v, 100)
		v.Release()
	}

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		id := g
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 400; i++ {
				k := (id*37 + i) % 96
				switch (id + i) % 6 {
				case 0, 1:
					_ = c.Admits(k, 100)
				case 2:
					if v, _, ok, _ := c.Get(k, nil); ok {
						v.Release()
					}
				case 3:
					v := newValue(k, &misuse)
					c.Set(k, v, 100)
					v.Release()
				case 4:
					if i%5 == 0 {
						c.Delete(k)
					} else {
						v := newValue(k, &misuse)
						c.Replace(k, v, 100)
						v.Release()
					}
				case 5:
					if i%20 == 0 {
						capVal.Store(int64(16+(i%20)) * 100)
						c.EvictTo(ctx, capVal.Load())
					} else {
						_ = c.Admits(k+1000, 100)
					}
				}
			}
		}()
	}
	wg.Wait()
}

func BenchmarkAdmitsFullParallel(b *testing.B) {
	ctx := context.Background()
	const entrySize = 16 << 10
	const entries = 2048
	dc := NewDataCache(DataOptions{
		Capacity: fscache.ConstCapacity(entries * entrySize),
	})
	defer dc.Flush(ctx)

	for i := range entries {
		k := fscache.CacheKey{Path: "hot", Offset: int64(i), Sz: entrySize}
		d := newBenchData(entrySize)
		_, _ = dc.Set(ctx, k, d)
		d.Release()
		if v, ok := dc.Get(ctx, k); ok {
			v.Release()
		}
	}

	var seq atomic.Int64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		base := seq.Add(1) << 32
		var i int64
		for pb.Next() {
			k := fscache.CacheKey{Path: "scan", Offset: base + i, Sz: entrySize}
			_ = dc.Admits(k, entrySize)
			i++
		}
	})
}

func BenchmarkMixedGetAdmitsFullParallel(b *testing.B) {
	ctx := context.Background()
	const entrySize = 16 << 10
	const entries = 2048
	dc := NewDataCache(DataOptions{
		Capacity: fscache.ConstCapacity(entries * entrySize),
	})
	defer dc.Flush(ctx)

	hotKeys := make([]fscache.CacheKey, entries)
	for i := range entries {
		hotKeys[i] = fscache.CacheKey{Path: "hot", Offset: int64(i), Sz: entrySize}
		d := newBenchData(entrySize)
		_, _ = dc.Set(ctx, hotKeys[i], d)
		d.Release()
		if v, ok := dc.Get(ctx, hotKeys[i]); ok {
			v.Release()
		}
	}

	var seq atomic.Int64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		worker := seq.Add(1)
		base := worker << 32
		idx := int(worker * 37)
		var miss int64
		for pb.Next() {
			if idx&1 == 0 {
				if v, ok := dc.Get(ctx, hotKeys[idx&(entries-1)]); ok {
					v.Release()
				}
			} else {
				k := fscache.CacheKey{Path: "scan", Offset: base + miss, Sz: entrySize}
				if v, ok := dc.Get(ctx, k); ok {
					v.Release()
				} else {
					_ = dc.Admits(k, entrySize)
				}
				miss++
			}
			idx++
		}
	})
}

func BenchmarkAdmitsWithReplacementParallel(b *testing.B) {
	const entries = 2048
	c := newIntCache(entries, shardInt)
	for i := range entries {
		c.Set(i, intValue(i), 1)
	}
	for i := 256; i < 1280; i++ {
		if !c.Contains(i) {
			b.Fatalf("replacement key %d is missing", i)
		}
	}

	var workers atomic.Int64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		start := int(workers.Add(1)) << 20
		for i := 0; pb.Next(); i++ {
			if i%8 == 0 {
				key := 256 + ((start>>13 + i/8) & 1023)
				c.Replace(key, intValue(key), 1)
			} else {
				c.Admits(entries+start+i, 1)
			}
		}
	})
}
