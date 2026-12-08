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

// signalingLocker notifies waiters whenever a goroutine attempts to acquire
// the underlying mutex, allowing deterministic tests of lock-acquisition order.
type signalingLocker struct {
	mu      sync.Mutex
	waiting chan struct{}
}

func newSignalingLocker(buf int) *signalingLocker {
	return &signalingLocker{waiting: make(chan struct{}, buf)}
}

func (l *signalingLocker) Lock() {
	select {
	case l.waiting <- struct{}{}:
	default:
	}
	l.mu.Lock()
}

func (l *signalingLocker) Unlock() {
	l.mu.Unlock()
}

func TestGetNotBlockedWhileWritersWaitOnChargeGuard(t *testing.T) {
	var misuse atomic.Int32
	guard := newSignalingLocker(8)
	// Force all keys onto index shard 0 so Set/Replace/Get collide on the exact same shard.
	c := New(Options[int, *value]{
		Capacity:    fscache.ConstCapacity(1024),
		Hash:        func(int) uint64 { return 0 },
		ChargeGuard: guard,
	})

	hotVal := newValue(1, &misuse)
	inserted, rejected := c.Set(1, hotVal, 64)
	require.True(t, inserted)
	require.False(t, rejected)
	hotVal.Release()

	// Drain any earlier signal and hold ChargeGuard externally.
	for len(guard.waiting) > 0 {
		<-guard.waiting
	}
	guard.mu.Lock()

	setDone := make(chan struct{})
	go func() {
		defer close(setDone)
		v := newValue(2, &misuse)
		defer v.Release()
		ok, rej := c.Set(2, v, 64)
		require.True(t, ok)
		require.False(t, rej)
	}()

	replaceDone := make(chan struct{})
	go func() {
		defer close(replaceDone)
		v := newValue(3, &misuse)
		defer v.Release()
		require.True(t, c.Replace(1, v, 64))
	}()

	// Wait until both writers are actively attempting to acquire ChargeGuard.
	for i := 0; i < 2; i++ {
		select {
		case <-guard.waiting:
		case <-time.After(5 * time.Second):
			guard.mu.Unlock()
			t.Fatal("timed out waiting for writers to reach ChargeGuard")
		}
	}

	// Both Get and TryGet on the same index shard must succeed immediately while
	// ChargeGuard is held and writers are queued behind it.
	getDone := make(chan struct{})
	go func() {
		defer close(getDone)
		v, _, ok, err := c.Get(1, nil)
		require.NoError(t, err)
		require.True(t, ok)
		v.Release()

		v2, _, ok, err := c.TryGet(1, nil)
		require.NoError(t, err)
		require.True(t, ok)
		v2.Release()
	}()

	select {
	case <-getDone:
	case <-time.After(5 * time.Second):
		guard.mu.Unlock()
		t.Fatal("Get/TryGet blocked while writers waited on ChargeGuard")
	}

	guard.mu.Unlock()
	<-setDone
	<-replaceDone

	require.Equal(t, int64(128), c.Used())
	require.Equal(t, c.Used(), liveBytes(c))
	c.EvictTo(context.Background(), 0)
	require.Zero(t, c.Used())
	require.Zero(t, misuse.Load())
}

func TestSetWithoutEvictionGetNotBlockedAndFastRejectsWithoutChargeGuard(t *testing.T) {
	ctx := context.Background()
	guard := newSignalingLocker(8)
	dc := NewDataCache(DataOptions{
		Capacity:    fscache.ConstCapacity(128),
		ChargeGuard: guard,
	})
	defer dc.Flush(ctx)

	kHot := fscache.CacheKey{Path: "hot", Sz: 64}
	dHot := newBenchData(64)
	defer dHot.Release()
	ok, err := dc.SetWithoutEviction(ctx, kHot, dHot, nil)
	require.NoError(t, err)
	require.True(t, ok)

	// Find another key that hashes to the same index shard as kHot.
	hotShard := hashKey(kHot) % IndexShards
	var kSameShard fscache.CacheKey
	for i := 0; ; i++ {
		cand := fscache.CacheKey{Path: "same", Offset: int64(i), Sz: 64}
		if hashKey(cand)%IndexShards == hotShard {
			kSameShard = cand
			break
		}
	}

	for len(guard.waiting) > 0 {
		<-guard.waiting
	}
	guard.mu.Lock()

	// Writer with room left blocks on ChargeGuard, NOT holding the index shard lock.
	dSame := newBenchData(64)
	defer dSame.Release()
	admitCalledUnderGuard := atomic.Bool{}
	writerDone := make(chan error, 1)
	go func() {
		inserted, err := dc.SetWithoutEviction(ctx, kSameShard, dSame, func() bool {
			admitCalledUnderGuard.Store(!guard.mu.TryLock())
			return true
		})
		if err == nil && !inserted {
			t.Errorf("expected SetWithoutEviction to insert %v", kSameShard)
		}
		writerDone <- err
	}()

	select {
	case <-guard.waiting:
	case <-time.After(5 * time.Second):
		guard.mu.Unlock()
		t.Fatal("timed out waiting for SetWithoutEviction to reach ChargeGuard")
	}

	// Get and TryGet on the colliding shard must not block behind SetWithoutEviction.
	gotDone := make(chan struct{})
	go func() {
		defer close(gotDone)
		v, hit := dc.Get(ctx, kHot)
		require.True(t, hit)
		v.Release()
		v2, hit := dc.TryGet(kHot)
		require.True(t, hit)
		v2.Release()
	}()
	select {
	case <-gotDone:
	case <-time.After(5 * time.Second):
		guard.mu.Unlock()
		t.Fatal("Get/TryGet blocked while SetWithoutEviction waited on ChargeGuard")
	}

	guard.mu.Unlock()
	require.NoError(t, <-writerDone)
	require.True(t, admitCalledUnderGuard.Load(), "admit must run while ChargeGuard is held")
	require.Equal(t, int64(128), dc.Used())

	// Now the cache is full (128/128). Hold ChargeGuard again and prove both
	// already-cached keys and new full-cache keys return immediately without
	// blocking on ChargeGuard.
	guard.mu.Lock()
	fastDone := make(chan struct{})
	go func() {
		defer close(fastDone)
		dDup := newBenchData(64)
		defer dDup.Release()
		inserted, err := dc.SetWithoutEviction(ctx, kHot, dDup, nil)
		require.NoError(t, err)
		require.False(t, inserted)

		dFull := newBenchData(64)
		defer dFull.Release()
		inserted, err = dc.SetWithoutEviction(ctx, fscache.CacheKey{Path: "overflow", Sz: 64}, dFull, nil)
		require.ErrorIs(t, err, fscache.ErrCacheAdmissionRejected)
		require.False(t, inserted)
	}()
	select {
	case <-fastDone:
	case <-time.After(5 * time.Second):
		guard.mu.Unlock()
		t.Fatal("full-cache or already-cached SetWithoutEviction blocked on ChargeGuard")
	}
	guard.mu.Unlock()
}

func TestChargeGuardConcurrentOrderNoDeadlock(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var guard sync.Mutex
	var pressure atomic.Bool
	dc := NewDataCache(DataOptions{
		Capacity: fscache.ConstCapacity(4096),
		Admission: func(cap int64) (int64, bool) {
			if pressure.Load() {
				return cap / 2, true
			}
			return 0, false
		},
		ChargeGuard: &guard,
	})
	defer dc.Flush(ctx)

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		id := g
		wg.Go(func() {
			for i := 0; i < 400; i++ {
				key := fscache.CacheKey{Path: "p", Offset: int64((id*31 + i) % 128), Sz: 64}
				switch (id + i) % 6 {
				case 0, 1:
					if v, ok := dc.Get(ctx, key); ok {
						v.Release()
					}
				case 2:
					if v, ok := dc.TryGet(key); ok {
						v.Release()
					}
				case 3:
					d := newBenchData(64)
					_, _ = dc.Set(ctx, key, d)
					d.Release()
				case 4:
					d := newBenchData(64)
					_, _ = dc.SetWithoutEviction(ctx, key, d, func() bool { return true })
					d.Release()
				case 5:
					if i%20 == 0 {
						pressure.Store(i%40 == 0)
						dc.EvictToTargetWithWait(ctx, 2048)
					} else {
						d := newBenchData(64)
						dc.c.Replace(key, DataValue{Data: d, LogicalSize: 64}, 64)
						d.Release()
					}
				}
			}
		})
	}
	wg.Wait()
	pressure.Store(false)
	dc.Flush(ctx)
	require.Zero(t, dc.Used())
}

func BenchmarkS3FIFOGetUnderContendedChargeGuard(b *testing.B) {
	ctx := context.Background()
	var guard sync.Mutex
	dc := NewDataCache(DataOptions{
		Capacity:    fscache.ConstCapacity(64 * 64),
		ChargeGuard: &guard,
	})
	defer dc.Flush(ctx)

	hotKeys := make([]fscache.CacheKey, 64)
	for i := range hotKeys {
		hotKeys[i] = fscache.CacheKey{Path: "hot", Offset: int64(i), Sz: 64}
		d := newBenchData(64)
		_, _ = dc.Set(ctx, hotKeys[i], d)
		d.Release()
	}

	// Background writers continuously attempting full-cache SetWithoutEviction.
	stop := make(chan struct{})
	var writers sync.WaitGroup
	for w := 0; w < 4; w++ {
		wid := w
		writers.Go(func() {
			d := newBenchData(64)
			defer d.Release()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				k := fscache.CacheKey{Path: "miss", Offset: int64(wid*1_000_000 + i), Sz: 64}
				_, _ = dc.SetWithoutEviction(ctx, k, d, func() bool { return true })
			}
		})
	}

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			v, ok := dc.Get(ctx, hotKeys[i&63])
			if ok {
				v.Release()
			}
			i++
		}
	})
	b.StopTimer()
	close(stop)
	writers.Wait()
}
