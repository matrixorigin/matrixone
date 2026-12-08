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
				case 3, 4:
					d := newBenchData(64)
					_, _ = dc.Set(ctx, key, d)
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
