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
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/stretchr/testify/require"
)

func TestEvictAndReserveLimits(t *testing.T) {
	ctx, stats := perfcounter.WithScanReadStats(t.Context())
	c := newCache(2)
	// The no-op and oversized requests must not acquire the evictor.
	c.evictor.Lock()
	require.True(t, c.EvictAndReserve(ctx, 0, -1))
	require.True(t, c.EvictAndReserve(ctx, -1, -2))
	require.False(t, c.EvictAndReserve(ctx, 3, 2))
	c.evictor.Unlock()
	require.Zero(t, c.Used())
	require.Zero(t, stats.Load(perfcounter.EvictionLockCount))

	var misuse atomic.Int32
	v := newValue(0, &misuse)
	inserted, _ := c.Set(0, v, 1)
	v.Release()
	require.True(t, inserted)
	t.Cleanup(func() { c.Delete(0) })

	require.True(t, c.EvictAndReserve(ctx, 1, 2))
	require.True(t, c.Contains(0), "existing room avoids eviction")
	require.Equal(t, int64(2), c.Used())
	c.Unreserve(1)
}

func TestDataCacheEvictAndReserveClampsCapacity(t *testing.T) {
	var capacity int64 = 2
	d := NewDataCache(DataOptions{Capacity: func() int64 { return capacity }})
	require.True(t, d.Reserve(1, 2))
	capacity = 1
	require.False(t, d.EvictAndReserve(t.Context(), 1, 2), "honor the smaller capacity")
	require.Equal(t, int64(1), d.Used())
	d.Unreserve(1)
	ctx, stats := perfcounter.WithScanReadStats(t.Context())
	require.False(t, d.EvictAndReserve(ctx, 2, 2), "reject an oversized request before locking")
	require.False(t, d.EvictAndReserve(ctx, 1, 0), "honor the smaller limit")
	require.True(t, d.EvictAndReserve(ctx, 0, -1), "non-positive requests are no-ops")
	require.Zero(t, stats.Load(perfcounter.EvictionLockCount))
	require.Zero(t, d.Used())
}

func TestEvictAndReserveCapacityShrink(t *testing.T) {
	t.Run("between precheck and lock acquisition", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		ctx, stats := perfcounter.WithScanReadStats(ctx)
		var capacity atomic.Int64
		capacity.Store(2)
		sampled := make(chan struct{})
		var firstSample atomic.Bool
		d := NewDataCache(DataOptions{Capacity: func() int64 {
			limit := capacity.Load()
			if firstSample.CompareAndSwap(false, true) {
				close(sampled)
			}
			return limit
		}})

		d.c.evictor.Lock()
		result := make(chan bool, 1)
		go func() { result <- d.EvictAndReserve(ctx, 2, 2) }()
		select {
		case <-sampled:
			capacity.Store(1)
		case <-ctx.Done():
			d.c.evictor.Unlock()
			t.Fatal("capacity precheck did not run")
		}
		d.c.evictor.Unlock()
		select {
		case reserved := <-result:
			require.False(t, reserved)
		case <-ctx.Done():
			t.Fatal("reservation did not return")
		}
		require.Zero(t, d.Used())
		require.Equal(t, int64(1), stats.Load(perfcounter.EvictionLockCount))
		require.Zero(t, stats.Load(perfcounter.EvictionRetryCount))
	})

	const capacity, want = evictBatch + 3, evictBatch + 1
	for _, tc := range []struct {
		name       string
		shrunk     int64
		wantEvicts int
		success    bool
	}{
		{name: "lower target on the next batch", shrunk: want + 1, wantEvicts: evictBatch + 2, success: true},
		{name: "reject oversized request on the next batch", shrunk: want - 1, wantEvicts: evictBatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, stats := perfcounter.WithScanReadStats(t.Context())
			limit := int64(capacity)
			var misuse atomic.Int32
			var removed int
			c := newCache(capacity, func(o *Options[int, *value]) {
				o.Capacity = func() int64 { return limit }
				o.OnRemove = func(_ int, _ *value, _ int64, _ uint64, _ Reason) {
					removed++
					if removed == 1 {
						limit = tc.shrunk
					}
				}
			})
			t.Cleanup(func() { c.EvictTo(context.Background(), 0) })
			for i := range capacity {
				v := newValue(i, &misuse)
				inserted, _ := c.Set(i, v, 1)
				v.Release()
				require.True(t, inserted)
			}

			require.Equal(t, tc.success, c.EvictAndReserve(ctx, want, capacity))
			require.Equal(t, tc.wantEvicts, removed)
			require.Equal(t, int64(2), stats.Load(perfcounter.EvictionLockCount))
			require.Zero(t, stats.Load(perfcounter.EvictionRetryCount))
			if tc.success {
				require.Equal(t, tc.shrunk, c.Used())
				c.Unreserve(want)
			}
			require.Equal(t, int64(capacity-tc.wantEvicts), c.Used())
			require.Zero(t, c.EvictTo(ctx, 0), "only the remaining residents were charged")
			require.Zero(t, misuse.Load())
		})
	}
}

func TestEvictAndReserveUnreachable(t *testing.T) {
	for _, unqueued := range []bool{false, true} {
		name := "active reservation"
		if unqueued {
			name = "unqueued insert"
		}
		t.Run(name, func(t *testing.T) {
			var misuse atomic.Int32
			var c *Cache[int, *value]
			check := func() {
				require.Equal(t, int64(2), c.Used())
				require.False(t, c.EvictAndReserve(t.Context(), 2, 2))
				require.True(t, c.Contains(0), "the queued resident must survive")
				require.Equal(t, int64(2), c.Used())
			}
			c = newCache(2, func(o *Options[int, *value]) {
				o.OnInsert = func(key int, _ *value, _ int64, _ uint64) {
					if key == 1 {
						check()
					}
				}
			})
			t.Cleanup(func() { c.EvictTo(context.Background(), 0) })
			insert := func(key int) {
				v := newValue(key, &misuse)
				defer v.Release()
				inserted, _ := c.Set(key, v, 1)
				require.True(t, inserted)
			}
			insert(0)
			if unqueued {
				insert(1)
			} else {
				require.True(t, c.Reserve(1, 2))
				defer c.Unreserve(1)
				check()
			}
		})
	}
}

func TestEvictAndReserveConcurrentRelease(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var c *Cache[int, *value]
	var misuse atomic.Int32
	c = newCache(1, func(o *Options[int, *value]) {
		o.OnRemove = func(_ int, v *value, _ int64, _ uint64, _ Reason) {
			if c.evictor.TryLock() {
				c.evictor.Unlock()
			} else {
				t.Error("evictor is held during OnRemove")
			}
			require.Equal(t, int32(1), v.refs.Load())
			competing := make(chan bool, 1)
			go func() { competing <- c.Reserve(1, 1) }()
			if <-competing {
				c.Unreserve(1)
				t.Error("concurrent Reserve took space before cleanup")
			}
			cancel()
		}
	})
	v := newValue(0, &misuse)
	inserted, _ := c.Set(0, v, 1)
	v.Release()
	require.True(t, inserted)
	require.True(t, c.EvictAndReserve(ctx, 1, 1), "cancellation during cleanup must return the charge")
	require.ErrorIs(t, ctx.Err(), context.Canceled)
	require.True(t, v.freed.Load(), "last reference released before return")
	require.Equal(t, int64(1), c.Used())
	c.Unreserve(1)
	require.Zero(t, c.Used())
	require.Zero(t, misuse.Load())
}

func TestEvictAndReserveBatches(t *testing.T) {
	const capacity = evictBatch + 2
	for _, tc := range []struct {
		name       string
		cancelAt   int
		wantEvicts int
		wantLocks  int64
		success    bool
	}{
		{name: "complete", wantEvicts: capacity - 1, wantLocks: 2, success: true},
		{name: "canceled before eviction", cancelAt: -1},
		{name: "canceled during first release", cancelAt: 1, wantEvicts: evictBatch, wantLocks: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, stats := perfcounter.WithScanReadStats(t.Context())
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			var misuse atomic.Int32
			var notified int
			c := newCache(capacity, func(o *Options[int, *value]) {
				o.OnRemove = func(_ int, _ *value, _ int64, _ uint64, _ Reason) {
					notified++
					if notified == tc.cancelAt {
						cancel()
					}
				}
			})
			t.Cleanup(func() { c.EvictTo(context.Background(), 0) })
			var values [capacity]*value
			for i := range values {
				v := newValue(i, &misuse)
				inserted, _ := c.Set(i, v, 1)
				v.Release()
				require.True(t, inserted)
				values[i] = v
			}
			if tc.cancelAt == -1 {
				cancel()
			}
			require.Equal(t, tc.success, c.EvictAndReserve(ctx, capacity-1, capacity))
			require.Equal(t, tc.wantEvicts, notified)
			require.Equal(t, tc.wantLocks, stats.Load(perfcounter.EvictionLockCount))
			require.Zero(t, stats.Load(perfcounter.EvictionRetryCount))
			for i, v := range values {
				require.Equal(t, i < tc.wantEvicts, v.freed.Load(), "value %d", i)
			}
			if tc.success {
				require.Equal(t, int64(capacity), c.Used())
				c.Unreserve(capacity - 1)
			}
			require.Equal(t, int64(capacity-tc.wantEvicts), c.Used())
			require.Zero(t, misuse.Load())
		})
	}
}

func TestEvictAndReserveCallbackPanicRollsBack(t *testing.T) {
	var misuse atomic.Int32
	c := newCache(2, func(o *Options[int, *value]) {
		o.OnRemove = func(int, *value, int64, uint64, Reason) { panic("removal callback") }
	})
	a, b := newValue(0, &misuse), newValue(1, &misuse)
	for i, v := range []*value{a, b} {
		inserted, _ := c.Set(i, v, 1)
		v.Release()
		require.True(t, inserted)
	}
	require.PanicsWithValue(t, "removal callback", func() { c.EvictAndReserve(t.Context(), 2, 2) })
	require.True(t, a.freed.Load())
	require.True(t, b.freed.Load())
	require.Zero(t, c.Used())
	require.Zero(t, misuse.Load())
}

// Each benchmark value is published once, so its pending charge has one owner.
type evictReserveBenchmarkValue struct{ pending int64 }

func (*evictReserveBenchmarkValue) Retain()  {}
func (*evictReserveBenchmarkValue) Release() {}

func BenchmarkEvictAndReserveParallel(b *testing.B) {
	const capacity = 128
	for _, atomicEviction := range []bool{false, true} {
		name := "evict_then_reserve"
		if atomicEviction {
			name = "evict_and_reserve"
		}
		b.Run(name, func(b *testing.B) {
			c := New(Options[int, *evictReserveBenchmarkValue]{
				Capacity: func() int64 { return capacity },
				Hash:     hashInt,
				Reserved: func(v *evictReserveBenchmarkValue) int64 { return v.pending },
				Claim: func(v *evictReserveBenchmarkValue) int64 {
					pending := v.pending
					v.pending = 0
					return pending
				},
				// Give other workers a chance to run during the release phase.
				OnRemove: func(int, *evictReserveBenchmarkValue, int64, uint64, Reason) { runtime.Gosched() },
			})
			for i := range capacity {
				c.Set(i, &evictReserveBenchmarkValue{}, 1)
			}
			var seq, retries, rejected atomic.Int64
			seq.Store(capacity)
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				ctx, stats := perfcounter.WithScanReadStats(context.Background())
				for pb.Next() {
					reserved := c.Reserve(1, capacity)
					if !reserved && atomicEviction {
						reserved = c.EvictAndReserve(ctx, 1, capacity)
					} else if !reserved {
						for pass := 0; !reserved; pass++ {
							if pass > 0 {
								stats.Add(perfcounter.EvictionRetryCount, 1)
							}
							if c.EvictToIfReachable(ctx, capacity-1) > capacity-1 {
								break
							}
							reserved = c.Reserve(1, capacity)
						}
					}
					if !reserved {
						rejected.Add(1)
						continue
					}
					if inserted, _ := c.Set(int(seq.Add(1)), &evictReserveBenchmarkValue{pending: 1}, 1); !inserted {
						b.Error("publishing a unique reserved value failed")
						c.Unreserve(1)
					}
				}
				retries.Add(stats.Load(perfcounter.EvictionRetryCount))
			})
			b.StopTimer()
			b.ReportMetric(float64(retries.Load())/float64(b.N), "retries/op")
			b.ReportMetric(float64(rejected.Load())/float64(b.N), "rejected/op")
			require.Equal(b, int64(capacity), c.Used())
			require.Zero(b, c.EvictTo(context.Background(), 0))
		})
	}
}
