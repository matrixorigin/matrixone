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
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

// value counts its references and records a retain or release after its last release.
type value struct {
	id     int
	refs   atomic.Int32
	freed  atomic.Bool
	misuse *atomic.Int32
}

func newValue(id int, misuse *atomic.Int32) *value {
	v := &value{id: id, misuse: misuse}
	v.refs.Store(1)
	return v
}

func (v *value) Retain() {
	if v.freed.Load() {
		v.misuse.Add(1)
	}
	v.refs.Add(1)
}

func (v *value) Release() {
	n := v.refs.Add(-1)
	if n < 0 {
		v.misuse.Add(1)
	}
	if n == 0 {
		v.freed.Store(true)
	}
}

func hashInt(k int) uint64 { return uint64(k) * 0x9e3779b97f4a7c15 }

func newCache(capacity int64, opts ...func(*Options[int, *value])) *Cache[int, *value] {
	o := Options[int, *value]{Capacity: func() int64 { return capacity }, Hash: hashInt}
	for _, f := range opts {
		f(&o)
	}
	return New(o)
}

func (ix *indexShard[K, V]) residents(yield func(K, *entry[K, V]) bool) {
	for i := range ix.buckets {
		for _, slot := range ix.buckets[i] {
			if slot.e != nil && !yield(slot.e.key, slot.e) {
				return
			}
		}
	}
	for k, e := range ix.overflow {
		if !yield(k, e) {
			return
		}
	}
}

func liveBytes(c *Cache[int, *value]) int64 {
	var indexed, queued int64
	for i := range c.policy {
		ps := &c.policy[i]
		ps.mu.Lock()
		queued += ps.window.bytes + ps.probation.bytes + ps.protected.bytes
		ps.mu.Unlock()
	}
	for i := range c.index {
		ix := &c.index[i]
		ix.mu.Lock()
		for _, e := range ix.residents {
			indexed += e.size
		}
		ix.mu.Unlock()
	}
	if indexed != queued {
		panic(fmt.Sprintf("index holds %d bytes, queues %d", indexed, queued))
	}
	return indexed
}

func TestIndexShardGrowth(t *testing.T) {
	c := newIntCache(1<<20, shardInt)
	t.Cleanup(func() { c.EvictTo(context.Background(), 0) })
	require.False(t, c.Contains(0))
	empty := c.index[0].bucket(0)
	for i := range c.index {
		require.Same(t, empty, c.index[i].bucket(0))
	}

	// Fill both buckets of one shard. The even keys will still collide
	// after two splits, so the first overflow must survive the next split.
	ix := c.indexOf(0)
	keys := []int{0, 16, 32, 48, 1, 3, 5, 7, 64, 80}
	for i, k := range keys {
		inserted, _ := c.Set(k*IndexShards, intValue(k), 1)
		require.True(t, inserted)
		if i == 7 {
			require.Len(t, ix.buckets, 2)
			require.Empty(t, ix.overflow)
		}
	}
	require.Len(t, ix.buckets, 8)
	require.Len(t, ix.overflow, 2)
	require.Zero(t, *empty)
	c.Delete(0)
	for _, k := range keys[1:] {
		v, _, ok, err := c.Get(k*IndexShards, nil)
		require.NoError(t, err)
		require.True(t, ok)
		v.Release()
		require.Equal(t, intValue(k), v)
	}
	c.Delete(64 * IndexShards)
	require.False(t, c.Contains(64*IndexShards))
	require.Len(t, ix.overflow, 1)
	require.EqualValues(t, len(keys)-2, c.Used())
}

func TestSetRechecksAfterInterveningInsert(t *testing.T) {
	var misuse atomic.Int32
	first, second := newValue(1, &misuse), newValue(2, &misuse)
	defer first.Release()
	defer second.Release()

	// Publish the same key between the outer Set's initial miss and its
	// publication. The second Set wins and keeps the only cache reference.
	var c *Cache[int, *value]
	intervene := true
	c = newCache(100, func(o *Options[int, *value]) {
		o.Admission = func(int64) (int64, bool) {
			if intervene {
				intervene = false
				inserted, _ := c.Set(1, second, 2)
				require.True(t, inserted)
			}
			return 0, false
		}
	})
	defer c.EvictTo(context.Background(), 0)
	inserted, rejected := c.Set(1, first, 1)
	require.False(t, inserted)
	require.False(t, rejected)
	require.EqualValues(t, 2, c.Used())
	require.EqualValues(t, 1, first.refs.Load())
	require.EqualValues(t, 2, second.refs.Load())
	c.Delete(1)
	require.EqualValues(t, 1, second.refs.Load())
	require.Zero(t, c.Used())
	require.Zero(t, misuse.Load())
}

func TestIndexCollisions(t *testing.T) {
	var misuse atomic.Int32
	c := newCache(100, func(o *Options[int, *value]) {
		// Five identical hashes fill a bucket and overflow it. The other
		// keys share the shard but have distinct hashes.
		o.Hash = func(k int) uint64 { return uint64(max(0, k-4)) * IndexShards }
		o.Group = func(k int) string { return fmt.Sprint(k % 2) }
	})
	t.Cleanup(func() { c.EvictTo(context.Background(), 0) })
	var values [10]*value
	for k := range values {
		v := newValue(k, &misuse)
		values[k] = v
		inserted, _ := c.Set(k, v, 1)
		v.Release()
		require.True(t, inserted)
	}
	require.False(t, c.Contains(-1), "absent key with the same hash")
	for k, want := range values {
		got, _, ok, err := c.Get(k, nil)
		require.NoError(t, err)
		require.True(t, ok)
		got.Release()
		require.Same(t, want, got)
	}

	// A hole in the bucket must neither hide the overflow entry nor
	// allow a duplicate publication.
	c.Delete(0)
	require.True(t, values[0].freed.Load())
	inserted, _ := c.Set(4, values[1], 1)
	require.False(t, inserted)
	before, ok := c.CurrentSeq(4)
	require.True(t, ok)
	replacement := newValue(10, &misuse)
	replaced := c.Replace(4, replacement, 2)
	replacement.Release()
	require.True(t, replaced)
	require.True(t, values[4].freed.Load())
	after, ok := c.CurrentSeq(4)
	require.True(t, ok)
	require.Greater(t, after, before)

	c.DeleteGroup("0")
	require.True(t, replacement.freed.Load())
	for k := range values {
		require.Equal(t, k%2 == 1, c.Contains(k))
	}
	require.EqualValues(t, 5, c.Used())
	require.Zero(t, c.EvictTo(context.Background(), 0))
	require.Zero(t, liveBytes(c))
	for _, v := range values {
		require.Zero(t, v.refs.Load())
	}
	require.Zero(t, misuse.Load())
}

func TestTryGet(t *testing.T) {
	t.Run("lookup and admission", func(t *testing.T) {
		var misuse atomic.Int32
		c := newCache(100)
		v := newValue(1, &misuse)
		t.Cleanup(func() {
			c.Delete(1)
			v.Release()
			require.Zero(t, misuse.Load())
		})
		inserted, _ := c.Set(1, v, 10)
		require.True(t, inserted)
		ix := c.indexOf(hashInt(1))
		entry := ix.lookup(hashInt(1), 1)
		var admitted, released int
		admit := func(size int64) (func(), error) {
			admitted++
			require.EqualValues(t, 10, size)
			return func() { released++ }, nil
		}

		got, release, ok, err := c.TryGet(2, admit)
		require.NoError(t, err)
		require.False(t, ok)
		require.Nil(t, got)
		require.Nil(t, release)
		func() {
			ix.mu.Lock()
			defer ix.mu.Unlock()
			got, release, ok, err = c.TryGet(1, admit)
			require.NoError(t, err)
			require.False(t, ok, "a contended lookup must return while the shard is held")
			require.Nil(t, got)
			require.Nil(t, release)
		}()
		require.Zero(t, admitted)
		require.Equal(t, int32(2), v.refs.Load())
		require.Zero(t, entry.freq.Load())

		got, release, ok, err = c.TryGet(1, admit)
		require.NoError(t, err)
		require.True(t, ok)
		require.Same(t, v, got)
		require.Equal(t, int32(3), v.refs.Load())
		require.Equal(t, int32(1), entry.freq.Load())
		require.NotNil(t, release)
		release()
		got.Release()
		require.Equal(t, 1, admitted)
		require.Equal(t, 1, released)

		got, release, ok, err = c.Get(1, nil)
		require.NoError(t, err)
		require.True(t, ok)
		require.Nil(t, release)
		got.Release()
		require.Equal(t, int32(2), entry.freq.Load(), "Get and TryGet update the same frequency")
		denied := errors.New("admission denied")
		got, release, ok, err = c.TryGet(1, func(int64) (func(), error) {
			return func() { released++ }, denied
		})
		require.ErrorIs(t, err, denied)
		require.False(t, ok)
		require.Nil(t, got)
		require.Nil(t, release)
		require.Equal(t, 2, released)
		require.Equal(t, int32(2), v.refs.Load())
		require.Equal(t, int32(2), entry.freq.Load(), "failed admission must not update frequency")
	})

	t.Run("a miss counts the lookup", func(t *testing.T) {
		c := newCache(100)
		before := c.sketch.estimate(hashInt(2))
		got, release, ok, err := c.TryGet(2, func(int64) (func(), error) {
			t.Fatal("admission must not run for a miss")
			return nil, nil
		})
		require.NoError(t, err)
		require.False(t, ok)
		require.Nil(t, got)
		require.Nil(t, release)
		require.Equal(t, before+1, c.sketch.estimate(hashInt(2)))
	})

	for _, operation := range []string{"delete", "replace", "evict"} {
		t.Run("retained after "+operation, func(t *testing.T) {
			var misuse atomic.Int32
			c := newCache(100)
			original, replacement := newValue(1, &misuse), newValue(2, &misuse)
			t.Cleanup(func() {
				c.EvictTo(context.Background(), 0)
				original.Release()
				replacement.Release()
				require.Zero(t, misuse.Load())
			})
			inserted, _ := c.Set(1, original, 10)
			require.True(t, inserted)
			got, release, ok, err := c.TryGet(1, nil)
			require.NoError(t, err)
			require.True(t, ok)
			require.Nil(t, release)
			t.Cleanup(got.Release)
			done := make(chan bool, 1)
			go func() {
				switch operation {
				case "delete":
					c.Delete(1)
					done <- true
				case "replace":
					done <- c.Replace(1, replacement, 10)
				case "evict":
					done <- c.EvictTo(context.Background(), 0) == 0
				}
			}()
			require.True(t, <-done)
			require.Same(t, original, got)
			require.False(t, got.freed.Load())
			require.Equal(t, int32(2), got.refs.Load(), "caller and initial owner still hold the original")
		})
	}
}

// The cache retains each value it caches and releases it once it leaves, whatever the way;
// a Get retains for the caller. Used is the bytes of the cached values at every step. None of
// it needs a notification.
func TestLifetimeAndAccounting(t *testing.T) {
	var misuse atomic.Int32
	c := newCache(1000)
	a, b, d := newValue(1, &misuse), newValue(2, &misuse), newValue(3, &misuse)

	inserted, rejected := c.Set(1, a, 100)
	require.True(t, inserted)
	require.False(t, rejected)
	require.Equal(t, int32(2), a.refs.Load(), "the cache holds its own reference")
	inserted, _ = c.Set(1, b, 100)
	require.False(t, inserted, "a cached key keeps its value")
	require.Equal(t, int32(1), b.refs.Load())
	require.Equal(t, int64(100), c.Used())

	got, release, ok, err := c.Get(1, nil)
	require.NoError(t, err)
	require.True(t, ok)
	require.Nil(t, release)
	require.Same(t, a, got)
	require.Equal(t, int32(3), a.refs.Load(), "a Get retains for the caller")
	got.Release()

	require.Equal(t, c.Used(), liveBytes(c))

	c.Delete(1)
	require.Equal(t, int64(0), c.Used(), "Delete gives the bytes back at once")
	require.Equal(t, int32(1), a.refs.Load(), "Delete releases the value")
	require.False(t, c.Contains(1))
	c.Delete(1)
	inserted, _ = c.Set(1, d, 300)
	require.True(t, inserted)
	require.Equal(t, int64(300), c.Used())
	c.Delete(1)

	for i := 0; i < 20; i++ {
		c.Set(i, newValue(i, &misuse), 100)
		require.LessOrEqual(t, c.Used(), int64(1000))
		require.Equal(t, c.Used(), liveBytes(c))
	}
	require.Equal(t, int64(0), c.EvictTo(context.Background(), 0))
	require.Zero(t, misuse.Load())
	a.Release()
	b.Release()
	d.Release()
	require.True(t, a.freed.Load() && b.freed.Load() && d.freed.Load())
}

// A value bigger than the capacity is not cached; a Set that leaves the cache over capacity
// evicts before it returns, so the cache never stays over capacity.
func TestSetEvictsWithinCapacity(t *testing.T) {
	var misuse atomic.Int32
	c := newCache(1000)
	v := newValue(0, &misuse)
	inserted, _ := c.Set(0, v, 1001)
	require.False(t, inserted)
	require.Equal(t, int32(1), v.refs.Load())
	values := make([]*value, 50)
	for i := range values {
		values[i] = newValue(i, &misuse)
		inserted, _ := c.Set(i, values[i], 64)
		require.True(t, inserted)
		require.LessOrEqual(t, c.Used(), int64(1000))
	}
	cached := 0
	for i, v := range values {
		if c.Contains(i) {
			cached++
			require.Equal(t, int32(2), v.refs.Load())
		} else {
			require.Equal(t, int32(1), v.refs.Load(), "an evicted value is released")
		}
	}
	require.Equal(t, c.Used(), int64(cached*64))
	require.Zero(t, misuse.Load())
}

// A key looked up often survives a scan of keys never looked up: they compete with it on
// frequency and lose.
func TestScanResistance(t *testing.T) {
	var misuse atomic.Int32
	const capacity = 64 << 20
	c := newCache(capacity)
	hot := make([]int, 64)
	for i := range hot {
		hot[i] = -1 - i
		c.Set(hot[i], newValue(hot[i], &misuse), 64<<10)
		for range 2 {
			v, _, _, _ := c.Get(hot[i], nil)
			v.Release()
		}
	}
	for i := 0; i < 4096; i++ {
		c.Set(i, newValue(i, &misuse), 64<<10)
	}
	for _, k := range hot {
		require.True(t, c.Contains(k), "hot key %d survives the scan", k)
	}
	require.LessOrEqual(t, c.Used(), int64(capacity))
	c.EvictTo(context.Background(), 0)
	require.Zero(t, misuse.Load())
}

// A loop of lookups over twice the capacity keeps a stable half of it cached, as an optimal
// cache does: its keys are all seen as often, and a tie keeps the cached one. A cache that
// orders only by recency (FIFO, LRU, S3-FIFO) misses every read of such a loop.
func TestLoopLargerThanCache(t *testing.T) {
	var misuse atomic.Int32
	const keys, size = 200, 10
	c := newCache(keys / 2 * size)
	hits := 0
	for pass := 0; pass < 4; pass++ {
		for k := 0; k < keys; k++ {
			if v, _, ok, _ := c.Get(k, nil); ok {
				v.Release()
				if pass == 3 {
					hits++
				}
				continue
			}
			v := newValue(k, &misuse)
			c.Set(k, v, size)
			v.Release()
		}
	}
	require.GreaterOrEqual(t, hits, keys/2-2, "about half the loop hits")
	c.EvictTo(context.Background(), 0)
	require.Zero(t, misuse.Load())
}

// Admission rejects a new key that would take the cache over the target, admits a key looked
// up at least admissionFrequency times recently by evicting older ones, and leaves a cached
// key alone.
func TestAdmission(t *testing.T) {
	var misuse atomic.Int32
	var target atomic.Int64
	target.Store(-1)
	c := newCache(1000, func(o *Options[int, *value]) {
		o.Admission = func(int64) (int64, bool) { t := target.Load(); return t, t >= 0 }
	})
	for i := 0; i < 10; i++ {
		c.Set(i, newValue(i, &misuse), 100)
	}
	require.Equal(t, int64(900), c.Used(), "main's share, 990 bytes, holds nine; the window none")
	target.Store(c.Used())

	v := newValue(100, &misuse)
	inserted, rejected := c.Set(100, v, 100)
	require.False(t, inserted)
	require.True(t, rejected, "a key not looked up is rejected")
	require.Equal(t, int32(1), v.refs.Load())

	for range admissionFrequency {
		_, _, ok, _ := c.Get(101, nil)
		require.False(t, ok)
	}
	inserted, rejected = c.Set(101, newValue(101, &misuse), 100)
	require.True(t, inserted, "a key looked up often is admitted")
	require.False(t, rejected)
	require.LessOrEqual(t, c.Used(), target.Load())

	inserted, rejected = c.Set(101, newValue(101, &misuse), 100)
	require.False(t, inserted, "a cached key keeps its value")
	require.False(t, rejected)
	c.EvictTo(context.Background(), 0)
	require.Zero(t, misuse.Load())
}

// reservations gives a test cache Reserved and Claim hooks over the bytes reserved per value.
func reservations(held map[*value]int64) func(o *Options[int, *value]) {
	return func(o *Options[int, *value]) {
		o.Reserved = func(v *value) int64 { return held[v] }
		o.Claim = func(v *value) int64 {
			n := held[v]
			delete(held, v)
			return n
		}
	}
}

// A value set after its bytes were reserved claims them: Used counts them once, from the
// reservation on, and the entry gives them back when it leaves. Reserved bytes never set are
// given back by Unreserve.
func TestReservationClaimedOnSet(t *testing.T) {
	var misuse atomic.Int32
	held := map[*value]int64{}
	c := newCache(100, reservations(held))

	v1 := newValue(1, &misuse)
	require.True(t, c.Reserve(30, c.Capacity()))
	held[v1] = 30
	require.Equal(t, int64(30), c.Used())
	require.False(t, c.Reserve(80, c.Capacity()), "over the limit with the reservation")
	inserted, _ := c.Set(1, v1, 30)
	require.True(t, inserted)
	require.Equal(t, int64(30), c.Used(), "claimed, not charged again")
	require.Empty(t, held)

	// A value larger than its reservation is charged the rest; a smaller one gives back the
	// difference.
	v2, v3 := newValue(2, &misuse), newValue(3, &misuse)
	require.True(t, c.Reserve(10, c.Capacity()))
	held[v2] = 10
	c.Set(2, v2, 20)
	require.Equal(t, int64(50), c.Used())
	require.True(t, c.Reserve(20, c.Capacity()))
	held[v3] = 20
	c.Set(3, v3, 5)
	require.Equal(t, int64(55), c.Used())

	// A key already cached claims nothing: the reservation stays for its owner to give back.
	v4 := newValue(1, &misuse)
	require.True(t, c.Reserve(30, c.Capacity()))
	held[v4] = 30
	inserted, _ = c.Set(1, v4, 30)
	require.False(t, inserted)
	require.Equal(t, int64(30), held[v4])
	c.Unreserve(held[v4])
	require.Equal(t, int64(55), c.Used())

	c.EvictTo(context.Background(), 0)
	require.Zero(t, c.Used())
	require.Zero(t, misuse.Load())
}

// Reservations and the Sets that claim them never count a reservation twice, so Used stays
// exact under concurrency without a lock around the handoff.
func TestReservationHandoffConcurrent(t *testing.T) {
	var misuse atomic.Int32
	var mu sync.Mutex
	held := map[*value]int64{}
	c := newCache(1<<30, func(o *Options[int, *value]) {
		o.Reserved = func(v *value) int64 { mu.Lock(); defer mu.Unlock(); return held[v] }
		o.Claim = func(v *value) int64 {
			mu.Lock()
			defer mu.Unlock()
			n := held[v]
			delete(held, v)
			return n
		}
	})
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				k := g*1000 + i
				v := newValue(k, &misuse)
				require.True(t, c.Reserve(16, c.Capacity()))
				mu.Lock()
				held[v] = 16
				mu.Unlock()
				if i%3 == 0 {
					mu.Lock()
					delete(held, v)
					mu.Unlock()
					c.Unreserve(16)
					continue
				}
				c.Set(k, v, 16)
			}
		}(g)
	}
	wg.Wait()
	cached := int64(0)
	for g := 0; g < 8; g++ {
		for i := 0; i < 500; i++ {
			if c.Contains(g*1000 + i) {
				cached += 16
			}
		}
	}
	require.Equal(t, cached, c.Used())
	c.EvictTo(context.Background(), 0)
	require.Zero(t, c.Used())
	require.Zero(t, misuse.Load())
}

// DeleteGroup removes exactly the keys of a group.
func TestDeleteGroup(t *testing.T) {
	var misuse atomic.Int32
	c := newCache(1<<20, func(o *Options[int, *value]) {
		o.Group = func(k int) string { return fmt.Sprint(k % 3) }
	})
	values := map[int]*value{}
	for i := 0; i < 300; i++ {
		values[i] = newValue(i, &misuse)
		c.Set(i, values[i], 10)
	}
	c.DeleteGroup("1")
	c.DeleteGroup("missing")
	for i, v := range values {
		require.Equal(t, i%3 != 1, c.Contains(i), i)
		if i%3 == 1 {
			require.Equal(t, int32(1), v.refs.Load())
		}
	}
	require.Equal(t, int64(200*10), c.Used())
	require.Equal(t, c.Used(), liveBytes(c))
}

// Notifications are optional: each cached value is notified inserted once and removed once,
// with the reason, while still referenced.
func TestNotifications(t *testing.T) {
	var misuse atomic.Int32
	inserts, removes := map[uint64]int{}, map[uint64]Reason{}
	c := newCache(250, func(o *Options[int, *value]) {
		o.OnInsert = func(_ int, v *value, _ int64, seq uint64) {
			require.False(t, v.freed.Load())
			inserts[seq]++
		}
		o.OnRemove = func(_ int, v *value, _ int64, seq uint64, reason Reason) {
			require.False(t, v.freed.Load())
			require.Equal(t, 1, inserts[seq], "removed after inserted")
			_, again := removes[seq]
			require.False(t, again)
			removes[seq] = reason
		}
	})
	deleted := -1
	for i := 0; i < 5; i++ {
		c.Set(i, newValue(i, &misuse), 100)
	}
	for i := 0; i < 5 && deleted < 0; i++ {
		if c.Contains(i) {
			deleted = i
		}
	}
	c.Delete(deleted)
	c.EvictTo(context.Background(), 0)
	require.Len(t, removes, len(inserts))
	reasons := map[Reason]int{}
	for _, r := range removes {
		reasons[r]++
	}
	require.Equal(t, map[Reason]int{Evicted: 4, Deleted: 1}, reasons)
	require.Zero(t, misuse.Load())
}

// Concurrent sets, gets, replaces, deletes and evictions never use a value after its last
// release, never leak a reference, and leave Used equal to the bytes of the cached values.
func TestConcurrentLifetime(t *testing.T) {
	var misuse atomic.Int32
	var notified atomic.Int64
	c := newCache(64<<10, func(o *Options[int, *value]) {
		o.Group = func(k int) string { return fmt.Sprint(k % 7) }
		o.OnInsert = func(k int, v *value, _ int64, seq uint64) {
			if v.freed.Load() || seq == 0 {
				misuse.Add(1)
			}
			notified.Add(1)
		}
		o.OnRemove = func(_ int, v *value, _ int64, _ uint64, _ Reason) {
			if v.freed.Load() {
				misuse.Add(1)
			}
			notified.Add(-1)
		}
	})
	var all sync.Map
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			r := rand.New(rand.NewSource(seed))
			for i := 0; i < 20000; i++ {
				k := r.Intn(512)
				switch op := r.Intn(10); {
				case op < 4:
					v := newValue(k, &misuse)
					all.Store(v, struct{}{})
					c.Set(k, v, int64(64+r.Intn(1024)))
				case op < 8:
					if v, _, ok, _ := c.Get(k, nil); ok {
						if v.freed.Load() || v.id != k {
							misuse.Add(1)
						}
						v.Release()
					}
				case op == 8:
					c.EvictTo(context.Background(), int64(r.Intn(64<<10)))
				default:
					if r.Intn(20) == 0 {
						c.DeleteGroup(fmt.Sprint(k % 7))
					} else {
						c.Delete(k)
					}
				}
			}
		}(int64(g))
	}
	wg.Wait()
	require.Equal(t, c.Used(), liveBytes(c))
	require.LessOrEqual(t, c.Used(), int64(64<<10))
	require.Equal(t, int64(0), c.EvictTo(context.Background(), 0))
	require.Zero(t, notified.Load(), "every insertion notified is removed and notified once")
	all.Range(func(k, _ any) bool {
		v := k.(*value)
		require.Equal(t, int32(1), v.refs.Load(), "value %d keeps only its creator's reference", v.id)
		return true
	})
	require.Zero(t, misuse.Load())
}
