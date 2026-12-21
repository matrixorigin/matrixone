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
	"fmt"
	"math"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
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

func liveBytes(c *Cache[int, *value]) int64 {
	var indexed, queued int64
	for i := range c.policy {
		ps := &c.policy[i]
		ps.mu.Lock()
		queued += ps.small.bytes + ps.main.bytes
		ps.mu.Unlock()
	}
	for i := range c.index {
		ix := &c.index[i]
		ix.mu.Lock()
		for _, e := range ix.index {
			indexed += e.size
		}
		ix.mu.Unlock()
	}
	if indexed != queued {
		panic(fmt.Sprintf("index holds %d bytes, queues %d", indexed, queued))
	}
	return indexed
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

// S3-FIFO: a key read more than once survives a scan of keys read once, which leave first;
// the key evicted last goes straight to the main queue when it is set again.
func TestScanResistanceAndGhost(t *testing.T) {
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
	require.False(t, c.Contains(0), "the oldest scanned key has left")

	k := -1
	for i := 4095; i >= 0 && k < 0; i-- {
		if !c.Contains(i) {
			k = i
		}
	}
	require.GreaterOrEqual(t, k, 0)
	ps, ix := c.policyOf(hashInt(k)), c.indexOf(hashInt(k))
	ps.mu.Lock()
	remembered := ps.ghost.contains(hashInt(k))
	ps.mu.Unlock()
	require.True(t, remembered)
	c.Set(k, newValue(k, &misuse), 64<<10)
	ps.mu.Lock()
	ix.mu.Lock()
	require.Equal(t, inMain, ix.index[k].queue)
	ix.mu.Unlock()
	ps.mu.Unlock()
	c.EvictTo(context.Background(), 0)
	require.Zero(t, misuse.Load())
}

// Admission rejects a new key that would take the cache over the target, admits a key the
// ghost remembers by evicting older ones, and leaves a cached key alone.
func TestAdmission(t *testing.T) {
	var misuse atomic.Int32
	var target atomic.Int64
	target.Store(-1)
	c := newCache(1000, func(o *Options[int, *value]) {
		o.Admission = func(int64) (int64, bool) { t := target.Load(); return t, t >= 0 }
	})
	for i := 0; i < 15; i++ {
		c.Set(i, newValue(i, &misuse), 100)
	}
	evicted := -1
	for i := 0; i < 15; i++ {
		if !c.Contains(i) {
			evicted = i
			break
		}
	}
	require.GreaterOrEqual(t, evicted, 0)
	target.Store(c.Used())

	v := newValue(100, &misuse)
	inserted, rejected := c.Set(100, v, 100)
	require.False(t, inserted)
	require.True(t, rejected)
	require.Equal(t, int32(1), v.refs.Load())

	inserted, rejected = c.Set(evicted, newValue(evicted, &misuse), 100)
	require.True(t, inserted, "a remembered key is admitted")
	require.False(t, rejected)
	require.LessOrEqual(t, c.Used(), target.Load())
	c.EvictTo(context.Background(), 0)
	require.Zero(t, misuse.Load())
}

// Reserve charges bytes into Used ahead of Set; Set claims the reservation without
// double-counting, and Unreserve returns unclaimed bytes.
func TestReserveAndClaim(t *testing.T) {
	var misuse atomic.Int32
	claimed := 0
	var c *Cache[int, *value]
	c = newCache(100, func(o *Options[int, *value]) {
		o.Reserved = func(v *value) int64 {
			if v.id > 0 {
				return 30
			}
			return 0
		}
		o.Claim = func(v *value) int64 {
			claimed++
			if v.id > 0 {
				v.id = -v.id
				return 30
			}
			return 0
		}
	})
	require.True(t, c.Reserve(30, 100))
	require.Equal(t, int64(30), c.Used())
	require.False(t, c.Reserve(80, 100), "cannot reserve over limit")
	require.Equal(t, int64(30), c.Used())

	v1 := newValue(1, &misuse)
	inserted, rejected := c.Set(1, v1, 30)
	require.True(t, inserted)
	require.False(t, rejected)
	require.Equal(t, 1, claimed)
	require.Equal(t, int64(30), c.Used(), "claimed reservation is not double-counted")

	// Unclaimed reservation is given back via Unreserve.
	require.True(t, c.Reserve(40, 100))
	require.Equal(t, int64(70), c.Used())
	c.Unreserve(40)
	require.Equal(t, int64(30), c.Used())

	// Setting an already-cached key does not claim the new value's reservation.
	require.True(t, c.Reserve(30, 100))
	vDup := newValue(2, &misuse)
	inserted, rejected = c.Set(1, vDup, 30)
	require.False(t, inserted)
	require.False(t, rejected)
	require.Equal(t, 1, claimed)
	c.Unreserve(30)
	require.Equal(t, int64(30), c.Used())

	c.EvictTo(context.Background(), 0)
	require.Zero(t, c.Used())
	require.Zero(t, misuse.Load())
}

func TestReplaceAccountingAtInt64Limit(t *testing.T) {
	const large = int64(1 << 62)
	for _, tc := range []struct {
		name     string
		capacity int64
		size     int64
		reserved int64
		other    int64
		wantOK   bool
	}{
		{name: "equal", capacity: large, size: large, wantOK: true},
		{name: "grow", capacity: math.MaxInt64, size: large + 1, wantOK: true},
		{name: "shrink", capacity: math.MaxInt64, size: large - 1, other: 1, wantOK: true},
		{name: "equal with reservation", capacity: math.MaxInt64, size: large, reserved: large - 1, wantOK: true},
		{name: "grow with reservation", capacity: math.MaxInt64, size: large + 1, reserved: 1, other: large - 2, wantOK: true},
		{name: "shrink with reservation", capacity: math.MaxInt64, size: large - 1, reserved: large - 1, wantOK: true},
		{name: "unrepresentable growth", capacity: math.MaxInt64, size: large + 1, other: large - 1},
		{name: "unrepresentable growth with reservation", capacity: math.MaxInt64, size: large + 2, reserved: 1, other: large - 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var misuse atomic.Int32
			old, next := newValue(1, &misuse), newValue(2, &misuse)
			pending := tc.reserved
			c := newCache(tc.capacity, func(o *Options[int, *value]) {
				o.Reserved = func(v *value) int64 {
					if v == next {
						return pending
					}
					return 0
				}
				o.Claim = func(v *value) int64 {
					bytes := pending
					pending = 0
					return bytes
				}
			})
			inserted, rejected := c.Set(1, old, large)
			require.True(t, inserted)
			require.False(t, rejected)
			require.True(t, c.Reserve(tc.reserved+tc.other, tc.capacity))
			seq, ok := c.CurrentSeq(1)
			require.True(t, ok)
			ps := c.policyOf(hashInt(1))
			queueHead := ps.small.head.Load()

			require.Equal(t, tc.wantOK, c.Replace(1, next, tc.size))
			resident, size := old, large
			if tc.wantOK {
				resident, size = next, tc.size
				require.Zero(t, pending)
				require.Equal(t, int32(1), old.refs.Load())
				require.Equal(t, int32(2), next.refs.Load())
			} else {
				current, ok := c.CurrentSeq(1)
				require.True(t, ok)
				require.Equal(t, seq, current)
				require.Equal(t, queueHead, ps.small.head.Load())
				require.Equal(t, tc.reserved, pending)
				require.Equal(t, int32(2), old.refs.Load())
				require.Equal(t, int32(1), next.refs.Load())
			}
			got, _, ok, err := c.Get(1, nil)
			require.NoError(t, err)
			require.True(t, ok)
			require.Same(t, resident, got)
			got.Release()
			require.Equal(t, size, liveBytes(c))
			require.Equal(t, size+tc.other+pending, c.Used())
			c.Delete(1)
			require.False(t, c.Contains(1))
			require.Equal(t, tc.other+pending, c.Used())
			c.Unreserve(tc.other + pending)
			require.Zero(t, c.Used())
			require.Zero(t, liveBytes(c))
			require.Equal(t, int32(1), old.refs.Load())
			require.Equal(t, int32(1), next.refs.Load())
			old.Release()
			next.Release()
			require.Zero(t, misuse.Load())
		})
	}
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
	for i := 0; i < 5; i++ {
		c.Set(i, newValue(i, &misuse), 100)
	}
	c.Delete(4)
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

func TestEvictionReachabilityConcurrentFill(t *testing.T) {
	var misuse atomic.Int32
	c := newCache(4)
	insert := func(key int) {
		v := newValue(key, &misuse)
		inserted, rejected := c.Set(key, v, 1)
		v.Release()
		require.True(t, inserted)
		require.False(t, rejected)
	}

	insert(1)
	require.True(t, c.Reserve(1, 4))

	// Queue another fill after the guard reads Used. The two residents
	// cannot offset the reservation at that earlier Used sample.
	c.evictor.Lock()
	used, reachable := c.evictionReachable(0, func() int64 {
		used := c.Used()
		insert(2)
		return used
	})
	c.evictor.Unlock()
	require.Equal(t, int64(2), used)
	require.False(t, reachable)
	require.False(t, c.EvictAndReserve(context.Background(), 4, 4))
	require.Equal(t, int64(3), c.Used())
	require.True(t, c.Contains(1))
	require.True(t, c.Contains(2))

	c.Unreserve(1)
	require.True(t, c.EvictAndReserve(context.Background(), 4, 4))
	c.Unreserve(4)
	require.Zero(t, c.Used())
	require.False(t, c.Contains(1))
	require.False(t, c.Contains(2))
	require.Zero(t, misuse.Load())
}

func TestEvictionReachabilityAfterReplacementCounterWrap(t *testing.T) {
	const residentSize = int64(1<<62 - 1)
	for _, tc := range []struct {
		name         string
		main         bool
		replacements int
	}{
		{"small", false, 4},
		{"main", true, 4},
		{"main after epoch rollover", true, 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var misuse atomic.Int32
			c := newCache(math.MaxInt64, func(o *Options[int, *value]) {
				o.Admission = func(int64) (int64, bool) { return residentSize, true }
			})
			old, next, ghost := newValue(1, &misuse), newValue(2, &misuse), newValue(3, &misuse)
			defer old.Release()
			defer next.Release()
			defer ghost.Release()

			inserted, _ := c.Set(3, ghost, 1)
			require.True(t, inserted)
			require.Zero(t, c.EvictTo(context.Background(), 0))
			if tc.main {
				inserted, _ = c.Set(1, old, 1)
				require.True(t, inserted)
				require.Zero(t, c.EvictTo(context.Background(), 0))
			}
			inserted, rejected := c.Set(1, old, residentSize)
			require.True(t, inserted)
			require.False(t, rejected)
			if tc.main {
				require.Equal(t, residentSize, c.mainBytes.Load())
			}
			require.True(t, c.Reserve(1, math.MaxInt64))

			// Complete the replacements between the guard's queue observations.
			c.evictor.Lock()
			used, reachable := c.evictionReachable(0, func() int64 {
				for range tc.replacements {
					require.False(t, c.Replace(1, next, math.MaxInt64))
				}
				return c.Used()
			})
			c.evictor.Unlock()
			require.Equal(t, residentSize+1, used)
			require.False(t, reachable)

			require.False(t, c.EvictAndReserve(context.Background(), math.MaxInt64, math.MaxInt64))
			require.Equal(t, residentSize+1, c.Used())
			inserted, rejected = c.Set(3, ghost, residentSize)
			require.False(t, inserted)
			require.True(t, rejected)
			got, _, ok, err := c.Get(1, nil)
			require.NoError(t, err)
			require.True(t, ok)
			require.Same(t, old, got)
			got.Release()
			require.False(t, c.Contains(3))
			require.Equal(t, residentSize, liveBytes(c))
			require.Equal(t, residentSize+1, c.Used())

			c.Unreserve(1)
			require.True(t, c.EvictAndReserve(context.Background(), math.MaxInt64, math.MaxInt64))
			c.Unreserve(math.MaxInt64)
			require.Zero(t, c.Used())
			require.False(t, c.Contains(1))
			require.Zero(t, misuse.Load())
		})
	}
}

// Under Admission pressure, a ghost hit whose size cannot fit even after evicting
// all queued entries (because non-evictable reservations occupy Used) must reject
// immediately without draining live resident entries.
func TestEvictAndPublishUnsatisfiableUnderPressurePreservesResidents(t *testing.T) {
	var misuse atomic.Int32
	var pressureTarget atomic.Int64
	c := newCache(200, func(o *Options[int, *value]) {
		o.Admission = func(int64) (int64, bool) {
			if target := pressureTarget.Load(); target > 0 {
				return target, true
			}
			return 0, false
		}
	})

	for i := 0; i < 4; i++ {
		inserted, rejected := c.Set(i, newValue(i, &misuse), 50)
		require.True(t, inserted)
		require.False(t, rejected)
	}
	c.EvictTo(context.Background(), 50)
	resident, ghostKey := -1, -1
	for i := 0; i < 4; i++ {
		if c.Contains(i) {
			resident = i
		} else if ghostKey < 0 {
			ghostKey = i
		}
	}
	require.GreaterOrEqual(t, resident, 0)
	require.GreaterOrEqual(t, ghostKey, 0)
	require.Equal(t, int64(50), c.Used())

	require.True(t, c.Reserve(50, 200))
	pressureTarget.Store(100)

	ghostVal := newValue(ghostKey, &misuse)
	inserted, rejected := c.Set(ghostKey, ghostVal, 100)
	require.False(t, inserted)
	require.True(t, rejected)
	require.True(t, c.Contains(resident), "resident entry must survive unsatisfiable ghost admission")
	got, _, ok, err := c.Get(resident, nil)
	require.NoError(t, err)
	require.True(t, ok)
	got.Release()
	require.Equal(t, int64(100), c.Used())

	c.Unreserve(50)
	c.EvictTo(context.Background(), 0)
	require.Zero(t, c.Used())
	require.Zero(t, misuse.Load())
}

// Two concurrent publishes on different shards sharing one pending reservation must
// still honor admission limits once the losing shard discovers its claim returned 0.
func TestConcurrentSharedReservationRespectsLimit(t *testing.T) {
	for _, tc := range []struct {
		name         string
		limit        int64
		wantInserted int
		wantUsed     int64
	}{
		{name: "bounded_rejects_loser", limit: 64, wantInserted: 1, wantUsed: 64},
		{name: "room_admits_both", limit: 128, wantInserted: 2, wantUsed: 128},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var misuse atomic.Int32
			var pending atomic.Int64
			pending.Store(64)
			var entered atomic.Int32
			bothInClaim := make(chan struct{})

			c := newCache(tc.limit, func(o *Options[int, *value]) {
				o.Admission = func(int64) (int64, bool) { return tc.limit, true }
				o.Reserved = func(*value) int64 { return pending.Load() }
				o.Claim = func(*value) int64 {
					if entered.Add(1) == 2 {
						close(bothInClaim)
					}
					<-bothInClaim
					return pending.Swap(0)
				}
			})
			require.True(t, c.Reserve(64, tc.limit))

			k1 := 1
			k2 := 2
			for c.indexOf(c.opts.Hash(k1)) == c.indexOf(c.opts.Hash(k2)) {
				k2++
			}

			shared := newValue(99, &misuse)
			type res struct {
				inserted bool
				rejected bool
			}
			out := make(chan res, 2)
			for _, k := range []int{k1, k2} {
				go func(key int) {
					ins, rej := c.Set(key, shared, 64)
					out <- res{ins, rej}
				}(k)
			}
			r1, r2 := <-out, <-out
			insertedCount := 0
			rejectedCount := 0
			for _, r := range []res{r1, r2} {
				if r.inserted {
					insertedCount++
				}
				if r.rejected {
					rejectedCount++
				}
			}
			require.Equal(t, tc.wantInserted, insertedCount)
			require.Equal(t, 2-tc.wantInserted, rejectedCount)
			require.Equal(t, tc.wantUsed, c.Used())

			present := 0
			for _, k := range []int{k1, k2} {
				if c.Contains(k) {
					present++
				}
			}
			require.Equal(t, tc.wantInserted, present)
			c.EvictTo(context.Background(), 0)
			require.Zero(t, c.Used())
			require.Zero(t, misuse.Load())
		})
	}
}

type barrierReservedData struct {
	buf         []byte
	refs        atomic.Int32
	pending     *atomic.Int64
	entered     *atomic.Int32
	bothInClaim chan struct{}
}

func (d *barrierReservedData) Bytes() []byte            { return d.buf }
func (d *barrierReservedData) Slice(n int) fscache.Data { return d }
func (d *barrierReservedData) Retain()                  { d.refs.Add(1) }
func (d *barrierReservedData) Release()                 { d.refs.Add(-1) }
func (d *barrierReservedData) Size() int64              { return int64(len(d.buf)) }
func (d *barrierReservedData) BackingSize() int64       { return int64(len(d.buf)) }
func (d *barrierReservedData) CacheReservationBytes() int64 {
	return d.pending.Load()
}
func (d *barrierReservedData) ClaimCacheReservation() int64 {
	if d.entered.Add(1) == 2 {
		close(d.bothInClaim)
	}
	<-d.bothInClaim
	return d.pending.Swap(0)
}

// SetWithoutEviction must never exceed capacity when two distinct shards race to
// publish the same reserved Data concurrently.
func TestSetWithoutEvictionConcurrentSharedReservationRespectsCapacity(t *testing.T) {
	dc := NewDataCache(DataOptions{Capacity: fscache.ConstCapacity(64)})
	require.True(t, dc.Reserve(64, 64))

	var pending atomic.Int64
	pending.Store(64)
	var entered atomic.Int32
	shared := &barrierReservedData{
		buf:         make([]byte, 64),
		pending:     &pending,
		entered:     &entered,
		bothInClaim: make(chan struct{}),
	}
	shared.refs.Store(1)

	k1 := fscache.CacheKey{Path: "k1", Sz: 64}
	k2 := fscache.CacheKey{Path: "k2", Sz: 64}
	for i := 2; dc.c.indexOf(hashKey(k1)) == dc.c.indexOf(hashKey(k2)); i++ {
		k2.Path = fmt.Sprintf("k%d", i)
	}

	type res struct {
		inserted bool
		err      error
	}
	out := make(chan res, 2)
	for _, k := range []fscache.CacheKey{k1, k2} {
		go func(key fscache.CacheKey) {
			ins, err := dc.SetWithoutEviction(context.Background(), key, shared, fscache.ReadVersion{}, nil)
			out <- res{ins, err}
		}(k)
	}
	r1, r2 := <-out, <-out
	insertedCount := 0
	rejectedCount := 0
	for _, r := range []res{r1, r2} {
		if r.inserted {
			require.NoError(t, r.err)
			insertedCount++
		} else {
			require.ErrorIs(t, r.err, fscache.ErrCacheAdmissionRejected)
			rejectedCount++
		}
	}
	require.Equal(t, 1, insertedCount)
	require.Equal(t, 1, rejectedCount)
	require.Equal(t, int64(64), dc.Used())
	dc.Flush(context.Background())
	require.Zero(t, dc.Used())
	require.Equal(t, int32(1), shared.refs.Load())
}
