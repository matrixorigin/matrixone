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
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/stretchr/testify/require"
)

// Concurrent sets under an admission target never take the cache over it.
func TestAdmissionHoldsUnderConcurrency(t *testing.T) {
	var misuse atomic.Int32
	const target = 10 << 10
	c := newCache(1<<20, func(o *Options[int, *value]) {
		o.Admission = func(int64) (int64, bool) { return target, true }
	})
	var over atomic.Bool
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			r := rand.New(rand.NewSource(seed))
			for i := 0; i < 2000; i++ {
				c.Set(r.Intn(1<<20), newValue(i, &misuse), int64(64+r.Intn(512)))
				if c.Used() > target {
					over.Store(true)
				}
			}
		}(int64(g))
	}
	wg.Wait()
	require.False(t, over.Load())
	require.LessOrEqual(t, c.Used(), int64(target))
	require.Zero(t, misuse.Load())
}

// A negative capacity leaves nothing cached and does not spin.
func TestNegativeCapacity(t *testing.T) {
	var misuse atomic.Int32
	c := newCache(-1)
	inserted, _ := c.Set(1, newValue(1, &misuse), 1)
	require.False(t, inserted)
	require.Zero(t, c.EvictTo(context.Background(), 0))
}

// EvictTo stops between batches once its context is done.
func TestEvictToStopsOnCancel(t *testing.T) {
	var misuse atomic.Int32
	c := newCache(1 << 20)
	for i := 0; i < 1000; i++ {
		c.Set(i, newValue(i, &misuse), 10)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	used := c.EvictTo(ctx, 0)
	require.Equal(t, int64((1000-evictBatch)*10), used, "one batch, then stop")
	require.Equal(t, int64(0), c.EvictTo(context.Background(), 0))
}

type elapsedEvictionDeadline struct{ context.Context }

func (elapsedEvictionDeadline) Deadline() (time.Time, bool) {
	return time.Unix(1, 0), true
}

func TestPressureEvictionFinishesAdmittedBatch(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var misuse atomic.Int32
	callbacks := 0
	c := newCache(1<<20, func(options *Options[int, *value]) {
		options.OnRemove = func(_ int, v *value, _ int64, _ uint64, _ Reason) {
			require.False(t, v.freed.Load(), "callback owns a live reference")
			callbacks++
			cancel()
		}
	})
	t.Cleanup(func() { c.EvictTo(context.Background(), 0) })
	values := make([]*value, evictBatch+1)
	for i := range values {
		v := newValue(i, &misuse)
		values[i] = v
		inserted, _ := c.Set(i, v, 1)
		v.Release()
		require.True(t, inserted)
	}

	expired := elapsedEvictionDeadline{Context: t.Context()}
	require.NoError(t, expired.Err(), "deadline can elapse before the timer updates Err")
	used, removed := c.evictTo(expired, 0, true)
	require.EqualValues(t, evictBatch+1, used)
	require.False(t, removed)
	require.Zero(t, callbacks)

	used, removed = c.evictTo(ctx, 0, true)
	require.EqualValues(t, 1, used)
	require.True(t, removed)
	require.ErrorIs(t, ctx.Err(), context.Canceled)
	require.Equal(t, evictBatch, callbacks)
	freed := 0
	for _, v := range values {
		if v.freed.Load() {
			freed++
		}
	}
	require.Equal(t, evictBatch, freed)
	require.Zero(t, misuse.Load())
}

type panickingValue struct{ retains int }

func (v *panickingValue) Retain() {
	v.retains++
	if v.retains > 1 {
		panic("retain after free")
	}
}
func (v *panickingValue) Release() {}

// When a Get's retain panics, the admission it took is released.
func TestGetReleasesAdmissionOnPanic(t *testing.T) {
	for _, try := range []bool{false, true} {
		t.Run(fmt.Sprintf("try=%t", try), func(t *testing.T) {
			c := New(Options[int, *panickingValue]{Capacity: func() int64 { return 100 }, Hash: hashInt})
			v := &panickingValue{}
			c.Set(1, v, 1)
			released := 0
			lookup := c.Get
			if try {
				lookup = c.TryGet
			}
			require.Panics(t, func() {
				lookup(1, func(int64) (func(), error) { panic("admission failed") })
			})
			require.Equal(t, 1, v.retains, "panicking admission must not retain the value")
			require.True(t, c.Contains(1), "admission panic must release the shard lock")

			admit := func(int64) (func(), error) { return func() { released++ }, nil }
			require.Panics(t, func() {
				lookup(1, admit)
			})
			require.Equal(t, 1, released)
			require.True(t, c.Contains(1), "retain panic must release the shard lock")
		})
	}
}

// Concurrent sets, replaces, reads and deletes keep Used within the ceiling, a sixteenth over
// the capacity, and the values in flight, and within the capacity once they have returned;
// every value given to the cache is released once it has left it.
func TestUsedStaysWithinCapacity(t *testing.T) {
	const goroutines, maxSize = 8, 256
	for _, capacity := range []int64{1, 4 << 10, 64 << 10} {
		t.Run(fmt.Sprintf("capacity=%d", capacity), func(t *testing.T) {
			t.Parallel()
			var misuse atomic.Int32
			c := newCache(capacity)
			ceiling := capacity + capacity/16 + goroutines*min(capacity, maxSize)
			var over atomic.Int64
			stop := make(chan struct{})
			sampled := make(chan struct{})
			go func() {
				defer close(sampled)
				for {
					select {
					case <-stop:
						return
					default:
					}
					if u := c.Used(); u > ceiling {
						over.Store(u)
					}
				}
			}()
			var wg sync.WaitGroup
			values := make([][]*value, goroutines)
			for g := 0; g < goroutines; g++ {
				wg.Add(1)
				go func(g int) {
					defer wg.Done()
					r := rand.New(rand.NewSource(int64(g)))
					for i := 0; i < 5000; i++ {
						k := r.Intn(512)
						switch r.Intn(8) {
						case 0:
							c.Delete(k)
						case 1, 2:
							if v, _, ok, _ := c.Get(k, nil); ok {
								v.Release()
							}
						case 3:
							v := newValue(k, &misuse)
							c.Replace(k, v, int64(1+r.Intn(int(min(capacity, maxSize)))))
							v.Release()
							values[g] = append(values[g], v)
						default:
							v := newValue(k, &misuse)
							c.Set(k, v, int64(1+r.Intn(int(min(capacity, maxSize)))))
							v.Release()
							values[g] = append(values[g], v)
						}
					}
				}(g)
			}
			wg.Wait()
			close(stop)
			<-sampled
			require.Zero(t, over.Load(), "capacity %d", capacity)
			require.LessOrEqual(t, c.Used(), capacity)
			c.EvictTo(context.Background(), 0)
			require.Zero(t, c.Used())
			for _, vs := range values {
				for _, v := range vs {
					require.Zero(t, v.refs.Load())
				}
			}
			require.Zero(t, misuse.Load())
		})
	}
}

// An entry pushed again after leaving its queue is popped once, at its new place: its old slot
// stays dead.
func TestQueuePushAgainAfterForget(t *testing.T) {
	var total atomic.Int64
	var q fifo[int, *value]
	q.init(inWindow, &total, nil)
	a, b := &entry[int, *value]{key: 1, size: 1}, &entry[int, *value]{key: 2, size: 2}
	q.push(a, 1)
	q.push(b, 2)
	q.forget(a)
	q.push(a, 3)
	require.Equal(t, int64(3), total.Load())
	require.Equal(t, uint64(2), q.head.Load())
	for _, want := range []*entry[int, *value]{b, a} {
		e, ok := q.pop()
		require.True(t, ok)
		require.Same(t, want, e)
	}
	_, ok := q.pop()
	require.False(t, ok)
	require.Zero(t, total.Load())
	require.Equal(t, uint64(noOrder), q.head.Load())
}

// A panic claiming a reservation leaves Used as it was, the reservation still its owner's, and
// no reference of the cache's.
func TestClaimPanicRollsBack(t *testing.T) {
	var misuse atomic.Int32
	c := newCache(1000, func(o *Options[int, *value]) {
		o.Reserved = func(*value) int64 { return 4 }
		o.Claim = func(*value) int64 { panic("claim") }
	})
	require.True(t, c.Reserve(4, c.Capacity()))
	v := newValue(1, &misuse)
	require.PanicsWithValue(t, "claim", func() { c.Set(1, v, 10) })
	require.Equal(t, int64(4), c.Used(), "only the reservation is left")
	require.False(t, c.Contains(1))
	require.Equal(t, int32(1), v.refs.Load(), "only the caller's reference is left")
	c.Unreserve(4)
	require.Zero(t, c.Used())
	require.Zero(t, misuse.Load())
}

// A value is not evicted before its insertion is notified, so that its removal is never
// notified first.
func TestEvictableAfterInsertNotice(t *testing.T) {
	var misuse atomic.Int32
	entered, release := make(chan struct{}), make(chan struct{})
	var events []string
	var mu sync.Mutex
	record := func(e string) {
		mu.Lock()
		events = append(events, e)
		mu.Unlock()
	}
	c := newCache(1000, func(o *Options[int, *value]) {
		o.OnInsert = func(k int, _ *value, _ int64, _ uint64) {
			if k == 1 {
				close(entered)
				<-release
			}
			record("insert")
		}
		o.OnRemove = func(int, *value, int64, uint64, Reason) { record("remove") }
	})
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.Set(1, newValue(1, &misuse), 10)
	}()
	<-entered
	require.Equal(t, int64(10), c.EvictTo(context.Background(), 0), "the value is not evictable yet")
	require.True(t, c.Contains(1))
	close(release)
	<-done
	require.Zero(t, c.EvictTo(context.Background(), 0))
	require.Equal(t, []string{"insert", "remove"}, events)
	require.Zero(t, misuse.Load())
}

// Once the cache is full, the window's oldest value competes with main's victim: the one the
// sketch has seen less often leaves, and a tie keeps main's.
func TestWindowCompetesOnFrequency(t *testing.T) {
	var misuse atomic.Int32
	c := newCache(100)
	get := func(k int) {
		if v, _, ok, _ := c.Get(k, nil); ok {
			v.Release()
		}
	}
	c.Set(1, newValue(1, &misuse), 50)
	get(1)
	get(1)
	c.Set(2, newValue(2, &misuse), 45)
	require.Equal(t, int64(95), c.probationBytes.Load(), "the window's overflow moved to probation")
	c.Set(3, newValue(3, &misuse), 10)
	require.Equal(t, int64(50), c.protectedBytes.Load(), "key 1, read in probation, moved to protected")
	require.True(t, c.Contains(1))
	require.True(t, c.Contains(2))
	require.False(t, c.Contains(3), "a tie with main's victim, key 2, keeps key 2")
	for range 3 {
		get(4)
	}
	c.Set(4, newValue(4, &misuse), 10)
	require.False(t, c.Contains(2), "key 2 loses to a key looked up more often")
	require.True(t, c.Contains(1))
	require.True(t, c.Contains(4))
	require.Equal(t, int64(60), c.Used())
	require.Zero(t, misuse.Load())
}

// A probation value read since it entered moves to protected when eviction passes over it, and
// protected keeps no more than its share.
func TestProbationReadMovesToProtected(t *testing.T) {
	var misuse atomic.Int32
	c := newCache(100)
	for k := 1; k <= 100; k++ {
		c.Set(k, newValue(k, &misuse), 1)
	}
	require.Equal(t, int64(99), c.probationBytes.Load(), "main's share")
	require.Equal(t, int64(1), c.windowBytes.Load(), "the window's share")
	if v, _, ok, _ := c.Get(1, nil); ok {
		v.Release()
	}
	c.EvictTo(context.Background(), 90)
	require.True(t, c.Contains(1), "the read value moved to protected")
	require.False(t, c.Contains(2), "the oldest unread value left")
	require.Equal(t, int64(1), c.protectedBytes.Load())
	require.LessOrEqual(t, c.protectedBytes.Load(), c.protectedLimit(100))
	require.Zero(t, misuse.Load())
}

// A replacement larger than the capacity deletes its key.
func TestReplaceLargerThanCapacityDeletes(t *testing.T) {
	var misuse atomic.Int32
	c := newCache(100)
	c.Set(1, newValue(1, &misuse), 10)
	v := newValue(1, &misuse)
	require.False(t, c.Replace(1, v, 101))
	require.False(t, c.Contains(1))
	require.Zero(t, c.Used())
	require.Equal(t, int32(1), v.refs.Load())
	require.Zero(t, misuse.Load())
}

// A shard's head deleted after eviction chose that shard does not let eviction take the
// shard's next member ahead of an older member of another shard.
func TestEvictRechecksChosenHead(t *testing.T) {
	var misuse atomic.Int32
	c := newCache(1 << 20)
	shard := func(k int) *policyShard[int, *value] { return c.policyOf(hashInt(k)) }
	a1, b2 := 0, 1
	for shard(b2) == shard(a1) {
		b2++
	}
	a3 := b2 + 1
	for shard(a3) != shard(a1) {
		a3++
	}
	for _, k := range []int{a1, b2, a3} {
		c.Set(k, newValue(k, &misuse), 10)
	}

	ps, head := c.oldest(inWindow)
	require.Same(t, shard(a1), ps)
	c.Delete(a1)
	moved, _ := c.moveFront(ps, head, c.mainLimit(c.capacity()))
	require.False(t, moved, "the head moved: nothing is taken")
	_, found := c.examine(ps, inWindow, head, false)
	require.False(t, found)
	require.True(t, c.Contains(a3))

	c.EvictTo(context.Background(), 10)
	require.False(t, c.Contains(b2), "the oldest member left first")
	require.True(t, c.Contains(a3))
	require.Zero(t, misuse.Load())
}

// Admits lets a missed value into cache memory while the cache has room for it beside the
// pending bytes within main's share; once the cache is full, only a key seen more often than main's victim. A tie
// is not admitted.
func TestAdmitsOnFrequencyOnceFull(t *testing.T) {
	var misuse atomic.Int32
	c := newCache(100)
	get := func(k int) {
		if v, _, ok, _ := c.Get(k, nil); ok {
			v.Release()
		}
	}
	require.True(t, c.Admits(1, 10), "an empty cache admits")
	for k := 1; k <= 8; k++ {
		c.Set(k, newValue(k, &misuse), 10)
		get(k)
	}
	require.True(t, c.Admits(100, 10), "room for it within main's share, 99")
	require.True(t, c.Reserve(10, c.Capacity()))
	require.False(t, c.Admits(100, 10), "no room beside the reserved bytes, and seen less often")
	c.Unreserve(10)
	get(100)
	require.False(t, c.Admits(100, 20), "a tie with main's victim")
	get(100)
	require.True(t, c.Admits(100, 20), "seen more often than main's victim")
	c.EvictTo(context.Background(), 0)
	require.Zero(t, misuse.Load())
}

// An invalidation after Set's initial version check cannot claim a reserved
// allocation or publish it under the new object generation.
func TestInvalidatedReadDoesNotClaimReservation(t *testing.T) {
	var misuse atomic.Int32
	var invalidated atomic.Bool
	entered, resume := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(resume) })
	defer unblock()
	var gated atomic.Bool
	held := map[*value]int64{}
	c := newCache(1024, reservations(held), func(o *Options[int, *value]) {
		o.Hash = func(k int) uint64 {
			if gated.CompareAndSwap(false, true) {
				close(entered)
				<-resume
			}
			return hashInt(k)
		}
	})
	v := newValue(1, &misuse)
	defer v.Release()
	require.True(t, c.Reserve(64, c.Capacity()))
	held[v] = 64
	type result struct{ inserted, rejected bool }
	done := make(chan result, 1)
	finished := make(chan struct{})
	defer func() { unblock(); <-finished }()
	go func() {
		defer close(finished)
		inserted, rejected := c.Set(1, v, 64, fscache.ReadVersion{Invalidated: &invalidated})
		done <- result{inserted, rejected}
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("writer did not pass the initial generation check")
	}
	invalidated.Store(true)
	unblock()
	select {
	case r := <-done:
		require.False(t, r.inserted)
		require.False(t, r.rejected)
	case <-time.After(5 * time.Second):
		t.Fatal("writer did not finish")
	}
	_, cached := c.CurrentSeq(1)
	require.False(t, cached)
	require.Equal(t, int64(64), held[v])
	require.Equal(t, int64(64), c.Used())
	c.Unreserve(64)
	require.Zero(t, c.Used())
	require.Zero(t, misuse.Load())
}
