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

	"github.com/stretchr/testify/require"
)

// Clear removes every value of both queues and releases it once.
func TestClearRemovesEveryValue(t *testing.T) {
	var misuse atomic.Int32
	reasons := map[Reason]int{}
	c := newCache(1000, func(o *Options[int, *value]) {
		o.OnRemove = func(_ int, _ *value, _ int64, _ uint64, r Reason) { reasons[r]++ }
	})
	values := make([]*value, 20)
	for i := range values {
		values[i] = newValue(i, &misuse)
		c.Set(i, values[i], 10)
	}
	// Read half of them twice and evict a little, so that some move to the main queue.
	for i := 0; i < 10; i++ {
		for j := 0; j < 2; j++ {
			v, _, ok, _ := c.Get(i, nil)
			require.True(t, ok)
			v.Release()
		}
	}
	c.EvictTo(context.Background(), 190)
	cached := c.Used() / 10

	require.NoError(t, c.Clear(context.Background()))
	require.Zero(t, c.Used())
	require.Zero(t, liveBytes(c))
	require.Equal(t, map[Reason]int{Evicted: 1, Deleted: int(cached)}, reasons)
	for i, v := range values {
		require.False(t, c.Contains(i))
		require.Equal(t, int32(1), v.refs.Load(), "only the caller's reference is left")
	}
	require.Zero(t, misuse.Load())
}

// A value whose insertion is still being notified is counted in Used but not yet evictable:
// EvictTo leaves it, and Clear removes it. Once its notification returns, it is not queued.
func TestClearRemovesValueBeforeInsertNotice(t *testing.T) {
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
			close(entered)
			<-release
			record("insert")
		}
		o.OnRemove = func(int, *value, int64, uint64, Reason) { record("remove") }
	})
	v := newValue(1, &misuse)
	done := make(chan bool)
	go func() {
		inserted, _ := c.Set(1, v, 10)
		done <- inserted
	}()
	<-entered
	require.Equal(t, int64(10), c.EvictTo(context.Background(), 0), "the control: eviction leaves it")

	require.NoError(t, c.Clear(context.Background()))
	require.Zero(t, c.Used())
	require.False(t, c.Contains(1))
	close(release)
	require.True(t, <-done, "the Set published its value")
	require.Zero(t, c.Used())
	require.Zero(t, liveBytes(c), "the cleared value was not queued")
	require.Equal(t, []string{"remove", "insert"}, events)
	require.Equal(t, int32(1), v.refs.Load())
	require.Zero(t, misuse.Load())
}

// A value published while Clear runs may stay; the values published before it do not.
func TestClearKeepsValuesPublishedDuringIt(t *testing.T) {
	var misuse atomic.Int32
	var c *Cache[int, *value]
	const late = 1000
	c = newCache(1000, func(o *Options[int, *value]) {
		o.OnRemove = func(k int, _ *value, _ int64, _ uint64, _ Reason) {
			if k == 0 {
				c.Set(late, newValue(late, &misuse), 10)
			}
		}
	})
	for i := 0; i < 10; i++ {
		c.Set(i, newValue(i, &misuse), 10)
	}
	require.NoError(t, c.Clear(context.Background()))
	for i := 0; i < 10; i++ {
		require.False(t, c.Contains(i))
	}
	require.True(t, c.Contains(late))
	require.Equal(t, int64(10), c.Used())
	require.Equal(t, c.Used(), liveBytes(c))
	require.Zero(t, misuse.Load())
}

// Clear with a done ctx removes nothing and returns ctx's error.
func TestClearStopsWhenCtxDone(t *testing.T) {
	var misuse atomic.Int32
	c := newCache(1000)
	for i := 0; i < 5; i++ {
		c.Set(i, newValue(i, &misuse), 10)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, c.Clear(ctx), context.Canceled)
	require.Equal(t, int64(50), c.Used())
	require.Zero(t, misuse.Load())
}

// A ctx done while Clear runs stops it: Clear returns ctx's error, the values removed so far
// are released, and the rest stay cached and counted.
func TestClearStopsWhenCtxDoneDuringIt(t *testing.T) {
	var misuse atomic.Int32
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	removed := 0
	c := newCache(1000, func(o *Options[int, *value]) {
		o.OnRemove = func(int, *value, int64, uint64, Reason) {
			removed++
			cancel()
		}
	})
	// Keys 256 apart share an index shard, so the ctx is done in the middle of one.
	values := make([]*value, 10)
	for i := range values {
		values[i] = newValue(i, &misuse)
		c.Set(i*IndexShards, values[i], 10)
	}
	require.Same(t, c.indexOf(hashInt(0)), c.indexOf(hashInt(9*IndexShards)))
	require.ErrorIs(t, c.Clear(ctx), context.Canceled)
	require.Equal(t, 1, removed, "it stops at the removal after ctx is done")
	require.Equal(t, int64(90), c.Used())
	require.Equal(t, c.Used(), liveBytes(c))
	left := 0
	for i, v := range values {
		if c.Contains(i * IndexShards) {
			left++
			require.Equal(t, int32(2), v.refs.Load(), "the cache still holds its reference")
		} else {
			require.Equal(t, int32(1), v.refs.Load(), "the cache released its reference")
		}
	}
	require.Equal(t, 9, left)
	require.Zero(t, misuse.Load())
}

// A ctx done during the last removal of the last index shard still fails Clear, though
// nothing is left to remove.
func TestClearReportsCtxDoneAfterLastRemoval(t *testing.T) {
	var misuse atomic.Int32
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := newCache(1000, func(o *Options[int, *value]) {
		o.OnRemove = func(int, *value, int64, uint64, Reason) { cancel() }
	})
	const lastShardKey = 195
	require.Same(t, &c.index[IndexShards-1], c.indexOf(hashInt(lastShardKey)))
	c.Set(lastShardKey, newValue(lastShardKey, &misuse), 10)
	require.ErrorIs(t, c.Clear(ctx), context.Canceled)
	require.Zero(t, c.Used())
	require.Zero(t, misuse.Load())
}
