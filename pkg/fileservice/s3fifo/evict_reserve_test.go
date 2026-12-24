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
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestEvictAndReserveClaimsBeforeRelease(t *testing.T) {
	const capacity = 8
	var misuse atomic.Int32
	var c *Cache[int, *value]
	var called bool
	c = newCache(capacity, func(o *Options[int, *value]) {
		o.OnRemove = func(_ int, _ *value, _ int64, _ uint64, _ Reason) {
			called = true
			require.True(t, c.evictor.TryLock(), "removal must run outside the evictor")
			c.evictor.Unlock()
			competitor := make(chan bool, 1)
			go func() {
				reserved := c.Reserve(1, capacity)
				if reserved {
					c.Unreserve(1)
				}
				competitor <- reserved
			}()
			require.False(t, <-competitor, "a concurrent reservation must not steal the freed bytes")
		}
	})
	v := newValue(1, &misuse)
	inserted, _ := c.Set(1, v, capacity)
	require.True(t, inserted)
	v.Release()

	require.True(t, c.EvictAndReserve(context.Background(), capacity))
	require.True(t, called)
	require.True(t, v.freed.Load(), "removed value must be released before returning")
	require.EqualValues(t, capacity, c.Used())
	c.Unreserve(capacity)
	require.Zero(t, c.Used())
	require.Zero(t, misuse.Load())
}

func TestEvictAndReserveRollsBack(t *testing.T) {
	for _, abort := range []string{"cancellation", "panic"} {
		t.Run(abort, func(t *testing.T) {
			const capacity = 8
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var misuse atomic.Int32
			c := newCache(capacity, func(o *Options[int, *value]) {
				o.OnRemove = func(_ int, _ *value, _ int64, _ uint64, _ Reason) {
					if abort == "panic" {
						panic("removal callback failed")
					}
					cancel()
				}
			})
			v := newValue(1, &misuse)
			inserted, _ := c.Set(1, v, capacity)
			require.True(t, inserted)
			v.Release()

			if abort == "panic" {
				require.PanicsWithValue(t, "removal callback failed", func() {
					c.EvictAndReserve(ctx, capacity)
				})
			} else {
				require.False(t, c.EvictAndReserve(ctx, capacity))
			}
			require.True(t, v.freed.Load())
			require.Zero(t, c.Used(), "unreturned reservation must be undone")
			require.Zero(t, misuse.Load())
		})
	}
}

func TestEvictAndReserveOversizedBypassesEvictor(t *testing.T) {
	const capacity = 8
	c := newCache(capacity)
	c.evictor.Lock()
	defer c.evictor.Unlock()

	result := make(chan bool, 1)
	go func() {
		result <- c.EvictAndReserve(context.Background(), capacity+1)
	}()
	select {
	case reserved := <-result:
		require.False(t, reserved)
		require.Zero(t, c.Used())
	case <-time.After(time.Second):
		t.Fatal("oversized reservation waited for the evictor")
	}
}

func TestEvictAndReserveRechecksCapacityUnderEvictor(t *testing.T) {
	const capacity = 8
	reads := 0
	c := newCache(capacity, func(o *Options[int, *value]) {
		o.Capacity = func() int64 {
			reads++
			if reads == 1 {
				return capacity
			}
			return capacity - 1
		}
	})
	reads = 0 // New reads capacity when sizing the sketch.
	require.False(t, c.EvictAndReserve(context.Background(), capacity))
	require.Zero(t, c.Used())
}
