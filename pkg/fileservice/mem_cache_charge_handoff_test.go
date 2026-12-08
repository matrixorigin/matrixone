// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package fileservice

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/matrixorigin/matrixone/pkg/fileservice/s3fifo"
	"github.com/stretchr/testify/require"
)

type pausedCacheCharge struct {
	fscache.DataCachePendingReservation
	charged chan struct{}
	commit  chan struct{}
}

func (d *pausedCacheCharge) CommitCacheReservation() {
	close(d.charged)
	<-d.commit
	d.DataCachePendingReservation.CommitCacheReservation()
}

type observedCacheEviction struct {
	memoryCacheBacking
	attempted chan struct{}
}

func (c observedCacheEviction) EvictToTargetWithWait(ctx context.Context, target int64) int64 {
	select {
	case c.attempted <- struct{}{}:
	default:
	}
	return c.memoryCacheBacking.EvictToTargetWithWait(ctx, target)
}

func TestMemCacheCapacityDuringChargeHandoff(t *testing.T) {
	const size = 64
	ctx := context.Background()
	for _, tc := range []struct {
		name          string
		noEvictSet    bool
		checkCapacity func(*MemCache) bool
	}{
		{
			name: "reserve_during_set",
			checkCapacity: func(m *MemCache) bool {
				data := m.AllocateCacheDataWithHint(ctx, size, malloc.DoNotReuse)
				defer data.Release()
				return data.(fscache.DataCachePendingReservation).CacheReservationPending()
			},
		},
		{
			name:       "reserve_without_eviction",
			noEvictSet: true,
			checkCapacity: func(m *MemCache) bool {
				data := m.nonEvictingDecoder.AllocateCacheDataWithHint(ctx, size, malloc.DoNotReuse)
				defer data.Release()
				return data.(fscache.DataCachePendingReservation).CacheReservationPending()
			},
		},
		{
			name: "shared_decode_admission",
			checkCapacity: func(m *MemCache) bool {
				return sharedDecodeFillMayStart(m, 3*size)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			unit := int64(DefaultCacheDataAllocator().BackingSize(size))
			publishingKey := fscache.CacheKey{Path: "publishing", Sz: 2 * size}
			queue := make(chan struct{})
			finishQueue := sync.OnceFunc(func() { close(queue) })
			callbacks := &CacheCallbacks{PostSet: []CacheCallbackFunc{
				func(key fscache.CacheKey, _ fscache.Data) {
					if key == publishingKey {
						<-queue
					}
				},
			}}
			m := NewMemCache(fscache.ConstCapacity(4*unit), callbacks, nil, "")
			defer m.Close(ctx)
			defer finishQueue()
			fifo := m.cache.(*s3fifo.DataCache)
			eviction := make(chan struct{}, 1)
			m.cache = observedCacheEviction{memoryCacheBacking: fifo, attempted: eviction}

			hot := m.AllocateCacheData(ctx, size)
			defer hot.Release()
			hotKey := fscache.CacheKey{Path: "hot", Sz: size}
			inserted, err := fifo.Set(ctx, hotKey, hot)
			require.NoError(t, err)
			require.True(t, inserted)

			pending := &pausedCacheCharge{
				DataCachePendingReservation: m.AllocateCacheData(ctx, 2*size).(fscache.DataCachePendingReservation),
				charged:                     make(chan struct{}),
				commit:                      make(chan struct{}),
			}
			defer pending.Release()
			require.Equal(t, 2*unit, pending.Capacity())
			finishCharge := sync.OnceFunc(func() { close(pending.commit) })
			defer finishCharge()
			type publishResult struct {
				inserted bool
				err      error
			}
			published := make(chan publishResult, 1)
			go func() {
				if tc.noEvictSet {
					ok, err := fifo.SetWithoutEviction(ctx, publishingKey, pending, m.nonEvictingPublicationAllowed)
					published <- publishResult{ok, err}
					return
				}
				ok, err := fifo.Set(ctx, publishingKey, pending)
				published <- publishResult{ok, err}
			}()
			select {
			case <-pending.charged:
			case <-time.After(5 * time.Second):
				t.Fatal("FIFO never reached the reservation handoff")
			}
			require.Equal(t, 3*unit, fifo.Used())
			require.Equal(t, 2*unit, m.reservedBytes.Load())

			started, checked := make(chan struct{}), make(chan bool, 1)
			go func() {
				close(started)
				checked <- tc.checkCapacity(m)
			}()
			<-started
			var early, admitted, attemptedEviction bool
			select {
			case admitted = <-checked:
				early = true
			case <-eviction:
				attemptedEviction = true
			case <-time.After(50 * time.Millisecond):
				// A decision that needs the final charge waits for the publisher.
			}
			finishCharge()
			// Keep the new entry out of the FIFO queues while the capacity
			// decision finishes, so evicting the old entry is observable.
			if !early {
				select {
				case admitted = <-checked:
				case <-time.After(5 * time.Second):
					t.Fatal("capacity decision did not finish after the handoff")
				}
			}
			finishQueue()
			select {
			case result := <-published:
				require.NoError(t, result.err)
				require.True(t, result.inserted)
			case <-time.After(5 * time.Second):
				t.Fatal("FIFO did not finish publishing")
			}
			if !admitted {
				t.Error("capacity is available after the handoff")
			}
			if hit, ok := fifo.Get(ctx, hotKey); ok {
				hit.Release()
			} else {
				t.Error("reservation evicted the existing hot key")
			}
			require.False(t, attemptedEviction || len(eviction) != 0, "reservation did not need to evict")
		})
	}
}
