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
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

const noReset = 1 << 40

// A key's estimate counts its lookups, saturating at 15.
func TestSketchCountsAndSaturates(t *testing.T) {
	s := newSketch(0)
	h := hashInt(42)
	require.Zero(t, s.estimate(h))
	for i := 1; i <= 20; i++ {
		s.increment(h, noReset)
		require.Equal(t, min(i, 15), s.estimate(h))
	}
}

// Saturation of one counter must not stop the other counters, and a
// completely saturated lookup must still advance a sweep in progress.
func TestSketchPartialSaturation(t *testing.T) {
	hash := hashInt(42)
	for last := range 4 {
		s := newSketch(0)
		for i := range 4 {
			w, shift := s.slot(spread(hash), i)
			n := uint64(sketchMaxFrequency)
			if i == last {
				n--
			}
			s.table[w].Store(n << shift)
		}
		s.increment(hash, noReset)
		require.Equal(t, sketchMaxFrequency, s.estimate(hash))
		require.EqualValues(t, 1, s.additions.Load())
		s.aging.Store(0)
		s.increment(hash, noReset)
		require.EqualValues(t, 1, s.additions.Load())
		require.EqualValues(t, sketchBlockWords, s.aging.Load())
	}
}

// A count-min sketch only overestimates, and with the table sized for the keys, by little:
// keys looked up once read mostly 1, keys never looked up mostly 0.
func TestSketchErrorIsSmall(t *testing.T) {
	s := newSketch(0) // 4096 counters
	const keys = 1024
	for k := 0; k < keys; k++ {
		s.increment(hashInt(k), noReset)
	}
	exact, zero := 0, 0
	for k := 0; k < keys; k++ {
		est := s.estimate(hashInt(k))
		require.GreaterOrEqual(t, est, 1, "never under")
		if est == 1 {
			exact++
		}
		if s.estimate(hashInt(keys+k)) == 0 {
			zero++
		}
	}
	require.Greater(t, exact, keys*9/10)
	require.Greater(t, zero, keys*9/10)
}

// Once the lookups counted reach the sample, every counter is halved: a key hot long ago
// loses to one hot now.
func TestSketchAges(t *testing.T) {
	s := newSketch(0)
	old, now := hashInt(1), hashInt(2)
	for range 12 {
		s.increment(old, noReset)
	}
	for range 4 {
		s.increment(now, noReset)
	}
	require.Equal(t, 12, s.estimate(old))
	s.additions.Store(sketchMinSample - 1)
	s.increment(now, sketchMinSample)
	finishAging(s)
	require.Equal(t, 6, s.estimate(old))
	require.Equal(t, 2, s.estimate(now), "(4+1)/2")
	require.Equal(t, int64(sketchMinSample/2), s.additions.Load())
}

func finishAging(s *sketch) {
	for s.aging.Load() != sketchIdle {
		s.ageBlock()
	}
}

// Halving is spread over the lookups that follow the sample: each halves one block, so a
// lookup's work does not grow with the table, and the sweep ends after a lookup per block.
func TestSketchAgesIncrementally(t *testing.T) {
	// The minimum table still has 128 blocks; large-table sizing is covered by TestSketchSize.
	s := newSketch(0)
	words := int64(len(s.table))
	for i := range s.table {
		s.table[i].Store(0x2222222222222222)
	}
	s.additions.Store(sketchMinSample - 1)
	h := hashInt(3)
	s.increment(h, sketchMinSample)
	require.Equal(t, int64(sketchBlockWords), s.aging.Load(), "the lookup that completes the sample halves one block")
	require.Equal(t, uint64(0x1111111111111111), s.table[0].Load())
	require.Equal(t, uint64(0x2222222222222222), s.table[sketchBlockWords].Load())
	s.additions.Store(sketchMinSample - 1)
	s.increment(h, sketchMinSample)
	require.Equal(t, int64(2*sketchBlockWords), s.aging.Load(), "a sample completed during a sweep does not restart it")
	for range words/sketchBlockWords - 3 {
		s.ageBlock()
	}
	require.Equal(t, words-sketchBlockWords, s.aging.Load())
	s.ageBlock()
	require.Equal(t, int64(sketchIdle), s.aging.Load())
	differ := 0
	for i := range s.table {
		if s.table[i].Load() != 0x1111111111111111 {
			differ++
		}
	}
	require.LessOrEqual(t, differ, 4, "every word is halved once; only h's four counters were counted besides")
}

// Concurrent increments of one key are all counted, up to saturation.
func TestSketchConcurrentIncrements(t *testing.T) {
	s := newSketch(0)
	h := hashInt(7)
	var wg sync.WaitGroup
	for range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 4 {
				s.increment(h, noReset)
			}
		}()
	}
	wg.Wait()
	require.Equal(t, 12, s.estimate(h))
}

// The sketch takes a 64-byte block per 4 keys' worth of counters: 8 MiB for a 64 GiB cache.
func TestSketchSize(t *testing.T) {
	require.Equal(t, 8<<20, len(newSketch(64<<30).table)*8)
	require.Equal(t, sketchMinCounters*4/16, len(newSketch(0).table))
}

// BenchmarkParallelFullCacheMiss measures the miss path of a full cache as MemCache drives it:
// a lookup that misses, the admission check, and for an admitted key, making room and setting.
// Keys loop over twice the cache, as a scan larger than the cache does.
func BenchmarkParallelFullCacheMiss(b *testing.B) {
	const capacity, size = 64 << 20, 64 << 10
	c := newCache(capacity)
	var misuse atomic.Int32
	for k := 0; k < capacity/size; k++ {
		v := newValue(k, &misuse)
		c.Set(k, v, size)
		v.Release()
	}
	var next atomic.Int64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			k := int(next.Add(1)) % (2 * capacity / size)
			if v, _, ok, _ := c.Get(k, nil); ok {
				v.Release()
				continue
			}
			if !c.Admits(k, size) {
				continue
			}
			c.EvictTo(b.Context(), capacity-size)
			v := newValue(k, &misuse)
			c.Set(k, v, size)
			v.Release()
		}
	})
}
