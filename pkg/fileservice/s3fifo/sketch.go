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
	"math/bits"
	"sync/atomic"
)

// sketch estimates how often each key was looked up recently: the TinyLFU
// frequency sketch (Einziger, Friedman and Manes, "TinyLFU: A Highly Efficient
// Cache Admission Policy", ACM TOS 2017), laid out as Caffeine's
// FrequencySketch. It is a count-min sketch of 4-bit counters, saturating at
// 15. A key's four counters lie in one 64-byte block of the table, one in
// each of four words, so a lookup touches one cache line. Once the lookups
// counted reach the sample size, every counter is halved: frequencies age, and
// a key that was hot long ago does not keep its place.
//
// It is safe for concurrent use without locks: a counter is incremented by a
// compare-and-swap of its word, and halving races with increments only by
// losing a few of them, which an estimate tolerates.
type sketch struct {
	table []atomic.Uint64
	// blockMask selects a block of 8 words.
	blockMask uint64
	additions atomic.Int64
	resetting atomic.Bool
}

const (
	sketchBlockWords = 8
	// sketchMinCounters is the least the sketch is sized for.
	sketchMinCounters = 1 << 12
	// sketchBytesPerCounter sizes the sketch from the capacity: four counters
	// for every this many bytes, about one counter per lookup key of the
	// smallest column chunk worth caching. It is not a limit: more keys only
	// collide more.
	sketchBytesPerCounter = 16 << 10
	// sketchSampleFactor is the lookups between halvings, as a multiple of the
	// keys cached.
	sketchSampleFactor = 10
	sketchMinSample    = 4096
)

// newSketch returns a sketch for a cache of capacity bytes.
func newSketch(capacity int64) *sketch {
	counters := max(capacity/sketchBytesPerCounter, sketchMinCounters)
	// 16 counters to a word, four counters a key.
	words := uint64(1) << bits.Len64(uint64(counters*4/16-1))
	words = max(words, sketchBlockWords)
	return &sketch{
		table:     make([]atomic.Uint64, words),
		blockMask: words/sketchBlockWords - 1,
	}
}

// spread rehashes hash: the cache's shards use its low bits.
func spread(hash uint64) uint64 {
	hash ^= hash >> 33
	hash *= 0xff51afd7ed558ccd
	hash ^= hash >> 33
	hash *= 0xc4ceb9fe1a85ec53
	hash ^= hash >> 33
	return hash
}

// slot returns the word index and the bit offset of the counter i of hash.
func (s *sketch) slot(h uint64, i int) (word int, shift uint) {
	block := (h & s.blockMask) * sketchBlockWords
	// Each counter uses 8 bits of the hash above the block bits: 1 picks one
	// of the word pair i, 4 the counter in the word.
	bitsI := h >> (32 + 8*uint(i))
	word = int(block) + 2*i + int(bitsI&1)
	shift = uint((bitsI>>1)&15) * 4
	return word, shift
}

// increment counts a lookup of hash; when the sample is complete, it halves
// every counter. sample is the lookups between halvings.
func (s *sketch) increment(hash uint64, sample int64) {
	h := spread(hash)
	added := false
	for i := 0; i < 4; i++ {
		w, shift := s.slot(h, i)
		word := &s.table[w]
		for {
			old := word.Load()
			if (old>>shift)&15 == 15 {
				break
			}
			if word.CompareAndSwap(old, old+(1<<shift)) {
				added = true
				break
			}
		}
	}
	if added && s.additions.Add(1) >= max(sample, sketchMinSample) {
		s.reset()
	}
}

// estimate returns the least of hash's counters.
func (s *sketch) estimate(hash uint64) int {
	h := spread(hash)
	est := 15
	for i := 0; i < 4; i++ {
		w, shift := s.slot(h, i)
		est = min(est, int((s.table[w].Load()>>shift)&15))
	}
	return est
}

// reset halves every counter, once even when several lookups complete the
// sample together.
func (s *sketch) reset() {
	if !s.resetting.CompareAndSwap(false, true) {
		return
	}
	defer s.resetting.Store(false)
	for i := range s.table {
		w := &s.table[i]
		for {
			old := w.Load()
			if w.CompareAndSwap(old, (old>>1)&0x7777777777777777) {
				break
			}
		}
	}
	s.additions.Store(s.additions.Load() / 2)
}
