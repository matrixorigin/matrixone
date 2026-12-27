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
// a key that was hot long ago does not keep its place. The halving is spread
// over the lookups that follow: each halves the next block of the table, so a
// lookup does bounded work however large the table is. Until the sweep has
// passed a key's block, its counters are not yet halved, which skews estimates
// across blocks for a few lookups per block.
//
// It is safe for concurrent use without locks: a counter is incremented by a
// compare-and-swap of its word, and halving races with increments only by
// losing a few of them, which an estimate tolerates.
type sketch struct {
	table []atomic.Uint64
	// blockMask selects a block of 8 words.
	blockMask uint64
	additions atomic.Int64
	// aging is the next word a halving sweep halves, or sketchIdle when no
	// sweep is under way.
	aging atomic.Int64
}

const (
	sketchBlockWords   = 8
	sketchMaxFrequency = 15
	// Repeatedly finding the same resident unread lets a saturated challenger displace it.
	staleVictimChecks = 128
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
	// sketchIdle marks no halving sweep under way.
	sketchIdle = -1
)

// newSketch returns a sketch for a cache of capacity bytes.
func newSketch(capacity int64) *sketch {
	counters := max(capacity/sketchBytesPerCounter, sketchMinCounters)
	// 16 counters to a word, four counters a key.
	words := uint64(1) << bits.Len64(uint64(counters*4/16-1))
	words = max(words, sketchBlockWords)
	s := &sketch{
		table:     make([]atomic.Uint64, words),
		blockMask: words/sketchBlockWords - 1,
	}
	s.aging.Store(sketchIdle)
	return s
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

// increment counts a lookup of hash; when the sample is complete, it starts
// halving every counter. sample is the lookups between halvings. It halves at
// most one block of a sweep under way.
func (s *sketch) increment(hash uint64, sample int64) {
	h := spread(hash)
	// Each counter is in a different word. Compute their locations once
	// before the first CAS and always visit all four, even on saturation.
	w0, shift0 := s.slot(h, 0)
	w1, shift1 := s.slot(h, 1)
	w2, shift2 := s.slot(h, 2)
	w3, shift3 := s.slot(h, 3)
	table := s.table
	a := incrementCounter(&table[w0], shift0)
	b := incrementCounter(&table[w1], shift1)
	c := incrementCounter(&table[w2], shift2)
	d := incrementCounter(&table[w3], shift3)
	if (a || b || c || d) && s.additions.Add(1) >= max(sample, sketchMinSample) {
		s.startAging()
	}
	s.ageBlock()
}

func incrementCounter(word *atomic.Uint64, shift uint) bool {
	for {
		old := word.Load()
		if (old>>shift)&15 == sketchMaxFrequency {
			return false
		}
		if word.CompareAndSwap(old, old+(1<<shift)) {
			return true
		}
	}
}

// estimate returns the least of hash's counters.
func (s *sketch) estimate(hash uint64) int {
	h := spread(hash)
	est := sketchMaxFrequency
	for i := 0; i < 4; i++ {
		w, shift := s.slot(h, i)
		est = min(est, int((s.table[w].Load()>>shift)&15))
	}
	return est
}

// admits normally keeps the resident on a tie. At saturation the candidate
// cannot outscore it, so let a saturated candidate displace a stale resident.
func (s *sketch) admits(candidate, resident uint64, stale bool) bool {
	c := s.estimate(candidate)
	return stale && c == sketchMaxFrequency || c > s.estimate(resident)
}

// startAging starts a sweep halving every counter, once even when several
// lookups complete the sample together. A sample completed while a sweep is
// still under way starts the next sweep once it is done.
func (s *sketch) startAging() {
	if s.aging.CompareAndSwap(sketchIdle, 0) {
		s.additions.Store(s.additions.Load() / 2)
	}
}

// ageBlock halves the next block of a sweep under way, if any.
func (s *sketch) ageBlock() {
	for {
		start := s.aging.Load()
		if start == sketchIdle {
			return
		}
		end := min(start+sketchBlockWords, int64(len(s.table)))
		next := end
		if end == int64(len(s.table)) {
			next = sketchIdle
		}
		if !s.aging.CompareAndSwap(start, next) {
			continue
		}
		for i := start; i < end; i++ {
			w := &s.table[i]
			for {
				old := w.Load()
				if w.CompareAndSwap(old, (old>>1)&0x7777777777777777) {
					break
				}
			}
		}
		return
	}
}
