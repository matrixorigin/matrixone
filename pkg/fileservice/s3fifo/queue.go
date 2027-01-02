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
	"math"
	"sync/atomic"
)

// noOrder is the head order of an empty queue.
const noOrder = math.MaxUint64

// fifo is one shard's part of a cache queue. An entry that leaves the queue other than by pop
// keeps its slot until popped or compacted away; a slot is live while its entry is in the queue
// at the slot's order, so an entry pushed again does not bring its old slot back. bytes counts
// only the members, as does total, the queue's bytes over all shards. head is the order of the
// oldest member, readable without the shard lock.
type fifo[K comparable, V Value] struct {
	id    queueID
	buf   []slot[K, V]
	first int
	dead  int
	bytes int64
	total *fifoBytes
	head  atomic.Uint64
}

// fifoBytes tracks additions and removals separately so reachability can bound
// the queued bytes at the instant it samples Used.
type fifoBytes struct {
	added   atomic.Uint64
	removed fifoRemovals
}

// Load estimates queue size for policy selection. Treat an ambiguous sample
// as non-empty so heavy concurrent churn cannot end an eviction early.
func (b *fifoBytes) Load() int64 {
	before := b.removed.sample()
	added := b.added.Load()
	if !before.boundedBy(b.removed.sample()) {
		return math.MaxInt64
	}
	return int64(min(added-before.total(), math.MaxInt64))
}

// lowerBound uses additions sampled before Used and removals sampled after it.
// A removal sample before the additions bounds the amount of intervening churn.
// If the signed difference could wrap, zero is the safe bound for this queue.
func (b *fifoBytes) lowerBound(added uint64, before removalSample) int64 {
	after := b.removed.sample()
	if !before.boundedBy(after) {
		return 0
	}
	return max(int64(added-after.total()), 0)
}

// A removal epoch saturates, then hands off to a new epoch instead of wrapping.
// Epoch identity detects a rollover even if an entire epoch passes between
// samples. Writers need no shared lock, and allocate only at rollover.
type fifoRemovals struct {
	first   removalEpoch
	current atomic.Pointer[removalEpoch]
}

type removalEpoch struct {
	base  uint64 // preceding epochs' bytes, modulo 2^64
	bytes atomic.Uint64
}

type removalSample struct {
	epoch *removalEpoch
	bytes uint64
}

func (s removalSample) boundedBy(after removalSample) bool {
	return s.epoch == after.epoch && after.bytes-s.bytes <= math.MaxInt64
}

func (s removalSample) total() uint64 {
	return s.epoch.base + s.bytes
}

func (r *fifoRemovals) sample() removalSample {
	epoch := r.current.Load()
	if epoch == nil {
		epoch = &r.first
	}
	return removalSample{epoch: epoch, bytes: epoch.bytes.Load()}
}

func (r *fifoRemovals) add(bytes uint64) {
	for bytes > 0 {
		s := r.sample()
		if s.bytes == math.MaxUint64 {
			previous := s.epoch
			if previous == &r.first {
				previous = nil
			}
			r.current.CompareAndSwap(previous, &removalEpoch{base: s.total()})
			continue
		}
		n := min(bytes, math.MaxUint64-s.bytes)
		if s.epoch.bytes.CompareAndSwap(s.bytes, s.bytes+n) {
			bytes -= n
		}
	}
}

type slot[K comparable, V Value] struct {
	e     *entry[K, V]
	order uint64
}

func (q *fifo[K, V]) init(id queueID, total *fifoBytes) {
	q.id, q.total = id, total
	q.head.Store(noOrder)
}

func (q *fifo[K, V]) live(s slot[K, V]) bool {
	return s.e.queue == q.id && s.e.order == s.order
}

// push appends e as the newest member, at order.
func (q *fifo[K, V]) push(e *entry[K, V], order uint64) {
	e.queue, e.order = q.id, order
	q.buf = append(q.buf, slot[K, V]{e: e, order: order})
	q.resize(e.size)
	if len(q.buf)-q.first-q.dead == 1 {
		q.head.Store(order)
	}
}

// pop removes the oldest member. The returned entry belongs to no queue.
func (q *fifo[K, V]) pop() (*entry[K, V], bool) {
	// Both pop and unlink leave the head live or the queue empty.
	if q.first == len(q.buf) {
		return nil, false
	}
	e := q.buf[q.first].e
	q.buf[q.first] = slot[K, V]{}
	q.first++
	e.queue = 0
	q.resize(-e.size)
	q.compact()
	q.skipDead()
	return e, true
}

// forget accounts for member e leaving the queue other than by pop.
func (q *fifo[K, V]) forget(e *entry[K, V]) {
	q.resize(-e.size)
	q.unlink(e)
}

// unlink drops the slot of a member whose bytes are no longer counted.
func (q *fifo[K, V]) unlink(e *entry[K, V]) {
	e.queue = 0
	q.dead++
	q.compact()
	q.skipDead()
}

// resize changes the queue's bytes by delta.
func (q *fifo[K, V]) resize(delta int64) {
	q.bytes += delta
	if delta >= 0 {
		q.total.added.Add(uint64(delta))
	} else {
		q.total.removed.add(uint64(-delta))
	}
}

// skipDead drops the slots at the front that are not live, and publishes the new head.
func (q *fifo[K, V]) skipDead() {
	for q.first < len(q.buf) && !q.live(q.buf[q.first]) {
		q.buf[q.first] = slot[K, V]{}
		q.first++
		q.dead--
	}
	if q.first == len(q.buf) {
		q.buf, q.first, q.dead = q.buf[:0], 0, 0
		q.head.Store(noOrder)
		return
	}
	q.head.Store(q.buf[q.first].order)
}

// compact drops the popped prefix, and the slots that are not live once they outnumber the
// members.
func (q *fifo[K, V]) compact() {
	if q.first > 1024 && q.first*2 > len(q.buf) {
		n := copy(q.buf, q.buf[q.first:])
		clear(q.buf[n:])
		q.buf, q.first = q.buf[:n], 0
	}
	if q.dead > 1024 && q.dead*2 > len(q.buf)-q.first {
		kept := q.buf[:0]
		for _, s := range q.buf[q.first:] {
			if q.live(s) {
				kept = append(kept, s)
			}
		}
		clear(q.buf[len(kept):])
		q.buf, q.first, q.dead = kept, 0, 0
	}
}

// ghost is one shard's part of the ghost queue: the hashes of recently evicted keys with their
// bytes, oldest first. A hash is remembered by its latest entry until a hit takes it or that
// entry leaves the queue. Every entry counts its bytes until it leaves the queue, as in the
// cache this package replaces, in total, the ghost queue's bytes over all shards. head is the
// order of this part's oldest entry, readable without the shard lock.
type ghost struct {
	latest map[uint64]uint64
	ring   []ghostEntry
	first  int
	total  *atomic.Int64
	head   atomic.Uint64
}

type ghostEntry struct {
	hash  uint64
	size  int64
	order uint64
}

func (g *ghost) init(total *atomic.Int64) {
	g.latest = make(map[uint64]uint64)
	g.total = total
	g.head.Store(noOrder)
}

func (g *ghost) len() int {
	return len(g.ring) - g.first
}

func (g *ghost) contains(hash uint64) bool {
	_, ok := g.latest[hash]
	return ok
}

// take reports whether hash is remembered, and forgets it.
func (g *ghost) take(hash uint64) bool {
	if _, ok := g.latest[hash]; !ok {
		return false
	}
	delete(g.latest, hash)
	return true
}

func (g *ghost) add(hash uint64, size int64, order uint64) {
	g.ring = append(g.ring, ghostEntry{hash: hash, size: size, order: order})
	g.latest[hash] = order
	g.total.Add(size)
	if g.len() == 1 {
		g.head.Store(order)
	}
}

// drop removes the oldest entry, forgetting its hash only if it is the hash's latest entry.
func (g *ghost) drop() {
	if g.first == len(g.ring) {
		return
	}
	old := g.ring[g.first]
	g.first++
	g.total.Add(-old.size)
	if order, ok := g.latest[old.hash]; ok && order == old.order {
		delete(g.latest, old.hash)
	}
	if g.first > 1024 && g.first*2 > len(g.ring) {
		n := copy(g.ring, g.ring[g.first:])
		g.ring, g.first = g.ring[:n], 0
	}
	if g.first == len(g.ring) {
		g.ring, g.first = g.ring[:0], 0
		g.head.Store(noOrder)
		return
	}
	g.head.Store(g.ring[g.first].order)
}
