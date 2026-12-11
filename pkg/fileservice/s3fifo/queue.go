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
	total *atomic.Int64
	epoch *atomic.Uint64
	head  atomic.Uint64
}

type slot[K comparable, V Value] struct {
	e     *entry[K, V]
	order uint64
}

func (q *fifo[K, V]) init(id queueID, total *atomic.Int64, epoch *atomic.Uint64) {
	q.id, q.total, q.epoch = id, total, epoch
	q.head.Store(noOrder)
}

// bumpEpoch invalidates any active Admits snapshot on main queues.
// Even epochs mean no Admits snapshot or cachedVictim is active, so bursts of
// mutations without Admits (such as eviction-heavy workloads) pay only a shared
// atomic read instead of a contended atomic RMW on every push/pop/forget.
func (q *fifo[K, V]) bumpEpoch() {
	if q.epoch == nil {
		return
	}
	for e := q.epoch.Load(); e&1 != 0; e = q.epoch.Load() {
		if q.epoch.CompareAndSwap(e, e+1) {
			return
		}
	}
}

func (q *fifo[K, V]) live(s slot[K, V]) bool {
	return s.e.queue == q.id && s.e.order == s.order
}

// push appends e as the newest member, at order.
func (q *fifo[K, V]) push(e *entry[K, V], order uint64) {
	e.queue, e.order = q.id, order
	e.victimChecks = 0
	q.buf = append(q.buf, slot[K, V]{e: e, order: order})
	q.resize(e.size)
	if len(q.buf)-q.first-q.dead == 1 {
		q.head.Store(order)
	}
	q.bumpEpoch()
}

// pop removes the oldest member. The returned entry belongs to no queue.
func (q *fifo[K, V]) pop() (*entry[K, V], bool) {
	q.skipDead()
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
	q.bumpEpoch()
	return e, true
}

// front returns the oldest member, which stays in the queue. The queue is not empty.
func (q *fifo[K, V]) front() *entry[K, V] {
	q.skipDead()
	return q.buf[q.first].e
}

// forget accounts for member e leaving the queue other than by pop.
func (q *fifo[K, V]) forget(e *entry[K, V]) {
	e.queue = 0
	q.resize(-e.size)
	q.dead++
	q.compact()
	q.skipDead()
	q.bumpEpoch()
}

// resize changes the queue's bytes by delta.
func (q *fifo[K, V]) resize(delta int64) {
	q.bytes += delta
	q.total.Add(delta)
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
